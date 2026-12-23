"""Redis Pub/Sub event bus for distributed SSE notifications (D-005).

The ``redis`` driver is imported lazily.  Subscriber setup waits for the
``SUBSCRIBE`` acknowledgement before reporting ready, delivers notifications
into a bounded asyncio queue, and always unsubscribes/closes in ``finally``.
Redis is only an accelerator: PG ``batch_events`` remains the durable source.
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Mapping
from typing import Any

from service.db import utc_now
from service.observability import get_logger

logger = get_logger("service.redis_bus")

_CLOSED = object()
_PINNED_EVENT_TYPES = frozenset({"batch_done"})
DEFAULT_QUEUE_SIZE = 256


def batch_channel(prefix: str, batch_id: str) -> str:
    return f"{prefix}:events:batch:{batch_id}"


def control_channel(prefix: str) -> str:
    return f"{prefix}:events:control"


def _deliver(queue: "asyncio.Queue[Any]", item: Any) -> None:
    """Legacy helper retained for compatibility with direct unit tests."""
    if not queue.full():
        queue.put_nowait(item)
        return
    retained: list[Any] = []
    dropped = False
    while not queue.empty():
        candidate = queue.get_nowait()
        if not dropped and not (
            isinstance(candidate, Mapping)
            and candidate.get("type") in _PINNED_EVENT_TYPES
        ):
            dropped = True
        else:
            retained.append(candidate)
    if not dropped and retained:
        retained.pop(0)
    for candidate in retained:
        queue.put_nowait(candidate)
    try:
        queue.put_nowait(item)
    except asyncio.QueueFull:
        pass


class RedisSubscription:
    def __init__(self, bus: "RedisEventBus", batch_id: str, queue_size: int):
        self.bus = bus
        self.batch_id = batch_id
        self.channel = batch_channel(bus.prefix, batch_id)
        self._queue: "asyncio.Queue[Any]" = asyncio.Queue(maxsize=queue_size)
        self._done = False
        self._started = False
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._ready_result: bool | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._error: str | None = None
        self._closed = False
        self._closed_signal: asyncio.Event | None = None
        self._lock = threading.Lock()
        self._forgotten = False

    async def _ensure_started(self) -> None:
        if self._started:
            return
        self._started = True
        self._loop = asyncio.get_running_loop()
        self._closed_signal = asyncio.Event()
        self._thread = threading.Thread(
            target=self._run,
            name=f"redis-sub-{self.batch_id}",
            daemon=True,
        )
        self._thread.start()

    async def ready(self, timeout: float = 5.0) -> bool:
        """Wait until the broker confirmed SUBSCRIBE (or setup failed)."""
        await self._ensure_started()
        try:
            await asyncio.to_thread(self._ready.wait, timeout)
        except Exception:  # noqa: BLE001
            self._ready.wait(timeout)
        return bool(self._ready.is_set() and self._ready_result is True and self._error is None)

    async def wait_ready(self, timeout: float = 5.0) -> bool:
        return await self.ready(timeout=timeout)

    def _confirm_subscribe(self, pubsub: Any) -> None:
        """Read frames until Redis confirms the SUBSCRIBE command."""
        get_message = getattr(pubsub, "get_message", None)
        if not callable(get_message):
            # Minimal injected fakes without get_message have no broker frame.
            self._ready_result = True
            self._ready.set()
            return
        deadline = time.monotonic() + 5.0
        while not self._stop.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("SUBSCRIBE confirmation timed out")
            message = get_message(ignore_subscribe_messages=False, timeout=remaining)
            if not message:
                continue
            message_type = message.get("type")
            if isinstance(message_type, (bytes, bytearray)):
                message_type = message_type.decode("utf-8", "replace")
            if message_type == "subscribe":
                channel = message.get("channel")
                if isinstance(channel, (bytes, bytearray)):
                    channel = channel.decode("utf-8", "replace")
                if channel in (None, self.channel) or str(channel) == self.channel:
                    self._ready_result = True
                    self._ready.set()
                    return
            if message_type == "message":
                # Do not claim readiness before confirmation; keep the frame.
                self._handle_message(message)
                continue
        raise TimeoutError("SUBSCRIBE confirmation cancelled")

    def _run(self) -> None:
        pubsub = None
        try:
            pubsub = self.bus.client.pubsub(ignore_subscribe_messages=False)
            pubsub.subscribe(self.channel)
            self._confirm_subscribe(pubsub)
            while not self._stop.is_set():
                get_message = getattr(pubsub, "get_message", None)
                if get_message is None:
                    break
                message = get_message(ignore_subscribe_messages=True, timeout=0.1)
                if not message:
                    continue
                message_type = message.get("type")
                if isinstance(message_type, (bytes, bytearray)):
                    message_type = message_type.decode("utf-8", "replace")
                if message_type != "message":
                    continue
                self._handle_message(message)
        except Exception as exc:  # noqa: BLE001 - connection lost -> close stream
            self._error = f"{type(exc).__name__}: {exc}"[:200]
            self._ready_result = False
            logger.warning(
                "redis_bus.subscribe_failed",
                extra={"batch_id": self.batch_id, "error_type": type(exc).__name__},
            )
        finally:
            if self._ready_result is None:
                self._ready_result = False
            self._ready.set()
            try:
                if pubsub is not None:
                    pubsub.unsubscribe(self.channel)
            except Exception:  # noqa: BLE001
                pass
            try:
                if pubsub is not None and hasattr(pubsub, "close"):
                    pubsub.close()
            except Exception:  # noqa: BLE001
                pass
            self._finish()

    def _handle_message(self, message: Mapping[str, Any]) -> None:
        data = message.get("data")
        if isinstance(data, (bytes, bytearray)):
            data = data.decode("utf-8", "replace")
        try:
            payload = json.loads(data)
        except (TypeError, ValueError):
            return
        if isinstance(payload, Mapping):
            event = dict(payload)
            event.setdefault("batch_id", self.batch_id)
            self._push(event)

    def _push(self, item: Any) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(self._enqueue, item)
        except RuntimeError:
            pass

    def _enqueue(self, item: Any) -> None:
        if self._closed:
            return
        if not self._queue.full():
            self._queue.put_nowait(item)
            return
        retained: list[Any] = []
        dropped = False
        while not self._queue.empty():
            candidate = self._queue.get_nowait()
            if not dropped and not (
                isinstance(candidate, Mapping)
                and candidate.get("type") in _PINNED_EVENT_TYPES
            ):
                dropped = True
            else:
                retained.append(candidate)
        if not dropped and retained:
            # All retained events are pinned: the newest terminal event wins.
            retained.pop(0)
        for candidate in retained:
            self._queue.put_nowait(candidate)
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def _finish(self) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(self._mark_closed)
            except RuntimeError:
                pass
        else:
            self._mark_closed()
        self.bus._forget(self)

    def _mark_closed(self) -> None:
        self._closed = True
        if self._closed_signal is not None:
            self._closed_signal.set()

    def __aiter__(self) -> "RedisSubscription":
        return self

    async def __anext__(self) -> dict[str, Any]:
        if self._done:
            raise StopAsyncIteration
        if not await self.ready():
            self._done = True
            raise StopAsyncIteration
        if not self._queue.empty():
            return self._queue.get_nowait()
        if self._closed or self._closed_signal is None:
            self._done = True
            raise StopAsyncIteration
        getter = asyncio.create_task(self._queue.get())
        closer = asyncio.create_task(self._closed_signal.wait())
        try:
            done, _ = await asyncio.wait(
                {getter, closer}, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            closer.cancel()
        if getter in done:
            return getter.result()
        getter.cancel()
        try:
            await getter
        except asyncio.CancelledError:
            pass
        if not self._queue.empty():
            return self._queue.get_nowait()
        self._done = True
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self._done = True
        self._stop.set()
        self._mark_closed()
        self.bus._forget(self)
        thread = self._thread
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, 2.0)
        # Subscriber thread also unsubscribes/closes in its finally block.


class RedisEventBus:
    """Sync-publish / async-subscribe Redis event bus with bounded buffers."""

    def __init__(
        self,
        client: Any,
        *,
        prefix: str = "auditor",
        queue_size: int = DEFAULT_QUEUE_SIZE,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.queue_size = int(queue_size)
        self._lock = threading.Lock()
        self._subscriptions: set[RedisSubscription] = set()
        self._closed = False
        self.last_error: str | None = None

    @classmethod
    def from_settings(cls, settings: Any) -> "RedisEventBus":
        import redis  # lazy optional driver

        raw = getattr(settings, "audit_redis_url", None)
        url = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw or "")
        client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )
        return cls(client, prefix=str(getattr(settings, "audit_redis_prefix", "auditor")))

    def subscribe(self, batch_id: str) -> RedisSubscription:
        subscription = RedisSubscription(self, batch_id, self.queue_size)
        with self._lock:
            if not self._closed:
                self._subscriptions.add(subscription)
        return subscription

    def _forget(self, subscription: RedisSubscription) -> None:
        with self._lock:
            self._subscriptions.discard(subscription)

    def publish(self, batch_id: str, event: Mapping[str, Any]) -> None:
        payload = dict(event)
        payload.setdefault("batch_id", batch_id)
        payload.setdefault("at", utc_now())
        channel = batch_channel(self.prefix, batch_id)
        try:
            self.client.publish(
                channel,
                json.dumps(payload, ensure_ascii=False, default=str, separators=(",", ":")),
            )
            self.last_error = None
        except Exception as exc:  # noqa: BLE001 - PG polling remains authoritative
            self.last_error = f"{type(exc).__name__}: {exc}"[:200]
            logger.warning(
                "redis_bus.publish_failed",
                extra={"batch_id": batch_id, "error_type": type(exc).__name__},
            )

    def close(self, batch_id: str | None = None) -> None:
        with self._lock:
            subscriptions = list(self._subscriptions)
            if batch_id is None:
                self._closed = True
                self._subscriptions.clear()
            else:
                subscriptions = [
                    sub for sub in subscriptions if sub.batch_id == batch_id
                ]
                for sub in subscriptions:
                    self._subscriptions.discard(sub)
        for subscription in subscriptions:
            subscription._stop.set()
            subscription._finish()
        if batch_id is None:
            close_client = getattr(self.client, "close", None)
            if callable(close_client):
                try:
                    close_client()
                except Exception:  # noqa: BLE001
                    pass

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except Exception:  # noqa: BLE001
            return False

    def subscriber_count(self, batch_id: str) -> int:
        with self._lock:
            return sum(
                1
                for sub in self._subscriptions
                if sub.batch_id == batch_id
            )


__all__ = [
    "RedisEventBus",
    "RedisSubscription",
    "batch_channel",
    "control_channel",
]
