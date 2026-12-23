"""RabbitMQ topology and publisher-confirmed task broker (D-004).

``aio_pika`` is imported lazily so importing this module never requires the
optional distributed driver.  The broker only publishes and declares the
durable topology; business state stays authoritative in PostgreSQL.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping
from uuid import uuid4

from service.observability import get_logger

logger = get_logger("service.rabbitmq")

AUDIT_DIRECT = "audit.direct"
RETRY_EXCHANGE = "audit.retry.exchange"
AUDIT_DLX = "audit.dlx"
JOBS_QUEUE = "audit.jobs"
DLQ = "audit.dlq"
POISON_QUEUE = "audit.poison"
RETRY_QUEUES: dict[int, str] = {
    2: "audit.retry.2s",
    4: "audit.retry.4s",
    8: "audit.retry.8s",
}
RETRY_KEYS: dict[int, str] = {
    2: "job.retry.2s",
    4: "job.retry.4s",
    8: "job.retry.8s",
}
RETRY_TTL_MS: dict[int, int] = {2: 2000, 4: 4000, 8: 8000}
ROUTING_JOB_RUN = "job.run"
ROUTING_DLQ = "job.dlq"
ROUTING_POISON = "job.poison"
EXCHANGE_NAMES = frozenset({AUDIT_DIRECT, RETRY_EXCHANGE, AUDIT_DLX})
ROUTING_KEYS = frozenset(
    {ROUTING_JOB_RUN, ROUTING_DLQ, ROUTING_POISON, *RETRY_KEYS.values()}
)


class BrokerConsumeError(RuntimeError):
    """The consumer iterator/channel closed unexpectedly and must reconnect."""


class BrokerPublishError(RuntimeError):
    """A publish attempt was not confirmed by the broker."""

    def __init__(self, message: str, *, code: str = "publish_unconfirmed") -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class QueueSpec:
    name: str
    exchange: str
    routing_key: str
    arguments: dict[str, Any]


def topology_specs() -> tuple[QueueSpec, ...]:
    """Declarative durable topology used both by the broker and tests."""
    jobs = QueueSpec(
        JOBS_QUEUE,
        AUDIT_DIRECT,
        ROUTING_JOB_RUN,
        {
            "x-max-priority": 10,
            # Broker-side unexpected dead letters can only land in poison;
            # business DLQ delivery comes exclusively from PG outbox events.
            "x-dead-letter-exchange": AUDIT_DLX,
            "x-dead-letter-routing-key": ROUTING_POISON,
        },
    )
    retries = tuple(
        QueueSpec(
            name,
            RETRY_EXCHANGE,
            RETRY_KEYS[seconds],
            {
                "x-message-ttl": RETRY_TTL_MS[seconds],
                "x-dead-letter-exchange": AUDIT_DIRECT,
                "x-dead-letter-routing-key": ROUTING_JOB_RUN,
            },
        )
        for seconds, name in RETRY_QUEUES.items()
    )
    return (
        jobs,
        *retries,
        QueueSpec(DLQ, AUDIT_DLX, ROUTING_DLQ, {}),
        QueueSpec(POISON_QUEUE, AUDIT_DLX, ROUTING_POISON, {}),
    )


def retry_routing_key(retry_attempt: int) -> str:
    """Map a retry attempt to one of the fixed-TTL retry queues."""
    if retry_attempt <= 1:
        return RETRY_KEYS[2]
    if retry_attempt == 2:
        return RETRY_KEYS[4]
    return RETRY_KEYS[8]


class RabbitMQTaskBroker:
    """Lazy aio-pika publisher with confirms, mandatory and persistence."""

    def __init__(
        self,
        url: str,
        *,
        prefix: str = "auditor",
        publish_timeout: float = 5.0,
        connection_factory: Callable[..., Awaitable[Any]] | None = None,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL is required")
        self.url = url
        self.prefix = prefix
        self.publish_timeout = float(publish_timeout)
        self._connection_factory = connection_factory
        self._connection: Any | None = None
        self._channel: Any | None = None
        self._exchanges: dict[str, Any] = {}
        self._queues: dict[str, Any] = {}
        self._lock = asyncio.Lock()
        self.last_error: str | None = None
        self.last_success_at: float | None = None

    @classmethod
    def from_settings(cls, settings: Any) -> "RabbitMQTaskBroker":
        raw = getattr(settings, "audit_rabbitmq_url", None)
        url = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw or "")
        return cls(url, prefix=str(getattr(settings, "audit_redis_prefix", "auditor")))

    async def _connect(self) -> None:
        async with self._lock:
            if self._channel is not None:
                return
            if self._connection_factory is None:
                import aio_pika  # lazy optional driver

                connection = await aio_pika.connect_robust(self.url)
                channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
            else:
                connection = await self._connection_factory(self.url)
                channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
            self._connection = connection
            self._channel = channel

    async def close(self) -> None:
        async with self._lock:
            channel, connection = self._channel, self._connection
            self._channel = None
            self._connection = None
            self._exchanges.clear()
            self._queues.clear()
        if channel is not None:
            close = getattr(channel, "close", None)
            if callable(close):
                result = close()
                if asyncio.iscoroutine(result):
                    await result
        if connection is not None:
            close = getattr(connection, "close", None)
            if callable(close):
                result = close()
                if asyncio.iscoroutine(result):
                    await result

    async def declare_topology(self) -> None:
        await self._connect()
        channel = self._channel
        assert channel is not None
        exchange: dict[str, Any] = {}
        for name in (AUDIT_DIRECT, RETRY_EXCHANGE, AUDIT_DLX):
            declare = getattr(channel, "declare_exchange", None)
            if declare is None:
                # Fake channel protocol: create a permissive stub on demand.
                exchange[name] = _FakeExchange(name)
                continue
            exchange[name] = await declare(name, type="direct", durable=True)
        for spec in topology_specs():
            declare = getattr(channel, "declare_queue", None)
            if declare is None:
                self._queues[spec.name] = _FakeQueue(spec.name)
                continue
            queue = await declare(
                spec.name,
                durable=True,
                arguments=dict(spec.arguments) or None,
            )
            bind = getattr(queue, "bind", None)
            if callable(bind):
                bind_result = bind(exchange[spec.exchange], routing_key=spec.routing_key)
                if asyncio.iscoroutine(bind_result):
                    await bind_result
            self._queues[spec.name] = queue
        self._exchanges = exchange

    async def _exchange(self, name: str) -> Any:
        if name not in EXCHANGE_NAMES:
            raise ValueError(f"unknown audit exchange: {name}")
        if not self._exchanges:
            await self.declare_topology()
        return self._exchanges[name]

    def _build_message(
        self,
        payload: Mapping[str, Any],
        *,
        message_id: str,
        priority: int,
        headers: Mapping[str, Any] | None,
    ) -> Any:
        body = json.dumps(dict(payload), ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        if self._connection_factory is not None:
            return _MessageStub(
                body=body,
                delivery_mode=2,
                priority=priority,
                message_id=message_id,
                headers=dict(headers or {}),
                content_type="application/json",
                mandatory=True,
            )
        from aio_pika import DeliveryMode

        return _aio_message(body, message_id, priority, headers, DeliveryMode)

    async def publish(
        self,
        exchange: str,
        routing_key: str,
        payload: Mapping[str, Any],
        *,
        message_id: str,
        priority: int = 5,
        headers: Mapping[str, Any] | None = None,
    ) -> Any:
        if not isinstance(exchange, str) or exchange not in EXCHANGE_NAMES:
            raise ValueError(f"unknown audit exchange: {exchange}")
        if not isinstance(routing_key, str) or routing_key not in ROUTING_KEYS:
            raise ValueError(f"unknown audit routing key: {routing_key}")
        if not isinstance(priority, int) or isinstance(priority, bool) or not 0 <= priority <= 10:
            raise ValueError("priority must be an integer between 0 and 10")
        if not message_id or not isinstance(message_id, str):
            raise ValueError("message_id is required")
        message = self._build_message(
            payload,
            message_id=message_id,
            priority=priority,
            headers=headers,
        )
        try:
            target = await self._exchange(exchange)
            publish = getattr(target, "publish", None)
            if publish is None:
                raise BrokerPublishError("exchange cannot publish", code="publish_unavailable")
            result = publish(message, routing_key=routing_key, mandatory=True)
            awaits = getattr(result, "__await__", None)
            if awaits is not None:
                result = await asyncio.wait_for(
                    result, timeout=self.publish_timeout
                )
            _require_positive_confirmation(result, message_id=message_id)
            self.last_error = None
            self.last_success_at = asyncio.get_running_loop().time()
            return message
        except asyncio.TimeoutError as exc:
            self.last_error = "publish_timeout"
            logger.warning("rabbitmq.publish_timeout", extra={"exchange": exchange})
            raise BrokerPublishError("publish confirm timed out", code="publish_timeout") from exc
        except BrokerPublishError as exc:
            self.last_error = exc.code
            raise
        except Exception as exc:  # noqa: BLE001 - NACK / Basic.Return / transport
            self.last_error = f"{type(exc).__name__}: {exc}"[:200]
            logger.warning(
                "rabbitmq.publish_failed",
                extra={"exchange": exchange, "error_type": type(exc).__name__},
            )
            raise BrokerPublishError(
                f"publish failed: {type(exc).__name__}", code="publish_failed"
            ) from exc

    async def publish_raw(
        self, exchange: str, routing_key: str, body: bytes, *, headers: Mapping[str, Any] | None = None
    ) -> None:
        """Publish an unparseable/poison body for isolation."""
        if self._connection_factory is not None:
            msg = _MessageStub(
                body=body,
                delivery_mode=2,
                priority=0,
                message_id=str(uuid4()),
                headers=dict(headers or {}),
                content_type="application/octet-stream",
                mandatory=True,
            )
        else:
            from aio_pika import DeliveryMode, Message

            msg = Message(
                body,
                delivery_mode=DeliveryMode.PERSISTENT,
                priority=0,
                message_id=str(uuid4()),
                headers=dict(headers or {}),
                content_type="application/octet-stream",
            )
        try:
            target = await self._exchange(exchange)
            result = target.publish(msg, routing_key=routing_key, mandatory=True)
            if getattr(result, "__await__", None) is not None:
                result = await asyncio.wait_for(
                    result, timeout=self.publish_timeout
                )
            _require_positive_confirmation(result, message_id=str(msg.message_id))
        except BrokerPublishError:
            raise
        except asyncio.TimeoutError as exc:
            self.last_error = "publish_timeout"
            raise BrokerPublishError(
                "publish confirm timed out", code="publish_timeout"
            ) from exc
        except Exception as exc:  # noqa: BLE001
            self.last_error = f"{type(exc).__name__}: {exc}"[:200]
            raise BrokerPublishError(
                f"publish failed: {type(exc).__name__}", code="publish_failed"
            ) from exc

    async def _reset_connection(self) -> None:
        channel, connection = self._channel, self._connection
        self._channel = None
        self._connection = None
        self._exchanges.clear()
        self._queues.clear()
        for resource in (channel, connection):
            if resource is None:
                continue
            close = getattr(resource, "close", None)
            if callable(close):
                try:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001 - reconnect cleanup
                    pass

    async def _consume_once(
        self,
        callback: Any,
        *,
        queue_name: str,
        prefetch: int,
        stop_event: asyncio.Event,
    ) -> bool:
        await self.declare_topology()
        channel = self._channel
        if channel is None:
            raise BrokerPublishError("broker is not connected", code="not_connected")
        set_qos = getattr(channel, "set_qos", None)
        if callable(set_qos):
            result = set_qos(prefetch_count=int(prefetch))
            if asyncio.iscoroutine(result):
                await result
        queue = self._queues.get(queue_name)
        if queue is None:
            raise BrokerPublishError(
                f"queue {queue_name!r} is not declared", code="queue_missing"
            )
        iterator_factory = getattr(queue, "iterator", None)
        if not callable(iterator_factory):
            return False
        stream = iterator_factory()
        stop_task = asyncio.create_task(stop_event.wait())
        next_task = asyncio.create_task(stream.__anext__())
        try:
            while not stop_event.is_set():
                done, _pending = await asyncio.wait(
                    {next_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if stop_task in done:
                    break
                if next_task in done:
                    try:
                        message = next_task.result()
                    except StopAsyncIteration as exc:
                        raise BrokerConsumeError("queue iterator ended") from exc
                    if stop_event.is_set():
                        break
                    await callback(message)
                    if stop_event.is_set():
                        break
                    next_task = asyncio.create_task(stream.__anext__())
            return stop_event.is_set()
        finally:
            stop_task.cancel()
            if not next_task.done():
                next_task.cancel()
            await asyncio.gather(stop_task, next_task, return_exceptions=True)
            aclose = getattr(stream, "aclose", None)
            if callable(aclose):
                try:
                    await aclose()
                except Exception:  # noqa: BLE001
                    pass

    async def consume(
        self,
        callback: Any,
        *,
        queue_name: str = JOBS_QUEUE,
        prefetch: int = 4,
        stop_event: Any | None = None,
        reconnect_backoff_base: float = 0.1,
        reconnect_backoff_max: float = 5.0,
    ) -> None:
        """Consume indefinitely with idle-safe iteration and reconnect."""
        stop = stop_event or asyncio.Event()
        backoff = max(0.01, float(reconnect_backoff_base))
        while not stop.is_set():
            try:
                stopped = await self._consume_once(
                    callback,
                    queue_name=queue_name,
                    prefetch=prefetch,
                    stop_event=stop,
                )
                backoff = max(0.01, float(reconnect_backoff_base))
                if stopped:
                    break
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on channel loss
                if stop.is_set():
                    break
                logger.warning(
                    "rabbitmq.consume_reconnect",
                    extra={
                        "error_type": type(exc).__name__,
                        "backoff_seconds": round(backoff, 3),
                    },
                )
                await self._reset_connection()
                try:
                    await asyncio.wait_for(stop.wait(), timeout=backoff)
                    break
                except asyncio.TimeoutError:
                    pass
                backoff = min(float(reconnect_backoff_max), backoff * 2.0)
                continue
        await self._reset_connection()

    async def ping(self) -> bool:
        try:
            connection = self._connection
            if connection is None:
                await self._connect()
                connection = self._connection
            closed = getattr(connection, "is_closed", False)
            return not bool(closed)
        except Exception:  # noqa: BLE001
            return False

    async def queue_counts(self, queue_name: str) -> dict[str, int]:
        """Best-effort ready count; raises if the broker is unavailable."""
        await self._connect()
        channel = self._channel
        if channel is None:
            raise BrokerPublishError("broker is not connected", code="not_connected")
        underlay_getter = getattr(channel, "get_underlay_channel", None)
        if callable(underlay_getter):
            # RobustChannel caches passive declarations, so its cached
            # declaration_result would be stale. Query the underlay once.
            underlay = await underlay_getter()
            declare_ok = await underlay.queue_declare(
                queue=queue_name, passive=True
            )
            ready = int(getattr(declare_ok, "message_count", 0) or 0)
            unacked = getattr(declare_ok, "messages_unacknowledged", None)
            return {
                "ready": ready,
                "unacked": int(unacked) if unacked is not None else -1,
            }
        declare = getattr(channel, "declare_queue", None)
        if declare is None:
            queue = self._queues.get(queue_name)
            count = getattr(queue, "message_count", 0) if queue else 0
            return {"ready": int(count or 0), "unacked": 0}
        result = await declare(queue_name, passive=True)
        declaration = getattr(result, "declaration_result", result)
        ready = int(getattr(declaration, "message_count", 0) or 0)
        unacked = getattr(declaration, "messages_unacknowledged", None)
        if unacked is None:
            unacked = getattr(result, "messages_unacknowledged", None)
        return {
            "ready": ready,
            "unacked": int(unacked) if unacked is not None else -1,
        }


def _require_positive_confirmation(result: Any, *, message_id: str) -> None:
    """Accept only an explicit positive publisher confirmation (Basic.Ack)."""
    if result is True:
        return
    class_name = type(result).__name__
    if class_name == "Ack":
        return
    if class_name in {"DeliveredMessage", "DeliveryError", "PublishError"}:
        raise BrokerPublishError(
            f"publish was returned/unconfirmed for message {message_id}",
            code="publish_returned",
        )
    raise BrokerPublishError(
        f"unknown or negative publish confirmation: {class_name}",
        code="publish_unconfirmed",
    )


class _MessageStub:
    """Test/in-process message shape compatible with aio_pika.Message."""

    def __init__(self, *, body: bytes, **attributes: Any) -> None:
        self.body = body
        for key, value in attributes.items():
            setattr(self, key, value)


def _aio_message(
    body: bytes, message_id: str, priority: int, headers: Mapping[str, Any] | None, delivery_mode: Any
) -> Any:
    from aio_pika import Message

    return Message(
        body,
        delivery_mode=delivery_mode.PERSISTENT,
        priority=priority,
        message_id=message_id,
        headers=dict(headers or {}),
        content_type="application/json",
    )


class _FakeExchange:
    def __init__(self, name: str) -> None:
        self.name = name
        self.published: list[tuple[Any, str]] = []

    async def publish(self, message: Any, *, routing_key: str, mandatory: bool = True) -> bool:
        del mandatory
        self.published.append((message, routing_key))
        return True


class _FakeQueue:
    def __init__(self, name: str) -> None:
        self.name = name
        self.message_count = 0
        self.consumer_count = 0

    async def bind(self, exchange: Any, routing_key: str) -> None:
        del exchange, routing_key


__all__ = [
    "AUDIT_DIRECT",
    "AUDIT_DLX",
    "DLQ",
    "EXCHANGE_NAMES",
    "JOBS_QUEUE",
    "POISON_QUEUE",
    "RETRY_EXCHANGE",
    "RETRY_KEYS",
    "RETRY_QUEUES",
    "RETRY_TTL_MS",
    "ROUTING_DLQ",
    "ROUTING_JOB_RUN",
    "ROUTING_KEYS",
    "ROUTING_POISON",
    "BrokerConsumeError",
    "BrokerPublishError",
    "QueueSpec",
    "RabbitMQTaskBroker",
    "retry_routing_key",
    "topology_specs",
]
