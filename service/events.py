"""In-memory pub/sub bus for per-batch audit progress events.

The worker publishes progress (``job_started`` / ``stage_update`` /
``job_finished`` / ``batch_done``) without knowing who is listening. SSE
handlers subscribe by ``batch_id`` and consume an async iterator. Publishing is
safe from worker threads: when the caller is not on the loop thread the event
is handed over with ``loop.call_soon_threadsafe``.

Events are intentionally *not* replayed: a subscriber only sees events
published after it subscribed. Late subscribers (for example a browser that
opens the SSE stream mid-batch) receive a database snapshot from the API layer
first and then the live tail from this bus.

Each subscriber queue is bounded. A stalled consumer therefore cannot grow the
service's memory without limit: when its queue is full the oldest droppable
event is discarded so newer progress still arrives. ``batch_done`` (the terminal
event a client needs to stop waiting) and the internal close marker are pinned
and are only evicted when nothing else can make room.
"""

from __future__ import annotations

import asyncio
import threading
from collections import defaultdict
from collections.abc import Mapping
from typing import Any

from service.db import utc_now

_CLOSED = object()
_PINNED_EVENT_TYPES = frozenset({"batch_done"})
DEFAULT_QUEUE_SIZE = 256


def _pinned(item: Any) -> bool:
    if item is _CLOSED:
        return True
    return isinstance(item, Mapping) and item.get("type") in _PINNED_EVENT_TYPES


def _deliver(queue: "asyncio.Queue[Any]", item: Any) -> None:
    """Enqueue an item, evicting the oldest non-terminal event when full."""
    if not queue.full():
        queue.put_nowait(item)
        return

    retained: list[Any] = []
    dropped = False
    while not queue.empty():
        candidate = queue.get_nowait()
        if not dropped and not _pinned(candidate):
            dropped = True
            continue
        retained.append(candidate)
    if not dropped:
        if item is _CLOSED and retained:
            # The close marker must reach the consumer; sacrifice the oldest
            # event to make room.
            retained.pop(0)
        else:
            # Everything buffered is pinned; keep the terminal event over the
            # incoming one rather than dropping `batch_done`.
            for candidate in retained:
                queue.put_nowait(candidate)
            return
    for candidate in retained:
        queue.put_nowait(candidate)
    queue.put_nowait(item)


class Subscription:
    """One consumer's view of a batch event stream."""

    def __init__(
        self, bus: "EventBus", batch_id: str, queue: "asyncio.Queue[Any]"
    ) -> None:
        self.bus = bus
        self.batch_id = batch_id
        self._queue = queue
        self._done = False

    def __aiter__(self) -> "Subscription":
        return self

    async def __anext__(self) -> dict[str, Any]:
        if self._done:
            raise StopAsyncIteration
        item = await self._queue.get()
        if item is _CLOSED:
            self._done = True
            raise StopAsyncIteration
        return item

    async def aclose(self) -> None:
        """Stop listening; a pending ``__anext__`` wakes up immediately."""
        self._done = True
        self.bus._unsubscribe(self.batch_id, self._queue)
        _deliver(self._queue, _CLOSED)


class EventBus:
    """Thread-safe fan-out of JSON-serialisable event mappings."""

    def __init__(self, *, queue_size: int = DEFAULT_QUEUE_SIZE) -> None:
        if type(queue_size) is not int or queue_size < 1:
            raise ValueError("queue_size must be a positive integer")
        self.queue_size = queue_size
        self._lock = threading.Lock()
        self._subscribers: dict[str, set["asyncio.Queue[Any]"]] = defaultdict(set)
        self._closed_batches: set[str] = set()
        self._closed_all = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: int | None = None

    # -- lifecycle -----------------------------------------------------------

    def bind_loop(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Record the loop that owns subscriber queues.

        Called once by ``WorkerManager.start()`` before publishing begins.
        """
        self._loop = loop if loop is not None else asyncio.get_running_loop()
        self._loop_thread = threading.get_ident()

    def subscribe(self, batch_id: str) -> Subscription:
        queue: "asyncio.Queue[Any]" = asyncio.Queue(maxsize=self.queue_size)
        with self._lock:
            closed = self._closed_all or batch_id in self._closed_batches
            if not closed:
                self._subscribers[batch_id].add(queue)
        if closed:
            queue.put_nowait(_CLOSED)
        return Subscription(self, batch_id, queue)

    def publish(self, batch_id: str, event: Mapping[str, Any]) -> None:
        payload = dict(event)
        payload.setdefault("batch_id", batch_id)
        payload.setdefault("at", utc_now())
        with self._lock:
            if self._closed_all or batch_id in self._closed_batches:
                return
            queues = tuple(self._subscribers.get(batch_id, ()))
            loop = self._loop
            loop_thread = self._loop_thread
        for queue in queues:
            if loop is not None and threading.get_ident() != loop_thread:
                loop.call_soon_threadsafe(_deliver, queue, payload)
            else:
                _deliver(queue, payload)

    def close(self, batch_id: str | None = None) -> None:
        """End streams for one batch (or every batch) and drop their queues."""
        with self._lock:
            if batch_id is None:
                self._closed_all = True
                targets = list(self._subscribers.items())
                self._subscribers.clear()
            else:
                self._closed_batches.add(batch_id)
                targets = [(batch_id, tuple(self._subscribers.pop(batch_id, ())))]
            loop = self._loop
            loop_thread = self._loop_thread
        for _batch_id, queues in targets:
            for queue in queues:
                if loop is not None and threading.get_ident() != loop_thread:
                    loop.call_soon_threadsafe(_deliver, queue, _CLOSED)
                else:
                    _deliver(queue, _CLOSED)

    def subscriber_count(self, batch_id: str) -> int:
        with self._lock:
            return len(self._subscribers.get(batch_id, ()))

    # -- internals -----------------------------------------------------------

    def _unsubscribe(self, batch_id: str, queue: "asyncio.Queue[Any]") -> None:
        with self._lock:
            queues = self._subscribers.get(batch_id)
            if queues is None:
                return
            queues.discard(queue)
            if not queues:
                self._subscribers.pop(batch_id, None)
