"""RabbitMQ Outbox Relay entry point (D-004).

Claims durable outbox rows in a short transaction, publishes them with
publisher confirms outside the database lock, then settles the row with the
claim token CAS.  Delivery is at-least-once; stable ``message_id`` values make
redelivery idempotent on the consumer side.
"""

from __future__ import annotations

import asyncio
import signal
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from service.observability import get_logger

logger = get_logger("service.outbox")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


@dataclass
class RelayHealth:
    postgres_ok: bool = False
    mq_ok: bool = False
    last_success_at: str | None = None
    last_error: str | None = None
    last_poll_at: str | None = None
    processed: int = 0
    published: int = 0
    failed: int = 0
    reclaimed: int = 0
    healthy: bool = False
    problems: list[str] = field(default_factory=list)
    readiness_ttl_seconds: float = 15.0
    generated_at: str | None = None

    def snapshot(self) -> dict[str, Any]:
        generated = self.generated_at or _utc_now()
        try:
            expires = (
                datetime.fromisoformat(generated.replace("Z", "+00:00"))
                + timedelta(seconds=float(self.readiness_ttl_seconds))
            ).isoformat(timespec="microseconds").replace("+00:00", "Z")
        except ValueError:
            expires = None
        return {
            "status": "ok" if self.healthy else "degraded",
            "ready": bool(self.healthy),
            "generated_at": generated,
            "expires_at": expires,
            "readiness_ttl_seconds": float(self.readiness_ttl_seconds),
            "postgres": "ok" if self.postgres_ok else "unknown",
            "mq": "ok" if self.mq_ok else "unknown",
            "last_success_at": self.last_success_at,
            "last_error": self.last_error,
            "last_poll_at": self.last_poll_at,
            "processed": self.processed,
            "published": self.published,
            "failed": self.failed,
            "reclaimed": self.reclaimed,
            "problems": list(self.problems),
        }


class OutboxRelay:
    """One relay replica; several replicas coordinate via ``SKIP LOCKED``."""

    def __init__(
        self,
        repository: Any,
        broker: Any,
        *,
        lock_owner: str = "outbox-relay",
        lease_seconds: float = 30.0,
        poll_interval_seconds: float = 0.2,
        batch_size: int = 100,
        max_concurrency: int = 8,
        max_attempts: int = 10,
        retry_backoff_base_seconds: float = 0.5,
        retry_backoff_max_seconds: float = 30.0,
        publish_timeout_seconds: float = 5.0,
        health_path: Path | str | None = None,
        health_ttl_seconds: float = 15.0,
        shutdown_timeout_seconds: float = 1.0,
    ) -> None:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be > 0")
        self.repository = repository
        self.broker = broker
        self.lock_owner = lock_owner
        self.lease_seconds = float(lease_seconds)
        self.poll_interval_seconds = float(poll_interval_seconds)
        self.batch_size = int(batch_size)
        if int(max_concurrency) < 1:
            raise ValueError("max_concurrency must be >= 1")
        self.max_concurrency = int(max_concurrency)
        self.max_attempts = int(max_attempts)
        self.retry_backoff_base_seconds = float(retry_backoff_base_seconds)
        self.retry_backoff_max_seconds = float(retry_backoff_max_seconds)
        self.publish_timeout_seconds = float(publish_timeout_seconds)
        self.health = RelayHealth(
            readiness_ttl_seconds=max(1.0, float(health_ttl_seconds))
        )
        self.health_path = Path(health_path) if health_path is not None else None
        self.shutdown_timeout_seconds = max(0.0, float(shutdown_timeout_seconds))

    @classmethod
    def from_settings(cls, settings: Any, repository: Any, broker: Any) -> "OutboxRelay":
        return cls(
            repository,
            broker,
            lock_owner=f"outbox-{settings.audit_role}",
            lease_seconds=float(settings.audit_outbox_lease_seconds),
            poll_interval_seconds=float(settings.audit_outbox_poll_interval_ms) / 1000.0,
            max_attempts=int(settings.audit_outbox_max_attempts),
            health_path=Path(str(getattr(settings, "audit_data_dir", ".")))
            / "outbox-health.json",
        )

    def _next_available(self, attempts: int) -> str:
        exponent = max(0, int(attempts) - 1)
        delay = self.retry_backoff_base_seconds * (2**exponent)
        delay = min(self.retry_backoff_max_seconds, delay)
        return (
            datetime.now(timezone.utc) + timedelta(seconds=delay)
        ).isoformat(timespec="microseconds").replace("+00:00", "Z")

    async def _probe_postgres(self) -> bool:
        try:
            probe = getattr(self.repository, "list_batches", None)
            if callable(probe):
                probe(limit=1)
            else:
                getattr(self.repository, "get_release_pointer")()
            self.health.postgres_ok = True
            return True
        except Exception as exc:  # noqa: BLE001 - health must not raise
            self.health.postgres_ok = False
            self.health.last_error = f"postgres: {type(exc).__name__}: {exc}"[:200]
            return False

    async def _probe_mq(self) -> bool:
        ping = getattr(self.broker, "ping", None)
        try:
            ok = bool(await ping()) if callable(ping) else True
        except Exception as exc:  # noqa: BLE001
            ok = False
            self.health.last_error = f"mq: {type(exc).__name__}: {exc}"[:200]
        self.health.mq_ok = ok
        return ok

    @staticmethod
    def _remaining_lease_seconds(event: Any) -> float | None:
        value = getattr(event, "locked_until", None)
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return (parsed - datetime.now(timezone.utc)).total_seconds()

    async def _publish_event(
        self,
        event: Any,
        stop_event: asyncio.Event | None,
        *,
        fallback_lease_deadline: float | None = None,
    ) -> str:
        if stop_event is not None and stop_event.is_set():
            released = getattr(self.repository, "release_outbox_claim", None)
            if callable(released):
                released(event.event_id, claim_token=event.claim_token or "")
            return "returned"
        remaining = self._remaining_lease_seconds(event)
        if remaining is None and fallback_lease_deadline is not None:
            remaining = fallback_lease_deadline - asyncio.get_running_loop().time()
        if remaining is not None:
            if remaining <= 0.05:
                return "lease_expired"
            renew = getattr(self.repository, "renew_outbox_claim", None)
            if remaining < max(1.0, self.lease_seconds / 2.0) and callable(renew):
                renewed = renew(
                    event.event_id,
                    claim_token=event.claim_token or "",
                    lease_seconds=self.lease_seconds,
                )
                if not renewed:
                    return "lease_renew_failed"
                remaining = self.lease_seconds
            timeout = self.publish_timeout_seconds
            if remaining is not None:
                timeout = max(0.05, min(timeout, remaining))
        else:
            timeout = self.publish_timeout_seconds
        try:
            result = self.broker.publish(
                event.exchange_name,
                event.routing_key,
                event.payload,
                message_id=event.message_id,
                priority=event.priority,
            )
            if getattr(result, "__await__", None) is not None:
                publish_task = asyncio.ensure_future(result)
                if stop_event is not None:
                    stop_task = asyncio.ensure_future(stop_event.wait())
                    try:
                        done, _pending = await asyncio.wait(
                            {publish_task, stop_task},
                            timeout=timeout,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    finally:
                        if not stop_task.done():
                            stop_task.cancel()
                            await asyncio.gather(stop_task, return_exceptions=True)
                    if publish_task in done:
                        result = publish_task.result()
                    elif stop_task.done() and stop_event.is_set():
                        # Bounded drain: a stopped relay never waits for the
                        # full broker timeout, and never marks unconfirmed.
                        try:
                            result = await asyncio.wait_for(
                                publish_task,
                                timeout=self.shutdown_timeout_seconds,
                            )
                        except Exception:
                            publish_task.cancel()
                            await asyncio.gather(
                                publish_task, return_exceptions=True
                            )
                            raise RuntimeError(
                                "relay stopped before publish confirmation"
                            ) from None
                    else:
                        publish_task.cancel()
                        await asyncio.gather(publish_task, return_exceptions=True)
                        raise RuntimeError("publish confirmation timed out")
                else:
                    result = await asyncio.wait_for(publish_task, timeout=timeout)
            if result is None or result is False:
                raise RuntimeError("publish returned no positive confirmation")
            if type(result).__name__ in {
                "DeliveredMessage",
                "DeliveryError",
                "PublishError",
            }:
                raise RuntimeError("publish was returned or unconfirmed")
        except Exception as exc:  # noqa: BLE001 - NACK / Return / timeout
            error = f"{type(exc).__name__}: {exc}"[:500]
            # The repository increments attempts when claiming the row; the
            # relay must not add another +1 or the first backoff doubles.
            attempts = int(getattr(event, "attempts", 1))
            outcome = self.repository.mark_outbox_retry(
                event.event_id,
                claim_token=event.claim_token or "",
                error=error,
                next_available_at=self._next_available(attempts),
                max_attempts=self.max_attempts,
            )
            self.health.failed += 1
            self.health.last_error = error[:200]
            self.health.problems.append(f"publish_failed:{outcome}")
            logger.warning(
                "outbox.publish_failed",
                extra={
                    "event_id": event.event_id,
                    "outcome": outcome,
                    "error_type": type(exc).__name__,
                },
            )
            return "failed"
        published = self.repository.mark_outbox_published(
            event.event_id, claim_token=event.claim_token or ""
        )
        if published:
            self.health.published += 1
            self.health.last_success_at = _utc_now()
            self.health.last_error = None
            return "published"
        self.health.problems.append("publish_cas_lost")
        return "cas_lost"

    async def process_once(
        self, stop_event: asyncio.Event | None = None
    ) -> int:
        """Reclaim expired rows, claim up to available slots, and settle."""
        self.health.last_poll_at = _utc_now()
        self.health.problems = []
        await self._probe_postgres()
        await self._probe_mq()
        try:
            reclaimed = self.repository.requeue_expired_outbox(limit=self.batch_size)
            self.health.reclaimed += int(reclaimed or 0)
        except Exception as exc:  # noqa: BLE001
            self.health.last_error = f"requeue_expired: {type(exc).__name__}"[:200]
            self.health.problems.append("outbox_requeue_failed")
        claim_limit = max(1, min(self.batch_size, self.max_concurrency))
        events = self.repository.claim_outbox_events(
            claim_limit,
            lock_owner=self.lock_owner,
            lease_seconds=self.lease_seconds,
        )
        lease_deadline = (
            asyncio.get_running_loop().time() + self.lease_seconds
            if events
            else None
        )
        semaphore = asyncio.Semaphore(self.max_concurrency)

        async def _one(event: Any) -> str:
            async with semaphore:
                return await self._publish_event(
                    event,
                    stop_event,
                    fallback_lease_deadline=lease_deadline,
                )

        results = await asyncio.gather(*(_one(event) for event in events))
        processed = len(results)
        self.health.processed += processed
        if "cas_lost" in results:
            self.health.problems.append("publish_cas_lost")
        self.health.healthy = bool(
            self.health.postgres_ok
            and self.health.mq_ok
            and not self.health.problems
        )
        self.health.generated_at = _utc_now()
        self.publish_health()
        return processed

    async def run_forever(self, *, stop_event: asyncio.Event | None = None) -> None:
        stop = stop_event or asyncio.Event()
        if stop_event is None:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                try:
                    loop.add_signal_handler(sig, stop.set)
                except (NotImplementedError, RuntimeError):  # pragma: no cover
                    pass
        try:
            while not stop.is_set():
                try:
                    await self.process_once(stop_event=stop)
                except Exception as exc:  # noqa: BLE001 - keep relay alive
                    self.health.healthy = False
                    self.health.last_error = f"{type(exc).__name__}: {exc}"[:200]
                    self.health.problems = ["poll_failed"]
                    self.health.generated_at = _utc_now()
                    self.publish_health()
                    logger.warning(
                        "outbox.poll_failed",
                        extra={"error_type": type(exc).__name__},
                    )
                try:
                    await asyncio.wait_for(
                        stop.wait(), timeout=self.poll_interval_seconds
                    )
                except asyncio.TimeoutError:
                    pass
            self.health.generated_at = _utc_now()
            self.publish_health()
        finally:
            close = getattr(self.repository, "close", None)
            if callable(close):
                close()
            broker_close = getattr(self.broker, "close", None)
            if callable(broker_close):
                result = broker_close()
                if asyncio.iscoroutine(result):
                    await result

    def health_snapshot(self) -> dict[str, Any]:
        return self.health.snapshot()

    health_info = health_snapshot

    def publish_health(self) -> dict[str, Any]:
        snapshot = self.health_snapshot()
        if self.health_path is not None:
            import json

            self.health_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.health_path.with_suffix(
                self.health_path.suffix + f".{self.health.generated_at or 'tmp'}.tmp"
            )
            temporary.write_text(
                json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
            temporary.replace(self.health_path)
        return snapshot


async def run_from_settings(settings: Any) -> None:
    from service.backends.protocols import build_repository, build_task_broker

    repository = build_repository(settings)
    broker = build_task_broker(settings)
    migrate = getattr(repository, "migrate", None)
    if callable(migrate):
        migrate()
    declare = getattr(broker, "declare_topology", None)
    if callable(declare):
        await declare()
    relay = OutboxRelay.from_settings(settings, repository, broker)
    await relay.run_forever()


def main() -> None:
    from service.config import get_settings

    settings = get_settings()
    if not settings.is_distributed or settings.audit_role != "relay":
        raise SystemExit(
            "service.outbox_main requires AUDIT_BACKEND=distributed and AUDIT_ROLE=relay"
        )
    asyncio.run(run_from_settings(settings))


if __name__ == "__main__":
    main()
