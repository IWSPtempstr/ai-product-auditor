"""Distributed Worker entry point (D-006).

Consumes at-least-once RabbitMQ job messages and converges exclusively through
repository Fencing transactions.  Redis Single-Flight only reduces duplicate
model calls; followers never block a prefetch slot for longer than 200 ms and
requeue to ``audit.retry.2s`` instead.  Invalid/poison messages go to
``audit.poison``.  PostgreSQL is always the source of truth.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import shutil
import signal
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from service.backends.rabbitmq import (
    AUDIT_DLX,
    RETRY_EXCHANGE,
    RETRY_KEYS,
    ROUTING_POISON,
    retry_routing_key,
)
from service.observability import get_logger

logger = get_logger("service.worker_main")

TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})
_EXECUTION_STATUSES = ("completed", "error")
MAX_FOLLOWER_WAIT_SECONDS = 0.2
SUPPORTED_SCHEMA_VERSIONS = frozenset({1, "1"})
SUPPORTED_SCHEMA_ABSENT = object()


class DeliveryPaused(RuntimeError):
    """A delivery cannot be settled safely; keep it unacked and pause consuming."""

    def __init__(self, outcome: str, message: str | None = None) -> None:
        super().__init__(message or outcome)
        self.outcome = outcome


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


async def _maybe_await(value: Any) -> Any:
    if isinstance(value, Awaitable) or hasattr(value, "__await__"):
        return await value
    return value


class DistributedWorker:
    """One worker replica handling individual AMQP deliveries."""

    def __init__(
        self,
        repository: Any,
        adapter: Any,
        *,
        single_flight: Any | None = None,
        broker: Any | None = None,
        event_bus: Any | None = None,
        settings: Any | None = None,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
        max_retries: int | None = None,
        material_store: Any | None = None,
        material_cache: Any | None = None,
        coordination: Any | None = None,
        adapter_factory: Any | None = None,
    ) -> None:
        self.repository = repository
        self.adapter = adapter
        self.single_flight = single_flight
        self.broker = broker
        self.event_bus = event_bus
        self.settings = settings
        self.worker_id = worker_id or f"worker-{uuid4().hex[:12]}"
        self.lease_seconds = float(
            lease_seconds
            if lease_seconds is not None
            else getattr(settings, "audit_job_lease_seconds", 60)
        )
        self.max_retries = int(
            max_retries
            if max_retries is not None
            else getattr(settings, "audit_mq_max_retries", 3)
        )
        self.material_store = material_store
        self.material_cache = material_cache
        self.coordination = coordination
        self.adapter_factory = adapter_factory
        self.counters: dict[str, float] = {
            "singleflight_renew_failures": 0,
            "job_lease_recovered_total": 0,
            "job_fencing_rejected_total": 0,
            "singleflight_wait_seconds": 0.0,
            "low_priority_wait_seconds": 0.0,
        }
        self.not_ready = False
        self.active_release_epoch: int | None = None
        self.active_artifact_sha256: str | None = None

    # -- lifecycle / readiness ----------------------------------------------

    def metrics(self) -> dict[str, float]:
        return dict(self.counters)

    async def check_release_pointer(self) -> tuple[bool, Any | None]:
        """Verify the repository release pointer and loaded engine agree."""
        getter = getattr(self.repository, "get_release_pointer", None)
        if not callable(getter):
            return True, None
        try:
            pointer = getter()
        except Exception as exc:  # noqa: BLE001 - dependency unavailable
            logger.warning(
                "worker.release_pointer_unavailable",
                extra={"error_type": type(exc).__name__},
            )
            return False, None
        if pointer is None:
            return False, None
        self.active_release_epoch = int(getattr(pointer, "release_epoch", 1))
        self.active_artifact_sha256 = getattr(pointer, "active_sha256", None)
        if getattr(pointer, "state", "idle") != "idle":
            return False, pointer
        engine = getattr(self.adapter, "version", None)
        if not isinstance(engine, str) or not engine.strip():
            # Missing/empty engine must revoke readiness and pause intake; a
            # blank version can never be treated as converged.
            return False, pointer
        active = getattr(pointer, "active_sha256", None)
        object_key = getattr(pointer, "active_object_key", None)
        if not isinstance(active, str) or not active.strip():
            return False, pointer
        if not isinstance(object_key, str) or not object_key.strip():
            return False, pointer
        if engine != active:
            return False, pointer
        return True, pointer

    def handle_release_reloaded(self, payload: Mapping[str, Any]) -> bool:
        """Record a control broadcast; the next delivery re-validates PG."""
        epoch = payload.get("release_epoch")
        sha = payload.get("active_sha256")
        if self.active_release_epoch is not None and isinstance(epoch, int):
            if epoch < self.active_release_epoch:
                return False
        self.active_release_epoch = int(epoch) if isinstance(epoch, int) else self.active_release_epoch
        if isinstance(sha, str) and sha:
            self.active_artifact_sha256 = sha
        engine = getattr(self.adapter, "version", None)
        if isinstance(engine, str) and engine and isinstance(sha, str) and sha and engine != sha:
            self.not_ready = True
        return True

    async def reload_release_artifact(self) -> bool:
        """Converge loaded engine to the authoritative PG release pointer.

        The engine is expected to disagree with the pointer here; that is the
        reason a reload was requested.  Only the pointer state, immutable
        object reference and digest verification gate the replacement.
        """
        getter = getattr(self.repository, "get_release_pointer", None)
        if not callable(getter):
            self.not_ready = bool(
                not isinstance(getattr(self.adapter, "version", None), str)
            )
            return not self.not_ready
        try:
            pointer = getter()
        except Exception as exc:  # noqa: BLE001 - dependency unavailable
            logger.warning(
                "worker.release_pointer_unavailable",
                extra={"error_type": type(exc).__name__},
            )
            self.not_ready = True
            return False
        if pointer is None:
            self.not_ready = True
            return False
        state = getattr(pointer, "state", "idle")
        active_sha = getattr(pointer, "active_sha256", None)
        object_key = getattr(pointer, "active_object_key", None)
        epoch = int(getattr(pointer, "release_epoch", 1))
        if (
            state != "idle"
            or not isinstance(active_sha, str)
            or not active_sha.strip()
            or not isinstance(object_key, str)
            or not object_key.strip()
        ):
            self.not_ready = True
            return False
        engine = getattr(self.adapter, "version", None)
        if engine == active_sha:
            self.active_artifact_sha256 = active_sha
            self.active_release_epoch = epoch
            self.not_ready = False
            return True
        if self.material_store is None or self.adapter_factory is None:
            self.not_ready = True
            return False
        try:
            from service.backends.artifacts import materialize_artifact

            path = await asyncio.to_thread(
                materialize_artifact,
                self.material_store,
                object_key=object_key,
                expected_sha256=active_sha,
                target_root=Path(
                    getattr(self.settings, "audit_data_dir", tempfile.gettempdir())
                )
                / "release-artifacts",
            )
            replacement = await asyncio.to_thread(self.adapter_factory, path)
            if getattr(replacement, "version", None) != active_sha:
                raise ValueError("loaded artifact version mismatch")
        except Exception as exc:  # noqa: BLE001 - revoke ready
            logger.warning(
                "worker.release_artifact_load_failed",
                extra={"error_type": type(exc).__name__},
            )
            self.not_ready = True
            return False
        previous = self.adapter
        self.adapter = replacement
        if previous is not None and hasattr(previous, "close"):
            try:
                previous.close()
            except Exception:  # noqa: BLE001
                pass
        self.active_artifact_sha256 = active_sha
        self.active_release_epoch = epoch
        self.not_ready = False
        return True

    async def heartbeat_once(self, ttl_seconds: int = 30) -> bool:
        if self.coordination is None:
            return False
        beat = getattr(self.coordination, "heartbeat", None)
        if not callable(beat):
            return False
        ready, pointer = await self.check_release_pointer()
        if (
            not ready
            and pointer is not None
            and getattr(pointer, "state", "idle") == "idle"
            and getattr(pointer, "active_sha256", None)
            and getattr(pointer, "active_object_key", None)
            and getattr(self.adapter, "version", None)
            != getattr(pointer, "active_sha256", None)
        ):
            # Broadcast loss / offline replica: converge from authoritative PG
            # pointer during the heartbeat and only then advertise ready.
            ready = await self.reload_release_artifact()
        self.not_ready = not ready
        reason = None if ready else "engine_or_release_unavailable"
        try:
            return bool(
                beat(
                    self.worker_id,
                    ttl_seconds=ttl_seconds,
                    ready=ready,
                    reason=reason,
                    metrics=self.metrics(),
                    release_epoch=self.active_release_epoch,
                    active_sha256=self.active_artifact_sha256,
                )
            )
        except TypeError:
            try:
                return bool(beat(self.worker_id, ttl_seconds=ttl_seconds))
            except Exception:  # noqa: BLE001
                return False
        except Exception:  # noqa: BLE001
            return False

    # -- AMQP message wrapper ------------------------------------------------

    async def handle_amqp_message(self, message: Any) -> str:
        """Decode one AMQP delivery; ack only after reliable settlement."""
        body = getattr(message, "body", message)
        if isinstance(body, (bytes, bytearray, memoryview)):
            raw = bytes(body)
        elif isinstance(body, str):
            raw = body.encode("utf-8")
        else:
            raw = b""
        ack = getattr(message, "ack", None)

        async def _ack() -> None:
            if callable(ack):
                await _maybe_await(ack())

        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (UnicodeDecodeError, ValueError):
            payload = None
        if not isinstance(payload, dict):
            if not await self._publish_poison(raw):
                raise DeliveryPaused("delivery_unconfirmed")
            await _ack()
            return "poison"
        engine = getattr(self.adapter, "version", None)
        if not isinstance(engine, str) or not engine.strip():
            self.not_ready = True
            raise DeliveryPaused("engine_unavailable")
        try:
            outcome = await self.process_payload(
                payload,
                ack=_ack,
                message_id=getattr(message, "message_id", None),
            )
        except DeliveryPaused:
            raise
        except Exception as exc:  # noqa: BLE001 - PG/transport unavailable
            # Keep the delivery unacked; consumer reconnect backoff prevents
            # a reject(requeue=True) busy loop while PG is unavailable.
            logger.warning(
                "worker.message_processing_paused",
                extra={"error_type": type(exc).__name__},
            )
            self.not_ready = True
            raise DeliveryPaused(
                "dependency_unavailable", f"{type(exc).__name__}"
            ) from exc
        if outcome == "delivery_unconfirmed":
            self.not_ready = True
            raise DeliveryPaused("delivery_unconfirmed")
        return outcome

    # -- publishing helpers --------------------------------------------------

    async def _publish_poison(
        self, raw: bytes, *, reason: str | None = None
    ) -> bool:
        if self.broker is None:
            return False
        try:
            publish_raw = getattr(self.broker, "publish_raw", None)
            if callable(publish_raw):
                result = await _maybe_await(
                    publish_raw(AUDIT_DLX, ROUTING_POISON, raw)
                )
            else:
                payload = {
                    "raw_body": raw.decode("utf-8", "replace")[:2000],
                }
                if reason is not None:
                    payload["poison_reason"] = reason
                result = await _maybe_await(
                    self.broker.publish(
                        AUDIT_DLX,
                        ROUTING_POISON,
                        payload,
                        message_id=str(uuid4()),
                        priority=0,
                    )
                )
            if result is False:
                return False
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "worker.poison_publish_failed",
                extra={"error_type": type(exc).__name__},
            )
            return False

    async def _publish_retry(
        self,
        payload: Mapping[str, Any],
        routing_key: str = RETRY_KEYS[2],
        *,
        priority: int | None = None,
        message_id: str | None = None,
    ) -> bool:
        if self.broker is None:
            return False
        try:
            resolved_priority = (
                int(priority)
                if priority is not None
                else int(payload.get("priority", 5))
            )
            if not 0 <= resolved_priority <= 10:
                resolved_priority = 5
            copy = dict(payload)
            copy["priority"] = resolved_priority
            result = await _maybe_await(
                self.broker.publish(
                    RETRY_EXCHANGE,
                    routing_key,
                    copy,
                    message_id=message_id or str(uuid4()),
                    priority=resolved_priority,
                )
            )
            return result is not False
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "worker.retry_publish_failed",
                extra={"routing_key": routing_key, "error_type": type(exc).__name__},
            )
            return False

    def _notify(self, batch_id: str, event: Mapping[str, Any]) -> None:
        if self.event_bus is None:
            return
        publisher = getattr(self.event_bus, "publish", None)
        if not callable(publisher):
            return
        try:
            publisher(batch_id, dict(event))
        except Exception:  # noqa: BLE001 - notifications are best effort
            pass

    # -- payload handling ----------------------------------------------------

    async def _settle_poison(
        self,
        payload: Mapping[str, Any] | bytes,
        *,
        reason: str,
        ack: Callable[[], Awaitable[None]],
    ) -> str:
        if isinstance(payload, (bytes, bytearray)):
            raw = bytes(payload)
        else:
            raw = json.dumps(dict(payload), ensure_ascii=False, default=str).encode()
        if not await self._publish_poison(raw, reason=reason):
            return "delivery_unconfirmed"
        await ack()
        return "poison"

    async def process_payload(
        self,
        payload: Mapping[str, Any],
        *,
        ack: Callable[[], Awaitable[None] | None] | None = None,
        message_id: str | None = None,
    ) -> str:
        async def _ack() -> None:
            if ack is not None:
                result = ack()
                if result is not None:
                    await _maybe_await(result)

        if not isinstance(payload, Mapping):
            return await self._settle_poison(
                json.dumps(payload, default=str).encode(),
                reason="invalid_envelope",
                ack=_ack,
            )
        schema = payload.get("schema_version", SUPPORTED_SCHEMA_ABSENT)
        schema_ok = schema is SUPPORTED_SCHEMA_ABSENT or (
            isinstance(schema, str) and schema == "1"
        ) or (
            isinstance(schema, int) and not isinstance(schema, bool) and schema == 1
        )
        if not schema_ok:
            return await self._settle_poison(
                payload, reason="unknown_schema_version", ack=_ack
            )
        job_id = payload.get("job_id")
        raw_generation = payload.get("generation")
        raw_retry = payload.get("retry_attempt")
        if not isinstance(job_id, str) or not job_id.strip():
            return await self._settle_poison(
                payload, reason="missing_job_id", ack=_ack
            )
        if (
            isinstance(raw_generation, bool)
            or not isinstance(raw_generation, int)
            or raw_generation < 1
        ):
            return await self._settle_poison(
                payload, reason="missing_or_invalid_generation", ack=_ack
            )
        if (
            isinstance(raw_retry, bool)
            or not isinstance(raw_retry, int)
            or raw_retry < 0
        ):
            return await self._settle_poison(
                payload, reason="missing_or_invalid_retry_attempt", ack=_ack
            )
        message_generation = int(raw_generation)
        message_retry = int(raw_retry)

        try:
            job = self.repository.get_job(job_id)
        except KeyError:
            await _ack()
            return "stale_missing"

        if job.status in TERMINAL_STATUSES:
            await _ack()
            return "stale_terminal"
        if message_generation < job.generation:
            await _ack()
            return "stale_generation"
        if message_generation > job.generation:
            return await self._settle_poison(
                payload, reason="future_generation", ack=_ack
            )
        if message_retry < job.retry_count:
            await _ack()
            return "stale_retry_attempt"
        if message_retry > job.retry_count:
            return await self._settle_poison(
                payload, reason="future_retry_attempt", ack=_ack
            )

        priority = int(getattr(job, "priority", 5) or 5)
        if not 0 <= priority <= 10:
            priority = 5

        ready, pointer = await self.check_release_pointer()
        if not ready:
            reloaded = await self.reload_release_artifact()
            if reloaded:
                ready, pointer = await self.check_release_pointer()
            if not ready:
                if pointer is not None and getattr(pointer, "state", "idle") != "idle":
                    if not await self._publish_retry(
                        payload,
                        RETRY_KEYS[2],
                        priority=priority,
                        message_id=message_id,
                    ):
                        return "delivery_unconfirmed"
                    await _ack()
                    return "release_switch"
                # Missing engine/artifact/checksum failure: pause delivery
                # without ACK so broker redelivery is not consumed as retries.
                self.not_ready = True
                return "delivery_unconfirmed"

        next_retry = _parse_ts(getattr(job, "next_retry_at", None))
        if next_retry is not None and next_retry > _now():
            routing = retry_routing_key(max(1, int(getattr(job, "retry_count", 0))))
            if not await self._publish_retry(
                payload, routing, priority=priority, message_id=message_id
            ):
                return "delivery_unconfirmed"
            await _ack()
            return "delayed"

        batch = self.repository.get_batch(job.batch_id)
        use_idempotency = bool(getattr(batch, "use_idempotency", True))
        key = getattr(job, "idempotency_key", None)

        # Reuse is legal only while the target row is still queued.
        if (
            use_idempotency
            and key
            and job.status == "queued"
        ):
            reusable = self.repository.find_reusable_job(key)
            if reusable is not None and reusable.job_id != job.job_id:
                outcome = await self._reuse(job, reusable)
                await _ack()
                return outcome

        sf_token: str | None = None
        sf_ttl = max(2.0, self.lease_seconds * 2.0)
        if (
            use_idempotency
            and key
            and self.single_flight is not None
            and not self.not_ready
        ):
            acquire_status = getattr(self.single_flight, "acquire_with_status", None)
            if callable(acquire_status):
                status, sf_token = acquire_status(key, ttl_seconds=sf_ttl)
            else:
                token = self.single_flight.acquire(key, ttl_seconds=sf_ttl)
                status, sf_token = ("acquired", token) if token else ("busy", None)
            if status == "unavailable":
                # Design: Redis Single-Flight outage degrades to direct
                # execution; PG lease/fencing still protects correctness.
                sf_token = None
            elif status == "busy":
                began = time.monotonic()
                deadline = began + MAX_FOLLOWER_WAIT_SECONDS
                wait = getattr(self.single_flight, "wait_for_done", None)
                if callable(wait):
                    remaining = max(0.0, deadline - time.monotonic())
                    if remaining > 0:
                        try:
                            await asyncio.wait_for(
                                wait(key, timeout_seconds=remaining),
                                timeout=remaining,
                            )
                        except Exception:  # noqa: BLE001
                            pass
                self.counters["singleflight_wait_seconds"] += max(
                    0.0, time.monotonic() - began
                )
                fresh = self._load_job(job_id)
                if fresh is None or fresh.status in TERMINAL_STATUSES:
                    await _ack()
                    return "stale_terminal"
                if fresh.status != "queued":
                    if not await self._publish_retry(
                        payload,
                        RETRY_KEYS[2],
                        priority=priority,
                        message_id=message_id,
                    ):
                        return "delivery_unconfirmed"
                    await _ack()
                    return "lease_busy"
                reusable = self.repository.find_reusable_job(key)
                if reusable is not None and reusable.job_id != fresh.job_id:
                    outcome = await self._reuse(fresh, reusable)
                    await _ack()
                    return outcome
                if not await self._publish_retry(
                    payload,
                    RETRY_KEYS[2],
                    priority=priority,
                    message_id=message_id,
                ):
                    return "delivery_unconfirmed"
                await _ack()
                return "singleflight_deferred"
            else:  # acquired
                fresh = self._load_job(job_id)
                if fresh is None or fresh.status in TERMINAL_STATUSES:
                    self._release_single_flight(key, sf_token)
                    await _ack()
                    return "stale_terminal"
                if fresh.status != "queued":
                    self._release_single_flight(key, sf_token)
                    if not await self._publish_retry(
                        payload,
                        RETRY_KEYS[2],
                        priority=priority,
                        message_id=message_id,
                    ):
                        return "delivery_unconfirmed"
                    await _ack()
                    return "lease_busy"
                reusable = self.repository.find_reusable_job(key)
                if reusable is not None and reusable.job_id != fresh.job_id:
                    outcome = await self._reuse(fresh, reusable)
                    self._release_single_flight(key, sf_token)
                    await _ack()
                    return outcome

        renew_stop = asyncio.Event()
        renew_lost = asyncio.Event()
        renewer: asyncio.Task[Any] | None = None
        try:
            lease = self.repository.acquire_job_lease(
                job.job_id,
                worker_id=self.worker_id,
                lease_seconds=self.lease_seconds,
                expected_generation=message_generation,
                expected_retry_attempt=message_retry,
                expected_release_epoch=(
                    int(getattr(pointer, "release_epoch", 1))
                    if pointer is not None
                    else None
                ),
                expected_active_sha256=(
                    getattr(pointer, "active_sha256", None)
                    if pointer is not None
                    else None
                ),
            )
            if lease is None:
                current = self._load_job(job_id)
                if current is None or current.status in TERMINAL_STATUSES:
                    await _ack()
                    return "stale_terminal"
                retry_at = _parse_ts(getattr(current, "next_retry_at", None))
                if retry_at is not None and retry_at > _now():
                    routing = retry_routing_key(max(1, int(current.retry_count)))
                    if not await self._publish_retry(
                        payload,
                        routing,
                        priority=priority,
                        message_id=message_id,
                    ):
                        return "delivery_unconfirmed"
                    await _ack()
                    return "delayed"
                # Undelivered lease (live lease or switching): delay re-check
                # instead of nack(requeue=True) busy loops.
                if not await self._publish_retry(
                    payload,
                    RETRY_KEYS[2],
                    priority=priority,
                    message_id=message_id,
                ):
                    return "delivery_unconfirmed"
                await _ack()
                return "lease_busy"

            if priority < 5:
                created = _parse_ts(getattr(job, "created_at", None))
                if created is not None:
                    waited = max(0.0, _now() - created)
                    self.counters["low_priority_wait_seconds"] = max(
                        float(self.counters.get("low_priority_wait_seconds", 0.0)),
                        waited,
                    )
            if getattr(lease, "was_recovered", False):
                self.counters["job_lease_recovered_total"] += 1
                self._record_recovery_trace(lease, required=True)
            self._notify(
                job.batch_id,
                {
                    "type": "job_started",
                    "job_id": job.job_id,
                    "audit_unit_id": job.audit_unit_id,
                    "attempt": getattr(getattr(lease, "job", None), "attempt_count", 0)
                    or (job.attempt_count + 1),
                },
            )
            renewer = asyncio.create_task(
                self._renew_loop(
                    job.job_id,
                    lease,
                    renew_stop,
                    renew_lost,
                    sf_key=key if sf_token is not None else None,
                    sf_token=sf_token,
                    sf_ttl_seconds=sf_ttl,
                ),
                name=f"lease-renew-{job.job_id}",
            )
            try:
                task, input_root, cleanup = await asyncio.to_thread(
                    self._prepare_input, job, batch
                )
                execution = asyncio.create_task(
                    asyncio.to_thread(self.adapter.execute_unit, task, input_root)
                )
                try:
                    lost_wait = asyncio.create_task(renew_lost.wait())
                    done, _pending = await asyncio.wait(
                        {execution, lost_wait},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    renew_failed = lost_wait in done
                    if execution not in done:
                        # Let the synchronous model call finish, but ignore
                        # its result: the old executor must not write.
                        await asyncio.gather(execution, return_exceptions=True)
                    else:
                        lost_wait.cancel()
                        await asyncio.gather(lost_wait, return_exceptions=True)
                    if renew_failed:
                        return await self._handle_lost_lease(
                            job,
                            lease,
                            payload,
                            priority,
                            _ack,
                            execution,
                            message_id=message_id,
                        )
                    result = execution.result()
                    if not isinstance(result, tuple) or len(result) != 3:
                        raise ValueError(
                            "adapter.execute_unit must return (prediction, trace, metrics)"
                        )
                    prediction, trace, metrics = result
                    fields = self._completion_fields(prediction, trace, metrics)
                finally:
                    if cleanup is not None:
                        cleanup()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - retryable infrastructure failure
                return await self._settle_infrastructure_failure(
                    job,
                    lease,
                    exc,
                    payload,
                    _ack,
                    priority,
                    message_id=message_id,
                )

            updated = self.repository.complete_job_with_lease(
                job.job_id,
                worker_id=self.worker_id,
                lease_token=lease.lease_token,
                generation=lease.generation,
                absorb_duplicate_trace_id=True,
                trace_kind="execution",
                **fields,
            )
            if updated is None:
                self.counters["job_fencing_rejected_total"] += 1
                return await self._handle_lease_lost_or_fenced(
                    job,
                    lease,
                    payload,
                    priority,
                    _ack,
                    message_id=message_id,
                )
            self._notify(
                updated.batch_id,
                {
                    "type": "job_finished",
                    "job_id": updated.job_id,
                    "status": "completed",
                    "execution_status": updated.execution_status,
                    "label": updated.label,
                    "cache_hit": updated.cache_hit,
                },
            )
            await _ack()
            return "completed"
        finally:
            renew_stop.set()
            if renewer is not None:
                renewer.cancel()
                await asyncio.gather(renewer, return_exceptions=True)
            if sf_token is not None and self.single_flight is not None:
                self._release_single_flight(key, sf_token)

    def _release_single_flight(self, key: Any, token: str | None) -> None:
        if token is None or self.single_flight is None:
            return
        try:
            self.single_flight.release(key, token)
        except Exception:  # noqa: BLE001
            pass

    async def _handle_lost_lease(
        self,
        job: Any,
        lease: Any,
        payload: Mapping[str, Any],
        priority: int,
        ack: Callable[[], Awaitable[None]],
        execution: asyncio.Task[Any] | None,
        *,
        message_id: str | None = None,
    ) -> str:
        if execution is not None and not execution.done():
            execution.add_done_callback(
                lambda task: task.exception() if not task.cancelled() else None
            )
        return await self._handle_lease_lost_or_fenced(
            job, lease, payload, priority, ack, message_id=message_id
        )

    def _recovery_outbox_exists(self, job: Any, lease: Any) -> bool:
        """Check whether an authoritative recovery event exists for this job."""
        checker = getattr(self.repository, "has_recovery_outbox", None)
        if callable(checker):
            try:
                return bool(checker(job.job_id, int(lease.generation)))
            except Exception:  # noqa: BLE001
                return False
        return False

    async def _handle_lease_lost_or_fenced(
        self,
        job: Any,
        lease: Any,
        payload: Mapping[str, Any],
        priority: int,
        ack: Callable[[], Awaitable[None]],
        *,
        message_id: str | None = None,
    ) -> str:
        current = self._load_job(job.job_id)
        if current is None:
            await ack()
            return "stale_missing"
        if current.status in TERMINAL_STATUSES:
            await ack()
            return "stale_terminal"
        if (
            current.generation != int(lease.generation)
            or getattr(current, "worker_id", None) != self.worker_id
            or int(getattr(current, "lease_token", 0)) != int(lease.lease_token)
        ):
            # Another worker took over or the generation advanced; the old
            # executor has no writes left to make.
            await ack()
            return "lease_taken_over"
        recover = getattr(self.repository, "recover_expired_running_leases", None)
        recovered = 0
        if callable(recover):
            try:
                recovered = int(recover(limit=100) or 0)
            except Exception:  # noqa: BLE001 - fall back to retry copy below
                recovered = 0
        if recovered > 0 or self._recovery_outbox_exists(job, lease):
            await ack()
            return "lease_lost_recovered"
        # No successor and no recovery event was created yet (for example the
        # lease has not crossed its expiry boundary): retain a delayed copy.
        if not await self._publish_retry(
            payload,
            RETRY_KEYS[2],
            priority=priority,
            message_id=message_id,
        ):
            return "delivery_unconfirmed"
        await ack()
        return "lease_lost_deferred"

    # -- result helpers ------------------------------------------------------

    async def _settle_infrastructure_failure(
        self,
        job: Any,
        lease: Any,
        exc: BaseException,
        payload: Mapping[str, Any],
        ack: Callable[[], Awaitable[None]],
        priority: int = 5,
        *,
        message_id: str | None = None,
    ) -> str:
        error = f"{type(exc).__name__}: {exc}"[:500]
        if int(getattr(job, "retry_count", 0)) < self.max_retries:
            scheduled = self.repository.schedule_job_retry_with_outbox(
                job.job_id,
                worker_id=self.worker_id,
                lease_token=lease.lease_token,
                generation=lease.generation,
                error=error,
                max_retries=self.max_retries,
            )
            if scheduled is not None:
                await ack()
                return "retry_scheduled"
        dead = self.repository.dead_letter_job_with_outbox(
            job.job_id,
            worker_id=self.worker_id,
            lease_token=lease.lease_token,
            generation=lease.generation,
            error=error,
            error_code="infra_error",
        )
        if dead is None:
            self.counters["job_fencing_rejected_total"] += 1
            return await self._handle_lease_lost_or_fenced(
                job, lease, payload, priority, ack, message_id=message_id
            )
        self._notify(
            dead.batch_id,
            {
                "type": "job_finished",
                "job_id": job.job_id,
                "status": "failed",
                "error_code": "infra_error",
            },
        )
        await ack()
        return "dead_lettered"

    async def _reuse(self, job: Any, reusable: Any) -> str:
        source_trace = self.repository.get_trace_for_job(reusable.job_id)
        prediction = dict(reusable.prediction or {})
        replay_trace_id = uuid4().hex
        prediction["trace_id"] = replay_trace_id
        artifact_version = (
            source_trace.artifact_version
            if source_trace is not None
            else prediction.get("artifact_version")
        ) or getattr(self.adapter, "version", None)
        model = (
            source_trace.model
            if source_trace is not None
            else getattr(self.adapter, "model", None)
        )
        replay = dict(source_trace.trace) if source_trace is not None else {}
        replay.update(
            {
                "cache_hit": True,
                "reused_from_job_id": reusable.job_id,
                "reused_from_trace_id": (
                    None if source_trace is None else source_trace.trace_id
                ),
            }
        )
        updated = self.repository.reuse_job_with_trace(
            job.job_id,
            expected_generation=job.generation,
            expected_retry_count=job.retry_count,
            trace_id=replay_trace_id,
            artifact_version=(
                artifact_version
                if isinstance(artifact_version, str) and artifact_version
                else "unknown"
            ),
            model=model if isinstance(model, str) and model else "unknown",
            call_count=0,
            steps=list(source_trace.steps) if source_trace is not None else [],
            trace=replay,
            execution_status=reusable.execution_status,
            label=reusable.label,
            applicability=reusable.applicability,
            reason=reusable.reason,
            error_code=reusable.error_code,
            latency_ms=reusable.latency_ms,
            prompt_tokens=reusable.prompt_tokens,
            completion_tokens=reusable.completion_tokens,
            cache_hit=True,
            prediction=prediction,
        )
        if updated is None:
            return "reuse_race"
        self._notify(
            updated.batch_id,
            {
                "type": "job_finished",
                "job_id": updated.job_id,
                "status": "completed",
                "execution_status": updated.execution_status,
                "label": updated.label,
                "cache_hit": True,
            },
        )
        return "reused"

    def _completion_fields(
        self, prediction: Any, trace: Any, metrics: Any
    ) -> dict[str, Any]:
        if not isinstance(prediction, Mapping) or not isinstance(metrics, Mapping):
            raise ValueError("adapter result is not a mapping")
        execution_status = prediction.get("execution_status")
        if execution_status not in _EXECUTION_STATUSES:
            raise ValueError(f"invalid execution_status: {execution_status!r}")
        if execution_status == "error" and prediction.get("label") is not None:
            raise ValueError("error predictions must not carry a label")
        trace_id = prediction.get("trace_id")
        artifact_version = prediction.get("artifact_version")
        model = metrics.get("model") or getattr(self.adapter, "model", None)
        if not all(
            isinstance(value, str) and value
            for value in (trace_id, artifact_version, model)
        ):
            raise ValueError("adapter result is missing trace metadata")
        steps = metrics.get("steps") if isinstance(metrics.get("steps"), list) else []
        return {
            "trace_id": trace_id,
            "artifact_version": artifact_version,
            "model": model,
            "call_count": int(metrics.get("call_count") or 0),
            "steps": list(steps),
            "trace": dict(trace) if isinstance(trace, Mapping) else {},
            "execution_status": execution_status,
            "label": prediction.get("label"),
            "applicability": prediction.get("applicability"),
            "reason": prediction.get("reason"),
            "error_code": prediction.get("error_code"),
            "latency_ms": metrics.get("latency_ms"),
            "prompt_tokens": metrics.get("prompt_tokens"),
            "completion_tokens": metrics.get("completion_tokens"),
            "cache_hit": bool(metrics.get("cache_hit")),
            "prediction": dict(prediction),
        }

    def _record_recovery_trace(
        self, lease: Any, *, required: bool = False, retry_count: int = 2
    ) -> bool:
        adder = getattr(self.repository, "add_trace", None)
        if not callable(adder):
            return True
        job = getattr(lease, "job", None)
        trace_id = f"recovery-{lease.job_id}-g{int(lease.generation)}"
        last_error: Exception | None = None
        for _attempt in range(max(1, int(retry_count))):
            try:
                adder(
                    trace_id=trace_id,
                    job_id=lease.job_id,
                    artifact_version=getattr(self.adapter, "version", "unknown") or "unknown",
                    model=getattr(self.adapter, "model", "unknown") or "unknown",
                    call_count=0,
                    steps=[],
                    trace={
                        "event": "interrupted_recovered",
                        "previous_status": "running",
                        "job_id": lease.job_id,
                        "batch_id": getattr(job, "batch_id", ""),
                        "audit_unit_id": getattr(job, "audit_unit_id", ""),
                    },
                    job_generation=lease.generation,
                    lease_token=lease.lease_token,
                    trace_kind="recovery",
                )
                return True
            except TypeError:
                try:
                    adder(
                        trace_id=trace_id,
                        job_id=lease.job_id,
                        artifact_version=getattr(self.adapter, "version", "unknown") or "unknown",
                        model=getattr(self.adapter, "model", "unknown") or "unknown",
                        call_count=0,
                        steps=[],
                        trace={"event": "interrupted_recovered"},
                    )
                    return True
                except Exception as exc:  # noqa: BLE001
                    last_error = exc
            except Exception as exc:  # noqa: BLE001
                # A duplicate deterministic trace id means an earlier attempt
                # already persisted this recovery record (idempotent replay).
                text = f"{type(exc).__name__}: {exc}".lower()
                if "unique" in text or "duplicate" in text or "integrity" in text:
                    return True
                last_error = exc
        if required and last_error is not None:
            logger.warning(
                "worker.recovery_trace_failed",
                extra={
                    "job_id": lease.job_id,
                    "error_type": type(last_error).__name__,
                },
            )
        return False

    async def _renew_loop(
        self,
        job_id: str,
        lease: Any,
        stop: asyncio.Event,
        lost_event: asyncio.Event,
        *,
        sf_key: Any = None,
        sf_token: str | None = None,
        sf_ttl_seconds: float | None = None,
    ) -> None:
        interval = max(0.05, self.lease_seconds / 3.0)
        if sf_token is not None and sf_ttl_seconds:
            interval = min(interval, max(0.05, float(sf_ttl_seconds) / 3.0))
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
                return
            except asyncio.TimeoutError:
                pass
            try:
                ok = self.repository.renew_job_lease(
                    job_id,
                    worker_id=self.worker_id,
                    lease_token=lease.lease_token,
                    generation=lease.generation,
                    lease_seconds=self.lease_seconds,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "worker.lease_renew_error",
                    extra={"job_id": job_id, "error_type": type(exc).__name__},
                )
                lost_event.set()
                return
            if not ok:
                lost_event.set()
                return
            if (
                sf_key is not None
                and sf_token is not None
                and self.single_flight is not None
            ):
                try:
                    renewed = self.single_flight.renew(
                        sf_key, sf_token, ttl_seconds=sf_ttl_seconds
                    )
                    if renewed is False:
                        self.counters["singleflight_renew_failures"] += 1
                        lost_event.set()
                        return
                except Exception:  # noqa: BLE001
                    self.counters["singleflight_renew_failures"] += 1
                    lost_event.set()
                    return

    def _load_job(self, job_id: str) -> Any | None:
        try:
            return self.repository.get_job(job_id)
        except KeyError:
            return None

    @staticmethod
    def _safe_relative(value: Any) -> str | None:
        if not isinstance(value, str) or not value or len(value) > 4096:
            return None
        if "\\" in value or "\x00" in value or ":" in value:
            return None
        if value.startswith("/") or any(
            part in {"", ".", ".."} for part in value.split("/")
        ):
            return None
        return value

    def _manifest_bytes(self, batch: Any) -> bytes | None:
        key = getattr(batch, "manifest_key", None)
        expected = getattr(batch, "manifest_sha256", None)
        if not key or not expected:
            return None
        if self.material_store is None:
            raise ValueError("manifest store is unavailable")
        if not isinstance(key, str) or ".." in key.split("/") or key.startswith("/"):
            raise ValueError("unsafe manifest object key")
        prefix = f"intakes/{getattr(batch, 'batch_id', '')}/"
        if getattr(batch, "batch_id", None) and not key.startswith(prefix):
            raise ValueError("manifest object key escapes batch prefix")
        budget = int(getattr(self.settings, "audit_max_upload_mb", 30) or 30) * 1024 * 1024
        data = self.material_store.get_bytes(key, max_bytes=budget)
        if hashlib.sha256(data).hexdigest().lower() != str(expected).lower():
            raise ValueError("manifest checksum mismatch")
        return data

    def _validate_manifest(self, batch: Any) -> bytes | None:
        return self._manifest_bytes(batch)

    def _prepare_input(
        self, job: Any, batch: Any
    ) -> tuple[dict[str, Any], Path | None, Callable[[], None] | None]:
        """Resolve task metadata and a local input root for adapter execution.

        In distributed mode the API-private ``input_root`` is never trusted:
        the immutable manifest is required and verified even for material-less
        tasks, and every task material must be described by PG
        ``materials_json`` and rebuilt from object storage.  Missing metadata
        is treated as a recoverable infrastructure failure by the caller.
        """
        distributed = bool(
            self.settings is not None
            and getattr(self.settings, "is_distributed", False)
        )
        task: dict[str, Any] | None = None
        if isinstance(getattr(job, "task_json", None), dict):
            task = dict(job.task_json)

        if distributed:
            if not getattr(batch, "manifest_key", None) or not getattr(
                batch, "manifest_sha256", None
            ):
                raise ValueError(
                    "distributed task requires manifest_key and manifest_sha256"
                )
            manifest_data = self._validate_manifest(batch)
            if manifest_data is None:
                raise ValueError("manifest object is unavailable")
            if task is None:
                try:
                    text = manifest_data.decode("utf-8")
                    try:
                        parsed = json.loads(text)
                    except ValueError:
                        parsed = [
                            json.loads(line)
                            for line in text.splitlines()
                            if line.strip()
                        ]
                    candidates = (
                        parsed
                        if isinstance(parsed, list)
                        else [parsed]
                        if isinstance(parsed, dict)
                        else []
                    )
                except (UnicodeDecodeError, ValueError) as exc:
                    raise ValueError("manifest tasks are malformed") from exc
                for row in candidates:
                    if (
                        isinstance(row, Mapping)
                        and row.get("audit_unit_id") == job.audit_unit_id
                    ):
                        task = dict(row)
                        break
            if task is None:
                raise ValueError(f"task not found for job {job.job_id}")

            task_materials = task.get("materials")
            if task_materials is None:
                task_materials = []
            if not isinstance(task_materials, list):
                raise ValueError("task materials are malformed")
            declared_paths: set[str] = set()
            for material in task_materials:
                if not isinstance(material, Mapping):
                    raise ValueError("task material is malformed")
                relative = self._safe_relative(material.get("relative_path"))
                if relative is None:
                    raise ValueError("unsafe material relative_path")
                declared_paths.add(relative)

            raw_materials = getattr(job, "materials_json", None)
            if raw_materials is None:
                raw_materials = []
            if not isinstance(raw_materials, list):
                raise ValueError("material metadata is malformed")
            budget = (
                int(getattr(self.settings, "audit_max_upload_mb", 30) or 30)
                * 1024
                * 1024
            )
            metadata: dict[str, dict[str, Any]] = {}
            consumed = 0
            for material in raw_materials:
                if not isinstance(material, Mapping):
                    raise ValueError("material metadata must be an object")
                relative = self._safe_relative(material.get("relative_path"))
                object_key = material.get("object_key")
                sha256 = material.get("sha256")
                size = material.get("size")
                if relative is None:
                    raise ValueError("unsafe material relative_path")
                if not isinstance(object_key, str) or not object_key:
                    raise ValueError("material object_key is missing")
                expected_prefix = f"intakes/{job.batch_id}/"
                if (
                    not object_key.startswith(expected_prefix)
                    or len(object_key) <= len(expected_prefix)
                    or ".." in object_key.split("/")
                    or "\\" in object_key
                    or "\x00" in object_key
                    or object_key.startswith("/")
                ):
                    raise ValueError("material object_key escapes batch prefix")
                if not isinstance(sha256, str) or len(sha256) != 64:
                    raise ValueError("material sha256 is required")
                try:
                    int(sha256, 16)
                except ValueError as exc:
                    raise ValueError("material sha256 is invalid") from exc
                if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                    raise ValueError("material size is required")
                descriptor = {
                    "relative_path": relative,
                    "object_key": object_key,
                    "sha256": sha256.lower(),
                    "size": size,
                }
                if relative in metadata and metadata[relative] != descriptor:
                    raise ValueError("conflicting material metadata")
                if relative not in metadata:
                    consumed += size
                    if consumed > budget:
                        raise ValueError("material budget exceeded")
                    metadata[relative] = descriptor
            if declared_paths - set(metadata):
                raise ValueError("material object metadata is missing")
            if set(metadata) - declared_paths:
                raise ValueError("material metadata does not match task materials")
            if not declared_paths:
                # Truly material-less task: manifest was still verified above
                # and no API-private local input directory is ever touched.
                return task, None, None
            if self.material_store is None:
                raise ValueError("material store is unavailable for distributed input")
            temporary = tempfile.TemporaryDirectory(prefix="audit-worker-")
            root = Path(temporary.name)
            consumed = 0
            try:
                for relative in sorted(metadata):
                    descriptor = metadata[relative]
                    size = int(descriptor["size"])
                    if consumed + size > budget:
                        raise ValueError("material budget exceeded")
                    destination = root.joinpath(*relative.split("/"))
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    cache_capacity = getattr(self.material_cache, "max_bytes", None)
                    if self.material_cache is not None and cache_capacity != 0:
                        with self.material_cache.lease(
                            descriptor["object_key"],
                            sha256=descriptor["sha256"],
                            store=self.material_store,
                        ) as cached:
                            shutil.copyfile(cached, destination)
                    else:
                        self.material_store.download_to(
                            descriptor["object_key"],
                            destination,
                            expected_sha256=descriptor["sha256"],
                            max_bytes=max(1, budget - consumed),
                        )
                    actual = destination.stat().st_size
                    if actual != size:
                        raise ValueError("material size does not match metadata")
                    consumed += actual
            except BaseException:
                temporary.cleanup()
                raise
            return task, root, temporary.cleanup

        # Local backend keeps the legacy local input_root contract.
        if task is None and getattr(batch, "input_root", None):
            tasks_path = Path(batch.input_root) / "tasks.jsonl"
            if tasks_path.is_file():
                for line in tasks_path.read_text(encoding="utf-8").splitlines():
                    if not line.strip():
                        continue
                    row = json.loads(line)
                    if row.get("audit_unit_id") == job.audit_unit_id:
                        task = row
                        break
        if task is None:
            raise ValueError(f"task not found for job {job.job_id}")
        materials = getattr(job, "materials_json", None)
        has_object_metadata = isinstance(materials, list) and any(
            isinstance(item, Mapping) and item.get("object_key") for item in materials
        )
        use_remote = bool(
            not getattr(batch, "input_root", None)
            and (has_object_metadata or (isinstance(materials, list) and materials))
        )
        if not use_remote:
            if getattr(batch, "input_root", None):
                return task, Path(batch.input_root), None
            return task, None, None
        if self.material_store is None:
            raise ValueError("material store is unavailable for distributed input")
        budget = int(getattr(self.settings, "audit_max_upload_mb", 30) or 30) * 1024 * 1024
        temporary = tempfile.TemporaryDirectory(prefix="audit-worker-")
        root = Path(temporary.name)
        consumed = 0
        try:
            for material in materials or []:
                if not isinstance(material, Mapping):
                    raise ValueError("material metadata must be an object")
                relative = self._safe_relative(material.get("relative_path"))
                object_key = material.get("object_key")
                sha256 = material.get("sha256")
                if relative is None:
                    raise ValueError("unsafe material relative_path")
                if not isinstance(object_key, str) or not object_key:
                    raise ValueError("material object_key is missing")
                expected_prefix = f"intakes/{job.batch_id}/"
                if not object_key.startswith(expected_prefix) or ".." in object_key.split("/"):
                    raise ValueError("material object_key escapes batch prefix")
                if not isinstance(sha256, str) or len(sha256) != 64:
                    raise ValueError("material sha256 is required")
                try:
                    int(sha256, 16)
                except ValueError as exc:
                    raise ValueError("material sha256 is invalid") from exc
                declared_size = material.get("size")
                if isinstance(declared_size, int) and declared_size >= 0:
                    consumed += declared_size
                    if consumed > budget:
                        raise ValueError("material budget exceeded")
                destination = root.joinpath(*relative.split("/"))
                destination.parent.mkdir(parents=True, exist_ok=True)
                cache_capacity = getattr(self.material_cache, "max_bytes", None)
                if self.material_cache is not None and cache_capacity != 0:
                    with self.material_cache.lease(
                        object_key, sha256=sha256, store=self.material_store
                    ) as cached:
                        shutil.copyfile(cached, destination)
                else:
                    self.material_store.download_to(
                        object_key,
                        destination,
                        expected_sha256=sha256,
                        max_bytes=max(0, budget - consumed + int(declared_size or 0)),
                    )
                actual = destination.stat().st_size
                if isinstance(declared_size, int):
                    if actual != declared_size:
                        raise ValueError("material size does not match metadata")
                else:
                    consumed += actual
                    if consumed > budget:
                        raise ValueError("material budget exceeded")
        except BaseException:
            temporary.cleanup()
            raise
        return task, root, temporary.cleanup

# -- runtime entry point -----------------------------------------------------


async def _heartbeat_loop(worker: DistributedWorker, stop: asyncio.Event, interval: float = 10.0) -> None:
    while not stop.is_set():
        await worker.heartbeat_once()
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            continue


async def _recovery_loop(worker: DistributedWorker, stop: asyncio.Event) -> None:
    scan = getattr(worker.repository, "recover_expired_running_leases", None)
    if not callable(scan):
        return
    interval = max(0.5, min(5.0, worker.lease_seconds / 2.0))
    while not stop.is_set():
        try:
            scan(limit=100)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "worker.expired_lease_scan_failed",
                extra={"error_type": type(exc).__name__},
            )
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            continue


async def _control_loop(worker: DistributedWorker, stop: asyncio.Event) -> None:
    listen = getattr(worker.coordination, "listen_control", None) if worker.coordination else None
    if not callable(listen):
        return
    async def handler(payload: Mapping[str, Any]) -> None:
        worker.handle_release_reloaded(payload)
        await worker.reload_release_artifact()

    try:
        await listen(handler, stop)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "worker.control_listener_failed",
            extra={"error_type": type(exc).__name__},
        )


async def run_worker(
    worker: DistributedWorker,
    broker: Any,
    *,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Consume the main queue until stopped; SIGTERM triggers graceful drain."""
    stop = stop_event or asyncio.Event()
    if stop_event is None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, stop.set)
            except (NotImplementedError, RuntimeError):  # pragma: no cover
                pass
    ready, _pointer = await worker.check_release_pointer()
    worker.not_ready = not ready
    heartbeat = asyncio.create_task(_heartbeat_loop(worker, stop), name="worker-heartbeat")
    recovery = asyncio.create_task(_recovery_loop(worker, stop), name="worker-lease-recovery")
    control = asyncio.create_task(_control_loop(worker, stop), name="worker-control")
    consume = getattr(broker, "consume", None)
    try:
        if callable(consume):
            await consume(
                worker.handle_amqp_message,
                prefetch=getattr(worker.settings, "audit_mq_prefetch", 4),
                stop_event=stop,
            )
    except DeliveryPaused as exc:
        logger.warning(
            "worker.consume_paused",
            extra={"outcome": exc.outcome},
        )
    finally:
        stop.set()
        for task in (heartbeat, recovery, control):
            task.cancel()
        await asyncio.gather(heartbeat, recovery, control, return_exceptions=True)
        for resource in (broker, worker.event_bus, worker.coordination, worker.repository, worker.adapter):
            if resource is None:
                continue
            close = getattr(resource, "close", None)
            if callable(close):
                try:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:  # noqa: BLE001
                    pass


async def run_from_settings(settings: Any) -> None:
    from service.backends.protocols import (
        build_material_store,
        build_repository,
        build_shared_coordination,
        build_task_broker,
    )
    from service.backends.material_cache import MaterialCache

    repository = build_repository(settings)
    migrate = getattr(repository, "migrate", None)
    if callable(migrate):
        migrate()
    broker = build_task_broker(settings)
    await broker.declare_topology()
    coordination = build_shared_coordination(settings)
    try:
        store = build_material_store(settings)
    except Exception:  # noqa: BLE001
        store = None
    cache = MaterialCache(
        settings.audit_worker_cache_dir,
        max_bytes=int(settings.audit_worker_cache_max_mb) * 1024 * 1024,
        store=store,
    )
    def _build_adapter(path: Path) -> Any:
        from service import kernel_env

        if kernel_env.is_standalone(settings):
            from service.standalone_kernel import standalone_adapter

            return standalone_adapter(
                kernel_env.resolve_standalone_artifacts_dir(path),
                settings=settings,
                shared_coordination=coordination,
            )
        from service.adapter import AuditorAdapter

        previous = getattr(settings, "audit_artifacts_dir", None)
        try:
            settings.audit_artifacts_dir = Path(path)
            return AuditorAdapter.from_settings(
                settings, shared_coordination=coordination
            )
        except BaseException:
            if previous is not None:
                settings.audit_artifacts_dir = previous
            raise

    adapter = None
    # Start from the authoritative PG release pointer when distributed.
    initial_artifacts = Path(settings.audit_artifacts_dir)
    try:
        from service.backends.artifacts import materialize_artifact

        pointer = repository.get_release_pointer()
        if (
            getattr(pointer, "active_sha256", None)
            and getattr(pointer, "active_object_key", None)
            and store is not None
        ):
            initial_artifacts = materialize_artifact(
                store,
                object_key=pointer.active_object_key,
                expected_sha256=pointer.active_sha256,
                target_root=Path(settings.audit_data_dir) / "release-artifacts",
            )
        settings.audit_artifacts_dir = initial_artifacts
        adapter = _build_adapter(initial_artifacts)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "worker.adapter_unavailable",
            extra={"error_type": type(exc).__name__},
        )
    from service.backends.redis_bus import RedisEventBus

    event_bus = None
    try:
        event_bus = RedisEventBus.from_settings(settings)
    except Exception:  # noqa: BLE001
        event_bus = None
    worker = DistributedWorker(
        repository,
        adapter,
        single_flight=coordination.single_flight(),
        broker=broker,
        event_bus=event_bus,
        settings=settings,
        material_store=store,
        material_cache=cache,
        coordination=coordination,
        adapter_factory=_build_adapter,
    )
    await run_worker(worker, broker)


def main() -> None:
    from service.config import get_settings

    settings = get_settings()
    if not settings.is_distributed or settings.audit_role != "worker":
        raise SystemExit(
            "service.worker_main requires AUDIT_BACKEND=distributed and AUDIT_ROLE=worker"
        )
    asyncio.run(run_from_settings(settings))


if __name__ == "__main__":
    main()
