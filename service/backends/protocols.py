"""Backend protocols and lazy backend factories.

The service talks to infrastructure through these small structural protocols.
Concrete implementations live in sibling modules and are imported only when a
factory is called, so importing this module never requires ``psycopg``,
``aio-pika``, ``redis`` or ``minio`` to be installed.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from service.schemas import (
        BatchEvent,
        BatchRecord,
        EvalReportRecord,
        JobRecord,
        LeaseResult,
        OutboxEvent,
        ReleaseEventRecord,
        ReleasePointerRecord,
        TraceRecord,
    )

__all__ = [
    "CircuitBreakerProtocol",
    "EventBus",
    "JobCommandService",
    "MaterialStore",
    "Repository",
    "SharedCoordination",
    "TaskBroker",
    "build_event_bus",
    "build_material_store",
    "build_repository",
    "build_shared_coordination",
    "build_task_broker",
]


@runtime_checkable
class CircuitBreakerProtocol(Protocol):
    """Duck-typed circuit breaker shared by local and Redis implementations."""

    @property
    def state(self) -> str: ...

    @property
    def failures(self) -> int: ...

    @property
    def failure_threshold(self) -> int: ...

    @property
    def cooldown_seconds(self) -> float: ...

    def allow(self) -> bool: ...

    def record_success(self) -> None: ...

    def record_failure(self) -> None: ...

    def reset(self) -> None: ...

    def snapshot(self) -> Mapping[str, Any]: ...


@runtime_checkable
class Repository(Protocol):
    """Business persistence contract shared by SQLite and PostgreSQL."""

    def create_batch(
        self,
        *,
        batch_id: str,
        name: str,
        source_type: str,
        mode: str,
        artifact_sha256: str | None = None,
        total_jobs: int = 0,
        input_root: str | None = None,
        manifest_key: str | None = None,
        manifest_sha256: str | None = None,
        use_idempotency: bool = True,
    ) -> BatchRecord: ...

    def get_batch(self, batch_id: str) -> BatchRecord: ...

    def list_batches(self, limit: int = 200) -> list[BatchRecord]: ...

    def create_job(self, **fields: Any) -> JobRecord: ...

    def get_job(self, job_id: str) -> JobRecord: ...

    def list_jobs(
        self,
        *,
        batch_id: str | None = None,
        status: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> list[JobRecord]: ...

    def count_by_status(self, batch_id: str | None = None) -> dict[str, int]: ...

    def find_reusable_job(self, idempotency_key: str) -> JobRecord | None: ...

    def transition_job(
        self,
        job_id: str,
        *,
        expected_status: str | tuple[str, ...],
        **changes: Any,
    ) -> JobRecord | None: ...

    def transition_job_with_trace(
        self,
        job_id: str,
        *,
        expected_status: str | tuple[str, ...],
        trace_id: str,
        artifact_version: str,
        model: str,
        call_count: int = 0,
        steps: list[dict[str, Any]] | None = None,
        trace: dict[str, Any] | None = None,
        absorb_duplicate_trace_id: bool = False,
        **changes: Any,
    ) -> JobRecord | None: ...

    def add_trace(
        self,
        *,
        trace_id: str,
        job_id: str,
        artifact_version: str,
        model: str,
        call_count: int = 0,
        steps: list[dict[str, Any]] | None = None,
        trace: dict[str, Any] | None = None,
    ) -> TraceRecord: ...

    def get_trace_for_job(self, job_id: str) -> TraceRecord | None: ...

    def list_traces_for_job(self, job_id: str) -> list[TraceRecord]: ...

    def add_eval_report(
        self,
        *,
        eval_id: str,
        batch_id: str,
        plugin_id: str,
        status: str,
        metrics: dict[str, Any] | None = None,
        diagnostics_count: int = 0,
        report_path: str | None = None,
    ) -> EvalReportRecord: ...

    def get_eval_report(self, eval_id: str) -> EvalReportRecord: ...

    def list_eval_reports(self, batch_id: str | None = None) -> list[EvalReportRecord]: ...

    def add_release_event(
        self,
        *,
        event_id: str,
        action: str,
        baseline_sha256: str | None = None,
        candidate_sha256: str | None = None,
        active_sha256: str | None = None,
        loaded_engine: str | None = None,
        promotion_eligible: bool | None = None,
        gate_report_path: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> ReleaseEventRecord: ...

    def list_release_events(self, limit: int = 100) -> list[ReleaseEventRecord]: ...

    # -- distributed scheduling contract ----------------------------------

    def verify_batch_registration(
        self, batch_id: str, *, wait_seconds: float = 5.0
    ) -> bool | None: ...

    def initialize_release_pointer(
        self,
        active_sha256: str,
        *,
        active_object_key: str | None = None,
        active_path: str | None = None,
        baseline_sha256: str | None = None,
        baseline_object_key: str | None = None,
    ) -> ReleasePointerRecord: ...

    def create_batch_with_outbox(
        self,
        batch: BatchRecord,
        jobs: Sequence[JobRecord],
        *,
        priority: int = 5,
        enqueue_outbox: bool = True,
    ) -> None: ...

    def acquire_job_lease(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float,
        expected_generation: int | None = None,
        expected_retry_attempt: int | None = None,
        expected_release_epoch: int | None = None,
        expected_active_sha256: str | None = None,
        redelivered: bool = False,
    ) -> LeaseResult | None: ...

    def renew_job_lease(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
        lease_seconds: float,
    ) -> bool: ...

    def complete_job_with_lease(
        self, job_id: str, *, worker_id: str, lease_token: int, generation: int, **fields: Any
    ) -> JobRecord | None: ...

    def reuse_job_with_trace(
        self,
        job_id: str,
        *,
        expected_generation: int,
        expected_retry_count: int,
        **fields: Any,
    ) -> JobRecord | None: ...

    def cancel_job(
        self, job_id: str, *, expected_generation: int | None = None
    ) -> JobRecord | None: ...

    def schedule_job_retry_with_outbox(
        self, job_id: str, *, worker_id: str, lease_token: int, generation: int, **fields: Any
    ) -> JobRecord | None: ...

    def dead_letter_job_with_outbox(
        self, job_id: str, *, worker_id: str, lease_token: int, generation: int, **fields: Any
    ) -> JobRecord | None: ...

    def claim_outbox_events(
        self, limit: int, *, lock_owner: str, lease_seconds: float
    ) -> list[OutboxEvent]: ...

    def mark_outbox_published(self, event_id: int, *, claim_token: str) -> bool: ...

    def mark_outbox_retry(
        self,
        event_id: int,
        *,
        claim_token: str,
        error: str,
        next_available_at: str,
        max_attempts: int,
    ) -> str: ...

    def requeue_expired_outbox(self, limit: int = 100) -> int: ...

    def renew_outbox_claim(
        self, event_id: int, *, claim_token: str, lease_seconds: float
    ) -> bool: ...

    def release_outbox_claim(self, event_id: int, *, claim_token: str) -> bool: ...

    def recover_expired_running_leases(self, limit: int = 100) -> int: ...

    def list_batch_events_after(
        self, batch_id: str, after_seq: int, limit: int = 200
    ) -> list[BatchEvent]: ...

    def list_dlq_jobs(self, limit: int = 100, offset: int = 0) -> list[JobRecord]: ...

    def replay_dlq_job(
        self,
        job_id: str,
        *,
        priority: int | None = None,
        require_admin: bool = False,
        admin_authorized: bool = False,
    ) -> JobRecord: ...

    def enter_release_switch(
        self, owner: str, lease_seconds: float
    ) -> ReleasePointerRecord: ...

    def renew_release_switch(
        self, owner: str, switch_token: str, lease_seconds: float
    ) -> bool: ...

    def commit_release_pointer(
        self,
        expected_epoch: int,
        *,
        owner: str,
        switch_token: str | None = None,
        **fields: Any,
    ) -> ReleasePointerRecord: ...

    def abort_release_switch(
        self, owner: str, switch_token: str | None = None
    ) -> bool: ...

    def get_release_pointer(self) -> ReleasePointerRecord: ...

    def list_failed_outbox_events(
        self, limit: int = 100, offset: int = 0
    ) -> list[OutboxEvent]: ...

    def requeue_failed_outbox_event(self, event_id: int) -> bool: ...


@runtime_checkable
class MaterialStore(Protocol):
    """Immutable object storage for batch manifests and materials."""

    def put_bytes(
        self, key: str, data: bytes, *, media_type: str | None = None
    ) -> Any: ...

    def put_file(
        self, key: str, source: str | Path, *, media_type: str | None = None
    ) -> Any: ...

    def get_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes: ...

    def iter_bytes(
        self,
        key: str,
        *,
        chunk_size: int = 1024 * 1024,
        max_bytes: int | None = None,
    ) -> Iterator[bytes]: ...

    def download_to(
        self,
        key: str,
        destination: str | Path,
        *,
        expected_sha256: str | None = None,
        max_bytes: int | None = None,
    ) -> Path: ...

    def copy(self, source_key: str, destination_key: str) -> Any: ...

    def exists(self, key: str) -> bool: ...

    def delete_prefix(self, prefix: str) -> int: ...


@runtime_checkable
class TaskBroker(Protocol):
    """At-least-once delivery broker (RabbitMQ in distributed mode)."""

    async def declare_topology(self) -> None: ...

    async def publish(
        self,
        exchange: str,
        routing_key: str,
        payload: Mapping[str, Any],
        *,
        message_id: str,
        priority: int = 5,
        headers: Mapping[str, Any] | None = None,
    ) -> None: ...


@runtime_checkable
class EventBus(Protocol):
    """Progress event fan-out contract."""

    def subscribe(self, batch_id: str) -> Any: ...

    def publish(self, batch_id: str, event: Mapping[str, Any]) -> None: ...

    def close(self, batch_id: str | None = None) -> None: ...


@runtime_checkable
class SharedCoordination(Protocol):
    """Cross-process locks, breakers, rate limits and shared cache."""

    def circuit_breaker(
        self, scope: str, *, failure_threshold: int, cooldown_seconds: float
    ) -> CircuitBreakerProtocol: ...

    def rate_limiter(self, scope: str, *, rpm: int) -> Any: ...

    def single_flight(self) -> Any: ...

    def release_lock(self) -> Any: ...

    def ocr_cache(self) -> Any: ...


@runtime_checkable
class JobCommandService(Protocol):
    """API-side job commands decoupled from an in-process WorkerManager.

    Batch creation stays in the API handlers because it owns intake staging,
    validation and idempotency calculation; this protocol deliberately covers
    post-creation commands only.
    """

    def cancel_job(self, job_id: str) -> Any: ...

    async def retry_job(self, job_id: str) -> Any: ...

    def list_dlq(self, limit: int = 100, offset: int = 0) -> Any: ...

    def replay_dlq_job(self, job_id: str, *, priority: int | None = None) -> Any: ...


def _is_distributed(settings: Any) -> bool:
    return bool(
        getattr(settings, "is_distributed", False)
        or getattr(settings, "audit_backend", "local") == "distributed"
    )


def build_repository(settings: Any) -> Repository:
    """Return the configured repository; concrete drivers are lazily imported."""
    if _is_distributed(settings):
        from service.backends.postgres import PostgresRepository

        return PostgresRepository.from_settings(settings)
    from service.db import Database

    return Database(settings.db_path)


def build_material_store(settings: Any) -> MaterialStore:
    """Return the configured material store without importing optional drivers."""
    if _is_distributed(settings):
        from service.backends.storage import MinioMaterialStore

        return MinioMaterialStore.from_settings(settings)
    from service.backends.storage import LocalMaterialStore

    return LocalMaterialStore(Path(settings.audit_data_dir) / "material-store")


def build_task_broker(settings: Any) -> TaskBroker:
    if not _is_distributed(settings):
        raise NotImplementedError("local backend uses the in-process queue")
    from service.backends.rabbitmq import RabbitMQTaskBroker

    return RabbitMQTaskBroker.from_settings(settings)


def build_event_bus(settings: Any) -> EventBus:
    if _is_distributed(settings):
        from service.backends.redis_bus import RedisEventBus

        return RedisEventBus.from_settings(settings)
    from service.events import EventBus as LocalEventBus

    return LocalEventBus()


def build_shared_coordination(settings: Any) -> SharedCoordination:
    if not _is_distributed(settings):
        raise NotImplementedError("local backend uses in-process coordination")
    from service.backends.redis_coord import RedisCoordination

    return RedisCoordination.from_settings(settings)
