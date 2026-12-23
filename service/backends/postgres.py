"""PostgreSQL repository: authoritative state, leases, outbox and release pointer.

The optional ``psycopg`` / ``psycopg_pool`` drivers are imported lazily inside
this module's runtime paths so importing :mod:`service.backends.postgres` in a
clean ``AUDIT_BACKEND=local`` environment never fails.
"""

from __future__ import annotations

import hashlib
import re
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator, Mapping, Sequence
from uuid import UUID, uuid4

from service.db import JOB_UPDATE_FIELDS, TraceWriteError, outbox_payload, utc_now
from service.errors import JobReplayError
from service.release_guard import ReleaseInProgress
from service.schemas import (
    Applicability,
    BatchEvent,
    BatchRecord,
    EvalReportRecord,
    ExecutionStatus,
    JobRecord,
    JobStatus,
    LeaseResult,
    OutboxEvent,
    ReleaseEventRecord,
    ReleasePointerRecord,
    RunMode,
    TraceRecord,
    VerdictLabel,
)

MIGRATION_LOCK_KEY = 1095519305
BATCH_LOCK_NAMESPACE = 1095519306
_JOB_STATUSES = ("queued", "running", "completed", "failed", "cancelled")

_SCHEMA_SQL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS audit_batches (
        batch_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        source_type TEXT NOT NULL,
        mode TEXT NOT NULL,
        artifact_sha256 TEXT,
        total_jobs INTEGER NOT NULL DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        input_root TEXT,
        manifest_key TEXT,
        manifest_sha256 TEXT,
        terminal_jobs INTEGER NOT NULL DEFAULT 0,
        batch_generation INTEGER NOT NULL DEFAULT 1,
        event_seq BIGINT NOT NULL DEFAULT 0,
        completed_at TIMESTAMPTZ,
        use_idempotency BOOLEAN NOT NULL DEFAULT TRUE,
        CONSTRAINT audit_batches_terminal_jobs_check
            CHECK (terminal_jobs >= 0 AND terminal_jobs <= total_jobs)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS audit_jobs (
        job_id TEXT PRIMARY KEY,
        batch_id TEXT NOT NULL,
        audit_unit_id TEXT NOT NULL,
        rule_id TEXT NOT NULL,
        rule_version TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'queued',
        attempt_count INTEGER NOT NULL DEFAULT 0,
        execution_status TEXT,
        label TEXT,
        applicability TEXT,
        reason TEXT,
        error_code TEXT,
        latency_ms DOUBLE PRECISION,
        prompt_tokens INTEGER,
        completion_tokens INTEGER,
        cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
        prediction_json JSONB,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        priority INTEGER NOT NULL DEFAULT 5,
        generation INTEGER NOT NULL DEFAULT 1,
        retry_count INTEGER NOT NULL DEFAULT 0,
        next_retry_at TIMESTAMPTZ,
        dead_lettered BOOLEAN NOT NULL DEFAULT FALSE,
        worker_id TEXT,
        lease_token BIGINT NOT NULL DEFAULT 0,
        lease_expires_at TIMESTAMPTZ,
        artifact_sha256 TEXT,
        task_json JSONB,
        materials_json JSONB,
        started_at TIMESTAMPTZ,
        finished_at TIMESTAMPTZ
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_jobs_batch ON audit_jobs(batch_id)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_status ON audit_jobs(status)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_idem ON audit_jobs(idempotency_key)",
    """
    CREATE TABLE IF NOT EXISTS audit_traces (
        trace_id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        artifact_version TEXT NOT NULL,
        model TEXT NOT NULL,
        call_count INTEGER NOT NULL DEFAULT 0,
        steps_json JSONB,
        trace_json JSONB,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        job_generation INTEGER NOT NULL DEFAULT 1,
        lease_token BIGINT,
        trace_kind TEXT NOT NULL DEFAULT 'execution'
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_trace_execution_per_gen
        ON audit_traces (job_id, job_generation, trace_kind)
        WHERE trace_kind IN ('execution', 'replay')
    """,
    """
    CREATE TABLE IF NOT EXISTS eval_reports (
        eval_id TEXT PRIMARY KEY,
        batch_id TEXT NOT NULL,
        plugin_id TEXT NOT NULL,
        status TEXT NOT NULL,
        metrics_json JSONB,
        diagnostics_count INTEGER NOT NULL DEFAULT 0,
        report_path TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        report_object_key TEXT,
        report_sha256 TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS artifact_releases (
        event_id TEXT PRIMARY KEY,
        action TEXT NOT NULL,
        baseline_sha256 TEXT,
        candidate_sha256 TEXT,
        active_sha256 TEXT,
        loaded_engine TEXT,
        promotion_eligible BOOLEAN,
        gate_report_path TEXT,
        detail_json JSONB,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        release_epoch BIGINT,
        gate_report_object_key TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outbox_events (
        event_id BIGSERIAL PRIMARY KEY,
        message_id UUID NOT NULL UNIQUE,
        event_type TEXT NOT NULL,
        aggregate_id TEXT NOT NULL,
        job_generation INTEGER NOT NULL,
        retry_attempt INTEGER NOT NULL DEFAULT 0,
        exchange_name TEXT NOT NULL,
        routing_key TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 5,
        payload_json JSONB NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        lock_owner TEXT,
        claim_token UUID,
        locked_until TIMESTAMPTZ,
        attempts INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        published_at TIMESTAMPTZ
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_outbox_claimable
        ON outbox_events (available_at, event_id)
        WHERE status = 'pending'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_outbox_expired_lock
        ON outbox_events (locked_until)
        WHERE status = 'publishing'
    """,
    """
    CREATE TABLE IF NOT EXISTS batch_events (
        event_id BIGSERIAL PRIMARY KEY,
        batch_id TEXT NOT NULL,
        batch_generation INTEGER NOT NULL,
        seq BIGINT NOT NULL,
        event_type TEXT NOT NULL,
        job_id TEXT,
        payload_json JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (batch_id, seq)
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_batch_done_per_gen
        ON batch_events (batch_id, batch_generation)
        WHERE event_type = 'batch_done'
    """,
    """
    CREATE TABLE IF NOT EXISTS release_pointer (
        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
        release_epoch BIGINT NOT NULL DEFAULT 1,
        state TEXT NOT NULL DEFAULT 'idle',
        switch_owner TEXT,
        switch_token TEXT,
        switch_locked_until TIMESTAMPTZ,
        baseline_sha256 TEXT NOT NULL DEFAULT '',
        baseline_object_key TEXT,
        active_sha256 TEXT NOT NULL DEFAULT '',
        active_object_key TEXT,
        active_path TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS feedback_runs (
        feedback_id TEXT PRIMARY KEY,
        base_artifact_sha256 TEXT NOT NULL,
        candidate_id TEXT NOT NULL,
        candidate_sha256 TEXT NOT NULL,
        candidate_object_key TEXT,
        action TEXT NOT NULL,
        decisions_json JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    INSERT INTO release_pointer
        (singleton_id, release_epoch, state, baseline_sha256, active_sha256)
    VALUES (1, 1, 'idle', '', '')
    ON CONFLICT (singleton_id) DO NOTHING
    """,
)


def _batch_advisory_key(batch_id: str) -> int:
    digest = hashlib.sha256(f"batch:{batch_id}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _jsonb(value: Any) -> Any:
    if value is None:
        return None
    from psycopg.types.json import Jsonb

    return Jsonb(value)


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
            "+00:00", "Z"
        )
    return str(value)


def _row_scalar(row: Any) -> Any:
    if row is None:
        return None
    if isinstance(row, Mapping):
        return next(iter(row.values()), None)
    try:
        return row[0]
    except (TypeError, KeyError, IndexError):
        return row


def _normalize_row(row: Mapping[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            normalized[key] = _iso(value)
        elif isinstance(value, UUID):
            normalized[key] = str(value)
        else:
            normalized[key] = value
    return normalized


def _claim_uuid(value: Any) -> UUID | None:
    if isinstance(value, UUID):
        return value
    try:
        return UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        return None


def _is_legacy_unleased(job: JobRecord) -> bool:
    return (
        job.worker_id is None
        and job.lease_token == 0
        and job.lease_expires_at is None
    )


def _terminal_payload(job: JobRecord) -> dict[str, Any]:
    if job.status == "cancelled":
        return {
            "type": "job_cancelled",
            "job_id": job.job_id,
            "status": "cancelled",
        }
    if job.status == "failed":
        payload = {
            "type": "job_finished",
            "job_id": job.job_id,
            "status": "failed",
            "dead_lettered": job.dead_lettered,
        }
        if job.error_code is not None:
            payload["error_code"] = job.error_code
        return payload
    return {
        "type": "job_finished",
        "job_id": job.job_id,
        "status": "completed",
        "execution_status": job.execution_status,
        "label": job.label,
        "cache_hit": job.cache_hit,
    }


def _timestamptz(value: Any) -> Any:
    if value is None or isinstance(value, datetime):
        return value
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    return value


def _coerce_batch(batch: BatchRecord | Mapping[str, Any]) -> BatchRecord:
    if isinstance(batch, BatchRecord):
        return batch
    return BatchRecord.model_validate(dict(batch))


def _coerce_job(job: JobRecord | Mapping[str, Any]) -> JobRecord:
    if isinstance(job, JobRecord):
        return job
    return JobRecord.model_validate(dict(job))


def _value_for_field(merged: JobRecord, field: str) -> Any:
    value = getattr(merged, field)
    if field in {"prediction", "task_json", "materials_json"}:
        return _jsonb(value)
    return value


def _pg_assignments(
    merged: JobRecord, fields: Sequence[str]
) -> tuple[list[str], list[Any]]:
    assignments: list[str] = []
    values: list[Any] = []
    for field in fields:
        column = "prediction_json" if field == "prediction" else field
        assignments.append(f"{column} = %s")
        values.append(_value_for_field(merged, field))
    return assignments, values


class PostgresRepository:
    """Authoritative PostgreSQL implementation of :class:`Repository`."""

    def __init__(
        self,
        dsn: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        schema: str | None = None,
        connection_options: str | None = None,
    ) -> None:
        if not isinstance(dsn, str) or not dsn:
            raise ValueError("dsn must be a non-empty PostgreSQL DSN")
        if schema is not None and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
            raise ValueError("schema must be a safe PostgreSQL identifier")
        self._dsn = dsn
        self._min_size = int(min_size)
        self._max_size = int(max_size)
        self._schema = schema
        self._connection_options = connection_options
        self._pool: Any = None
        self._pool_lock = threading.Lock()
        self._migration_lock = threading.Lock()
        self._migrated = False

    @classmethod
    def from_settings(cls, settings: Any) -> "PostgresRepository":
        secret = getattr(settings, "audit_postgres_dsn", None)
        dsn = secret.get_secret_value() if hasattr(secret, "get_secret_value") else secret
        return cls(dsn)

    def close(self) -> None:
        with self._pool_lock:
            pool, self._pool = self._pool, None
            self._migrated = False
        if pool is not None:
            pool.close()

    def migrate(self) -> None:
        """Apply schema migrations once under the PostgreSQL advisory lock."""
        self._ensure_ready()

    def verify_batch_registration(
        self, batch_id: str, *, wait_seconds: float = 5.0
    ) -> bool | None:
        """Wait for the original registration transaction to finish, then check.

        ``create_batch_with_outbox`` takes a transaction-scoped advisory lock
        keyed by ``batch_id``. Taking the same lock in a fresh transaction
        waits until that transaction commits or rolls back, so the following
        ``SELECT`` (in a new snapshot) proves whether the batch exists.
        """
        lock_timeout_ms = max(1, int(float(wait_seconds) * 1000))
        try:
            with self._tx() as conn:
                # Pin READ COMMITTED before any read in this transaction so a
                # connection inheriting REPEATABLE READ cannot freeze an old
                # snapshot while waiting for the registration lock.
                conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                iso_row = conn.execute("SHOW transaction_isolation").fetchone()
                isolation = _row_scalar(iso_row)
                if not isinstance(isolation, str) or isolation.strip().lower() != "read committed":
                    return None
                conn.execute(
                    "SELECT set_config('lock_timeout', %s, true)",
                    (f"{lock_timeout_ms}ms",),
                )
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s)",
                    (_batch_advisory_key(batch_id),),
                )
                row = conn.execute(
                    "SELECT 1 FROM audit_batches WHERE batch_id = %s", (batch_id,)
                ).fetchone()
                return row is not None
        except Exception:
            return None

    def table_names(self) -> set[str]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT table_name FROM information_schema.tables"
                " WHERE table_schema = current_schema()"
            ).fetchall()
        return {row["table_name"] for row in rows}

    def __enter__(self) -> "PostgresRepository":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # -- connection and migration --------------------------------------------

    def _ensure_ready(self) -> Any:
        with self._pool_lock:
            if self._pool is None:
                from psycopg.rows import dict_row
                from psycopg_pool import ConnectionPool

                conn_kwargs: dict[str, Any] = {"row_factory": dict_row}
                options: list[str] = []
                if self._schema is not None:
                    options.append(f"-c search_path={self._schema}")
                if self._connection_options:
                    options.append(self._connection_options)
                if options:
                    conn_kwargs["options"] = " ".join(options)
                self._pool = ConnectionPool(
                    self._dsn,
                    min_size=self._min_size,
                    max_size=self._max_size,
                    open=True,
                    kwargs=conn_kwargs,
                )
            pool = self._pool
        if not self._migrated:
            with self._migration_lock:
                if not self._migrated:
                    self._migrate(pool)
                    self._migrated = True
        return pool

    @staticmethod
    def _migrate(pool: Any) -> None:
        """Apply DDL and the version row in one transaction-scoped lock.

        The transaction-scoped advisory lock releases automatically on commit
        or rollback, so a failed DDL statement cannot leak a session lock back
        into the connection pool.
        """
        with pool.connection() as conn:
            with conn.transaction():
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,)
                )
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS schema_migrations ("
                    "version INTEGER PRIMARY KEY,"
                    " applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
                )
                applied = {
                    int(row["version"])
                    for row in conn.execute(
                        "SELECT version FROM schema_migrations"
                    ).fetchall()
                }
                if 1 not in applied:
                    for statement in _SCHEMA_SQL:
                        conn.execute(statement)
                    conn.execute(
                        "INSERT INTO schema_migrations(version) VALUES (1)"
                    )
                conn.execute(
                    "ALTER TABLE audit_batches"
                    " ADD COLUMN IF NOT EXISTS use_idempotency"
                    " BOOLEAN NOT NULL DEFAULT TRUE"
                )
                conn.execute(
                    "ALTER TABLE release_pointer"
                    " ADD COLUMN IF NOT EXISTS switch_token TEXT"
                )
                conn.execute(
                    "UPDATE release_pointer SET state = 'idle',"
                    " switch_owner = NULL, switch_token = NULL,"
                    " switch_locked_until = NULL, updated_at = clock_timestamp()"
                    " WHERE state = 'switching' AND switch_token IS NULL"
                )
                # Align legacy per-batch event watermarks with persisted
                # batch_events. Each batch row is locked before reading MAX(seq)
                # so a rolling upgrade cannot append concurrently mid-repair.
                batch_ids = [
                    _row_scalar(row)
                    for row in conn.execute(
                        "SELECT batch_id FROM audit_batches ORDER BY batch_id"
                    ).fetchall()
                ]
                for batch_id in batch_ids:
                    conn.execute(
                        "SELECT batch_id FROM audit_batches"
                        " WHERE batch_id = %s FOR UPDATE",
                        (batch_id,),
                    )
                    max_seq = _row_scalar(
                        conn.execute(
                            "SELECT COALESCE(MAX(seq), 0) AS max_seq"
                            " FROM batch_events WHERE batch_id = %s",
                            (batch_id,),
                        ).fetchone()
                    )
                    conn.execute(
                        "UPDATE audit_batches SET event_seq = GREATEST(event_seq, %s)"
                        " WHERE batch_id = %s",
                        (int(max_seq or 0), batch_id),
                    )

    @contextmanager
    def _read(self) -> Iterator[Any]:
        pool = self._ensure_ready()
        with pool.connection() as conn:
            yield conn

    @contextmanager
    def _tx(self) -> Iterator[Any]:
        pool = self._ensure_ready()
        with pool.connection() as conn:
            with conn.transaction():
                yield conn

    # -- row helpers ----------------------------------------------------------

    @staticmethod
    def _require_release_idle(conn: Any) -> ReleasePointerRecord:
        row = conn.execute(
            "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR SHARE"
        ).fetchone()
        if row is None:
            raise ReleaseInProgress("release pointer singleton row is missing")
        pointer = ReleasePointerRecord.from_row(_normalize_row(row))
        if pointer.state != "idle":
            raise ReleaseInProgress(
                f"release pointer is {pointer.state}; refusing mutation"
            )
        if not pointer.active_sha256:
            raise ReleaseInProgress(
                "release pointer has no active artifact; initialize it before "
                "production changes"
            )
        return pointer

    @staticmethod
    def _require_active_artifact(
        pointer: ReleasePointerRecord, artifact_sha256: str | None, label: str
    ) -> None:
        if not artifact_sha256 or artifact_sha256 != pointer.active_sha256:
            raise ReleaseInProgress(
                f"{label} artifact version does not match the active release"
            )

    @staticmethod
    def _insert_batch(conn: Any, record: BatchRecord) -> None:
        conn.execute(
            "INSERT INTO audit_batches("
            "batch_id, name, source_type, mode, artifact_sha256, total_jobs,"
            " created_at, input_root, manifest_key, manifest_sha256, terminal_jobs,"
            " batch_generation, event_seq, completed_at, use_idempotency)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                record.batch_id,
                record.name,
                record.source_type,
                record.mode,
                record.artifact_sha256,
                record.total_jobs,
                record.created_at,
                record.input_root,
                record.manifest_key,
                record.manifest_sha256,
                record.terminal_jobs,
                record.batch_generation,
                record.event_seq,
                record.completed_at,
                bool(record.use_idempotency),
            ),
        )

    @staticmethod
    def _insert_job(conn: Any, record: JobRecord) -> None:
        conn.execute(
            "INSERT INTO audit_jobs("
            "job_id, batch_id, audit_unit_id, rule_id, rule_version,"
            " idempotency_key, status, attempt_count, execution_status, label,"
            " applicability, reason, error_code, latency_ms, prompt_tokens,"
            " completion_tokens, cache_hit, prediction_json, created_at, updated_at,"
            " priority, generation, retry_count, next_retry_at, dead_lettered,"
            " worker_id, lease_token, lease_expires_at, artifact_sha256,"
            " task_json, materials_json, started_at, finished_at)"
            " VALUES ("
            + ", ".join(["%s"] * 33)
            + ")",
            (
                record.job_id,
                record.batch_id,
                record.audit_unit_id,
                record.rule_id,
                record.rule_version,
                record.idempotency_key,
                record.status,
                record.attempt_count,
                record.execution_status,
                record.label,
                record.applicability,
                record.reason,
                record.error_code,
                record.latency_ms,
                record.prompt_tokens,
                record.completion_tokens,
                record.cache_hit,
                _jsonb(record.prediction),
                record.created_at,
                record.updated_at,
                record.priority,
                record.generation,
                record.retry_count,
                record.next_retry_at,
                record.dead_lettered,
                record.worker_id,
                record.lease_token,
                record.lease_expires_at,
                record.artifact_sha256,
                _jsonb(record.task_json),
                _jsonb(record.materials_json),
                record.started_at,
                record.finished_at,
            ),
        )

    def _insert_trace(
        self,
        conn: Any,
        record: TraceRecord,
        *,
        absorb_duplicate_trace_id: bool,
    ) -> None:
        sql = (
            "INSERT INTO audit_traces("
            "trace_id, job_id, artifact_version, model, call_count, steps_json,"
            " trace_json, created_at, job_generation, lease_token, trace_kind)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
        )
        if absorb_duplicate_trace_id:
            sql += " ON CONFLICT (trace_id) DO NOTHING"
        try:
            conn.execute(
                sql,
                (
                    record.trace_id,
                    record.job_id,
                    record.artifact_version,
                    record.model,
                    record.call_count,
                    _jsonb(record.steps),
                    _jsonb(record.trace),
                    record.created_at,
                    record.job_generation,
                    record.lease_token,
                    record.trace_kind,
                ),
            )
        except Exception as exc:
            raise TraceWriteError(
                f"failed to persist trace {record.trace_id}: {exc}"
            ) from exc

    @staticmethod
    def _append_outbox(
        conn: Any,
        event_type: str,
        job: JobRecord,
        *,
        exchange_name: str,
        routing_key: str,
        retry_attempt: int = 0,
        payload: Mapping[str, Any] | None = None,
    ) -> OutboxEvent:
        row = conn.execute(
            "INSERT INTO outbox_events("
            "message_id, event_type, aggregate_id, job_generation, retry_attempt,"
            " exchange_name, routing_key, priority, payload_json, status, attempts)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', 0)"
            " RETURNING *",
            (
                uuid4(),
                event_type,
                job.job_id,
                job.generation,
                retry_attempt,
                exchange_name,
                routing_key,
                job.priority,
                _jsonb(
                    dict(payload)
                    if payload is not None
                    else outbox_payload(job, retry_attempt=retry_attempt)
                ),
            ),
        ).fetchone()
        return OutboxEvent.from_row(_normalize_row(row))

    @staticmethod
    def _append_batch_event(
        conn: Any,
        *,
        batch: BatchRecord,
        seq: int,
        event_type: str,
        job_id: str | None,
        payload: Mapping[str, Any],
    ) -> None:
        conn.execute(
            "INSERT INTO batch_events("
            "batch_id, batch_generation, seq, event_type, job_id, payload_json)"
            " VALUES (%s, %s, %s, %s, %s, %s)",
            (
                batch.batch_id,
                batch.batch_generation,
                seq,
                event_type,
                job_id,
                _jsonb(dict(payload)),
            ),
        )

    def _record_terminal(
        self,
        conn: Any,
        job: JobRecord,
        *,
        payload: Mapping[str, Any],
    ) -> None:
        row = conn.execute(
            "SELECT * FROM audit_batches WHERE batch_id = %s FOR UPDATE",
            (job.batch_id,),
        ).fetchone()
        if row is None:
            return
        batch = BatchRecord.from_row(_normalize_row(row))
        if batch.total_jobs <= 0:
            return
        terminal_jobs = batch.terminal_jobs + 1
        if terminal_jobs > batch.total_jobs:
            raise ValueError(
                f"terminal_jobs would exceed total_jobs for batch {batch.batch_id}"
            )
        seq = batch.event_seq + 1
        event_payload = dict(payload)
        event_payload.setdefault("type", "job_finished")
        event_payload.setdefault("job_id", job.job_id)
        self._append_batch_event(
            conn,
            batch=batch,
            seq=seq,
            event_type=str(event_payload["type"]),
            job_id=job.job_id,
            payload=event_payload,
        )
        completed_at_sql = "completed_at"
        if terminal_jobs == batch.total_jobs:
            seq += 1
            self._append_batch_event(
                conn,
                batch=batch,
                seq=seq,
                event_type="batch_done",
                job_id=None,
                payload={
                    "type": "batch_done",
                    "batch_id": batch.batch_id,
                    "batch_generation": batch.batch_generation,
                },
            )
            completed_at_sql = "clock_timestamp()"
        conn.execute(
            f"UPDATE audit_batches SET terminal_jobs = %s, event_seq = %s,"
            f" completed_at = {completed_at_sql} WHERE batch_id = %s",
            (terminal_jobs, seq, batch.batch_id),
        )

    def _maybe_record_terminal(
        self,
        conn: Any,
        previous_status: str,
        job: JobRecord,
    ) -> None:
        if previous_status in {"completed", "failed", "cancelled"}:
            return
        if job.status not in {"completed", "failed", "cancelled"}:
            return
        self._record_terminal(conn, job, payload=_terminal_payload(job))

    @staticmethod
    def _fenced_job(
        conn: Any,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
    ) -> JobRecord | None:
        row = conn.execute(
            "SELECT *, clock_timestamp() AS _now FROM audit_jobs"
            " WHERE job_id = %s FOR UPDATE",
            (job_id,),
        ).fetchone()
        if row is None:
            return None
        now = row.pop("_now")
        lease_expires = row.get("lease_expires_at")
        current = JobRecord.from_row(_normalize_row(row))
        if (
            current.status != "running"
            or current.worker_id != worker_id
            or current.lease_token != lease_token
        ):
            return None
        if current.generation != generation:
            return None
        if lease_expires is None or lease_expires <= now:
            return None
        return current

    # -- batches and jobs -----------------------------------------------------

    def create_batch(
        self,
        *,
        batch_id: str,
        name: str,
        source_type: str,
        mode: RunMode,
        artifact_sha256: str | None = None,
        total_jobs: int = 0,
        input_root: str | None = None,
        manifest_key: str | None = None,
        manifest_sha256: str | None = None,
        terminal_jobs: int = 0,
        batch_generation: int = 1,
        event_seq: int = 0,
        completed_at: str | None = None,
        use_idempotency: bool = True,
    ) -> BatchRecord:
        record = BatchRecord(
            batch_id=batch_id,
            name=name,
            source_type=source_type,
            mode=mode,
            artifact_sha256=artifact_sha256,
            total_jobs=total_jobs,
            created_at=utc_now(),
            input_root=input_root,
            manifest_key=manifest_key,
            manifest_sha256=manifest_sha256,
            terminal_jobs=terminal_jobs,
            batch_generation=batch_generation,
            event_seq=event_seq,
            completed_at=completed_at,
            use_idempotency=use_idempotency,
        )
        with self._tx() as conn:
            self._insert_batch(conn, record)
        return record

    def get_batch(self, batch_id: str) -> BatchRecord:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM audit_batches WHERE batch_id = %s", (batch_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"batch not found: {batch_id}")
        return BatchRecord.from_row(_normalize_row(row))

    def list_batches(self, limit: int = 200) -> list[BatchRecord]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_batches"
                " ORDER BY created_at DESC, batch_id DESC LIMIT %s",
                (limit,),
            ).fetchall()
        return [BatchRecord.from_row(_normalize_row(row)) for row in rows]

    def create_job(
        self,
        *,
        job_id: str,
        batch_id: str,
        audit_unit_id: str,
        rule_id: str,
        rule_version: str,
        idempotency_key: str,
        status: JobStatus = "queued",
        attempt_count: int = 0,
        execution_status: ExecutionStatus | None = None,
        label: VerdictLabel | None = None,
        applicability: Applicability | None = None,
        reason: str | None = None,
        error_code: str | None = None,
        latency_ms: float | None = None,
        prompt_tokens: int | None = None,
        completion_tokens: int | None = None,
        cache_hit: bool = False,
        prediction: dict[str, Any] | None = None,
        priority: int = 5,
        generation: int = 1,
        retry_count: int = 0,
        next_retry_at: str | None = None,
        dead_lettered: bool = False,
        worker_id: str | None = None,
        lease_token: int = 0,
        lease_expires_at: str | None = None,
        artifact_sha256: str | None = None,
        task_json: dict[str, Any] | None = None,
        materials_json: list[dict[str, Any]] | None = None,
        started_at: str | None = None,
        finished_at: str | None = None,
    ) -> JobRecord:
        now = utc_now()
        record = JobRecord(
            job_id=job_id,
            batch_id=batch_id,
            audit_unit_id=audit_unit_id,
            rule_id=rule_id,
            rule_version=rule_version,
            idempotency_key=idempotency_key,
            status=status,
            attempt_count=attempt_count,
            execution_status=execution_status,
            label=label,
            applicability=applicability,
            reason=reason,
            error_code=error_code,
            latency_ms=latency_ms,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cache_hit=cache_hit,
            prediction=prediction,
            created_at=now,
            updated_at=now,
            priority=priority,
            generation=generation,
            retry_count=retry_count,
            next_retry_at=next_retry_at,
            dead_lettered=dead_lettered,
            worker_id=worker_id,
            lease_token=lease_token,
            lease_expires_at=lease_expires_at,
            artifact_sha256=artifact_sha256,
            task_json=task_json,
            materials_json=materials_json,
            started_at=started_at,
            finished_at=finished_at,
        )
        with self._tx() as conn:
            self._insert_job(conn, record)
        return record

    def get_job(self, job_id: str) -> JobRecord:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s", (job_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"job not found: {job_id}")
        return JobRecord.from_row(_normalize_row(row))

    def list_jobs(
        self,
        *,
        batch_id: str | None = None,
        status: JobStatus | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> list[JobRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if batch_id is not None:
            clauses.append("batch_id = %s")
            params.append(batch_id)
        if status is not None:
            clauses.append("status = %s")
            params.append(status)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])
        with self._read() as conn:
            rows = conn.execute(
                f"SELECT * FROM audit_jobs{where}"
                " ORDER BY created_at ASC, job_id ASC LIMIT %s OFFSET %s",
                params,
            ).fetchall()
        return [JobRecord.from_row(_normalize_row(row)) for row in rows]

    def count_by_status(self, batch_id: str | None = None) -> dict[str, int]:
        counts = {status: 0 for status in _JOB_STATUSES}
        with self._read() as conn:
            if batch_id is None:
                rows = conn.execute(
                    "SELECT status, COUNT(*) AS count FROM audit_jobs GROUP BY status"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT status, COUNT(*) AS count FROM audit_jobs"
                    " WHERE batch_id = %s GROUP BY status",
                    (batch_id,),
                ).fetchall()
        for row in rows:
            if row["status"] in counts:
                counts[row["status"]] = int(row["count"])
        return counts

    def update_job(self, job_id: str, **changes: Any) -> JobRecord:
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if not changes:
            return self.get_job(job_id)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"job not found: {job_id}")
            current = JobRecord.from_row(_normalize_row(row))
            if not _is_legacy_unleased(current):
                raise ValueError(
                    "leased jobs must be mutated through fencing repository methods"
                )
            merged = JobRecord.model_validate(
                {**current.model_dump(), **changes, "updated_at": utc_now()}
            )
            assignments, values = _pg_assignments(merged, list(changes))
            values.append(job_id)
            updated = conn.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)},"
                " updated_at = clock_timestamp() WHERE job_id = %s RETURNING *",
                values,
            ).fetchone()
            updated_record = JobRecord.from_row(_normalize_row(updated))
        return updated_record

    @staticmethod
    def _validate_transition(
        expected_status: str | tuple[str, ...], changes: Mapping[str, Any]
    ) -> tuple[str, ...]:
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if not changes:
            raise ValueError("transition_job requires at least one change")
        expected = (
            (expected_status,)
            if isinstance(expected_status, str)
            else tuple(expected_status)
        )
        if not expected:
            raise ValueError("transition_job requires an expected status")
        return expected

    def transition_job(
        self,
        job_id: str,
        *,
        expected_status: str | tuple[str, ...],
        **changes: Any,
    ) -> JobRecord | None:
        expected = self._validate_transition(expected_status, changes)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(_normalize_row(row))
            if not _is_legacy_unleased(current):
                return None
            if current.status not in expected:
                return None
            merged = JobRecord.model_validate(
                {**current.model_dump(), **changes, "updated_at": utc_now()}
            )
            assignments, values = _pg_assignments(merged, list(changes))
            placeholders = ", ".join(["%s"] * len(expected))
            values.extend([job_id, *expected])
            updated = conn.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)},"
                " updated_at = clock_timestamp()"
                f" WHERE job_id = %s AND status IN ({placeholders}) RETURNING *",
                values,
            ).fetchone()
            if updated is None:
                return None
            record = JobRecord.from_row(_normalize_row(updated))
        return record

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
    ) -> JobRecord | None:
        expected = self._validate_transition(expected_status, changes)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(_normalize_row(row))
            if not _is_legacy_unleased(current):
                return None
            if current.status not in expected:
                return None
            merged = JobRecord.model_validate(
                {**current.model_dump(), **changes, "updated_at": utc_now()}
            )
            assignments, values = _pg_assignments(merged, list(changes))
            placeholders = ", ".join(["%s"] * len(expected))
            values.extend([job_id, *expected])
            updated = conn.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)},"
                " updated_at = clock_timestamp()"
                f" WHERE job_id = %s AND status IN ({placeholders}) RETURNING *",
                values,
            ).fetchone()
            if updated is None:
                return None
            updated_record = JobRecord.from_row(_normalize_row(updated))
            record = TraceRecord(
                trace_id=trace_id,
                job_id=job_id,
                artifact_version=artifact_version,
                model=model,
                call_count=call_count,
                steps=steps or [],
                trace=trace or {},
                created_at=utc_now(),
                job_generation=updated_record.generation,
                lease_token=updated_record.lease_token,
                trace_kind="execution",
            )
            self._insert_trace(
                conn,
                record,
                absorb_duplicate_trace_id=absorb_duplicate_trace_id,
            )
        return updated_record

    def find_reusable_job(self, idempotency_key: str) -> JobRecord | None:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM audit_jobs"
                " WHERE idempotency_key = %s AND status = 'completed'"
                " AND execution_status = 'completed'"
                " ORDER BY updated_at DESC, job_id DESC LIMIT 1",
                (idempotency_key,),
            ).fetchone()
        return None if row is None else JobRecord.from_row(_normalize_row(row))

    # -- traces, evaluations and release events -------------------------------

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
        job_generation: int = 1,
        lease_token: int | None = None,
        trace_kind: str = "execution",
    ) -> TraceRecord:
        record = TraceRecord(
            trace_id=trace_id,
            job_id=job_id,
            artifact_version=artifact_version,
            model=model,
            call_count=call_count,
            steps=steps or [],
            trace=trace or {},
            created_at=utc_now(),
            job_generation=job_generation,
            lease_token=lease_token,
            trace_kind=trace_kind,
        )
        with self._tx() as conn:
            self._insert_trace(conn, record, absorb_duplicate_trace_id=False)
        return record

    def get_trace_for_job(self, job_id: str) -> TraceRecord | None:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM audit_traces WHERE job_id = %s"
                " ORDER BY created_at DESC, trace_id DESC LIMIT 1",
                (job_id,),
            ).fetchone()
        return None if row is None else TraceRecord.from_row(_normalize_row(row))

    def list_traces_for_job(self, job_id: str) -> list[TraceRecord]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_traces WHERE job_id = %s"
                " ORDER BY created_at ASC, trace_id ASC",
                (job_id,),
            ).fetchall()
        return [TraceRecord.from_row(_normalize_row(row)) for row in rows]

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
        report_object_key: str | None = None,
        report_sha256: str | None = None,
    ) -> EvalReportRecord:
        record = EvalReportRecord(
            eval_id=eval_id,
            batch_id=batch_id,
            plugin_id=plugin_id,
            status=status,
            metrics=metrics or {},
            diagnostics_count=diagnostics_count,
            report_path=report_path,
            created_at=utc_now(),
            report_object_key=report_object_key,
            report_sha256=report_sha256,
        )
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO eval_reports("
                "eval_id, batch_id, plugin_id, status, metrics_json,"
                " diagnostics_count, report_path, created_at, report_object_key,"
                " report_sha256) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    record.eval_id,
                    record.batch_id,
                    record.plugin_id,
                    record.status,
                    _jsonb(record.metrics),
                    record.diagnostics_count,
                    record.report_path,
                    record.created_at,
                    record.report_object_key,
                    record.report_sha256,
                ),
            )
        return record

    def get_eval_report(self, eval_id: str) -> EvalReportRecord:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM eval_reports WHERE eval_id = %s", (eval_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"eval report not found: {eval_id}")
        return EvalReportRecord.from_row(_normalize_row(row))

    def list_eval_reports(self, batch_id: str | None = None) -> list[EvalReportRecord]:
        with self._read() as conn:
            if batch_id is None:
                rows = conn.execute(
                    "SELECT * FROM eval_reports"
                    " ORDER BY created_at DESC, eval_id DESC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM eval_reports WHERE batch_id = %s"
                    " ORDER BY created_at DESC, eval_id DESC",
                    (batch_id,),
                ).fetchall()
        return [EvalReportRecord.from_row(_normalize_row(row)) for row in rows]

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
        release_epoch: int | None = None,
        gate_report_object_key: str | None = None,
    ) -> ReleaseEventRecord:
        record = ReleaseEventRecord(
            event_id=event_id,
            action=action,
            baseline_sha256=baseline_sha256,
            candidate_sha256=candidate_sha256,
            active_sha256=active_sha256,
            loaded_engine=loaded_engine,
            promotion_eligible=promotion_eligible,
            gate_report_path=gate_report_path,
            detail=detail or {},
            created_at=utc_now(),
            release_epoch=release_epoch,
            gate_report_object_key=gate_report_object_key,
        )
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO artifact_releases("
                "event_id, action, baseline_sha256, candidate_sha256, active_sha256,"
                " loaded_engine, promotion_eligible, gate_report_path, detail_json,"
                " created_at, release_epoch, gate_report_object_key)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    record.event_id,
                    record.action,
                    record.baseline_sha256,
                    record.candidate_sha256,
                    record.active_sha256,
                    record.loaded_engine,
                    record.promotion_eligible,
                    record.gate_report_path,
                    _jsonb(record.detail),
                    record.created_at,
                    record.release_epoch,
                    record.gate_report_object_key,
                ),
            )
        return record

    def list_release_events(self, limit: int = 100) -> list[ReleaseEventRecord]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM artifact_releases"
                " ORDER BY created_at DESC, event_id DESC LIMIT %s",
                (limit,),
            ).fetchall()
        return [ReleaseEventRecord.from_row(_normalize_row(row)) for row in rows]

    # -- distributed scheduling contract --------------------------------------

    def initialize_release_pointer(
        self,
        active_sha256: str,
        *,
        active_object_key: str | None = None,
        active_path: str | None = None,
        baseline_sha256: str | None = None,
        baseline_object_key: str | None = None,
    ) -> ReleasePointerRecord:
        if not active_sha256:
            raise ValueError("active_sha256 is required")
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR UPDATE"
            ).fetchone()
            if row is None:
                inserted = conn.execute(
                    "INSERT INTO release_pointer("
                    "singleton_id, release_epoch, state, baseline_sha256,"
                    " baseline_object_key, active_sha256, active_object_key,"
                    " active_path, updated_at)"
                    " VALUES (1, 1, 'idle', %s, %s, %s, %s, %s, clock_timestamp())"
                    " RETURNING *",
                    (
                        baseline_sha256 or active_sha256,
                        baseline_object_key,
                        active_sha256,
                        active_object_key,
                        active_path,
                    ),
                ).fetchone()
                return ReleasePointerRecord.from_row(_normalize_row(inserted))
            pointer = ReleasePointerRecord.from_row(_normalize_row(row))
            if pointer.state != "idle":
                raise ReleaseInProgress(
                    f"release pointer is {pointer.state}; cannot initialize"
                )
            if pointer.active_sha256:
                if pointer.active_sha256 == active_sha256:
                    return pointer
                raise ReleaseInProgress(
                    "release pointer is already initialized with another artifact"
                )
            updated = conn.execute(
                "UPDATE release_pointer SET baseline_sha256 = %s,"
                " baseline_object_key = %s, active_sha256 = %s,"
                " active_object_key = %s, active_path = %s,"
                " updated_at = clock_timestamp()"
                " WHERE singleton_id = 1 RETURNING *",
                (
                    baseline_sha256 or active_sha256,
                    baseline_object_key,
                    active_sha256,
                    active_object_key,
                    active_path,
                ),
            ).fetchone()
        return ReleasePointerRecord.from_row(_normalize_row(updated))

    def create_batch_with_outbox(
        self,
        batch: BatchRecord | Mapping[str, Any],
        jobs: Sequence[JobRecord | Mapping[str, Any]],
        *,
        priority: int = 5,
        enqueue_outbox: bool = True,
    ) -> None:
        batch_record = _coerce_batch(batch)
        job_records = [
            _coerce_job(job).model_copy(update={"priority": priority}) for job in jobs
        ]
        with self._tx() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (_batch_advisory_key(batch_record.batch_id),),
            )
            pointer = self._require_release_idle(conn)
            self._require_active_artifact(
                pointer, batch_record.artifact_sha256, "batch"
            )
            for job in job_records:
                self._require_active_artifact(
                    pointer, job.artifact_sha256, f"job {job.job_id}"
                )
            self._insert_batch(conn, batch_record)
            for job in job_records:
                self._insert_job(conn, job)
                if enqueue_outbox:
                    self._append_outbox(
                        conn,
                        "job.enqueued",
                        job,
                        exchange_name="audit.direct",
                        routing_key="job.run",
                    )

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
    ) -> LeaseResult | None:
        del redelivered  # observability only; authoritative expiry is mandatory
        if not worker_id:
            raise ValueError("worker_id must be non-empty")
        if float(lease_seconds) < 0:
            raise ValueError("lease_seconds must be >= 0")
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            if (
                expected_release_epoch is not None
                and pointer.release_epoch != expected_release_epoch
            ):
                return None
            if (
                expected_active_sha256 is not None
                and pointer.active_sha256 != expected_active_sha256
            ):
                return None
            row = conn.execute(
                "SELECT *, clock_timestamp() AS _now FROM audit_jobs"
                " WHERE job_id = %s FOR UPDATE",
                (job_id,),
            ).fetchone()
            if row is None:
                return None
            now = row.pop("_now")
            lease_expires = row.get("lease_expires_at")
            next_retry_raw = row.get("next_retry_at")
            current = JobRecord.from_row(_normalize_row(row))
            if current.artifact_sha256 != pointer.active_sha256:
                return None
            if (
                expected_generation is not None
                and current.generation != expected_generation
            ):
                return None
            if (
                expected_retry_attempt is not None
                and current.retry_count != expected_retry_attempt
            ):
                return None
            was_recovered = current.status == "running"
            if current.status == "queued":
                if next_retry_raw is not None and _timestamptz(next_retry_raw) > now:
                    return None
            elif current.status == "running":
                if lease_expires is None or _timestamptz(lease_expires) > now:
                    return None
            else:
                return None
            new_token = current.lease_token + 1
            updated = conn.execute(
                "UPDATE audit_jobs SET status = 'running', worker_id = %s,"
                " lease_token = %s,"
                " lease_expires_at = clock_timestamp() + make_interval(secs => %s),"
                " next_retry_at = NULL, attempt_count = attempt_count + 1,"
                " started_at = clock_timestamp(), finished_at = NULL,"
                " updated_at = clock_timestamp()"
                " WHERE job_id = %s AND status = %s AND generation = %s"
                " AND retry_count = %s AND lease_token = %s"
                " AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp())"
                " RETURNING *",
                (
                    worker_id,
                    new_token,
                    float(lease_seconds),
                    job_id,
                    current.status,
                    current.generation,
                    current.retry_count,
                    current.lease_token,
                ),
            ).fetchone()
            if updated is None:
                return None
            record = JobRecord.from_row(_normalize_row(updated))
        return LeaseResult(
            job_id=record.job_id,
            batch_id=record.batch_id,
            worker_id=worker_id,
            lease_token=new_token,
            generation=record.generation,
            lease_expires_at=_iso(record.lease_expires_at) or "",
            was_recovered=was_recovered,
            job=record,
            release_epoch=pointer.release_epoch,
            active_sha256=pointer.active_sha256,
        )

    def renew_job_lease(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
        lease_seconds: float,
    ) -> bool:
        if float(lease_seconds) < 0:
            raise ValueError("lease_seconds must be >= 0")
        with self._tx() as conn:
            # Acquire the row lock first so the authoritative clock predicate
            # is evaluated after any wait, never using a pre-wait timestamp.
            locked = conn.execute(
                "SELECT job_id FROM audit_jobs WHERE job_id = %s FOR UPDATE",
                (job_id,),
            ).fetchone()
            if locked is None:
                return False
            row = conn.execute(
                "UPDATE audit_jobs SET"
                " lease_expires_at = clock_timestamp() + make_interval(secs => %s),"
                " updated_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'running' AND worker_id = %s"
                " AND lease_token = %s AND generation = %s"
                " AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at > clock_timestamp()"
                " RETURNING job_id",
                (
                    float(lease_seconds),
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                ),
            ).fetchone()
            return row is not None

    def complete_job_with_lease(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
        trace_id: str,
        artifact_version: str,
        model: str,
        call_count: int = 0,
        steps: list[dict[str, Any]] | None = None,
        trace: dict[str, Any] | None = None,
        absorb_duplicate_trace_id: bool = True,
        trace_kind: str = "execution",
        **changes: Any,
    ) -> JobRecord | None:
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if "status" in changes and changes["status"] != "completed":
            raise ValueError("complete_job_with_lease always transitions to completed")
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            current = self._fenced_job(
                conn,
                job_id,
                worker_id=worker_id,
                lease_token=lease_token,
                generation=generation,
            )
            if current is None:
                return None
            self._require_active_artifact(
                pointer, current.artifact_sha256, f"job {job_id}"
            )
            merged_changes = {
                key: value for key, value in changes.items() if key != "status"
            }
            merged = JobRecord.model_validate(
                {
                    **current.model_dump(),
                    **merged_changes,
                    "status": "completed",
                    "updated_at": utc_now(),
                    "finished_at": utc_now(),
                }
            )
            assignments, values = _pg_assignments(
                merged, ["status", *merged_changes]
            )
            values.extend([job_id, worker_id, lease_token, generation])
            updated_row = conn.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)},"
                " updated_at = clock_timestamp(), finished_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'running' AND worker_id = %s"
                " AND lease_token = %s AND generation = %s"
                " AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at > clock_timestamp()"
                " RETURNING *",
                values,
            ).fetchone()
            if updated_row is None:
                return None
            updated = JobRecord.from_row(_normalize_row(updated_row))
            trace_record = TraceRecord(
                trace_id=trace_id,
                job_id=job_id,
                artifact_version=artifact_version,
                model=model,
                call_count=call_count,
                steps=steps or [],
                trace=trace or {},
                created_at=utc_now(),
                job_generation=updated.generation,
                lease_token=lease_token,
                trace_kind=trace_kind,
            )
            self._insert_trace(
                conn,
                trace_record,
                absorb_duplicate_trace_id=absorb_duplicate_trace_id,
            )
            self._maybe_record_terminal(conn, current.status, updated)
        return updated

    def reuse_job_with_trace(
        self,
        job_id: str,
        *,
        expected_generation: int,
        expected_retry_count: int,
        trace_id: str,
        artifact_version: str,
        model: str,
        call_count: int = 0,
        steps: list[dict[str, Any]] | None = None,
        trace: dict[str, Any] | None = None,
        absorb_duplicate_trace_id: bool = False,
        trace_kind: str = "replay",
        expected_status: str | tuple[str, ...] = "queued",
        **changes: Any,
    ) -> JobRecord | None:
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if "status" in changes and changes["status"] != "completed":
            raise ValueError("reuse_job_with_trace always transitions to completed")
        expected = (
            (expected_status,)
            if isinstance(expected_status, str)
            else tuple(expected_status)
        )
        if expected != ("queued",):
            raise ValueError("reuse_job_with_trace only allows queued jobs")
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(_normalize_row(row))
            if (
                current.status != "queued"
                or current.generation != expected_generation
                or current.retry_count != expected_retry_count
                or current.worker_id is not None
                or current.lease_expires_at is not None
            ):
                return None
            self._require_active_artifact(
                pointer, current.artifact_sha256, f"job {job_id}"
            )
            merged_changes = {
                key: value for key, value in changes.items() if key != "status"
            }
            merged = JobRecord.model_validate(
                {
                    **current.model_dump(),
                    **merged_changes,
                    "status": "completed",
                    "updated_at": utc_now(),
                    "finished_at": utc_now(),
                }
            )
            assignments, values = _pg_assignments(
                merged, ["status", *merged_changes]
            )
            values.extend([job_id, expected_generation, expected_retry_count])
            updated_row = conn.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)},"
                " updated_at = clock_timestamp(), finished_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'queued'"
                " AND generation = %s AND retry_count = %s"
                " AND worker_id IS NULL AND lease_expires_at IS NULL"
                " RETURNING *",
                values,
            ).fetchone()
            if updated_row is None:
                return None
            updated = JobRecord.from_row(_normalize_row(updated_row))
            trace_record = TraceRecord(
                trace_id=trace_id,
                job_id=job_id,
                artifact_version=artifact_version,
                model=model,
                call_count=call_count,
                steps=steps or [],
                trace=trace or {},
                created_at=utc_now(),
                job_generation=updated.generation,
                lease_token=current.lease_token,
                trace_kind=trace_kind,
            )
            self._insert_trace(
                conn,
                trace_record,
                absorb_duplicate_trace_id=absorb_duplicate_trace_id,
            )
            self._maybe_record_terminal(conn, current.status, updated)
        return updated

    def cancel_job(
        self, job_id: str, *, expected_generation: int | None = None
    ) -> JobRecord | None:
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(_normalize_row(row))
            if current.status != "queued":
                return None
            if (
                expected_generation is not None
                and current.generation != expected_generation
            ):
                return None
            self._require_active_artifact(
                pointer, current.artifact_sha256, f"job {job_id}"
            )
            updated_row = conn.execute(
                "UPDATE audit_jobs SET status = 'cancelled',"
                " finished_at = clock_timestamp(), updated_at = clock_timestamp(),"
                " next_retry_at = NULL, worker_id = NULL, lease_expires_at = NULL"
                " WHERE job_id = %s AND status = 'queued' AND generation = %s"
                " AND retry_count = %s RETURNING *",
                (job_id, current.generation, current.retry_count),
            ).fetchone()
            if updated_row is None:
                return None
            updated = JobRecord.from_row(_normalize_row(updated_row))
            self._maybe_record_terminal(conn, current.status, updated)
        return updated

    def schedule_job_retry_with_outbox(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
        error: str,
        max_retries: int | None = None,
    ) -> JobRecord | None:
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            current = self._fenced_job(
                conn,
                job_id,
                worker_id=worker_id,
                lease_token=lease_token,
                generation=generation,
            )
            if current is None:
                return None
            self._require_active_artifact(
                pointer, current.artifact_sha256, f"job {job_id}"
            )
            if max_retries is not None and current.retry_count >= max_retries:
                return None
            retry_count = current.retry_count + 1
            delay = 2 if retry_count == 1 else 4 if retry_count == 2 else 8
            updated_row = conn.execute(
                "UPDATE audit_jobs SET status = 'queued', retry_count = %s,"
                " next_retry_at = clock_timestamp() + make_interval(secs => %s),"
                " execution_status = NULL, label = NULL, applicability = NULL,"
                " reason = NULL, error_code = NULL, latency_ms = NULL,"
                " prompt_tokens = NULL, completion_tokens = NULL, cache_hit = FALSE,"
                " prediction_json = NULL, worker_id = NULL,"
                " lease_expires_at = NULL, started_at = NULL, finished_at = NULL,"
                " updated_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'running' AND worker_id = %s"
                " AND lease_token = %s AND generation = %s"
                " AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at > clock_timestamp()"
                " RETURNING *",
                (
                    retry_count,
                    delay,
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                ),
            ).fetchone()
            if updated_row is None:
                return None
            updated = JobRecord.from_row(_normalize_row(updated_row))
            self._append_outbox(
                conn,
                "job.retry",
                updated,
                exchange_name="audit.retry.exchange",
                routing_key=f"job.retry.{delay}s",
                retry_attempt=retry_count,
                payload=outbox_payload(
                    updated,
                    retry_attempt=retry_count,
                    next_retry_at=_iso(updated.next_retry_at),
                    error=error,
                ),
            )
        return updated

    def dead_letter_job_with_outbox(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
        error: str,
        error_code: str = "infra_error",
        trace_id: str | None = None,
        artifact_version: str | None = None,
        model: str | None = None,
        call_count: int = 0,
        steps: list[dict[str, Any]] | None = None,
        trace: dict[str, Any] | None = None,
    ) -> JobRecord | None:
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            current = self._fenced_job(
                conn,
                job_id,
                worker_id=worker_id,
                lease_token=lease_token,
                generation=generation,
            )
            if current is None:
                return None
            self._require_active_artifact(
                pointer, current.artifact_sha256, f"job {job_id}"
            )
            updated_row = conn.execute(
                "UPDATE audit_jobs SET status = 'failed', dead_lettered = TRUE,"
                " execution_status = NULL, label = NULL, applicability = NULL,"
                " reason = %s, error_code = %s, latency_ms = NULL,"
                " prompt_tokens = NULL, completion_tokens = NULL, cache_hit = FALSE,"
                " prediction_json = NULL, next_retry_at = NULL,"
                " lease_expires_at = NULL, finished_at = clock_timestamp(),"
                " updated_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'running' AND worker_id = %s"
                " AND lease_token = %s AND generation = %s"
                " AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at > clock_timestamp()"
                " RETURNING *",
                (
                    error[:500],
                    error_code,
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                ),
            ).fetchone()
            if updated_row is None:
                return None
            updated = JobRecord.from_row(_normalize_row(updated_row))
            if trace_id is not None:
                trace_record = TraceRecord(
                    trace_id=trace_id,
                    job_id=job_id,
                    artifact_version=artifact_version or "unknown",
                    model=model or "unknown",
                    call_count=call_count,
                    steps=steps or [],
                    trace=trace or {},
                    created_at=utc_now(),
                    job_generation=updated.generation,
                    lease_token=lease_token,
                    trace_kind="dead_letter",
                )
                self._insert_trace(
                    conn, trace_record, absorb_duplicate_trace_id=False
                )
            self._append_outbox(
                conn,
                "job.dlq",
                updated,
                exchange_name="audit.dlx",
                routing_key="job.dlq",
                retry_attempt=updated.retry_count,
                payload=outbox_payload(
                    updated,
                    retry_attempt=updated.retry_count,
                    error=error,
                    error_code=error_code,
                ),
            )
            self._maybe_record_terminal(conn, current.status, updated)
        return updated

    def claim_outbox_events(
        self, limit: int, *, lock_owner: str, lease_seconds: float
    ) -> list[OutboxEvent]:
        if limit < 1:
            return []
        if float(lease_seconds) < 0:
            raise ValueError("lease_seconds must be >= 0")
        claim_token = uuid4()
        with self._tx() as conn:
            rows = conn.execute(
                "WITH candidates AS ("
                " SELECT event_id FROM outbox_events"
                " WHERE status = 'pending' AND available_at <= clock_timestamp()"
                " ORDER BY available_at, event_id"
                " FOR UPDATE SKIP LOCKED LIMIT %s"
                ")"
                " UPDATE outbox_events AS o"
                " SET status = 'publishing', lock_owner = %s, claim_token = %s,"
                " locked_until = clock_timestamp() + make_interval(secs => %s),"
                " attempts = o.attempts + 1"
                " FROM candidates AS c"
                " WHERE o.event_id = c.event_id"
                " RETURNING o.*",
                (
                    int(limit),
                    lock_owner,
                    claim_token,
                    float(lease_seconds),
                ),
            ).fetchall()
        events = [
            OutboxEvent.from_row(_normalize_row(row)) for row in rows
        ]
        events.sort(key=lambda event: event.event_id)
        return events

    def mark_outbox_published(self, event_id: int, *, claim_token: str) -> bool:
        token = _claim_uuid(claim_token)
        if token is None:
            return False
        with self._tx() as conn:
            row = conn.execute(
                "UPDATE outbox_events SET status = 'published',"
                " published_at = clock_timestamp(), lock_owner = NULL,"
                " claim_token = NULL, locked_until = NULL"
                " WHERE event_id = %s AND status = 'publishing'"
                " AND claim_token = %s RETURNING event_id",
                (int(event_id), token),
            ).fetchone()
            return row is not None

    def mark_outbox_retry(
        self,
        event_id: int,
        *,
        claim_token: str,
        error: str,
        next_available_at: Any,
        max_attempts: int,
    ) -> str:
        token = _claim_uuid(claim_token)
        if token is None:
            return "stale"
        with self._tx() as conn:
            row = conn.execute(
                "SELECT attempts FROM outbox_events"
                " WHERE event_id = %s AND status = 'publishing'"
                " AND claim_token = %s FOR UPDATE",
                (int(event_id), token),
            ).fetchone()
            if row is None:
                return "stale"
            if int(row["attempts"]) >= int(max_attempts):
                conn.execute(
                    "UPDATE outbox_events SET status = 'failed', last_error = %s,"
                    " lock_owner = NULL, claim_token = NULL, locked_until = NULL"
                    " WHERE event_id = %s AND claim_token = %s",
                    (error[:1000], int(event_id), token),
                )
                return "failed"
            conn.execute(
                "UPDATE outbox_events SET status = 'pending',"
                " last_error = %s, available_at = %s, lock_owner = NULL,"
                " claim_token = NULL, locked_until = NULL"
                " WHERE event_id = %s AND claim_token = %s",
                (
                    error[:1000],
                    _timestamptz(next_available_at),
                    int(event_id),
                    token,
                ),
            )
            return "pending"

    def requeue_expired_outbox(self, limit: int = 100) -> int:
        with self._tx() as conn:
            rows = conn.execute(
                "WITH expired AS ("
                " SELECT event_id FROM outbox_events"
                " WHERE status = 'publishing' AND locked_until IS NOT NULL"
                " AND locked_until <= clock_timestamp()"
                " ORDER BY event_id FOR UPDATE SKIP LOCKED LIMIT %s"
                ")"
                " UPDATE outbox_events AS o"
                " SET status = 'pending', lock_owner = NULL, claim_token = NULL,"
                " locked_until = NULL"
                " FROM expired AS e WHERE o.event_id = e.event_id"
                " RETURNING o.event_id",
                (int(limit),),
            ).fetchall()
            return len(rows)

    def list_batch_events_after(
        self, batch_id: str, after_seq: int, limit: int = 200
    ) -> list[BatchEvent]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM batch_events"
                " WHERE batch_id = %s AND seq > %s ORDER BY seq ASC LIMIT %s",
                (batch_id, int(after_seq), int(limit)),
            ).fetchall()
        return [BatchEvent.from_row(_normalize_row(row)) for row in rows]

    def batch_stream_snapshot(
        self, batch_id: str, *, job_limit: int = 100000
    ) -> tuple[BatchRecord, list[JobRecord], int]:
        with self._read() as conn:
            batch_row = conn.execute(
                "SELECT * FROM audit_batches WHERE batch_id = %s", (batch_id,)
            ).fetchone()
            if batch_row is None:
                raise KeyError(f"batch not found: {batch_id}")
            job_rows = conn.execute(
                "SELECT * FROM audit_jobs WHERE batch_id = %s"
                " ORDER BY created_at ASC, job_id ASC LIMIT %s",
                (batch_id, int(job_limit)),
            ).fetchall()
            watermark_row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) AS watermark FROM batch_events"
                " WHERE batch_id = %s",
                (batch_id,),
            ).fetchone()
        if watermark_row is None:
            watermark = 0
        elif isinstance(watermark_row, Mapping):
            watermark = int(watermark_row["watermark"] or 0)
        else:
            watermark = int(watermark_row[0] or 0)
        return (
            BatchRecord.from_row(_normalize_row(batch_row)),
            [JobRecord.from_row(_normalize_row(row)) for row in job_rows],
            watermark,
        )

    def count_dlq_jobs(self) -> int:
        with self._read() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS total FROM audit_jobs WHERE dead_lettered = TRUE"
            ).fetchone()
        if row is None:
            return 0
        if isinstance(row, Mapping):
            return int(row["total"])
        return int(row[0])

    def list_dlq_jobs(self, limit: int = 100, offset: int = 0) -> list[JobRecord]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_jobs WHERE dead_lettered = TRUE"
                " ORDER BY updated_at DESC, job_id DESC LIMIT %s OFFSET %s",
                (limit, offset),
            ).fetchall()
        return [JobRecord.from_row(_normalize_row(row)) for row in rows]

    def replay_dlq_job(
        self,
        job_id: str,
        *,
        priority: int | None = None,
        require_admin: bool = False,
        admin_authorized: bool = False,
    ) -> JobRecord:
        if priority is not None and (
            isinstance(priority, bool) or not 0 <= int(priority) <= 10
        ):
            raise ValueError("priority must be an integer between 0 and 10")
        with self._tx() as conn:
            pointer = self._require_release_idle(conn)
            row = conn.execute(
                "SELECT * FROM audit_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"job not found: {job_id}")
            current = JobRecord.from_row(_normalize_row(row))
            if current.status != "failed":
                raise JobReplayError(f"job {job_id} is {current.status}")
            if require_admin and not admin_authorized:
                raise JobReplayError(
                    "admin authorization is required for DLQ replay",
                    code="admin_forbidden",
                    status=403,
                )
            if (
                not current.artifact_sha256
                or current.artifact_sha256 != pointer.active_sha256
            ):
                raise JobReplayError(
                    f"job {job_id} artifact version does not match the active release",
                    code="job_version_mismatch",
                )
            batch_row = conn.execute(
                "SELECT * FROM audit_batches WHERE batch_id = %s FOR UPDATE",
                (current.batch_id,),
            ).fetchone()
            if batch_row is not None:
                batch = BatchRecord.from_row(_normalize_row(batch_row))
                terminal_jobs = batch.terminal_jobs - 1
                if terminal_jobs < 0:
                    raise ValueError(
                        f"terminal_jobs would become negative for batch {batch.batch_id}"
                    )
                batch_generation = batch.batch_generation
                completed_at: Any = None
                if batch.completed_at is not None:
                    batch_generation += 1
                else:
                    completed_at = _timestamptz(batch.completed_at)
                conn.execute(
                    "UPDATE audit_batches SET terminal_jobs = %s,"
                    " batch_generation = %s, completed_at = %s WHERE batch_id = %s",
                    (
                        terminal_jobs,
                        batch_generation,
                        completed_at,
                        batch.batch_id,
                    ),
                )
            new_priority = current.priority if priority is None else int(priority)
            updated_row = conn.execute(
                "UPDATE audit_jobs SET status = 'queued',"
                " generation = generation + 1, retry_count = 0,"
                " dead_lettered = FALSE, next_retry_at = NULL, worker_id = NULL,"
                " lease_expires_at = NULL, started_at = NULL, finished_at = NULL,"
                " execution_status = NULL, label = NULL, applicability = NULL,"
                " reason = NULL, error_code = NULL, latency_ms = NULL,"
                " prompt_tokens = NULL, completion_tokens = NULL, cache_hit = FALSE,"
                " prediction_json = NULL, priority = %s,"
                " updated_at = clock_timestamp()"
                " WHERE job_id = %s AND status = 'failed' RETURNING *",
                (new_priority, job_id),
            ).fetchone()
            if updated_row is None:
                raise JobReplayError(f"job {job_id} is no longer failed")
            updated = JobRecord.from_row(_normalize_row(updated_row))
            self._append_outbox(
                conn,
                "job.enqueued",
                updated,
                exchange_name="audit.direct",
                routing_key="job.run",
                payload=outbox_payload(updated, retry_attempt=0),
            )
        return updated

    def enter_release_switch(
        self, owner: str, lease_seconds: float
    ) -> ReleasePointerRecord:
        if not owner:
            raise ValueError("owner must be non-empty")
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        with self._tx() as conn:
            pointer_row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR UPDATE"
            ).fetchone()
            if pointer_row is None:
                raise ReleaseInProgress("release_pointer singleton row is missing")
            pointer = ReleasePointerRecord.from_row(_normalize_row(pointer_row))
            now = conn.execute("SELECT clock_timestamp() AS now").fetchone()["now"]
            raw_locked = pointer_row.get("switch_locked_until")
            if pointer.state == "switching":
                if raw_locked is not None and raw_locked > now:
                    raise ReleaseInProgress(
                        "release pointer is already switching with an active lease"
                    )
            elif pointer.state != "idle":
                raise ReleaseInProgress(
                    f"release pointer is already {pointer.state}"
                )
            counts = conn.execute(
                "SELECT"
                " COUNT(*) FILTER (WHERE status = 'queued' AND next_retry_at IS NULL)"
                "   AS queued,"
                " COUNT(*) FILTER (WHERE status = 'running') AS running,"
                " COUNT(*) FILTER (WHERE status = 'queued' AND next_retry_at IS NOT NULL)"
                "   AS pending_retry"
                " FROM audit_jobs"
            ).fetchone()
            active_outbox = conn.execute(
                "SELECT COUNT(*) AS count FROM outbox_events"
                " WHERE event_type IN ('job.enqueued', 'job.retry')"
                " AND status IN ('pending', 'publishing')"
            ).fetchone()
            queued = int(counts["queued"])
            running = int(counts["running"])
            pending_retry = int(counts["pending_retry"])
            active = int(active_outbox["count"])
            if queued or running or pending_retry or active:
                raise ReleaseInProgress(
                    f"release switch blocked: queued={queued} running={running}"
                    f" pending_retry={pending_retry} active_outbox={active}"
                )
            updated = conn.execute(
                "UPDATE release_pointer SET state = 'switching',"
                " switch_owner = %s, switch_token = %s,"
                " switch_locked_until = clock_timestamp() + make_interval(secs => %s),"
                " updated_at = clock_timestamp()"
                " WHERE singleton_id = 1 RETURNING *",
                (owner, str(uuid4()), float(lease_seconds)),
            ).fetchone()
        return ReleasePointerRecord.from_row(_normalize_row(updated))

    def renew_release_switch(
        self, owner: str, switch_token: str, lease_seconds: float
    ) -> bool:
        if not owner or not switch_token:
            return False
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR UPDATE"
            ).fetchone()
            if row is None:
                return False
            pointer = ReleasePointerRecord.from_row(_normalize_row(row))
            now = _row_scalar(
                conn.execute("SELECT clock_timestamp() AS now").fetchone()
            )
            if (
                pointer.state != "switching"
                or pointer.switch_owner != owner
                or pointer.switch_token is None
                or pointer.switch_token != switch_token
                or pointer.switch_locked_until is None
                or _timestamptz(pointer.switch_locked_until) <= now
            ):
                return False
            updated = conn.execute(
                "UPDATE release_pointer SET"
                " switch_locked_until = clock_timestamp() + make_interval(secs => %s),"
                " updated_at = clock_timestamp()"
                " WHERE singleton_id = 1 AND state = 'switching'"
                " AND switch_owner = %s AND switch_token = %s"
                " AND switch_token IS NOT NULL"
                " AND switch_locked_until IS NOT NULL"
                " AND switch_locked_until > clock_timestamp()"
                " RETURNING singleton_id",
                (float(lease_seconds), owner, switch_token),
            ).fetchone()
            return updated is not None

    def commit_release_pointer(
        self,
        expected_epoch: int,
        *,
        active_sha256: str,
        owner: str,
        switch_token: str | None = None,
        active_object_key: str | None = None,
        active_path: str | None = None,
        baseline_sha256: str | None = None,
        baseline_object_key: str | None = None,
    ) -> ReleasePointerRecord:
        if not active_sha256:
            raise ValueError("active_sha256 is required")
        if not owner:
            raise ValueError("owner is required")
        sql = (
            "UPDATE release_pointer SET release_epoch = release_epoch + 1,"
            " state = 'idle', switch_owner = NULL, switch_token = NULL,"
            " switch_locked_until = NULL,"
            " active_sha256 = %s, active_object_key = %s, active_path = %s,"
            " baseline_sha256 = COALESCE(%s::text, baseline_sha256),"
            " baseline_object_key = COALESCE(%s::text, baseline_object_key),"
            " updated_at = clock_timestamp()"
            " WHERE singleton_id = 1 AND release_epoch = %s"
            " AND state = 'switching' AND switch_owner = %s"
            " AND switch_token IS NOT NULL AND switch_token = %s"
            " AND switch_locked_until IS NOT NULL"
            " AND switch_locked_until > clock_timestamp()"
        )
        params: list[Any] = [
            active_sha256,
            active_object_key,
            active_path,
            baseline_sha256,
            baseline_object_key,
            int(expected_epoch),
            owner,
            switch_token,
        ]
        sql += " RETURNING *"
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR UPDATE"
            ).fetchone()
            if row is None:
                raise ReleaseInProgress("release pointer singleton row is missing")
            pointer = ReleasePointerRecord.from_row(_normalize_row(row))
            now = _row_scalar(
                conn.execute("SELECT clock_timestamp() AS now").fetchone()
            )
            if (
                pointer.state != "switching"
                or pointer.release_epoch != int(expected_epoch)
                or pointer.switch_owner != owner
            ):
                raise ReleaseInProgress("release pointer CAS failed")
            if (
                switch_token is None
                or pointer.switch_token is None
                or pointer.switch_token != switch_token
            ):
                raise ReleaseInProgress("release switch token mismatch")
            if (
                pointer.switch_locked_until is None
                or _timestamptz(pointer.switch_locked_until) <= now
            ):
                raise ReleaseInProgress("release switch lock expired or missing")
            updated = conn.execute(sql, params).fetchone()
            if updated is None:
                raise ReleaseInProgress("release pointer CAS failed")
            return ReleasePointerRecord.from_row(_normalize_row(updated))

    def abort_release_switch(
        self, owner: str, switch_token: str | None = None
    ) -> bool:
        if not owner:
            raise ValueError("owner is required")
        if not switch_token:
            return False
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1 FOR UPDATE"
            ).fetchone()
            if row is None:
                return False
            pointer = ReleasePointerRecord.from_row(_normalize_row(row))
            now = _row_scalar(
                conn.execute("SELECT clock_timestamp() AS now").fetchone()
            )
            if (
                pointer.state != "switching"
                or pointer.switch_owner != owner
                or pointer.switch_token is None
                or pointer.switch_token != switch_token
                or pointer.switch_locked_until is None
                or _timestamptz(pointer.switch_locked_until) <= now
            ):
                return False
            updated = conn.execute(
                "UPDATE release_pointer SET state = 'idle', switch_owner = NULL,"
                " switch_token = NULL, switch_locked_until = NULL,"
                " updated_at = clock_timestamp()"
                " WHERE singleton_id = 1 AND state = 'switching'"
                " AND switch_owner = %s"
                " AND switch_token IS NOT NULL AND switch_token = %s"
                " AND switch_locked_until IS NOT NULL"
                " AND switch_locked_until > clock_timestamp()"
                " RETURNING singleton_id",
                (owner, switch_token),
            ).fetchone()
            return updated is not None

    def get_release_pointer(self) -> ReleasePointerRecord:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM release_pointer WHERE singleton_id = 1"
            ).fetchone()
        if row is None:
            raise RuntimeError("release_pointer singleton row is missing")
        return ReleasePointerRecord.from_row(_normalize_row(row))

    def renew_outbox_claim(
        self, event_id: int, *, claim_token: str, lease_seconds: float
    ) -> bool:
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        token = _claim_uuid(claim_token)
        if token is None:
            return False
        with self._tx() as conn:
            row = conn.execute(
                "UPDATE outbox_events"
                " SET locked_until = clock_timestamp() + make_interval(secs => %s)"
                " WHERE event_id = %s AND status = 'publishing'"
                " AND claim_token = %s RETURNING event_id",
                (float(lease_seconds), int(event_id), token),
            ).fetchone()
            return row is not None

    def release_outbox_claim(self, event_id: int, *, claim_token: str) -> bool:
        token = _claim_uuid(claim_token)
        if token is None:
            return False
        with self._tx() as conn:
            row = conn.execute(
                "UPDATE outbox_events SET status = 'pending',"
                " lock_owner = NULL, claim_token = NULL, locked_until = NULL,"
                " attempts = GREATEST(attempts - 1, 0),"
                " available_at = clock_timestamp()"
                " WHERE event_id = %s AND status = 'publishing'"
                " AND claim_token = %s RETURNING event_id",
                (int(event_id), token),
            ).fetchone()
            return row is not None

    def recover_expired_running_leases(self, limit: int = 100) -> int:
        """Append recovery outbox events for expired running leases."""
        if limit < 1:
            return 0
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_jobs WHERE status = 'running'"
                " AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at <= clock_timestamp()"
                " ORDER BY job_id ASC LIMIT %s FOR UPDATE SKIP LOCKED",
                (int(limit),),
            ).fetchall()
            created = 0
            for row in rows:
                record = JobRecord.from_row(_normalize_row(row))
                existing = conn.execute(
                    "SELECT 1 FROM outbox_events WHERE event_type = 'job.enqueued'"
                    " AND aggregate_id = %s AND job_generation = %s"
                    " AND status IN ('pending', 'publishing') LIMIT 1",
                    (record.job_id, record.generation),
                ).fetchone()
                if existing is not None:
                    continue
                self._append_outbox(
                    conn,
                    "job.enqueued",
                    record,
                    exchange_name="audit.direct",
                    routing_key="job.run",
                    retry_attempt=record.retry_count,
                    payload=outbox_payload(
                        record, retry_attempt=record.retry_count
                    ),
                )
                created += 1
        return created

    def outbox_pending_stats(self) -> tuple[int, float | None]:
        """Return (pending_count, oldest_pending_age_seconds) for cluster metrics."""
        with self._read() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS pending_count,"
                " MIN(available_at) AS oldest_available,"
                " NOW() AS now_at"
                " FROM outbox_events WHERE status = 'pending'"
            ).fetchone()
        if row is None:
            return 0, None
        if not isinstance(row, Mapping):
            row = {
                "pending_count": _row_scalar(row),
                "oldest_available": None,
                "now_at": None,
            }
        count = int(row.get("pending_count") or 0)
        oldest = row.get("oldest_available")
        now_value = row.get("now_at")
        if oldest is None:
            return count, None
        if isinstance(now_value, datetime) and isinstance(oldest, datetime):
            age = max(0.0, (now_value - oldest).total_seconds())
        elif isinstance(oldest, str):
            parsed = datetime.fromisoformat(oldest.replace("Z", "+00:00"))
            age = max(0.0, (datetime.now(timezone.utc) - parsed).total_seconds())
        else:
            age = 0.0
        return count, age

    def list_failed_outbox_events(
        self, limit: int = 100, offset: int = 0
    ) -> list[OutboxEvent]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM outbox_events WHERE status = 'failed'"
                " ORDER BY event_id DESC LIMIT %s OFFSET %s",
                (limit, offset),
            ).fetchall()
        return [OutboxEvent.from_row(_normalize_row(row)) for row in rows]

    def requeue_failed_outbox_event(self, event_id: int) -> bool:
        with self._tx() as conn:
            try:
                pointer = self._require_release_idle(conn)
            except ReleaseInProgress:
                return False
            row = conn.execute(
                "SELECT * FROM outbox_events"
                " WHERE event_id = %s AND status = 'failed' FOR UPDATE",
                (int(event_id),),
            ).fetchone()
            if row is None:
                return False
            event = OutboxEvent.from_row(_normalize_row(row))
            if event.event_type in {"job.enqueued", "job.retry"}:
                job_row = conn.execute(
                    "SELECT * FROM audit_jobs WHERE job_id = %s FOR SHARE",
                    (event.aggregate_id,),
                ).fetchone()
                if job_row is None:
                    return False
                job = JobRecord.from_row(_normalize_row(job_row))
                if (
                    job.generation != event.job_generation
                    or job.retry_count != event.retry_attempt
                    or job.artifact_sha256 != pointer.active_sha256
                    or job.status != "queued"
                    or job.worker_id is not None
                    or job.lease_expires_at is not None
                    or job.dead_lettered
                ):
                    return False
            elif event.event_type == "job.dlq":
                job_row = conn.execute(
                    "SELECT * FROM audit_jobs WHERE job_id = %s FOR SHARE",
                    (event.aggregate_id,),
                ).fetchone()
                if job_row is None:
                    return False
                job = JobRecord.from_row(_normalize_row(job_row))
                if (
                    job.generation != event.job_generation
                    or job.retry_count != event.retry_attempt
                    or job.artifact_sha256 != pointer.active_sha256
                    or job.status != "failed"
                    or not job.dead_lettered
                ):
                    return False
            updated = conn.execute(
                "UPDATE outbox_events SET status = 'pending', attempts = 0,"
                " available_at = NOW(), lock_owner = NULL, claim_token = NULL,"
                " locked_until = NULL, last_error = NULL, published_at = NULL"
                " WHERE event_id = %s AND status = 'failed' RETURNING event_id",
                (int(event_id),),
            ).fetchone()
            return updated is not None
