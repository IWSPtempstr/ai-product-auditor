"""SQLite persistence for batches, jobs, traces, evals and releases.

Design decisions:

* WAL journaling plus a configurable ``busy_timeout`` lets several service
  threads (and, in tests, several connections) read while a writer commits.
* Every write goes through an explicit ``BEGIN IMMEDIATE`` transaction, and a
  process-wide re-entrant lock serialises this instance's writers so a rare
  lock wait never turns into an application error.
* Migrations are applied exactly once (``schema_migrations``) and re-checked
  inside the write transaction, which keeps concurrent first connects safe.

The module never touches the audit engine tree; it only stores service state
under ``AUDIT_DATA_DIR``.
"""

from __future__ import annotations

import copy
import json
import sqlite3
import threading
from contextlib import contextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence
from uuid import uuid4

from service.observability import get_logger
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

logger = get_logger("service.db")

SCHEMA_VERSION = 2
DEFAULT_BUSY_TIMEOUT_MS = 5000


class TraceWriteError(RuntimeError):
    """A job transition was rolled back because its Trace row could not be stored."""


_MIGRATIONS: tuple[tuple[int, tuple[str, ...]], ...] = (
    (
        1,
        (
            """
            CREATE TABLE IF NOT EXISTS audit_batches (
                batch_id TEXT PRIMARY KEY,
                name TEXT,
                source_type TEXT,
                mode TEXT,
                artifact_sha256 TEXT,
                total_jobs INTEGER,
                created_at TEXT,
                input_root TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS audit_jobs (
                job_id TEXT PRIMARY KEY,
                batch_id TEXT,
                audit_unit_id TEXT,
                rule_id TEXT,
                rule_version TEXT,
                idempotency_key TEXT,
                status TEXT,
                attempt_count INTEGER,
                execution_status TEXT,
                label TEXT,
                applicability TEXT,
                reason TEXT,
                error_code TEXT,
                latency_ms REAL,
                prompt_tokens INTEGER,
                completion_tokens INTEGER,
                cache_hit INTEGER,
                prediction_json TEXT,
                created_at TEXT,
                updated_at TEXT
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_jobs_batch ON audit_jobs(batch_id)",
            "CREATE INDEX IF NOT EXISTS idx_jobs_status ON audit_jobs(status)",
            "CREATE INDEX IF NOT EXISTS idx_jobs_idem ON audit_jobs(idempotency_key)",
            """
            CREATE TABLE IF NOT EXISTS audit_traces (
                trace_id TEXT PRIMARY KEY,
                job_id TEXT,
                artifact_version TEXT,
                model TEXT,
                call_count INTEGER,
                steps_json TEXT,
                trace_json TEXT,
                created_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS eval_reports (
                eval_id TEXT PRIMARY KEY,
                batch_id TEXT,
                plugin_id TEXT,
                status TEXT,
                metrics_json TEXT,
                diagnostics_count INTEGER,
                report_path TEXT,
                created_at TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS artifact_releases (
                event_id TEXT PRIMARY KEY,
                action TEXT,
                baseline_sha256 TEXT,
                candidate_sha256 TEXT,
                active_sha256 TEXT,
                loaded_engine TEXT,
                promotion_eligible INTEGER,
                gate_report_path TEXT,
                detail_json TEXT,
                created_at TEXT
            )
            """,
        ),
    ),
)

# Lossless idempotent v2 columns for SQLite; PostgreSQL-only outbox/event/pointer
# tables are intentionally not created in the local backend.
_V2_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "audit_batches": (
        ("manifest_key", "TEXT"),
        ("manifest_sha256", "TEXT"),
        ("terminal_jobs", "INTEGER NOT NULL DEFAULT 0"),
        ("batch_generation", "INTEGER NOT NULL DEFAULT 1"),
        ("event_seq", "INTEGER NOT NULL DEFAULT 0"),
        ("completed_at", "TEXT"),
        ("use_idempotency", "INTEGER NOT NULL DEFAULT 1"),
    ),
    "audit_jobs": (
        ("priority", "INTEGER NOT NULL DEFAULT 5"),
        ("generation", "INTEGER NOT NULL DEFAULT 1"),
        ("retry_count", "INTEGER NOT NULL DEFAULT 0"),
        ("next_retry_at", "TEXT"),
        ("dead_lettered", "INTEGER NOT NULL DEFAULT 0"),
        ("worker_id", "TEXT"),
        ("lease_token", "INTEGER NOT NULL DEFAULT 0"),
        ("lease_expires_at", "TEXT"),
        ("artifact_sha256", "TEXT"),
        ("task_json", "TEXT"),
        ("materials_json", "TEXT"),
        ("started_at", "TEXT"),
        ("finished_at", "TEXT"),
    ),
    "audit_traces": (
        ("job_generation", "INTEGER NOT NULL DEFAULT 1"),
        ("lease_token", "INTEGER"),
        ("trace_kind", "TEXT NOT NULL DEFAULT 'execution'"),
    ),
    "eval_reports": (
        ("report_object_key", "TEXT"),
        ("report_sha256", "TEXT"),
    ),
    "artifact_releases": (
        ("release_epoch", "INTEGER"),
        ("gate_report_object_key", "TEXT"),
    ),
}

_TABLES = (
    "schema_migrations",
    "audit_batches",
    "audit_jobs",
    "audit_traces",
    "eval_reports",
    "artifact_releases",
)

JOB_UPDATE_FIELDS = frozenset(
    {
        "status",
        "attempt_count",
        "execution_status",
        "label",
        "applicability",
        "reason",
        "error_code",
        "latency_ms",
        "prompt_tokens",
        "completion_tokens",
        "cache_hit",
        "prediction",
    }
)

_JOB_STATUSES = ("queued", "running", "completed", "failed", "cancelled")
_TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})

_JOB_COLUMNS = (
    "job_id",
    "batch_id",
    "audit_unit_id",
    "rule_id",
    "rule_version",
    "idempotency_key",
    "status",
    "attempt_count",
    "execution_status",
    "label",
    "applicability",
    "reason",
    "error_code",
    "latency_ms",
    "prompt_tokens",
    "completion_tokens",
    "cache_hit",
    "prediction_json",
    "created_at",
    "updated_at",
    "priority",
    "generation",
    "retry_count",
    "next_retry_at",
    "dead_lettered",
    "worker_id",
    "lease_token",
    "lease_expires_at",
    "artifact_sha256",
    "task_json",
    "materials_json",
    "started_at",
    "finished_at",
)

_BATCH_COLUMNS = (
    "batch_id",
    "name",
    "source_type",
    "mode",
    "artifact_sha256",
    "total_jobs",
    "created_at",
    "input_root",
    "manifest_key",
    "manifest_sha256",
    "terminal_jobs",
    "batch_generation",
    "event_seq",
    "completed_at",
    "use_idempotency",
)


def utc_now() -> str:
    """UTC timestamp with microseconds, lexicographically sortable."""
    return _iso(datetime.now(timezone.utc))


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _parse_ts(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _shift_ts(seconds: float) -> str:
    return _iso(datetime.now(timezone.utc) + timedelta(seconds=float(seconds)))


def _ts_text(value: Any) -> str:
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, str):
        return value
    raise TypeError("expected an ISO timestamp string or datetime")


def _dump_json(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _job_insert_values(record: JobRecord) -> tuple[Any, ...]:
    return (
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
        1 if record.cache_hit else 0,
        _dump_json(record.prediction),
        record.created_at,
        record.updated_at,
        record.priority,
        record.generation,
        record.retry_count,
        record.next_retry_at,
        1 if record.dead_lettered else 0,
        record.worker_id,
        record.lease_token,
        record.lease_expires_at,
        record.artifact_sha256,
        _dump_json(record.task_json),
        _dump_json(record.materials_json),
        record.started_at,
        record.finished_at,
    )


def _batch_insert_values(record: BatchRecord) -> tuple[Any, ...]:
    return (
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
        1 if record.use_idempotency else 0,
    )


def _insert_job_row(
    connection: sqlite3.Connection, record: JobRecord
) -> None:
    placeholders = ", ".join("?" for _ in _JOB_COLUMNS)
    connection.execute(
        f"INSERT INTO audit_jobs({', '.join(_JOB_COLUMNS)}) VALUES ({placeholders})",
        _job_insert_values(record),
    )


def _insert_batch_row(
    connection: sqlite3.Connection, record: BatchRecord
) -> None:
    placeholders = ", ".join("?" for _ in _BATCH_COLUMNS)
    connection.execute(
        f"INSERT INTO audit_batches({', '.join(_BATCH_COLUMNS)}) VALUES ({placeholders})",
        _batch_insert_values(record),
    )


def _sqlite_value(field: str, value: Any) -> Any:
    if field == "prediction":
        return _dump_json(value)
    if field in {"task_json", "materials_json"}:
        return _dump_json(value)
    if field in {"cache_hit", "dead_lettered"}:
        return 1 if value else 0
    return value


def _assignments(
    merged: JobRecord, fields: Sequence[str], now: str
) -> tuple[list[str], list[Any]]:
    assignments: list[str] = []
    values: list[Any] = []
    for field in fields:
        if field == "updated_at":
            continue
        column = "prediction_json" if field == "prediction" else field
        assignments.append(f"{column} = ?")
        values.append(_sqlite_value(field, getattr(merged, field)))
    assignments.append("updated_at = ?")
    values.append(now)
    return assignments, values


def _job_assignments(
    merged: JobRecord, changes: Mapping[str, Any], now: str
) -> tuple[list[str], list[Any]]:
    """Build the SET clause for a job update from the validated merged record."""
    return _assignments(merged, list(changes), now)


def outbox_payload(
    job: JobRecord,
    *,
    retry_attempt: int = 0,
    next_retry_at: str | None = None,
    error: str | None = None,
    error_code: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "job_id": job.job_id,
        "batch_id": job.batch_id,
        "audit_unit_id": job.audit_unit_id,
        "generation": job.generation,
        "retry_attempt": retry_attempt,
        "artifact_sha256": job.artifact_sha256,
    }
    if next_retry_at is not None:
        payload["next_retry_at"] = next_retry_at
    if error is not None:
        payload["error"] = error[:500]
    if error_code is not None:
        payload["error_code"] = error_code
    return payload


def _coerce_job(job: JobRecord | Mapping[str, Any]) -> JobRecord:
    if isinstance(job, JobRecord):
        return job
    return JobRecord.model_validate(dict(job))


def _is_legacy_unleased(job: JobRecord) -> bool:
    """Legacy transition/update helpers may only touch unleased records."""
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


def _coerce_batch(batch: BatchRecord | Mapping[str, Any]) -> BatchRecord:
    if isinstance(batch, BatchRecord):
        return batch
    return BatchRecord.model_validate(dict(batch))


class Database:
    """One SQLite WAL database with typed CRUD helpers for the six tables."""

    def __init__(
        self,
        path: str | Path,
        *,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    ) -> None:
        self.path = Path(path)
        self.busy_timeout_ms = busy_timeout_ms
        self._lock = threading.RLock()
        self._connection: sqlite3.Connection | None = None
        # In-memory single-node equivalents for PostgreSQL-only coordination
        # tables. The six-table SQLite schema is intentionally preserved.
        self._outbox_events: dict[int, OutboxEvent] = {}
        self._outbox_seq = 0
        self._batch_events: list[BatchEvent] = []
        self._batch_event_id = 0
        self._release_pointer = ReleasePointerRecord(updated_at=utc_now())
        self._transaction_outcome: str | None = None
        self._coordination_needs_rebuild = False
        # Set when COMMIT leaves the outcome unknown: holds the pre-transaction
        # coordination snapshot and the transaction's candidate mirror so its
        # delta can be verified against durable business rows before any later
        # coordination read/write/claim uses it.
        self._pending_coordination: dict[str, Any] | None = None

    # -- connection lifecycle -------------------------------------------------

    def connect(self) -> sqlite3.Connection:
        with self._lock:
            if self._connection is None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                connection = sqlite3.connect(
                    self.path,
                    timeout=self.busy_timeout_ms / 1000,
                    check_same_thread=False,
                    isolation_level=None,
                )
                connection.row_factory = sqlite3.Row
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute(f"PRAGMA busy_timeout={int(self.busy_timeout_ms)}")
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA synchronous=NORMAL")
                self._connection = connection
                self._migrate(connection)
                if (
                    self._release_pointer is not None
                    and self._release_pointer.state == "switching"
                    and self._release_pointer.switch_token is None
                ):
                    # Pre-token switching rows require a fresh ownership claim.
                    self._release_pointer = self._release_pointer.model_copy(
                        update={
                            "state": "idle",
                            "switch_owner": None,
                            "switch_token": None,
                            "switch_locked_until": None,
                            "updated_at": utc_now(),
                        }
                    )
            return self._connection

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def __enter__(self) -> "Database":
        self.connect()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # -- migrations -----------------------------------------------------------

    @staticmethod
    def _migrate(connection: sqlite3.Connection) -> None:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
        )
        connection.execute("BEGIN IMMEDIATE")
        try:
            applied = {
                int(row["version"])
                for row in connection.execute(
                    "SELECT version FROM schema_migrations"
                ).fetchall()
            }
            if SCHEMA_VERSION not in applied:
                if 1 not in applied:
                    for statement in _MIGRATIONS[0][1]:
                        connection.execute(statement)
                # A brand-new database is created directly at the latest schema
                # version; an existing v1 database records v2 alongside v1.
                connection.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                    (SCHEMA_VERSION, utc_now()),
                )
            # Always ensure lossless v2 columns exist. New columns added to the
            # v2 set are applied to already-migrated databases on next connect
            # without bumping SCHEMA_VERSION or changing the six-table set.
            for table, columns in _V2_COLUMNS.items():
                existing = {
                    row["name"]
                    for row in connection.execute(
                        f"PRAGMA table_info({table})"
                    ).fetchall()
                }
                for column, definition in columns:
                    if column not in existing:
                        connection.execute(
                            f"ALTER TABLE {table} ADD COLUMN {column} {definition}"
                        )
            connection.commit()
        except BaseException:
            connection.rollback()
            raise

    def verify_batch_registration(
        self, batch_id: str, *, wait_seconds: float = 5.0
    ) -> bool | None:
        """Settle whether a batch registration committed.

        Returns ``True`` when the batch is visible, ``False`` when it is
        definitively absent after the writer transaction ended, and ``None``
        when the state cannot be established safely. In the single-process
        SQLite backend the database lock serialises callers, so a fresh read
        after acquiring the lock is authoritative; a connection left inside an
        open transaction is never treated as proof of absence.
        """
        del wait_seconds
        with self._lock:
            try:
                connection = self.connect()
                if connection.in_transaction:
                    return None
                row = connection.execute(
                    "SELECT 1 FROM audit_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
            except Exception:
                return None
            return row is not None

    def table_names(self) -> set[str]:
        rows = self._fetch_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )
        return {row["name"] for row in rows}

    def applied_versions(self) -> list[int]:
        return [
            row["version"]
            for row in self._fetch_all(
                "SELECT version FROM schema_migrations ORDER BY version"
            )
        ]

    # -- low-level helpers ----------------------------------------------------

    def _drop_connection_locked(self, connection: sqlite3.Connection) -> None:
        """Discard a connection whose transaction outcome cannot be confirmed."""
        if self._connection is connection:
            with suppress(sqlite3.Error):
                connection.close()
            self._connection = None

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialise a write transaction; roll back on any exception.

        The caller wraps this in ``_coord_atomic()`` so in-memory coordination
        state is restored only when a rollback is proven. A failed ``COMMIT``
        is split by what the connection reports afterwards: if a rollback also
        fails and the connection still claims an open transaction it is
        discarded so a later request opens a fresh connection and observes the
        database truth; if ``COMMIT`` raised after the transaction already
        ended the connection is kept, the outcome is marked ``unknown`` and
        the in-memory coordination mirror is rejected for consumption until it
        is reconciled against the durable business rows.
        """
        connection = self.connect()
        with self._lock:
            self._transaction_outcome = "active"
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                try:
                    if connection.in_transaction:
                        connection.rollback()
                    if connection.in_transaction:
                        self._drop_connection_locked(connection)
                        self._transaction_outcome = "unknown"
                    else:
                        self._transaction_outcome = "rolled_back"
                except sqlite3.Error:
                    self._drop_connection_locked(connection)
                    self._transaction_outcome = "unknown"
                raise
            try:
                connection.commit()
            except BaseException:
                try:
                    if connection.in_transaction:
                        connection.rollback()
                        if connection.in_transaction:
                            self._drop_connection_locked(connection)
                            self._transaction_outcome = "unknown"
                        else:
                            self._transaction_outcome = "rolled_back"
                    else:
                        # COMMIT left the transaction but raised: the commit
                        # may have succeeded, so the result is unknown.
                        self._transaction_outcome = "unknown"
                except sqlite3.Error:
                    self._drop_connection_locked(connection)
                    self._transaction_outcome = "unknown"
                raise
            self._transaction_outcome = "committed"

    @contextmanager
    def _coord_atomic(self) -> Iterator[None]:
        """Restore in-memory coordination state only when rollback is proven.

        A pre-commit failure rolls the database transaction back, so the
        in-memory mirror is restored exactly. When ``COMMIT`` itself raises
        after leaving the transaction, the outcome is unknown: keep the
        pre-transaction snapshot and the candidate mirror as a pending delta.
        The delta is settled against durable business rows before the next
        coordination write, batch event query or outbox claim; untrusted state
        is never exposed in the meantime.
        """
        with self._lock:
            if self._pending_coordination is not None:
                if not self._settle_pending_coordination_locked():
                    raise RuntimeError(
                        "pending SQLite coordination transaction could not be settled"
                    )
            self._transaction_outcome = None
            snapshot = self._coordination_snapshot_locked()
            try:
                yield
            except BaseException:
                if self._transaction_outcome == "unknown":
                    self._pending_coordination = {
                        "snapshot": snapshot,
                        "candidate": self._coordination_snapshot_locked(),
                    }
                    self._coordination_needs_rebuild = True
                    logger.warning(
                        "sqlite.coordination_rebuild_required",
                        extra={"reason": "commit_outcome_unknown"},
                    )
                else:
                    self._restore_coordination_locked(snapshot)
                raise

    def _coordination_snapshot_locked(self) -> tuple[Any, ...]:
        return copy.deepcopy(
            (
                self._outbox_events,
                self._outbox_seq,
                self._batch_events,
                self._batch_event_id,
                self._release_pointer,
            )
        )

    def _restore_coordination_locked(self, state: tuple[Any, ...]) -> None:
        (
            self._outbox_events,
            self._outbox_seq,
            self._batch_events,
            self._batch_event_id,
            self._release_pointer,
        ) = copy.deepcopy(state)

    def _apply_coordination_locked(self, state: tuple[Any, ...]) -> None:
        self._restore_coordination_locked(state)

    def _coordination_ready_locked(self) -> bool:
        if self._pending_coordination is None:
            return True
        return self._settle_pending_coordination_locked()

    def _fetch_one(
        self, sql: str, params: Sequence[Any] = ()
    ) -> sqlite3.Row | None:
        connection = self.connect()
        with self._lock:
            return connection.execute(sql, params).fetchone()

    def _fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        connection = self.connect()
        with self._lock:
            return list(connection.execute(sql, params).fetchall())

    # -- batches --------------------------------------------------------------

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
        with self.transaction() as connection:
            _insert_batch_row(connection, record)
        return record

    def get_batch(self, batch_id: str) -> BatchRecord:
        row = self._fetch_one(
            "SELECT * FROM audit_batches WHERE batch_id = ?", (batch_id,)
        )
        if row is None:
            raise KeyError(f"batch not found: {batch_id}")
        return BatchRecord.from_row(row)

    def list_batches(self, limit: int = 200) -> list[BatchRecord]:
        rows = self._fetch_all(
            "SELECT * FROM audit_batches"
            " ORDER BY created_at DESC, batch_id DESC LIMIT ?",
            (limit,),
        )
        return [BatchRecord.from_row(row) for row in rows]

    # -- jobs -----------------------------------------------------------------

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
        with self.transaction() as connection:
            _insert_job_row(connection, record)
        return record

    def get_job(self, job_id: str) -> JobRecord:
        row = self._fetch_one("SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,))
        if row is None:
            raise KeyError(f"job not found: {job_id}")
        return JobRecord.from_row(row)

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
            clauses.append("batch_id = ?")
            params.append(batch_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])
        rows = self._fetch_all(
            "SELECT * FROM audit_jobs"
            f"{where} ORDER BY created_at ASC, job_id ASC LIMIT ? OFFSET ?",
            params,
        )
        return [JobRecord.from_row(row) for row in rows]

    def count_by_status(self, batch_id: str | None = None) -> dict[str, int]:
        counts = {status: 0 for status in _JOB_STATUSES}
        if batch_id is None:
            rows = self._fetch_all(
                "SELECT status, COUNT(*) AS count FROM audit_jobs GROUP BY status"
            )
        else:
            rows = self._fetch_all(
                "SELECT status, COUNT(*) AS count FROM audit_jobs"
                " WHERE batch_id = ? GROUP BY status",
                (batch_id,),
            )
        for row in rows:
            if row["status"] in counts:
                counts[row["status"]] = int(row["count"])
        return counts

    def update_job(self, job_id: str, **changes: Any) -> JobRecord:
        """Merge ``changes`` into a job and persist only after the record validates."""
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if not changes:
            return self.get_job(job_id)

        with self._coord_atomic(), self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"job not found: {job_id}")
            current = JobRecord.from_row(row)
            if not _is_legacy_unleased(current):
                raise ValueError(
                    "leased jobs must be mutated through fencing repository methods"
                )
            now = utc_now()
            merged = JobRecord.model_validate(
                {**current.model_dump(), **changes, "updated_at": now}
            )
            assignments, values = _job_assignments(merged, changes, now)
            values.append(job_id)
            connection.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)} WHERE job_id = ?",
                values,
            )
        return merged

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
            (expected_status,) if isinstance(expected_status, str) else tuple(expected_status)
        )
        if not expected:
            raise ValueError("transition_job requires an expected status")
        return expected

    def _transition_in_transaction(
        self,
        connection: sqlite3.Connection,
        job_id: str,
        expected: tuple[str, ...],
        changes: Mapping[str, Any],
    ) -> JobRecord | None:
        """Read-validate-CAS inside a caller-owned ``BEGIN IMMEDIATE`` transaction."""
        row = connection.execute(
            "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        if row is None:
            return None
        current = JobRecord.from_row(row)
        if not _is_legacy_unleased(current):
            return None
        if current.status not in expected:
            return None
        now = utc_now()
        merged = JobRecord.model_validate(
            {**current.model_dump(), **changes, "updated_at": now}
        )
        assignments, values = _job_assignments(merged, changes, now)
        placeholders = ", ".join("?" for _ in expected)
        values.extend([job_id, *expected])
        cursor = connection.execute(
            f"UPDATE audit_jobs SET {', '.join(assignments)}"
            f" WHERE job_id = ? AND status IN ({placeholders})",
            values,
        )
        if cursor.rowcount != 1:
            return None
        return merged

    def transition_job(
        self,
        job_id: str,
        *,
        expected_status: str | tuple[str, ...],
        **changes: Any,
    ) -> JobRecord | None:
        """Atomically apply ``changes`` only if the job is still in an expected status.

        The whole read-validate-write runs inside ``BEGIN IMMEDIATE``, so only one
        waiter can win a race: the conditional ``UPDATE ... WHERE status IN (...)``
        re-checks the status under the write lock and ``rowcount`` must be exactly
        one. Returns ``None`` when the job is missing or already moved on.
        """
        expected = self._validate_transition(expected_status, changes)
        with self._coord_atomic(), self.transaction() as connection:
            return self._transition_in_transaction(
                connection, job_id, expected, changes
            )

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
        """Commit a status CAS and its Trace row in one ``BEGIN IMMEDIATE`` transaction.

        The job update is conditional (``rowcount == 1``); a lost race returns
        ``None`` without writing a Trace. If the Trace insert fails, the raised
        :class:`TraceWriteError` rolls the whole transaction back, so a job can
        never be ``completed`` without the Trace that belongs to that completion.

        ``absorb_duplicate_trace_id`` keeps the recorded-replay contract where
        several archived rows share one ``trace_id``: an already stored Trace is
        treated as persisted instead of aborting the completion.
        """
        expected = self._validate_transition(expected_status, changes)
        record = TraceRecord(
            trace_id=trace_id,
            job_id=job_id,
            artifact_version=artifact_version,
            model=model,
            call_count=call_count,
            steps=steps or [],
            trace=trace or {},
            created_at=utc_now(),
        )
        with self._coord_atomic(), self.transaction() as connection:
            merged = self._transition_in_transaction(
                connection, job_id, expected, changes
            )
            if merged is None:
                return None
            already_stored = (
                absorb_duplicate_trace_id
                and connection.execute(
                    "SELECT 1 FROM audit_traces WHERE trace_id = ?",
                    (record.trace_id,),
                ).fetchone()
                is not None
            )
            if not already_stored:
                try:
                    self._insert_trace(
                        connection,
                        record.model_copy(
                            update={
                                "job_generation": merged.generation,
                                "lease_token": merged.lease_token,
                            }
                        ),
                    )
                except Exception as exc:
                    raise TraceWriteError(
                        f"failed to persist trace {record.trace_id}: {exc}"
                    ) from exc
        return merged

    def find_reusable_job(self, idempotency_key: str) -> JobRecord | None:
        """Return a cached successful result; protocol errors are never reused."""
        row = self._fetch_one(
            "SELECT * FROM audit_jobs"
            " WHERE idempotency_key = ? AND status = 'completed'"
            " AND execution_status = 'completed'"
            " ORDER BY updated_at DESC, job_id DESC LIMIT 1",
            (idempotency_key,),
        )
        return None if row is None else JobRecord.from_row(row)

    # -- traces ---------------------------------------------------------------

    def _insert_trace(
        self, connection: sqlite3.Connection, record: TraceRecord
    ) -> None:
        """Insert one Trace row on the caller's connection (no commit here)."""
        connection.execute(
            "INSERT INTO audit_traces("
            "trace_id, job_id, artifact_version, model, call_count,"
            " steps_json, trace_json, created_at, job_generation, lease_token,"
            " trace_kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                record.trace_id,
                record.job_id,
                record.artifact_version,
                record.model,
                record.call_count,
                _dump_json(record.steps),
                _dump_json(record.trace),
                record.created_at,
                record.job_generation,
                record.lease_token,
                record.trace_kind,
            ),
        )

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
        with self.transaction() as connection:
            self._insert_trace(connection, record)
        return record

    def get_trace_for_job(self, job_id: str) -> TraceRecord | None:
        row = self._fetch_one(
            "SELECT * FROM audit_traces WHERE job_id = ?"
            " ORDER BY created_at DESC, trace_id DESC LIMIT 1",
            (job_id,),
        )
        return None if row is None else TraceRecord.from_row(row)

    def list_traces_for_job(self, job_id: str) -> list[TraceRecord]:
        """Every trace for a job in creation order, including recovery markers."""
        rows = self._fetch_all(
            "SELECT * FROM audit_traces WHERE job_id = ?"
            " ORDER BY created_at ASC, trace_id ASC",
            (job_id,),
        )
        return [TraceRecord.from_row(row) for row in rows]

    # -- evaluation reports ---------------------------------------------------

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
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO eval_reports("
                "eval_id, batch_id, plugin_id, status, metrics_json,"
                " diagnostics_count, report_path, created_at,"
                " report_object_key, report_sha256)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.eval_id,
                    record.batch_id,
                    record.plugin_id,
                    record.status,
                    _dump_json(record.metrics),
                    record.diagnostics_count,
                    record.report_path,
                    record.created_at,
                    record.report_object_key,
                    record.report_sha256,
                ),
            )
        return record

    def get_eval_report(self, eval_id: str) -> EvalReportRecord:
        row = self._fetch_one(
            "SELECT * FROM eval_reports WHERE eval_id = ?", (eval_id,)
        )
        if row is None:
            raise KeyError(f"eval report not found: {eval_id}")
        return EvalReportRecord.from_row(row)

    def list_eval_reports(self, batch_id: str | None = None) -> list[EvalReportRecord]:
        if batch_id is None:
            rows = self._fetch_all(
                "SELECT * FROM eval_reports ORDER BY created_at DESC, eval_id DESC"
            )
        else:
            rows = self._fetch_all(
                "SELECT * FROM eval_reports WHERE batch_id = ?"
                " ORDER BY created_at DESC, eval_id DESC",
                (batch_id,),
            )
        return [EvalReportRecord.from_row(row) for row in rows]

    # -- release events -------------------------------------------------------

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
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO artifact_releases("
                "event_id, action, baseline_sha256, candidate_sha256, active_sha256,"
                " loaded_engine, promotion_eligible, gate_report_path, detail_json,"
                " created_at, release_epoch, gate_report_object_key)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.event_id,
                    record.action,
                    record.baseline_sha256,
                    record.candidate_sha256,
                    record.active_sha256,
                    record.loaded_engine,
                    None
                    if record.promotion_eligible is None
                    else (1 if record.promotion_eligible else 0),
                    record.gate_report_path,
                    _dump_json(record.detail),
                    record.created_at,
                    record.release_epoch,
                    record.gate_report_object_key,
                ),
            )
        return record

    def list_release_events(self, limit: int = 100) -> list[ReleaseEventRecord]:
        rows = self._fetch_all(
            "SELECT * FROM artifact_releases"
            " ORDER BY created_at DESC, event_id DESC LIMIT ?",
            (limit,),
        )
        return [ReleaseEventRecord.from_row(row) for row in rows]

    # -- distributed repository contract (SQLite single-node semantics) -------

    def _pointer_locked(self) -> ReleasePointerRecord | None:
        return self._release_pointer

    def _require_release_locked(self) -> ReleasePointerRecord:
        pointer = self._pointer_locked()
        if pointer is None:
            raise ReleaseInProgress("release pointer singleton row is missing")
        if pointer.state != "idle":
            raise ReleaseInProgress(
                f"release pointer is {pointer.state} (owner={pointer.switch_owner})"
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
        with self._coord_atomic():
            pointer = self._pointer_locked()
            now = utc_now()
            if pointer is None:
                pointer = ReleasePointerRecord(
                    release_epoch=1,
                    state="idle",
                    baseline_sha256=baseline_sha256 or active_sha256,
                    baseline_object_key=baseline_object_key,
                    active_sha256=active_sha256,
                    active_object_key=active_object_key,
                    active_path=active_path,
                    updated_at=now,
                )
                self._release_pointer = pointer
                return pointer.model_copy(deep=True)
            if pointer.state != "idle":
                raise ReleaseInProgress(
                    f"release pointer is {pointer.state}; cannot initialize"
                )
            if pointer.active_sha256:
                if pointer.active_sha256 == active_sha256:
                    return pointer.model_copy(deep=True)
                raise ReleaseInProgress(
                    "release pointer is already initialized with another artifact"
                )
            self._release_pointer = pointer.model_copy(
                update={
                    "baseline_sha256": baseline_sha256 or active_sha256,
                    "baseline_object_key": baseline_object_key,
                    "active_sha256": active_sha256,
                    "active_object_key": active_object_key,
                    "active_path": active_path,
                    "updated_at": now,
                }
            )
            return self._release_pointer.model_copy(deep=True)

    def _append_outbox(
        self,
        event_type: str,
        job: JobRecord,
        *,
        exchange_name: str,
        routing_key: str,
        retry_attempt: int = 0,
        payload: Mapping[str, Any] | None = None,
        available_at: str | None = None,
    ) -> OutboxEvent:
        self._outbox_seq += 1
        now = utc_now()
        event = OutboxEvent(
            event_id=self._outbox_seq,
            message_id=str(uuid4()),
            event_type=event_type,
            aggregate_id=job.job_id,
            job_generation=job.generation,
            retry_attempt=retry_attempt,
            exchange_name=exchange_name,
            routing_key=routing_key,
            priority=job.priority,
            payload=dict(
                payload
                or outbox_payload(job, retry_attempt=retry_attempt)
            ),
            status="pending",
            attempts=0,
            available_at=available_at or now,
            created_at=now,
        )
        self._outbox_events[event.event_id] = event
        return event

    def _maybe_record_terminal_locked(
        self,
        connection: sqlite3.Connection,
        previous_status: str,
        job: JobRecord,
    ) -> None:
        """Account one non-terminal -> terminal boundary exactly once."""
        if previous_status in _TERMINAL_STATUSES or job.status not in _TERMINAL_STATUSES:
            return
        self._record_terminal_locked(
            connection, job, payload=_terminal_payload(job)
        )

    def _record_terminal_locked(
        self,
        connection: sqlite3.Connection,
        job: JobRecord,
        *,
        payload: Mapping[str, Any],
    ) -> None:
        row = connection.execute(
            "SELECT * FROM audit_batches WHERE batch_id = ?", (job.batch_id,)
        ).fetchone()
        if row is None:
            return
        batch = BatchRecord.from_row(row)
        if batch.total_jobs <= 0:
            return
        terminal_jobs = batch.terminal_jobs + 1
        if terminal_jobs > batch.total_jobs:
            raise ValueError(
                f"terminal_jobs would exceed total_jobs for batch {batch.batch_id}"
            )
        now = utc_now()
        seq = batch.event_seq + 1
        self._batch_event_id += 1
        event_payload = dict(payload)
        event_payload.setdefault("type", "job_finished")
        event_payload.setdefault("job_id", job.job_id)
        self._batch_events.append(
            BatchEvent(
                event_id=self._batch_event_id,
                batch_id=batch.batch_id,
                batch_generation=batch.batch_generation,
                seq=seq,
                event_type=str(event_payload["type"]),
                job_id=job.job_id,
                payload=event_payload,
                created_at=now,
            )
        )
        completed_at = batch.completed_at
        if terminal_jobs == batch.total_jobs:
            seq += 1
            self._batch_event_id += 1
            self._batch_events.append(
                BatchEvent(
                    event_id=self._batch_event_id,
                    batch_id=batch.batch_id,
                    batch_generation=batch.batch_generation,
                    seq=seq,
                    event_type="batch_done",
                    job_id=None,
                    payload={
                        "type": "batch_done",
                        "batch_id": batch.batch_id,
                        "batch_generation": batch.batch_generation,
                    },
                    created_at=now,
                )
            )
            completed_at = now
        connection.execute(
            "UPDATE audit_batches SET terminal_jobs = ?, event_seq = ?,"
            " completed_at = ? WHERE batch_id = ?",
            (terminal_jobs, seq, completed_at, batch.batch_id),
        )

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
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            self._require_active_artifact(
                pointer, batch_record.artifact_sha256, "batch"
            )
            for job in job_records:
                self._require_active_artifact(
                    pointer, job.artifact_sha256, f"job {job.job_id}"
                )
            _insert_batch_row(connection, batch_record)
            for job in job_records:
                _insert_job_row(connection, job)
                if enqueue_outbox:
                    self._append_outbox(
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
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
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
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(row)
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
            now_text = utc_now()
            now_dt = _parse_ts(now_text)
            was_recovered = current.status == "running"
            if current.status == "queued":
                if current.next_retry_at is not None and _parse_ts(
                    current.next_retry_at
                ) > now_dt:
                    return None
            elif current.status == "running":
                if current.lease_expires_at is None:
                    return None
                if _parse_ts(current.lease_expires_at) > now_dt:
                    return None
            else:
                return None
            new_token = current.lease_token + 1
            expires_at = _shift_ts(lease_seconds)
            cursor = connection.execute(
                "UPDATE audit_jobs SET status = 'running', worker_id = ?,"
                " lease_token = ?, lease_expires_at = ?, next_retry_at = NULL,"
                " attempt_count = attempt_count + 1,"
                " started_at = ?, finished_at = NULL, updated_at = ?"
                " WHERE job_id = ? AND status = ? AND generation = ?"
                " AND retry_count = ? AND lease_token = ?"
                " AND (next_retry_at IS NULL OR next_retry_at <= ?)",
                (
                    worker_id,
                    new_token,
                    expires_at,
                    now_text,
                    now_text,
                    job_id,
                    current.status,
                    current.generation,
                    current.retry_count,
                    current.lease_token,
                    now_text,
                ),
            )
            if cursor.rowcount != 1:
                return None
            updated = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            record = JobRecord.from_row(updated)
        return LeaseResult(
            job_id=record.job_id,
            batch_id=record.batch_id,
            worker_id=worker_id,
            lease_token=new_token,
            generation=record.generation,
            lease_expires_at=expires_at,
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
        with self.transaction() as connection:
            # Sample authoritative time only after acquiring the write lock.
            now_text = utc_now()
            expires_at = _shift_ts(lease_seconds)
            cursor = connection.execute(
                "UPDATE audit_jobs SET lease_expires_at = ?, updated_at = ?"
                " WHERE job_id = ? AND status = 'running' AND worker_id = ?"
                " AND lease_token = ? AND generation = ?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    expires_at,
                    now_text,
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                    now_text,
                ),
            )
            return cursor.rowcount == 1

    def _fenced_job(
        self,
        connection: sqlite3.Connection,
        job_id: str,
        *,
        worker_id: str,
        lease_token: int,
        generation: int,
    ) -> JobRecord | None:
        row = connection.execute(
            "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        if row is None:
            return None
        current = JobRecord.from_row(row)
        if (
            current.status != "running"
            or current.worker_id != worker_id
            or current.lease_token != lease_token
            or current.generation != generation
        ):
            return None
        if current.lease_expires_at is None:
            return None
        if _parse_ts(current.lease_expires_at) <= datetime.now(timezone.utc):
            return None
        return current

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
        now = utc_now()
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            current = self._fenced_job(
                connection,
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
                    "updated_at": now,
                    "finished_at": now,
                }
            )
            fields = ["status", "finished_at", *merged_changes]
            assignments, values = _assignments(merged, fields, now)
            values.extend([job_id, worker_id, lease_token, generation, now])
            cursor = connection.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)}"
                " WHERE job_id = ? AND status = 'running' AND worker_id = ?"
                " AND lease_token = ? AND generation = ?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                values,
            )
            if cursor.rowcount != 1:
                return None
            trace_record = TraceRecord(
                trace_id=trace_id,
                job_id=job_id,
                artifact_version=artifact_version,
                model=model,
                call_count=call_count,
                steps=steps or [],
                trace=trace or {},
                created_at=now,
                job_generation=merged.generation,
                lease_token=lease_token,
                trace_kind=trace_kind,
            )
            already_stored = (
                absorb_duplicate_trace_id
                and connection.execute(
                    "SELECT 1 FROM audit_traces WHERE trace_id = ?", (trace_id,)
                ).fetchone()
                is not None
            )
            if not already_stored:
                try:
                    self._insert_trace(connection, trace_record)
                except Exception as exc:
                    raise TraceWriteError(
                        f"failed to persist trace {trace_id}: {exc}"
                    ) from exc
            self._maybe_record_terminal_locked(
                connection, current.status, merged
            )
        return merged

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
        now = utc_now()
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(row)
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
                    "updated_at": now,
                    "finished_at": now,
                }
            )
            fields = ["status", "finished_at", *merged_changes]
            assignments, values = _assignments(merged, fields, now)
            values.extend([job_id, expected_generation, expected_retry_count])
            cursor = connection.execute(
                f"UPDATE audit_jobs SET {', '.join(assignments)}"
                " WHERE job_id = ? AND status = 'queued'"
                " AND generation = ? AND retry_count = ?"
                " AND worker_id IS NULL AND lease_expires_at IS NULL",
                values,
            )
            if cursor.rowcount != 1:
                return None
            trace_record = TraceRecord(
                trace_id=trace_id,
                job_id=job_id,
                artifact_version=artifact_version,
                model=model,
                call_count=call_count,
                steps=steps or [],
                trace=trace or {},
                created_at=now,
                job_generation=merged.generation,
                lease_token=current.lease_token,
                trace_kind=trace_kind,
            )
            already_stored = (
                absorb_duplicate_trace_id
                and connection.execute(
                    "SELECT 1 FROM audit_traces WHERE trace_id = ?", (trace_id,)
                ).fetchone()
                is not None
            )
            if not already_stored:
                try:
                    self._insert_trace(connection, trace_record)
                except Exception as exc:
                    raise TraceWriteError(
                        f"failed to persist trace {trace_id}: {exc}"
                    ) from exc
            self._maybe_record_terminal_locked(
                connection, current.status, merged
            )
        return merged

    def cancel_job(
        self, job_id: str, *, expected_generation: int | None = None
    ) -> JobRecord | None:
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                return None
            current = JobRecord.from_row(row)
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
            now = utc_now()
            cursor = connection.execute(
                "UPDATE audit_jobs SET status = 'cancelled', finished_at = ?,"
                " updated_at = ?, next_retry_at = NULL, worker_id = NULL,"
                " lease_expires_at = NULL"
                " WHERE job_id = ? AND status = 'queued' AND generation = ?"
                " AND retry_count = ?",
                (now, now, job_id, current.generation, current.retry_count),
            )
            if cursor.rowcount != 1:
                return None
            updated = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            record = JobRecord.from_row(updated)
            self._maybe_record_terminal_locked(
                connection, current.status, record
            )
        return record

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
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            current = self._fenced_job(
                connection,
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
            next_retry_at = _shift_ts(delay)
            now = utc_now()
            cursor = connection.execute(
                "UPDATE audit_jobs SET status = 'queued', retry_count = ?,"
                " next_retry_at = ?, execution_status = NULL, label = NULL,"
                " applicability = NULL, reason = NULL, error_code = NULL,"
                " latency_ms = NULL, prompt_tokens = NULL, completion_tokens = NULL,"
                " cache_hit = 0, prediction_json = NULL, worker_id = NULL,"
                " lease_expires_at = NULL, started_at = NULL, finished_at = NULL,"
                " updated_at = ?"
                " WHERE job_id = ? AND status = 'running' AND worker_id = ?"
                " AND lease_token = ? AND generation = ?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    retry_count,
                    next_retry_at,
                    now,
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                    now,
                ),
            )
            if cursor.rowcount != 1:
                return None
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            record = JobRecord.from_row(row)
            self._append_outbox(
                "job.retry",
                record,
                exchange_name="audit.retry.exchange",
                routing_key=f"job.retry.{delay}s",
                retry_attempt=retry_count,
                payload=outbox_payload(
                    record,
                    retry_attempt=retry_count,
                    next_retry_at=next_retry_at,
                    error=error,
                ),
            )
        return record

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
        now = utc_now()
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            current = self._fenced_job(
                connection,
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
            cursor = connection.execute(
                "UPDATE audit_jobs SET status = 'failed', dead_lettered = 1,"
                " execution_status = NULL, label = NULL, applicability = NULL,"
                " reason = ?, error_code = ?, latency_ms = NULL, prompt_tokens = NULL,"
                " completion_tokens = NULL, cache_hit = 0, prediction_json = NULL,"
                " next_retry_at = NULL, lease_expires_at = NULL, finished_at = ?,"
                " updated_at = ?"
                " WHERE job_id = ? AND status = 'running' AND worker_id = ?"
                " AND lease_token = ? AND generation = ?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    error[:500],
                    error_code,
                    now,
                    now,
                    job_id,
                    worker_id,
                    lease_token,
                    generation,
                    now,
                ),
            )
            if cursor.rowcount != 1:
                return None
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            record = JobRecord.from_row(row)
            if trace_id is not None:
                trace_record = TraceRecord(
                    trace_id=trace_id,
                    job_id=job_id,
                    artifact_version=artifact_version or "unknown",
                    model=model or "unknown",
                    call_count=call_count,
                    steps=steps or [],
                    trace=trace or {},
                    created_at=now,
                    job_generation=record.generation,
                    lease_token=lease_token,
                    trace_kind="dead_letter",
                )
                try:
                    self._insert_trace(connection, trace_record)
                except Exception as exc:
                    raise TraceWriteError(
                        f"failed to persist trace {trace_id}: {exc}"
                    ) from exc
            self._append_outbox(
                "job.dlq",
                record,
                exchange_name="audit.dlx",
                routing_key="job.dlq",
                retry_attempt=record.retry_count,
                payload=outbox_payload(
                    record,
                    retry_attempt=record.retry_count,
                    error=error,
                    error_code=error_code,
                ),
            )
            self._maybe_record_terminal_locked(
                connection, current.status, record
            )
        return record

    @staticmethod
    def _outbox_event_backed(
        event: OutboxEvent,
        batches: Mapping[str, sqlite3.Row],
        jobs: Mapping[str, sqlite3.Row],
    ) -> bool:
        job = jobs.get(event.aggregate_id)
        if job is None or job["generation"] != event.job_generation:
            return False
        if job["batch_id"] not in batches:
            return False
        if event.event_type == "job.enqueued":
            return (
                job["status"] == "queued"
                and job["worker_id"] is None
                and job["lease_expires_at"] is None
            )
        if event.event_type == "job.retry":
            return (
                job["retry_count"] == event.retry_attempt
                and job["status"] == "queued"
            )
        if event.event_type == "job.dlq":
            return bool(job["dead_lettered"]) and job["status"] == "failed"
        return True

    def _verify_pending_coordination_locked(
        self, pending: Mapping[str, Any]
    ) -> bool | None:
        """Decide whether the pending transaction's delta is durable.

        Returns ``True`` when the candidate delta matches committed business
        rows, ``False`` when it is definitively absent (rolled back) and
        ``None`` when the database cannot be read to decide safely. Only the
        transaction's own delta is checked, so previously confirmed events from
        other batches or generations are always preserved.
        """
        (
            snapshot_outbox,
            snapshot_seq,
            snapshot_batch_events,
            snapshot_batch_event_id,
            snapshot_pointer,
        ) = pending["snapshot"]
        (
            candidate_outbox,
            candidate_seq,
            candidate_batch_events,
            candidate_batch_event_id,
            candidate_pointer,
        ) = pending["candidate"]
        try:
            connection = self.connect()
            if connection.in_transaction:
                return None
            batch_rows = connection.execute(
                "SELECT batch_id, batch_generation, event_seq, terminal_jobs,"
                " completed_at FROM audit_batches"
            ).fetchall()
            job_rows = connection.execute(
                "SELECT job_id, batch_id, generation, retry_count, status,"
                " dead_lettered, worker_id, lease_expires_at FROM audit_jobs"
            ).fetchall()
        except Exception as exc:  # noqa: BLE001 - stay conservative, retry later
            logger.warning(
                "sqlite.coordination_settlement_failed",
                extra={"error_type": type(exc).__name__},
            )
            return None
        batches = {row["batch_id"]: row for row in batch_rows}
        jobs = {row["job_id"]: row for row in job_rows}
        changed_outbox = {
            event_id: event
            for event_id, event in candidate_outbox.items()
            if event_id not in snapshot_outbox
            or snapshot_outbox[event_id] != event
        }
        removed_outbox = set(snapshot_outbox) - set(candidate_outbox)
        snapshot_events_by_id = {
            event.event_id: event for event in snapshot_batch_events
        }
        candidate_events_by_id = {
            event.event_id: event for event in candidate_batch_events
        }
        added_batch_events = [
            event
            for event in candidate_batch_events
            if event.event_id not in snapshot_events_by_id
            or snapshot_events_by_id[event.event_id] != event
        ]
        removed_batch_events = [
            event
            for event in snapshot_batch_events
            if event.event_id not in candidate_events_by_id
        ]
        pointer_changed = candidate_pointer != snapshot_pointer
        counters_changed = (
            candidate_seq != snapshot_seq
            or candidate_batch_event_id != snapshot_batch_event_id
        )
        if removed_outbox or removed_batch_events:
            # No supported coordination path removes events; treat as
            # unverifiable rather than guess.
            return None
        if pointer_changed and not changed_outbox and not added_batch_events:
            return None
        if not changed_outbox and not added_batch_events:
            if counters_changed:
                return None
            # A transaction without coordination deltas (for example a plain
            # job update) leaves the mirror unchanged whether it committed or
            # rolled back, so the empty delta is safe to settle.
            return True
        for event in changed_outbox.values():
            if not self._outbox_event_backed(event, batches, jobs):
                return False
        for event in added_batch_events:
            batch = batches.get(event.batch_id)
            if batch is None:
                return False
            if event.batch_generation != batch["batch_generation"]:
                return False
            if event.seq > batch["event_seq"]:
                return False
            if event.job_id is not None:
                job = jobs.get(event.job_id)
                if job is None or job["batch_id"] != event.batch_id:
                    return False
        return True

    def _settle_pending_coordination_locked(self) -> bool:
        """Apply or discard the pending transaction delta before its next use."""
        pending = self._pending_coordination
        if pending is None:
            if self._coordination_needs_rebuild:
                self._coordination_needs_rebuild = False
            return True
        decision = self._verify_pending_coordination_locked(pending)
        if decision is None:
            # Isolate the unverified delta: keep only the pre-transaction
            # snapshot visible and retain the pending record for a later retry.
            self._restore_coordination_locked(pending["snapshot"])
            self._coordination_needs_rebuild = True
            logger.warning(
                "sqlite.coordination_settlement_pending",
                extra={"reason": "unable_to_verify"},
            )
            return False
        if decision is True:
            self._apply_coordination_locked(pending["candidate"])
            outcome = "committed"
        else:
            self._restore_coordination_locked(pending["snapshot"])
            outcome = "rolled_back"
        self._pending_coordination = None
        self._coordination_needs_rebuild = False
        logger.warning(
            "sqlite.coordination_settled",
            extra={"outcome": outcome},
        )
        return True

    def claim_outbox_events(
        self, limit: int, *, lock_owner: str, lease_seconds: float
    ) -> list[OutboxEvent]:
        if limit < 1:
            return []
        if float(lease_seconds) < 0:
            raise ValueError("lease_seconds must be >= 0")
        now = utc_now()
        claim_token = str(uuid4())
        locked_until = _shift_ts(lease_seconds)
        with self._lock:
            if not self._coordination_ready_locked():
                return []
            due = sorted(
                (
                    event
                    for event in self._outbox_events.values()
                    if event.status == "pending"
                    and (event.available_at is None or event.available_at <= now)
                ),
                key=lambda event: (event.available_at or "", event.event_id),
            )[:limit]
            for event in due:
                event.status = "publishing"
                event.lock_owner = lock_owner
                event.claim_token = claim_token
                event.locked_until = locked_until
                event.attempts += 1
            return [event.model_copy(deep=True) for event in due]

    def mark_outbox_published(self, event_id: int, *, claim_token: str) -> bool:
        with self._lock:
            if not self._coordination_ready_locked():
                return False
            event = self._outbox_events.get(int(event_id))
            if (
                event is None
                or event.status != "publishing"
                or event.claim_token != claim_token
            ):
                return False
            event.status = "published"
            event.published_at = utc_now()
            event.lock_owner = None
            event.claim_token = None
            event.locked_until = None
            return True

    def mark_outbox_retry(
        self,
        event_id: int,
        *,
        claim_token: str,
        error: str,
        next_available_at: Any,
        max_attempts: int,
    ) -> str:
        with self._lock:
            if not self._coordination_ready_locked():
                return "stale"
            event = self._outbox_events.get(int(event_id))
            if (
                event is None
                or event.status != "publishing"
                or event.claim_token != claim_token
            ):
                return "stale"
            event.last_error = error[:1000]
            event.lock_owner = None
            event.claim_token = None
            event.locked_until = None
            if event.attempts >= max_attempts:
                event.status = "failed"
                return "failed"
            event.status = "pending"
            event.available_at = _ts_text(next_available_at)
            return "pending"

    def requeue_expired_outbox(self, limit: int = 100) -> int:
        now = utc_now()
        with self._lock:
            if not self._coordination_ready_locked():
                return 0
            expired = [
                event
                for event in sorted(
                    self._outbox_events.values(), key=lambda item: item.event_id
                )
                if event.status == "publishing"
                and event.locked_until is not None
                and event.locked_until <= now
            ][:limit]
            for event in expired:
                event.status = "pending"
                event.lock_owner = None
                event.claim_token = None
                event.locked_until = None
            return len(expired)

    def renew_outbox_claim(
        self, event_id: int, *, claim_token: str, lease_seconds: float
    ) -> bool:
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        with self._lock:
            event = self._outbox_events.get(int(event_id))
            if (
                event is None
                or event.status != "publishing"
                or event.claim_token != claim_token
            ):
                return False
            event.locked_until = _shift_ts(lease_seconds)
            return True

    def release_outbox_claim(self, event_id: int, *, claim_token: str) -> bool:
        """Return an unstarted claimed event to pending for another relay."""
        with self._lock:
            event = self._outbox_events.get(int(event_id))
            if (
                event is None
                or event.status != "publishing"
                or event.claim_token != claim_token
            ):
                return False
            event.status = "pending"
            event.lock_owner = None
            event.claim_token = None
            event.locked_until = None
            event.attempts = max(0, event.attempts - 1)
            event.available_at = utc_now()
            return True

    def recover_expired_running_leases(self, limit: int = 100) -> int:
        """Enqueue recovery events for expired running jobs with no successor.

        Keeps the expired ``running`` row unchanged so the next consumer's
        ``acquire_job_lease`` can take over with ``was_recovered=True``.
        """
        if limit < 1:
            return 0
        now = utc_now()
        with self._coord_atomic(), self.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM audit_jobs WHERE status = 'running'"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
                " ORDER BY job_id ASC LIMIT ?",
                (now, int(limit)),
            ).fetchall()
            created = 0
            for row in rows:
                record = JobRecord.from_row(row)
                if any(
                    event.status in {"pending", "publishing"}
                    and event.event_type == "job.enqueued"
                    and event.aggregate_id == record.job_id
                    and event.job_generation == record.generation
                    for event in self._outbox_events.values()
                ):
                    continue
                self._append_outbox(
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
        with self._lock:
            pending = [
                event
                for event in self._outbox_events.values()
                if event.status == "pending"
            ]
            if not pending:
                return 0, None
            now_dt = datetime.now(timezone.utc)
            ages: list[float] = []
            for event in pending:
                stamp = event.available_at or event.created_at
                if not stamp:
                    ages.append(0.0)
                    continue
                try:
                    ages.append(max(0.0, (now_dt - _parse_ts(stamp)).total_seconds()))
                except ValueError:
                    ages.append(0.0)
            return len(pending), max(ages)

    def list_batch_events_after(
        self, batch_id: str, after_seq: int, limit: int = 200
    ) -> list[BatchEvent]:
        with self._lock:
            if not self._coordination_ready_locked():
                return []
            events = [
                event
                for event in self._batch_events
                if event.batch_id == batch_id and event.seq > after_seq
            ]
        events.sort(key=lambda event: event.seq)
        return [event.model_copy(deep=True) for event in events[:limit]]

    def batch_stream_snapshot(
        self, batch_id: str, *, job_limit: int = 100000
    ) -> tuple[BatchRecord, list[JobRecord], int]:
        with self.transaction() as connection:
            batch_row = connection.execute(
                "SELECT * FROM audit_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if batch_row is None:
                raise KeyError(f"batch not found: {batch_id}")
            job_rows = connection.execute(
                "SELECT * FROM audit_jobs WHERE batch_id = ?"
                " ORDER BY created_at ASC, job_id ASC LIMIT ?",
                (batch_id, int(job_limit)),
            ).fetchall()
        with self._lock:
            watermark = max(
                (
                    int(event.seq)
                    for event in self._batch_events
                    if event.batch_id == batch_id
                ),
                default=0,
            )
        return (
            BatchRecord.from_row(batch_row),
            [JobRecord.from_row(row) for row in job_rows],
            watermark,
        )

    def count_dlq_jobs(self) -> int:
        row = self._fetch_one(
            "SELECT COUNT(*) AS total FROM audit_jobs WHERE dead_lettered = 1"
        )
        if row is None:
            return 0
        try:
            return int(row["total"])
        except Exception:  # noqa: BLE001
            return int(row[0])

    def list_dlq_jobs(self, limit: int = 100, offset: int = 0) -> list[JobRecord]:
        rows = self._fetch_all(
            "SELECT * FROM audit_jobs WHERE dead_lettered = 1"
            " ORDER BY updated_at DESC, job_id DESC LIMIT ? OFFSET ?",
            (limit, offset),
        )
        return [JobRecord.from_row(row) for row in rows]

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
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._require_release_locked()
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"job not found: {job_id}")
            current = JobRecord.from_row(row)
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
            batch_row = connection.execute(
                "SELECT * FROM audit_batches WHERE batch_id = ?", (current.batch_id,)
            ).fetchone()
            if batch_row is not None:
                batch = BatchRecord.from_row(batch_row)
                terminal_jobs = batch.terminal_jobs - 1
                if terminal_jobs < 0:
                    raise ValueError(
                        f"terminal_jobs would become negative for batch {batch.batch_id}"
                    )
                batch_generation = batch.batch_generation
                completed_at = batch.completed_at
                if completed_at is not None:
                    batch_generation += 1
                    completed_at = None
                connection.execute(
                    "UPDATE audit_batches SET terminal_jobs = ?,"
                    " batch_generation = ?, completed_at = ? WHERE batch_id = ?",
                    (terminal_jobs, batch_generation, completed_at, batch.batch_id),
                )
            now = utc_now()
            new_priority = current.priority if priority is None else int(priority)
            cursor = connection.execute(
                "UPDATE audit_jobs SET status = 'queued', generation = generation + 1,"
                " retry_count = 0, dead_lettered = 0, next_retry_at = NULL,"
                " worker_id = NULL, lease_expires_at = NULL, started_at = NULL,"
                " finished_at = NULL, execution_status = NULL, label = NULL,"
                " applicability = NULL, reason = NULL, error_code = NULL,"
                " latency_ms = NULL, prompt_tokens = NULL, completion_tokens = NULL,"
                " cache_hit = 0, prediction_json = NULL, priority = ?, updated_at = ?"
                " WHERE job_id = ? AND status = 'failed'",
                (new_priority, now, job_id),
            )
            if cursor.rowcount != 1:
                raise JobReplayError(f"job {job_id} is no longer failed")
            updated = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            record = JobRecord.from_row(updated)
            self._append_outbox(
                "job.enqueued",
                record,
                exchange_name="audit.direct",
                routing_key="job.run",
                payload=outbox_payload(record, retry_attempt=0),
            )
        return record

    def enter_release_switch(
        self, owner: str, lease_seconds: float
    ) -> ReleasePointerRecord:
        if not owner:
            raise ValueError("owner must be non-empty")
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        with self._coord_atomic(), self.transaction() as connection:
            pointer = self._pointer_locked()
            if pointer is None:
                raise ReleaseInProgress("release pointer singleton row is missing")
            now_text = utc_now()
            now_dt = _parse_ts(now_text)
            if pointer.state == "switching":
                if (
                    pointer.switch_locked_until is not None
                    and _parse_ts(pointer.switch_locked_until) > now_dt
                ):
                    raise ReleaseInProgress(
                        "release pointer is already switching with an active lease"
                    )
            elif pointer.state != "idle":
                raise ReleaseInProgress(
                    f"release pointer is already {pointer.state}"
                )
            rows = connection.execute(
                "SELECT status, next_retry_at FROM audit_jobs"
                " WHERE status IN ('queued', 'running')"
            ).fetchall()
            queued = sum(
                1
                for row in rows
                if row["status"] == "queued" and row["next_retry_at"] is None
            )
            pending_retry = sum(
                1
                for row in rows
                if row["status"] == "queued" and row["next_retry_at"] is not None
            )
            running = sum(1 for row in rows if row["status"] == "running")
            if queued or running or pending_retry:
                raise ReleaseInProgress(
                    f"release switch blocked: queued={queued} running={running}"
                    f" pending_retry={pending_retry}"
                )
            active_outbox = sum(
                1
                for event in self._outbox_events.values()
                if event.event_type in {"job.enqueued", "job.retry"}
                and event.status in {"pending", "publishing"}
            )
            if active_outbox:
                raise ReleaseInProgress(
                    f"release switch blocked: active_outbox={active_outbox}"
                )
            switch_token = str(uuid4())
            expires_at = _iso(
                now_dt + timedelta(seconds=float(lease_seconds))
            )
            self._release_pointer = pointer.model_copy(
                update={
                    "state": "switching",
                    "switch_owner": owner,
                    "switch_token": switch_token,
                    "switch_locked_until": expires_at,
                    "updated_at": now_text,
                }
            )
            return self._release_pointer.model_copy(deep=True)

    def renew_release_switch(
        self, owner: str, switch_token: str, lease_seconds: float
    ) -> bool:
        if not owner or not switch_token:
            return False
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be > 0")
        with self._coord_atomic():
            pointer = self._pointer_locked()
            if pointer is None or pointer.state != "switching":
                return False
            if (
                pointer.switch_owner != owner
                or pointer.switch_token != switch_token
            ):
                return False
            now_dt = datetime.now(timezone.utc)
            if pointer.switch_locked_until is None or _parse_ts(
                pointer.switch_locked_until
            ) <= now_dt:
                return False
            self._release_pointer = pointer.model_copy(
                update={
                    "switch_locked_until": _iso(
                        now_dt + timedelta(seconds=float(lease_seconds))
                    ),
                    "updated_at": _iso(now_dt),
                }
            )
            return True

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
        with self._coord_atomic():
            pointer = self._pointer_locked()
            if pointer is None:
                raise ReleaseInProgress("release pointer singleton row is missing")
            now_dt = datetime.now(timezone.utc)
            if (
                pointer.state != "switching"
                or pointer.release_epoch != expected_epoch
                or pointer.switch_owner != owner
            ):
                raise ReleaseInProgress("release pointer CAS failed")
            if pointer.switch_locked_until is None or _parse_ts(
                pointer.switch_locked_until
            ) <= now_dt:
                raise ReleaseInProgress("release switch lock expired or missing")
            if (
                switch_token is None
                or pointer.switch_token is None
                or switch_token != pointer.switch_token
            ):
                raise ReleaseInProgress("release switch token mismatch")
            update: dict[str, Any] = {
                "release_epoch": pointer.release_epoch + 1,
                "state": "idle",
                "switch_owner": None,
                "switch_token": None,
                "switch_locked_until": None,
                "active_sha256": active_sha256,
                "active_object_key": active_object_key,
                "active_path": active_path,
                "baseline_sha256": (
                    pointer.baseline_sha256
                    if baseline_sha256 is None
                    else baseline_sha256
                ),
                "baseline_object_key": (
                    pointer.baseline_object_key
                    if baseline_object_key is None
                    else baseline_object_key
                ),
                "updated_at": _iso(now_dt),
            }
            self._release_pointer = pointer.model_copy(update=update)
            return self._release_pointer.model_copy(deep=True)

    def abort_release_switch(
        self, owner: str, switch_token: str | None = None
    ) -> bool:
        if not owner:
            raise ValueError("owner is required")
        if not switch_token:
            return False
        with self._coord_atomic():
            pointer = self._pointer_locked()
            if pointer is None or pointer.state != "switching":
                return False
            now_dt = datetime.now(timezone.utc)
            if (
                pointer.switch_owner != owner
                or pointer.switch_token is None
                or switch_token != pointer.switch_token
                or pointer.switch_locked_until is None
                or _parse_ts(pointer.switch_locked_until) <= now_dt
            ):
                return False
            self._release_pointer = pointer.model_copy(
                update={
                    "state": "idle",
                    "switch_owner": None,
                    "switch_token": None,
                    "switch_locked_until": None,
                    "updated_at": _iso(now_dt),
                }
            )
            return True

    def get_release_pointer(self) -> ReleasePointerRecord:
        with self._lock:
            pointer = self._pointer_locked()
            if pointer is None:
                raise RuntimeError("release_pointer singleton row is missing")
            return pointer.model_copy(deep=True)

    def list_failed_outbox_events(
        self, limit: int = 100, offset: int = 0
    ) -> list[OutboxEvent]:
        with self._lock:
            if not self._coordination_ready_locked():
                return []
            failed = sorted(
                (
                    event
                    for event in self._outbox_events.values()
                    if event.status == "failed"
                ),
                key=lambda event: event.event_id,
                reverse=True,
            )[offset : offset + limit]
            return [event.model_copy(deep=True) for event in failed]

    def requeue_failed_outbox_event(self, event_id: int) -> bool:
        with self._coord_atomic(), self.transaction() as connection:
            try:
                pointer = self._require_release_locked()
            except ReleaseInProgress:
                return False
            event = self._outbox_events.get(int(event_id))
            if event is None or event.status != "failed":
                return False
            if event.event_type in {"job.enqueued", "job.retry"}:
                row = connection.execute(
                    "SELECT * FROM audit_jobs WHERE job_id = ?",
                    (event.aggregate_id,),
                ).fetchone()
                if row is None:
                    return False
                job = JobRecord.from_row(row)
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
                row = connection.execute(
                    "SELECT * FROM audit_jobs WHERE job_id = ?",
                    (event.aggregate_id,),
                ).fetchone()
                if row is None:
                    return False
                job = JobRecord.from_row(row)
                if (
                    job.generation != event.job_generation
                    or job.retry_count != event.retry_attempt
                    or job.artifact_sha256 != pointer.active_sha256
                    or job.status != "failed"
                    or not job.dead_lettered
                ):
                    return False
            event.status = "pending"
            event.attempts = 0
            event.available_at = utc_now()
            event.lock_owner = None
            event.claim_token = None
            event.locked_until = None
            event.last_error = None
            event.published_at = None
            return True
