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

import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence

from service.schemas import (
    Applicability,
    BatchRecord,
    EvalReportRecord,
    ExecutionStatus,
    JobRecord,
    JobStatus,
    ReleaseEventRecord,
    RunMode,
    TraceRecord,
    VerdictLabel,
)

SCHEMA_VERSION = 1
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


def utc_now() -> str:
    """UTC timestamp with microseconds, lexicographically sortable."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _dump_json(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _job_assignments(
    merged: JobRecord, changes: Mapping[str, Any], now: str
) -> tuple[list[str], list[Any]]:
    """Build the SET clause for a job update from the validated merged record."""
    assignments: list[str] = []
    values: list[Any] = []
    for field in changes:
        column = "prediction_json" if field == "prediction" else field
        value = getattr(merged, field)
        if field == "prediction":
            value = _dump_json(value)
        elif field == "cache_hit":
            value = 1 if value else 0
        assignments.append(f"{column} = ?")
        values.append(value)
    assignments.append("updated_at = ?")
    values.append(now)
    return assignments, values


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
        for version, statements in _MIGRATIONS:
            connection.execute("BEGIN IMMEDIATE")
            try:
                already_applied = connection.execute(
                    "SELECT 1 FROM schema_migrations WHERE version = ?", (version,)
                ).fetchone()
                if already_applied is None:
                    for statement in statements:
                        connection.execute(statement)
                    connection.execute(
                        "INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)",
                        (version, utc_now()),
                    )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    def table_names(self) -> set[str]:
        rows = self._fetch_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )
        return {row["name"] for row in rows}

    def applied_versions(self) -> list[int]:
        return [row["version"] for row in self._fetch_all(
            "SELECT version FROM schema_migrations ORDER BY version"
        )]

    # -- low-level helpers ----------------------------------------------------

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialise a write transaction; roll back on any exception."""
        connection = self.connect()
        with self._lock:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.rollback()
                raise
            connection.commit()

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
        )
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO audit_batches("
                "batch_id, name, source_type, mode, artifact_sha256, total_jobs,"
                " created_at, input_root) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.batch_id,
                    record.name,
                    record.source_type,
                    record.mode,
                    record.artifact_sha256,
                    record.total_jobs,
                    record.created_at,
                    record.input_root,
                ),
            )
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
            "SELECT * FROM audit_batches ORDER BY created_at DESC, rowid DESC LIMIT ?",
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
        )
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO audit_jobs("
                "job_id, batch_id, audit_unit_id, rule_id, rule_version,"
                " idempotency_key, status, attempt_count, execution_status, label,"
                " applicability, reason, error_code, latency_ms, prompt_tokens,"
                " completion_tokens, cache_hit, prediction_json, created_at, updated_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                    1 if record.cache_hit else 0,
                    _dump_json(record.prediction),
                    record.created_at,
                    record.updated_at,
                ),
            )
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
            f"{where} ORDER BY created_at ASC, rowid ASC LIMIT ? OFFSET ?",
            params,
        )
        return [JobRecord.from_row(row) for row in rows]

    def update_job(self, job_id: str, **changes: Any) -> JobRecord:
        """Merge ``changes`` into a job and persist only after the record validates."""
        unknown = set(changes) - JOB_UPDATE_FIELDS
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        if not changes:
            return self.get_job(job_id)

        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM audit_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"job not found: {job_id}")
            current = JobRecord.from_row(row)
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
        with self.transaction() as connection:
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
        with self.transaction() as connection:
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
                    self._insert_trace(connection, record)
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
            " ORDER BY updated_at DESC, rowid DESC LIMIT 1",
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
            " steps_json, trace_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                record.trace_id,
                record.job_id,
                record.artifact_version,
                record.model,
                record.call_count,
                _dump_json(record.steps),
                _dump_json(record.trace),
                record.created_at,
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
        )
        with self.transaction() as connection:
            self._insert_trace(connection, record)
        return record

    def get_trace_for_job(self, job_id: str) -> TraceRecord | None:
        row = self._fetch_one(
            "SELECT * FROM audit_traces WHERE job_id = ?"
            " ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (job_id,),
        )
        return None if row is None else TraceRecord.from_row(row)

    def list_traces_for_job(self, job_id: str) -> list[TraceRecord]:
        """Every trace for a job in creation order, including recovery markers."""
        rows = self._fetch_all(
            "SELECT * FROM audit_traces WHERE job_id = ?"
            " ORDER BY created_at ASC, rowid ASC",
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
        )
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO eval_reports("
                "eval_id, batch_id, plugin_id, status, metrics_json,"
                " diagnostics_count, report_path, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.eval_id,
                    record.batch_id,
                    record.plugin_id,
                    record.status,
                    _dump_json(record.metrics),
                    record.diagnostics_count,
                    record.report_path,
                    record.created_at,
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
                "SELECT * FROM eval_reports ORDER BY created_at DESC, rowid DESC"
            )
        else:
            rows = self._fetch_all(
                "SELECT * FROM eval_reports WHERE batch_id = ?"
                " ORDER BY created_at DESC, rowid DESC",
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
        )
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO artifact_releases("
                "event_id, action, baseline_sha256, candidate_sha256, active_sha256,"
                " loaded_engine, promotion_eligible, gate_report_path, detail_json,"
                " created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                ),
            )
        return record

    def list_release_events(self, limit: int = 100) -> list[ReleaseEventRecord]:
        rows = self._fetch_all(
            "SELECT * FROM artifact_releases"
            " ORDER BY created_at DESC, rowid DESC LIMIT ?",
            (limit,),
        )
        return [ReleaseEventRecord.from_row(row) for row in rows]
