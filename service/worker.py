"""Asynchronous audit worker pool with idempotent reuse and crash recovery.

The service process owns one ``WorkerManager``. It consumes ``audit_jobs`` rows
in state ``queued``, runs the blocking kernel work in a thread (``asyncio``
would otherwise stall on the VLM round-trip), and persists the outcome. The
database is the source of truth for the queue:

* ``queued`` jobs are (re)loaded on ``start()``, so a process restart never
  loses work;
* rows left in ``running`` by a previous process are reset to ``queued`` before
  consumption begins and announced as ``interrupted_recovered``;
* a protocol-level ``execution_status="error"`` still finishes the job as
  ``completed`` -- only infrastructure failures mark it ``failed``.

Writers do not take an extra lock: ``Database`` serialises writes with a single
connection, a re-entrant lock and ``BEGIN IMMEDIATE`` transactions.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from service.db import Database, TraceWriteError
from service.events import EventBus
from service.observability import get_logger

logger = get_logger("service.worker")
_STOP = object()
_HASH_CHUNK = 1024 * 1024
_EXECUTION_STATUSES = ("completed", "error")


class WorkerError(RuntimeError):
    """A rejected worker operation, carrying a stable machine-readable code."""

    def __init__(
        self,
        code: str,
        message: str | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message or code)
        self.code = code
        self.detail = dict(detail or {})


# -- content-addressed idempotency ------------------------------------------


def canonical_task_json(task: Mapping[str, Any]) -> str:
    """Serialise a task deterministically for hashing.

    Object keys are sorted, whitespace is stripped and non-finite numbers are
    rejected, so the same task always hashes to the same bytes regardless of
    how the caller built the mapping.
    """
    if not isinstance(task, Mapping):
        raise WorkerError("invalid_task", "task must be a mapping")
    try:
        return json.dumps(
            dict(task),
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise WorkerError("invalid_task", f"task is not canonical JSON: {exc}") from exc


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(_HASH_CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def material_file_hashes(
    task: Mapping[str, Any], input_root: str | Path | None
) -> list[dict[str, Any]]:
    """Hash every task material by relative path under ``input_root``.

    Rows are ordered by ``material_id`` so list order in the task cannot change
    the key. A missing, unreadable or out-of-root file contributes
    ``sha256=None`` instead of raising: the key stays computable and a job whose
    input was deleted still deduplicates to a stable value.
    """
    materials = task.get("materials")
    if not isinstance(materials, list):
        raise WorkerError("invalid_task", "task materials must be a list")
    root = Path(input_root).resolve() if input_root is not None else None
    rows: list[dict[str, Any]] = []
    for item in materials:
        if not isinstance(item, Mapping):
            raise WorkerError("invalid_task", "task material must be a mapping")
        material_id = item.get("material_id")
        relative_path = item.get("relative_path")
        digest: str | None = None
        if (
            root is not None
            and isinstance(relative_path, str)
            and relative_path
            and not Path(relative_path).is_absolute()
        ):
            candidate = (root / relative_path).resolve()
            try:
                candidate.relative_to(root)
            except ValueError:
                digest = None
            else:
                if candidate.is_file():
                    try:
                        digest = _sha256_file(candidate)
                    except OSError:
                        digest = None
        rows.append(
            {
                "material_id": material_id,
                "relative_path": relative_path,
                "sha256": digest,
            }
        )
    rows.sort(key=lambda row: (str(row["material_id"]), str(row["relative_path"])))
    return rows


def idempotency_key(
    task: Mapping[str, Any],
    *,
    input_root: str | Path | None = None,
    artifact_sha256: str,
    mode: str,
) -> str:
    """``sha256(canonical_task_json + material_file_hashes + artifact + mode)``."""
    if not isinstance(artifact_sha256, str) or not artifact_sha256:
        raise WorkerError("invalid_artifact", "artifact_sha256 is required")
    if not isinstance(mode, str) or not mode:
        raise WorkerError("invalid_mode", "mode is required")
    materials_json = json.dumps(
        material_file_hashes(task, input_root),
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    payload = "\x1f".join(
        (canonical_task_json(task), materials_json, artifact_sha256, mode)
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# -- worker pool -------------------------------------------------------------


@dataclass(frozen=True)
class _QueuedJob:
    job_id: str
    use_idempotency: bool


def _read_tasks(path: Path) -> dict[str, dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON on line {number}: {exc}") from exc
        if not isinstance(row, dict):
            raise ValueError(f"line {number} is not a JSON object")
        audit_unit_id = row.get("audit_unit_id")
        if not isinstance(audit_unit_id, str) or not audit_unit_id:
            raise ValueError(f"line {number} has no audit_unit_id")
        rows[audit_unit_id] = row
    return rows


class WorkerManager:
    """Concurrent, recoverable executor for queued audit jobs."""

    def __init__(
        self,
        db: Database,
        adapter: Any,
        *,
        max_concurrency: int = 4,
        events: EventBus | None = None,
    ) -> None:
        if not isinstance(max_concurrency, int) or max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self.db = db
        self.adapter = adapter
        self.max_concurrency = max_concurrency
        self.events = events if events is not None else EventBus()

        self._queue: "asyncio.Queue[Any]" = asyncio.Queue()
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._pending: set[str] = set()
        self._running: set[str] = set()
        self._inflight: set[asyncio.Task[Any]] = set()
        self._batches_done: set[str] = set()
        # Batches whose registration/finalize task is still running locally;
        # rescan must not race that task for the same queued jobs.
        self._finalizing_batches: set[str] = set()
        # Jobs already adopted by this worker (pending, running or parked as a
        # single-flight follower) so a queued rescan never offers them twice.
        self._adopted: set[str] = set()
        self._batch_use_idempotency: dict[str, bool] = {}
        # Idempotency key -> event set when the leader job stops executing.
        # Waiters park here instead of racing a duplicate model call.
        self._inflight_keys: dict[str, asyncio.Event] = {}
        self._task_cache: dict[str, tuple[Path, dict[str, dict[str, Any]]]] = {}
        self._dispatcher: asyncio.Task[Any] | None = None
        self._started = False
        self._stopping = False
        self.rescan_interval_seconds = 0.5

    # -- lifecycle -----------------------------------------------------------

    @property
    def queue_depth(self) -> int:
        """Jobs accepted but not yet executing (spec: non-negative ``int``)."""
        return len(self._pending)

    async def start(self) -> None:
        """Recover interrupted jobs, then adopt every queued job in SQLite."""
        if self._started:
            return
        self.events.bind_loop()
        self._recover_interrupted()
        self._stopping = False
        self._started = True
        self._dispatcher = asyncio.create_task(
            self._dispatch_loop(), name="audit-worker-dispatch"
        )
        for job in self.db.list_jobs(status="queued", limit=100_000):
            option = self._persisted_use_idempotency(job.batch_id)
            if option is None:
                # Transient option read failure: leave queued for rescan.
                continue
            await self._offer(job, use_idempotency=option)

    async def stop(self, *, timeout: float | None = 30.0) -> None:
        """Stop dispatching, then wait for in-flight jobs up to ``timeout``.

        Job records that are still ``queued`` stay queued in SQLite and are
        adopted by the next ``start()``.
        """
        if not self._started:
            return
        self._stopping = True
        await self._queue.put(_STOP)
        dispatcher, self._dispatcher = self._dispatcher, None
        if dispatcher is not None:
            await dispatcher
        inflight = set(self._inflight)
        if inflight:
            done, pending = await asyncio.wait(inflight, timeout=timeout)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        self._started = False

    # -- public operations ---------------------------------------------------

    async def enqueue(
        self, job_ids: Iterable[str], *, use_idempotency: bool | None = None
    ) -> list[str]:
        if not self._started or self._stopping:
            raise WorkerError("worker_not_started", "worker is not accepting jobs")
        offered: list[str] = []
        for job_id in job_ids:
            job = self._get_job(job_id)
            if job.status != "queued":
                raise WorkerError(
                    "job_not_queued", f"job {job_id} is {job.status}"
                )
            effective = use_idempotency
            if effective is None:
                effective = self._persisted_use_idempotency(job.batch_id)
                if effective is None:
                    continue
            if await self._offer(job, use_idempotency=effective):
                offered.append(job_id)
        return offered

    async def enqueue_batch(
        self, batch_id: str, *, use_idempotency: bool | None = None
    ) -> list[str]:
        job_ids = [
            job.job_id
            for job in self.db.list_jobs(batch_id=batch_id, status="queued", limit=100_000)
        ]
        return await self.enqueue(job_ids, use_idempotency=use_idempotency)

    def begin_finalize(self, batch_id: str) -> None:
        self._finalizing_batches.add(batch_id)

    def end_finalize(self, batch_id: str) -> None:
        self._finalizing_batches.discard(batch_id)

    def _persisted_use_idempotency(self, batch_id: str) -> bool | None:
        """Scheduling option persisted with the batch at registration time.

        Only a successful lookup is cached. A transient read failure returns
        ``None`` so the caller leaves the job queued for a later retry/rescan
        instead of silently granting reuse (and without poisoning the cache).
        """
        cached = self._batch_use_idempotency.get(batch_id)
        if cached is not None:
            return cached
        try:
            batch = self.db.get_batch(batch_id)
        except KeyError:
            # A missing batch cannot be resolved later; let normal task
            # resolution fail the job, without caching a reuse decision.
            return True
        except Exception as exc:  # noqa: BLE001 - transient read failure
            logger.warning(
                "worker.batch_option_lookup_failed",
                extra={
                    "batch_id": batch_id,
                    "error_type": type(exc).__name__,
                },
            )
            return None
        value = bool(getattr(batch, "use_idempotency", True))
        self._batch_use_idempotency[batch_id] = value
        return value

    async def rescan_queued(self) -> list[str]:
        """Adopt committed-but-unqueued local jobs after an enqueue failure.

        The periodic lifespan sweep calls this so a committed batch can never
        remain ``queued`` with an empty in-process queue. The persisted batch
        scheduling option drives whether a job may reuse a prior result, and
        jobs owned by a finalize task or already parked as single-flight
        followers are skipped so repeated rescans never add duplicate slots.
        """
        if not self._started or self._stopping:
            return []
        offered: list[str] = []
        for job in self.db.list_jobs(status="queued", limit=100_000):
            if job.batch_id in self._finalizing_batches:
                continue
            if (
                job.job_id in self._adopted
                or job.job_id in self._pending
                or job.job_id in self._running
            ):
                continue
            option = self._persisted_use_idempotency(job.batch_id)
            if option is None:
                # Transient option read failure: skip this round, keep queued.
                continue
            if await self._offer(job, use_idempotency=option):
                offered.append(job.job_id)
        return offered

    def cancel(self, job_id: str) -> Any:
        """Cancel a ``queued`` job. Running jobs cannot be cancelled."""
        if not self._started:
            raise WorkerError("worker_not_started", "worker is not running")
        self._get_job(job_id)
        if job_id in self._running:
            raise WorkerError("job_not_cancellable", f"job {job_id} is running")
        updated = self.db.transition_job(
            job_id, expected_status="queued", status="cancelled"
        )
        if updated is None:
            current = self._get_job(job_id)
            raise WorkerError(
                "job_not_cancellable", f"job {job_id} is {current.status}"
            )
        self._pending.discard(job_id)
        self._adopted.discard(job_id)
        self.events.publish(
            updated.batch_id, {"type": "job_cancelled", "job_id": job_id}
        )
        self._maybe_batch_done(updated.batch_id)
        return updated

    async def retry(
        self, job_id: str, *, use_idempotency: bool | None = None
    ) -> Any:
        """Return a ``failed`` job to the queue, keeping its attempt count."""
        if not self._started or self._stopping:
            raise WorkerError("worker_not_started", "worker is not accepting jobs")
        job = self._get_job(job_id)
        if job.status != "failed":
            raise WorkerError("job_not_retryable", f"job {job_id} is {job.status}")
        updated = self.db.transition_job(
            job_id,
            expected_status="failed",
            status="queued",
            execution_status=None,
            label=None,
            applicability=None,
            reason=None,
            error_code=None,
            latency_ms=None,
            prompt_tokens=None,
            completion_tokens=None,
            cache_hit=False,
            prediction=None,
        )
        if updated is None:
            current = self._get_job(job_id)
            raise WorkerError("job_not_retryable", f"job {job_id} is {current.status}")
        effective = use_idempotency
        if effective is None:
            effective = self._persisted_use_idempotency(updated.batch_id)
        if effective is not None:
            await self._offer(updated, use_idempotency=effective)
        return updated

    async def wait_idle(self, timeout: float | None = None) -> None:
        """Wait until nothing is queued, running or in flight."""

        async def _wait() -> None:
            while True:
                if (
                    not self._pending
                    and not self._running
                    and not self._inflight
                    and self._queue.empty()
                ):
                    return
                await asyncio.sleep(0.01)

        if timeout is None:
            await _wait()
        else:
            await asyncio.wait_for(_wait(), timeout)

    # -- recovery and dispatch ----------------------------------------------

    def _recover_interrupted(self) -> None:
        for job in self.db.list_jobs(status="running", limit=100_000):
            recovered = self.db.transition_job(
                job.job_id, expected_status="running", status="queued"
            )
            if recovered is None:
                continue
            self._record_recovery_trace(recovered)
            self.events.publish(
                recovered.batch_id,
                {
                    "type": "interrupted_recovered",
                    "job_id": recovered.job_id,
                    "previous_status": "running",
                },
            )

    def _record_recovery_trace(self, job: Any) -> None:
        """Persist a durable marker so recovery survives with no SSE listeners."""
        artifact_version = getattr(self.adapter, "version", None)
        model = getattr(self.adapter, "model", None)
        self.db.add_trace(
            trace_id=uuid4().hex,
            job_id=job.job_id,
            artifact_version=(
                artifact_version
                if isinstance(artifact_version, str) and artifact_version
                else "unknown"
            ),
            model=model if isinstance(model, str) and model else "unknown",
            call_count=0,
            steps=[],
            trace={
                "event": "interrupted_recovered",
                "previous_status": "running",
                "job_id": job.job_id,
                "batch_id": job.batch_id,
                "audit_unit_id": job.audit_unit_id,
            },
        )

    async def _offer(self, job: Any, *, use_idempotency: bool) -> bool:
        if job.status != "queued":
            return False
        if job.job_id in self._pending or job.job_id in self._running:
            return False
        if job.job_id in self._adopted:
            return False
        self._pending.add(job.job_id)
        self._adopted.add(job.job_id)
        self._batches_done.discard(job.batch_id)
        await self._queue.put(_QueuedJob(job.job_id, use_idempotency))
        return True

    async def _dispatch_loop(self) -> None:
        while True:
            item = await self._queue.get()
            if item is _STOP:
                self._queue.task_done()
                return
            slot = asyncio.create_task(self._run_slot(item))
            self._inflight.add(slot)
            slot.add_done_callback(self._inflight.discard)

    async def _run_slot(self, item: _QueuedJob) -> None:
        try:
            async with self._semaphore:
                self._pending.discard(item.job_id)
                await self._run_job(item)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive catch-all
            try:
                job = self.db.get_job(item.job_id)
                self._fail(
                    job,
                    "worker_internal_error",
                    f"{type(exc).__name__}: {exc}"[:300],
                )
            except Exception:
                pass
        finally:
            self._pending.discard(item.job_id)
            self._running.discard(item.job_id)
            self._adopted.discard(item.job_id)
            self._queue.task_done()

    # -- one job -------------------------------------------------------------

    async def _run_job(self, item: _QueuedJob) -> None:
        try:
            job = self.db.get_job(item.job_id)
        except KeyError:
            return
        if job.status != "queued":
            return
        try:
            task, input_root = self._resolve_task(job)
        except WorkerError as exc:
            self._fail(job, exc.code, str(exc))
            return

        inflight_key: str | None = (
            job.idempotency_key if item.use_idempotency and job.idempotency_key else None
        )
        if inflight_key is not None:
            while True:
                reusable = self.db.find_reusable_job(inflight_key)
                if reusable is not None and reusable.job_id != job.job_id:
                    try:
                        self._reuse(job, reusable)
                    except TraceWriteError as exc:
                        # The completion and its Trace were rolled back together;
                        # the job is still queued and must fail, not look completed.
                        self._fail(job, "trace_persist_failed", str(exc)[:300])
                    return
                leader_stop = self._inflight_keys.get(inflight_key)
                if leader_stop is None:
                    break
                # Another job with the same key is executing. Wait for it and
                # then re-check for a reusable result; if it failed, this job
                # becomes the next leader rather than duplicating its call.
                await leader_stop.wait()

        # Claim the single-flight slot without awaiting in between, so exactly
        # one job for a key executes while the others park on the event.
        leader_stop = asyncio.Event()
        if inflight_key is not None:
            self._inflight_keys[inflight_key] = leader_stop

        try:
            running = self.db.transition_job(
                job.job_id,
                expected_status="queued",
                status="running",
                attempt_count=job.attempt_count + 1,
            )
            if running is None:
                # A concurrent cancel won the race; nothing to execute.
                return
            self._running.add(job.job_id)
            self.events.publish(
                running.batch_id,
                {
                    "type": "job_started",
                    "job_id": job.job_id,
                    "audit_unit_id": running.audit_unit_id,
                    "attempt": running.attempt_count,
                },
            )
            try:
                prediction, trace, metrics = await asyncio.to_thread(
                    self.adapter.execute_unit, task, input_root
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Infrastructure failure (adapter bug, invalid task shape, ...).
                self._fail(
                    running,
                    "worker_execution_exception",
                    f"{type(exc).__name__}: {exc}"[:300],
                )
                return
            try:
                self._finish(running, prediction, trace, metrics)
            except TraceWriteError as exc:
                # The status CAS rolled back with the failed Trace insert, so the
                # job is still running and this failure is safe to record.
                self._fail(running, "trace_persist_failed", str(exc)[:300])
            except Exception as exc:
                self._fail(
                    running,
                    "invalid_adapter_result",
                    f"{type(exc).__name__}: {exc}"[:300],
                )
        finally:
            if inflight_key is not None:
                if self._inflight_keys.get(inflight_key) is leader_stop:
                    self._inflight_keys.pop(inflight_key, None)
                leader_stop.set()

    def _finish(
        self,
        job: Any,
        prediction: Any,
        trace: Any,
        metrics: Any,
    ) -> None:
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
        updated = self.db.transition_job_with_trace(
            job.job_id,
            expected_status="running",
            trace_id=trace_id,
            artifact_version=artifact_version,
            model=model,
            call_count=int(metrics.get("call_count") or 0),
            steps=(
                list(metrics["steps"])
                if isinstance(metrics.get("steps"), list)
                else []
            ),
            trace=dict(trace) if isinstance(trace, Mapping) else {},
            # Recorded archive replays share one trace_id; the first stored
            # Trace is authoritative and later completions absorb the clash.
            absorb_duplicate_trace_id=True,
            status="completed",
            execution_status=execution_status,
            label=prediction.get("label"),
            applicability=prediction.get("applicability"),
            reason=prediction.get("reason"),
            error_code=prediction.get("error_code"),
            latency_ms=metrics.get("latency_ms"),
            prompt_tokens=metrics.get("prompt_tokens"),
            completion_tokens=metrics.get("completion_tokens"),
            cache_hit=bool(metrics.get("cache_hit")),
            prediction=dict(prediction),
        )
        if updated is None:
            # Another writer already moved the job off ``running``; do not
            # overwrite its decision or fork a Trace row for it.
            return
        if isinstance(metrics.get("steps"), list):
            self.events.publish(
                updated.batch_id,
                {
                    "type": "stage_update",
                    "job_id": job.job_id,
                    "steps": list(metrics["steps"]),
                },
            )
        self.events.publish(
            updated.batch_id,
            {
                "type": "job_finished",
                "job_id": job.job_id,
                "status": "completed",
                "execution_status": updated.execution_status,
                "label": updated.label,
                "cache_hit": updated.cache_hit,
            },
        )
        self._maybe_batch_done(updated.batch_id)

    def _reuse(self, job: Any, reusable: Any) -> None:
        """Copy a completed prediction; the VLM is never called again."""
        source_trace = self.db.get_trace_for_job(reusable.job_id)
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
        updated = self.db.transition_job_with_trace(
            job.job_id,
            expected_status="queued",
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
            status="completed",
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
            # The job was cancelled between the dedup lookup and this claim.
            return
        self.events.publish(
            updated.batch_id,
            {
                "type": "job_finished",
                "job_id": job.job_id,
                "status": "completed",
                "execution_status": updated.execution_status,
                "label": updated.label,
                "cache_hit": True,
            },
        )
        self._maybe_batch_done(updated.batch_id)

    def _fail(self, job: Any, code: str, reason: str) -> None:
        try:
            updated = self.db.transition_job(
                job.job_id,
                expected_status=("queued", "running"),
                status="failed",
                execution_status=None,
                label=None,
                applicability=None,
                reason=reason,
                error_code=code,
                prediction=None,
            )
        except Exception:  # pragma: no cover - the record may have vanished
            return
        if updated is None:
            # Cancelled or otherwise settled elsewhere; leave that decision.
            return
        self.events.publish(
            updated.batch_id,
            {
                "type": "job_finished",
                "job_id": job.job_id,
                "status": "failed",
                "execution_status": None,
                "label": None,
                "error_code": code,
            },
        )
        self._maybe_batch_done(updated.batch_id)

    # -- helpers -------------------------------------------------------------

    def _resolve_task(self, job: Any) -> tuple[dict[str, Any], Path]:
        try:
            batch = self.db.get_batch(job.batch_id)
        except KeyError as exc:
            raise WorkerError(
                "task_unavailable", f"batch not found: {job.batch_id}"
            ) from exc
        cached = self._task_cache.get(job.batch_id)
        if cached is None:
            if not batch.input_root:
                raise WorkerError("task_unavailable", "batch has no input root")
            root = Path(batch.input_root)
            tasks_path = root / "tasks.jsonl"
            if not tasks_path.is_file():
                raise WorkerError("task_unavailable", "batch has no tasks.jsonl")
            try:
                rows = _read_tasks(tasks_path)
            except ValueError as exc:
                raise WorkerError("task_unavailable", str(exc)) from exc
            cached = (root, rows)
            self._task_cache[job.batch_id] = cached
        root, rows = cached
        task = rows.get(job.audit_unit_id)
        if task is None:
            raise WorkerError(
                "task_unavailable", f"task not found: {job.audit_unit_id}"
            )
        return task, root

    def _maybe_batch_done(self, batch_id: str) -> None:
        if batch_id in self._batches_done:
            return
        active = [
            job
            for job in self.db.list_jobs(batch_id=batch_id, limit=100_000)
            if job.status in ("queued", "running")
        ]
        if active:
            return
        self._batches_done.add(batch_id)
        self.events.publish(
            batch_id,
            {"type": "batch_done", "batch_id": batch_id},
        )

    def _get_job(self, job_id: str) -> Any:
        try:
            return self.db.get_job(job_id)
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc
