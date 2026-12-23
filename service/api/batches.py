"""Batch creation, inspection and SSE progress endpoints."""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from contextlib import nullcontext
from pathlib import Path
from typing import Any, AsyncIterator, Iterable, Mapping

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from service import intake as intake_module
from service import kernel_env
from service.api import (
    get_adapter,
    get_commands,
    get_db,
    get_events,
    get_material_store,
)
from service.config import Settings
from service.db import Database, utc_now
from service.events import EventBus, Subscription
from service.intake import (
    Intake,
    IntakeError,
    IntakeOrphanReclaimer,
    StagedObjects,
    discard_staged_prefixes,
    promote_staged_objects,
    stage_batch_objects,
)
from service.observability import get_logger
from service.schemas import BatchRecord, JobRecord
from service.worker import WorkerManager, idempotency_key

router = APIRouter(tags=["batches"])
logger = get_logger("service.batches")

TERMINAL_STATUSES = ("completed", "failed", "cancelled")
STATUS_ORDER = ("queued", "running", "completed", "failed", "cancelled")
SSE_HEARTBEAT_SECONDS = 15.0


class PresetRequest(BaseModel):
    preset: str = "demo"
    rule_ids: list[str] | None = None
    mode: str | None = None
    use_idempotency: bool = True
    name: str | None = None
    priority: int = Field(default=5, ge=0, le=10, strict=True)


def _rule_rows(settings: Settings | None = None) -> tuple[dict[str, Any], ...]:
    return tuple(kernel_env.rule_rows(settings))


def _is_program(rule_id: str, settings: Settings | None = None) -> bool:
    return kernel_env.is_program(rule_id, settings)


def rule_catalog(settings: Settings | None = None) -> list[dict[str, Any]]:
    return [
        {
            "rule_id": row["rule_id"],
            "rule_version": row["version"],
            "title": row["title"],
            "rule_text": row["rule_text"],
            "execution_path": (
                "program" if _is_program(row["rule_id"], settings) else "generic_model"
            ),
        }
        for row in _rule_rows(settings)
    ]


def _rule_index(
    settings: Settings | None = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    return {(row["rule_id"], row["version"]): row for row in _rule_rows(settings)}


def _validate_rule(
    rule_id: str, rule_version: str, settings: Settings | None = None
) -> dict[str, Any]:
    rule = _rule_index(settings).get((rule_id, rule_version))
    if rule is None:
        raise IntakeError(
            "unknown_rule", f"unknown rule {rule_id}@{rule_version}"
        )
    return rule


@router.get("/rules")
def list_rules(request: Request) -> dict[str, Any]:
    rules = rule_catalog(request.app.state.settings)
    return {"count": len(rules), "rules": rules}


def _job_payload(job: Any) -> dict[str, Any]:
    prediction = job.prediction or {}
    return {
        "job_id": job.job_id,
        "batch_id": job.batch_id,
        "audit_unit_id": job.audit_unit_id,
        "rule_id": job.rule_id,
        "rule_version": job.rule_version,
        "status": job.status,
        "execution_status": job.execution_status,
        "label": job.label,
        "applicability": job.applicability,
        "reason": job.reason,
        "error_code": job.error_code,
        "latency_ms": job.latency_ms,
        "prompt_tokens": job.prompt_tokens,
        "completion_tokens": job.completion_tokens,
        "total_tokens": (job.prompt_tokens or 0) + (job.completion_tokens or 0),
        "cache_hit": job.cache_hit,
        "attempt_count": job.attempt_count,
        "priority": getattr(job, "priority", 5),
        "generation": getattr(job, "generation", 1),
        "retry_count": getattr(job, "retry_count", 0),
        "dead_lettered": bool(getattr(job, "dead_lettered", False)),
        "mode": prediction.get("mode"),
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    }


def _counts(jobs: Iterable[Any]) -> dict[str, int]:
    counts = {status: 0 for status in STATUS_ORDER}
    count = 0
    execution_errors = 0
    for job in jobs:
        count += 1
        if job.status in counts:
            counts[job.status] += 1
        if job.status == "completed" and job.execution_status == "error":
            execution_errors += 1
    counts["total"] = count
    counts["execution_errors"] = execution_errors
    return counts


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(fraction * len(ordered)))
    return round(ordered[rank - 1], 2)


def _metrics(jobs: list[Any]) -> dict[str, Any]:
    latencies = [job.latency_ms for job in jobs if job.latency_ms is not None]
    prompt = sum(job.prompt_tokens or 0 for job in jobs)
    completion = sum(job.completion_tokens or 0 for job in jobs)
    completed = [job for job in jobs if job.status == "completed"]
    hits = sum(1 for job in completed if job.cache_hit)
    return {
        "total_tokens": prompt + completion,
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "cache_hits": hits,
        "cache_hit_rate": round(hits / len(completed), 4) if completed else 0.0,
        "latency_p50_ms": _percentile(latencies, 0.50),
        "latency_p95_ms": _percentile(latencies, 0.95),
        "latency_avg_ms": round(sum(latencies) / len(latencies), 2) if latencies else None,
    }


def _batch_payload(batch: Any, jobs: list[Any]) -> dict[str, Any]:
    return {
        "batch_id": batch.batch_id,
        "name": batch.name,
        "source_type": batch.source_type,
        "mode": batch.mode,
        "artifact_sha256": batch.artifact_sha256,
        "total_jobs": batch.total_jobs,
        "batch_generation": int(getattr(batch, "batch_generation", 1) or 1),
        "created_at": batch.created_at,
        "counts": _counts(jobs),
        "metrics": _metrics(jobs),
    }


def _read_tasks(path: Path) -> list[dict[str, Any]]:
    tasks: list[dict[str, Any]] = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        row = json.loads(line)
        if not isinstance(row, dict) or not row.get("audit_unit_id"):
            raise ValueError(f"invalid task on line {number}")
        tasks.append(row)
    return tasks


def _materials_json_for_task(
    task: Mapping[str, Any], staged: StagedObjects | None
) -> list[dict[str, Any]] | None:
    if staged is None:
        return None
    entries: list[dict[str, Any]] = []
    for material in task.get("materials", []):
        relative_path = material.get("relative_path")
        info = staged.materials.get(relative_path)
        if info is None:
            raise IntakeError(
                "material_missing",
                "staged metadata is missing for a task material",
                {"relative_path": relative_path},
            )
        entries.append(
            {
                "material_id": material.get("material_id"),
                "role": material.get("role"),
                "relative_path": relative_path,
                "media_type": material.get("media_type"),
                "page_index": material.get("page_index", 1),
                "object_key": info["object_key"],
                "sha256": info["sha256"],
                "size": info["size"],
            }
        )
    return entries


def _register_batch(
    db: Database,
    adapter: Any,
    *,
    batch_id: str,
    input_root: Path | None,
    source_type: str,
    tasks: list[dict[str, Any]],
    name: str,
    manifest_key: str | None = None,
    manifest_sha256: str | None = None,
    staged: StagedObjects | None = None,
    enqueue_outbox: bool = False,
    use_idempotency: bool = True,
    priority: int = 5,
) -> None:
    now = utc_now()
    batch_record = BatchRecord(
        batch_id=batch_id,
        name=name,
        source_type=source_type,
        mode=adapter.mode,
        artifact_sha256=adapter.version,
        total_jobs=len(tasks),
        created_at=now,
        input_root=None if input_root is None else str(input_root),
        manifest_key=manifest_key,
        manifest_sha256=manifest_sha256,
        use_idempotency=use_idempotency,
    )
    jobs: list[JobRecord] = []
    for index, task in enumerate(tasks, 1):
        jobs.append(
            JobRecord(
                job_id=f"{batch_id}-{index:04d}",
                batch_id=batch_id,
                audit_unit_id=task["audit_unit_id"],
                rule_id=task["rule_id"],
                rule_version=task["rule_version"],
                idempotency_key=idempotency_key(
                    task,
                    input_root=input_root,
                    artifact_sha256=adapter.version,
                    mode=adapter.mode,
                ),
                status="queued",
                created_at=now,
                updated_at=now,
                artifact_sha256=adapter.version,
                task_json=dict(task),
                materials_json=_materials_json_for_task(task, staged),
            )
        )
    db.create_batch_with_outbox(
        batch_record,
        jobs,
        priority=priority,
        enqueue_outbox=enqueue_outbox,
    )


def _registration_state(db: Database, batch_id: str) -> bool | None:
    """Settle the outcome of a registration transaction.

    Returns ``True`` only after the original transaction has visibly
    committed, ``False`` only after its transaction lock is released and the
    batch is definitively absent, and ``None`` when the outcome is unknown.
    A single plain ``SELECT`` without settlement is never treated as proof of
    rollback.
    """
    verifier = getattr(db, "verify_batch_registration", None)
    if callable(verifier):
        try:
            state = verifier(batch_id)
        except Exception:  # noqa: BLE001 - unknown outcome stays conservative
            state = None
        if state is True or state is False:
            return state
        logger.warning(
            "batch.registration_state_unknown",
            extra={"batch_id": batch_id},
        )
        return None
    # Compatibility for minimal test doubles that predate settlement support.
    # Without a settlement verifier a bare KeyError cannot prove rollback, so
    # the outcome stays unknown and the committed prefix is kept.
    try:
        db.get_batch(batch_id)
    except Exception:  # noqa: BLE001 - unknown commit result must be conservative
        logger.warning(
            "batch.registration_state_unknown",
            extra={"batch_id": batch_id},
        )
        return None
    return True


def _schedule_orphan_cleanup(
    request: Request, db: Database, store: Any, batch_id: str, prefix: str
) -> None:
    """Queue delayed, reference-checked cleanup for an unknown registration."""
    reclaimer = getattr(request.app.state, "intake_orphan_reclaimer", None)
    if reclaimer is None:
        settings = getattr(request.app.state, "settings", None)
        intake_dir = getattr(settings, "intake_dir", None)
        reclaimer = IntakeOrphanReclaimer(store, db, intake_dir=intake_dir)
        request.app.state.intake_orphan_reclaimer = reclaimer
    reclaimer.schedule(batch_id, prefix=prefix)


def _safe_delete_prefix(store: Any, prefix: str) -> None:
    try:
        store.delete_prefix(prefix)
    except Exception:  # noqa: BLE001 - compensation is best effort
        logger.warning(
            "batch.object_cleanup_failed",
            extra={"prefix": prefix},
        )


def _finalize_registration_sync(
    request: Request,
    db: Database,
    adapter: Any,
    store: Any,
    *,
    batch_id: str,
    input_root: Path | None,
    source_type: str,
    tasks: list[dict[str, Any]],
    name: str,
    staged: StagedObjects,
    intake: Intake | None,
    use_idempotency: bool = True,
    priority: int = 5,
) -> None:
    """Own promotion, the registration transaction and its compensation.

    This whole synchronous unit runs in one bounded worker thread: the
    database transaction is never split across threads, and the executor
    thread retains compensation responsibility even if the request handling
    task is cancelled while the thread is still running.
    """
    settings: Settings = request.app.state.settings
    try:
        promote_staged_objects(store, staged)
    except BaseException:
        discard_staged_prefixes(store, batch_id)
        if intake is not None:
            intake.discard(batch_id)
        raise
    try:
        with _release_guard(request):
            _register_batch(
                db,
                adapter,
                batch_id=batch_id,
                input_root=input_root,
                source_type=source_type,
                tasks=tasks,
                name=name,
                manifest_key=staged.manifest_key,
                manifest_sha256=staged.manifest_sha256,
                staged=staged,
                enqueue_outbox=settings.is_distributed,
                use_idempotency=use_idempotency,
                priority=priority,
            )
    except BaseException:
        state = _registration_state(db, batch_id)
        if state is False:
            # Confirmed rollback: both committed objects and local intake are
            # unreferenced and safe to remove immediately.
            discard_staged_prefixes(store, batch_id)
            if intake is not None:
                intake.discard(batch_id)
        else:
            # Known committed or still unknown: keep committed objects (and
            # the local input tree), clean only the transient staging prefix.
            # For an unknown outcome, schedule delayed reference-checked
            # cleanup instead of trusting one empty read.
            _safe_delete_prefix(store, f"{staged.staging_prefix}/")
            if state is None:
                _schedule_orphan_cleanup(
                    request,
                    db,
                    store,
                    batch_id,
                    f"{staged.committed_prefix}/",
                )
        raise
    else:
        _safe_delete_prefix(store, f"{staged.staging_prefix}/")


async def _run_protected_finalize(request: Request, coro: Any) -> Any:
    """Run promotion/registration/local enqueue under application lifecycle.

    The returned task is owned by ``app.state.finalize_tasks`` so a cancelled
    request coroutine cannot strand a committed batch: the background task
    keeps running to either clean up a rollback or finish local scheduling.
    """
    tasks = getattr(request.app.state, "finalize_tasks", None)
    if tasks is None:
        tasks = set()
        request.app.state.finalize_tasks = tasks
    task = asyncio.create_task(coro, name="batch-finalize")
    tasks.add(task)

    def _finished(completed: asyncio.Task[Any]) -> None:
        tasks.discard(completed)
        if completed.cancelled():
            return
        try:
            error = completed.exception()
        except BaseException as exc:  # noqa: BLE001 - consume safely
            error = exc
        if error is not None:
            logger.warning(
                "batch.finalize_task_failed",
                extra={"error_type": type(error).__name__},
            )

    task.add_done_callback(_finished)
    return await asyncio.shield(task)


async def _finalize_batch(
    request: Request,
    db: Database,
    adapter: Any,
    worker: WorkerManager,
    store: Any,
    *,
    batch_id: str,
    input_root: Path | None,
    source_type: str,
    tasks: list[dict[str, Any]],
    name: str,
    staged: StagedObjects,
    intake: Intake | None,
    use_idempotency: bool,
    priority: int = 5,
) -> None:
    settings: Settings = request.app.state.settings

    async def finalize() -> None:
        # The blocking thread owns promotion + the database transaction and
        # compensates its own failure. Local enqueue belongs in the same
        # protected task so cancellation of the HTTP request cannot leave a
        # committed batch queued with no scheduler.
        mark_finalizing = getattr(worker, "begin_finalize", None)
        if callable(mark_finalizing):
            mark_finalizing(batch_id)
        try:
            await asyncio.to_thread(
                _finalize_registration_sync,
                request,
                db,
                adapter,
                store,
                batch_id=batch_id,
                input_root=input_root,
                source_type=source_type,
                tasks=tasks,
                name=name,
                staged=staged,
                intake=intake,
                use_idempotency=use_idempotency,
                priority=priority,
            )
            if not settings.is_distributed:
                try:
                    await _enqueue(worker, batch_id, use_idempotency)
                except Exception:  # noqa: BLE001 - queued rescan will retry
                    logger.warning(
                        "batch.local_enqueue_failed",
                        extra={"batch_id": batch_id},
                    )
                    raise
        finally:
            end_finalizing = getattr(worker, "end_finalize", None)
            if callable(end_finalizing):
                end_finalizing(batch_id)

    await _run_protected_finalize(request, finalize())


async def _enqueue(
    worker: WorkerManager, batch_id: str, use_idempotency: bool
) -> None:
    await worker.enqueue_batch(batch_id, use_idempotency=use_idempotency)


def _release_guard(request: Request) -> Any:
    """Latch shared with activate/rollback; absent only in bare test apps."""
    guard = getattr(request.app.state, "release_guard", None)
    return guard.enqueue() if guard is not None else nullcontext()


async def _ensure_release_adapter(request: Request) -> None:
    """Converge the API adapter to the authoritative PG release pointer.

    A second API replica may still hold an older (or missing) engine when a
    peer activates/rolls back a release. Before creating batches we either
    download/verify the active immutable artifact or fail closed with 409.
    """
    settings: Settings = request.app.state.settings
    if not getattr(settings, "is_distributed", False):
        return
    from service.release_guard import ReleaseInProgress

    state = request.app.state
    database = state.db
    adapter_error = getattr(state, "adapter_error", None)
    if adapter_error:
        raise ReleaseInProgress(
            f"release is not ready on this API replica: {adapter_error}"
        )
    try:
        pointer = await asyncio.to_thread(database.get_release_pointer)
    except Exception as exc:  # noqa: BLE001
        raise ReleaseInProgress(
            f"release pointer unavailable: {type(exc).__name__}"
        ) from exc
    if getattr(pointer, "state", "idle") != "idle":
        raise ReleaseInProgress("release switch is in progress; retry batch intake")
    active_sha = getattr(pointer, "active_sha256", None)
    if not active_sha:
        raise ReleaseInProgress("release pointer has no active artifact")
    adapter = getattr(state, "adapter", None)
    engine = getattr(adapter, "version", None)
    if adapter is not None and engine == active_sha:
        return
    lock = getattr(state, "release_sync_lock", None)
    if lock is None:
        lock = asyncio.Lock()
        state.release_sync_lock = lock
    async with lock:
        adapter = getattr(state, "adapter", None)
        if adapter is not None and getattr(adapter, "version", None) == active_sha:
            return
        object_key = getattr(pointer, "active_object_key", None)
        store = getattr(state, "material_store", None)
        if not object_key or store is None:
            raise ReleaseInProgress(
                "active release artifact is unavailable on this API replica"
            )
        try:
            from service.backends.artifacts import materialize_artifact

            path = await asyncio.to_thread(
                materialize_artifact,
                store,
                object_key=object_key,
                expected_sha256=active_sha,
                target_root=Path(settings.audit_data_dir) / "release-artifacts",
            )
            coordination = getattr(state, "coordination", None)
            if kernel_env.is_standalone(settings):
                from service.standalone_kernel import standalone_adapter

                resolved = kernel_env.resolve_standalone_artifacts_dir(path)
                replacement = await asyncio.to_thread(
                    standalone_adapter,
                    resolved,
                    settings=settings,
                    shared_coordination=coordination,
                )
            else:
                from service.adapter import AuditorAdapter

                replacement = await asyncio.to_thread(
                    AuditorAdapter.from_settings,
                    settings.model_copy(update={"audit_artifacts_dir": path}),
                    shared_coordination=coordination,
                )
            if getattr(replacement, "version", None) != active_sha:
                close = getattr(replacement, "close", None)
                if callable(close):
                    close()
                raise ValueError("loaded release artifact version mismatch")
        except Exception as exc:  # noqa: BLE001
            raise ReleaseInProgress(
                f"release artifact convergence failed: {type(exc).__name__}"
            ) from exc
        previous = adapter
        state.adapter = replacement
        state.adapter_error = None
        loaded = getattr(replacement, "artifacts_dir", None)
        if loaded is not None:
            settings.audit_artifacts_dir = Path(loaded)
        try:
            from service.main import reset_engine_state

            reset_engine_state()
        except ImportError:  # pragma: no cover
            pass
        if previous is not None and previous is not replacement:
            close = getattr(previous, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001
                    pass


@router.post("/batches/preset", status_code=202)
async def create_preset_batch(
    body: PresetRequest,
    request: Request,
    db: Database = Depends(get_db),
    adapter: Any = Depends(get_adapter),
    worker: Any = Depends(get_commands),
    store: Any = Depends(get_material_store),
) -> dict[str, Any]:
    await _ensure_release_adapter(request)
    adapter = request.app.state.adapter
    settings: Settings = request.app.state.settings
    standalone = kernel_env.is_standalone(settings)
    allowed_presets = {"demo", "standalone-demo"} if standalone else {"demo"}
    if body.preset not in allowed_presets:
        raise IntakeError("unknown_preset", f"unknown preset {body.preset!r}")
    if body.mode is not None and body.mode != adapter.mode:
        raise IntakeError(
            "mode_mismatch",
            f"service runs in {adapter.mode!r} mode, not {body.mode!r}",
        )
    demo_inputs = kernel_env.demo_inputs(settings)
    tasks = _read_tasks(demo_inputs / "tasks.jsonl")
    if body.rule_ids:
        known = {(row["rule_id"], row["version"]) for row in _rule_rows(settings)}
        for rule_id in body.rule_ids:
            if not any(item[0] == rule_id for item in known):
                raise IntakeError("unknown_rule", f"unknown rule {rule_id!r}")
        wanted = set(body.rule_ids)
        tasks = [task for task in tasks if task["rule_id"] in wanted]
    if not tasks:
        raise IntakeError("empty_batch", "no preset tasks match the rule filter")
    if len(tasks) > settings.audit_max_batch_tasks:
        raise IntakeError(
            "too_many_tasks",
            f"batch exceeds {settings.audit_max_batch_tasks} tasks",
        )

    batch_id = uuid.uuid4().hex
    staged = await asyncio.to_thread(
        stage_batch_objects,
        store,
        batch_id,
        demo_inputs,
        tasks,
        max_material_bytes=settings.audit_max_upload_mb * 1024 * 1024,
    )
    await _finalize_batch(
        request,
        db,
        adapter,
        worker,
        store,
        batch_id=batch_id,
        input_root=demo_inputs,
        source_type="preset",
        tasks=tasks,
        name=body.name or f"preset:{body.preset}",
        staged=staged,
        intake=None,
        use_idempotency=body.use_idempotency,
        priority=body.priority,
    )
    return {
        "batch_id": batch_id,
        "total_jobs": len(tasks),
        "mode": adapter.mode,
        "source_type": "preset",
        "priority": body.priority,
    }


UPLOAD_CHUNK_BYTES = 1024 * 1024


async def _read_upload(
    file: UploadFile, *, single_limit: int, remaining_total: int
) -> tuple[bytes, int]:
    """Stream one file, charging both its own cap and the shared batch budget.

    Reads at most one byte past the effective limit so an oversized body is
    rejected during streaming instead of being buffered in memory.
    """
    limit = min(single_limit, remaining_total)
    if limit <= 0:
        await file.close()
        raise IntakeError("upload_too_large", "upload exceeds the configured limit")
    chunks: list[bytes] = []
    total = 0
    try:
        while True:
            chunk = await file.read(min(UPLOAD_CHUNK_BYTES, limit - total + 1))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise IntakeError(
                    "upload_too_large", "upload exceeds the configured limit"
                )
            chunks.append(chunk)
    finally:
        await file.close()
    return b"".join(chunks), total


async def _close_uploads(files: Iterable[UploadFile]) -> None:
    for file in files:
        try:
            await file.close()
        except Exception:  # noqa: BLE001 - best-effort stream cleanup
            pass


def _parse_priority(raw: str | None) -> int:
    if raw is None:
        return 5
    text = raw.strip()
    if not text or not text.isdigit():
        raise IntakeError(
            "invalid_priority", "priority must be an integer between 0 and 10"
        )
    value = int(text)
    if value < 0 or value > 10:
        raise IntakeError(
            "invalid_priority", "priority must be an integer between 0 and 10"
        )
    return value


def _parse_roles(raw: str | None, count: int) -> list[str]:
    if raw is None or not raw.strip():
        return ["product"] * count
    try:
        roles = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise IntakeError("invalid_roles", "roles must be a JSON array") from exc
    if not isinstance(roles, list) or not all(
        isinstance(item, str) and item.strip() for item in roles
    ):
        raise IntakeError("invalid_roles", "roles must be a JSON array of strings")
    if len(roles) != count:
        raise IntakeError("invalid_roles", "roles must match the material count")
    return roles


@router.post("/batches/upload", status_code=202)
async def upload_batch(
    request: Request,
    archive: UploadFile | None = File(default=None),
    rule_id: str | None = Form(default=None),
    rule_version: str | None = Form(default=None),
    metadata: str | None = Form(default=None),
    roles: str | None = Form(default=None),
    audit_unit_id: str | None = Form(default=None),
    sample_id: str | None = Form(default=None),
    review_date: str | None = Form(default=None),
    priority: str | None = Form(default=None),
    use_idempotency: bool = Form(default=True),
    materials: list[UploadFile] | None = File(default=None),
    db: Database = Depends(get_db),
    adapter: Any = Depends(get_adapter),
    worker: Any = Depends(get_commands),
    store: Any = Depends(get_material_store),
) -> dict[str, Any]:
    await _ensure_release_adapter(request)
    adapter = request.app.state.adapter
    settings: Settings = request.app.state.settings
    effective_priority = _parse_priority(priority)
    intake = Intake.from_settings(settings, material_store=store)
    upload_limit = settings.audit_max_upload_mb * 1024 * 1024
    remaining_total = upload_limit

    if archive is not None:
        if rule_id or materials:
            raise IntakeError(
                "invalid_upload",
                "send either an archive or single-task form fields, not both",
            )
        data, _ = await _read_upload(
            archive, single_limit=upload_limit, remaining_total=remaining_total
        )
        result = await asyncio.to_thread(intake.create_from_zip, data)
    else:
        if not rule_id or not rule_version:
            raise IntakeError(
                "invalid_upload", "rule_id and rule_version are required"
            )
        _validate_rule(rule_id, rule_version, settings)
        files = materials or []
        if not files:
            raise IntakeError("invalid_materials", "at least one material is required")
        prepared = []
        try:
            role_list = _parse_roles(roles, len(files))
            for file, role in zip(files, role_list):
                data, consumed = await _read_upload(
                    file,
                    single_limit=intake.max_material_bytes,
                    remaining_total=remaining_total,
                )
                remaining_total -= consumed
                prepared.append(
                    intake_module.MaterialInput(
                        content=data,
                        role=role,
                        media_type=file.content_type,
                    )
                )
        finally:
            await _close_uploads(files)
        result = await asyncio.to_thread(
            intake.create_single,
            rule_id=rule_id,
            rule_version=rule_version,
            metadata=metadata if metadata is not None else "{}",
            materials=prepared,
            audit_unit_id=audit_unit_id or None,
            sample_id=sample_id or None,
            review_date=review_date or None,
        )

    tasks = list(result.tasks)
    if len(tasks) > settings.audit_max_batch_tasks:
        await asyncio.to_thread(intake.discard, result.batch_id)
        if result.staged is not None:
            await asyncio.to_thread(
                _safe_delete_prefix, store, f"{result.staged.staging_prefix}/"
            )
        raise IntakeError(
            "too_many_tasks", f"batch exceeds {settings.audit_max_batch_tasks} tasks"
        )
    staged = result.staged
    if staged is None:
        staged = await asyncio.to_thread(
            stage_batch_objects,
            store,
            result.batch_id,
            result.input_root,
            tasks,
            max_material_bytes=intake.max_material_bytes,
        )
    await _finalize_batch(
        request,
        db,
        adapter,
        worker,
        store,
        batch_id=result.batch_id,
        input_root=result.input_root,
        source_type=result.source_type,
        tasks=tasks,
        name=f"upload:{result.source_type}",
        staged=staged,
        intake=intake,
        use_idempotency=use_idempotency,
        priority=effective_priority,
    )

    return {
        "batch_id": result.batch_id,
        "total_jobs": len(tasks),
        "mode": adapter.mode,
        "source_type": result.source_type,
        "priority": effective_priority,
    }


@router.get("/batches")
def list_batches(db: Database = Depends(get_db)) -> dict[str, Any]:
    batches = []
    for batch in db.list_batches(limit=200):
        jobs = db.list_jobs(batch_id=batch.batch_id, limit=100_000)
        batches.append(_batch_payload(batch, jobs))
    return {"count": len(batches), "batches": batches}


@router.get("/batches/{batch_id}")
def get_batch(batch_id: str, db: Database = Depends(get_db)) -> dict[str, Any]:
    batch = db.get_batch(batch_id)
    jobs = db.list_jobs(batch_id=batch_id, limit=100_000)
    return {**_batch_payload(batch, jobs), "jobs": [_job_payload(job) for job in jobs]}


def _sse(event: dict[str, Any] | str) -> str:
    if isinstance(event, str):
        return f": {event}\n\n"
    lines: list[str] = []
    seq = event.get("seq")
    if seq is not None:
        lines.append(f"id: {seq}")
    lines.append(f"data: {json.dumps(event, ensure_ascii=False, default=str)}")
    return "\n".join(lines) + "\n\n"


def _batch_snapshot(
    db: Database,
    batch_id: str,
    batch: Any,
    *,
    jobs: list[Any] | None = None,
    watermark: int | None = None,
) -> dict[str, Any]:
    if jobs is None:
        jobs = db.list_jobs(batch_id=batch_id, limit=100_000)
    generation = int(getattr(batch, "batch_generation", 1) or 1)
    if watermark is None:
        try:
            persisted = _drain_persisted_events_checked(db, batch_id, 0)
            watermark = max(
                (int(event.get("seq", 0)) for event in persisted[0]), default=0
            )
        except Exception:  # noqa: BLE001
            watermark = int(getattr(batch, "event_seq", 0) or 0)
    return {
        "type": "batch_snapshot",
        "batch_id": batch_id,
        "batch_generation": generation,
        "watermark_seq": watermark,
        "total_jobs": batch.total_jobs,
        "counts": _counts(jobs),
    }


def _batch_is_done(jobs: list[Any]) -> bool:
    return bool(jobs) and all(job.status in TERMINAL_STATUSES for job in jobs)


def _parse_last_event_id(raw: str | None) -> int:
    if not raw:
        return 0
    value = raw.strip()
    if value.isdigit():
        return int(value)
    tail = value.rsplit("-", 1)[-1].rsplit(":", 1)[-1]
    return int(tail) if tail.isdigit() else 0


def _drain_persisted_events_checked(
    db: Any, batch_id: str, after_seq: int, *, page_size: int = 500
) -> tuple[list[dict[str, Any]], bool]:
    """Page through all durable events after ``after_seq``.

    Returns ``(events, ok)``.  On a database error ``ok`` is false and the
    caller must retain its cursor and retry instead of skipping to a Redis
    wakeup event.
    """
    lister = getattr(db, "list_batch_events_after", None)
    if not callable(lister):
        return [], True
    events: list[dict[str, Any]] = []
    seen: set[int] = set()
    cursor = int(after_seq)
    for _ in range(10_000):
        try:
            rows = list(lister(batch_id, cursor, limit=page_size))
        except Exception:  # noqa: BLE001 - PG authoritative; caller retries
            return [], False
        if not rows:
            break
        page: list[tuple[int, dict[str, Any]]] = []
        max_seq = cursor
        for row in rows:
            if hasattr(row, "as_sse_event"):
                payload = row.as_sse_event()
                seq = int(getattr(row, "seq", payload.get("seq", 0)))
            elif isinstance(row, dict):
                payload = dict(row)
                seq = int(payload.get("seq", 0))
            else:
                continue
            if seq <= cursor or seq in seen:
                continue
            payload.setdefault("seq", seq)
            seen.add(seq)
            page.append((seq, payload))
            max_seq = max(max_seq, seq)
        page.sort(key=lambda item: item[0])
        events.extend(payload for _, payload in page)
        if len(rows) < page_size:
            break
        if max_seq <= cursor:
            # Server ignored the cursor/limit but made no progress.
            break
        cursor = max_seq
    events.sort(key=lambda item: int(item.get("seq", 0)))
    return events, True


def _drain_persisted_events(
    db: Any, batch_id: str, after_seq: int, *, page_size: int = 500
) -> list[dict[str, Any]]:
    """Compatibility helper returning all durable events (empty on error)."""
    events, _ok = _drain_persisted_events_checked(
        db, batch_id, after_seq, page_size=page_size
    )
    return events


async def _event_stream(
    db: Database,
    events: EventBus,
    subscription: Subscription,
    batch_id: str,
    snapshot: dict[str, Any],
    done_now: bool,
    *,
    after_seq: int = 0,
    generation: int | None = None,
    require_persisted: bool | None = None,
) -> AsyncIterator[str]:
    if require_persisted is None:
        lister_present = callable(getattr(db, "list_batch_events_after", None))
        require_persisted = bool(
            lister_present
            and (events is None or type(events).__name__ != "EventBus")
        )
    cursor_seq = max(0, int(after_seq))
    last_seq = cursor_seq
    emitted_done = False

    def _current_done(event: dict[str, Any]) -> bool:
        if event.get("type") != "batch_done":
            return False
        if generation is None:
            return True
        event_gen = event.get("batch_generation")
        return event_gen is not None and int(event_gen) == int(generation)

    def _pull() -> tuple[list[dict[str, Any]], bool]:
        return _drain_persisted_events_checked(db, batch_id, cursor_seq)

    def _persisted_chunks(events_batch: list[dict[str, Any]]) -> Iterable[str]:
        nonlocal cursor_seq, last_seq, emitted_done
        for event in events_batch:
            seq = int(event.get("seq", 0))
            if seq > cursor_seq:
                cursor_seq = seq
            if seq <= last_seq:
                continue
            last_seq = max(last_seq, seq)
            if _current_done(event):
                emitted_done = True
            yield _sse(event)

    try:
        yield _sse(snapshot)
        # Initial drain retries without advancing the durable cursor on error.
        while True:
            persisted, ok = _pull()
            if ok:
                break
            yield _sse("heartbeat")
            await asyncio.sleep(0.05)
        for chunk in _persisted_chunks(persisted):
            yield chunk
        if emitted_done:
            return
        if done_now:
            yield _sse(
                {
                    "type": "batch_done",
                    "batch_id": batch_id,
                    "batch_generation": generation,
                }
            )
            return
        can_resubscribe = events is not None and callable(
            getattr(events, "subscribe", None)
        )
        degraded = False
        while True:
            if subscription is None:
                if not can_resubscribe:
                    return
                persisted, ok = _pull()
                if ok:
                    for chunk in _persisted_chunks(persisted):
                        yield chunk
                    if emitted_done:
                        return
                if not degraded:
                    degraded = True
                    logger.warning(
                        "sse.subscription_degraded",
                        extra={"batch_id": batch_id},
                    )
                # Short PG polling while attempting to re-subscribe.
                await asyncio.sleep(0.2)
                replacement = None
                try:
                    replacement = events.subscribe(batch_id)
                    ready = getattr(replacement, "ready", None)
                    if callable(ready):
                        result = ready(timeout=1.0)
                        if hasattr(result, "__await__"):
                            result = await asyncio.wait_for(result, timeout=1.2)
                        if not result:
                            raise RuntimeError("subscription not ready")
                    subscription = replacement
                    continue
                except Exception:  # noqa: BLE001 - keep PG polling
                    if replacement is not None:
                        try:
                            await replacement.aclose()
                        except Exception:  # noqa: BLE001
                            pass
                    yield _sse("heartbeat")
                    continue
            try:
                event = await asyncio.wait_for(
                    subscription.__anext__(), timeout=SSE_HEARTBEAT_SECONDS
                )
            except asyncio.TimeoutError:
                persisted, ok = _pull()
                if not ok:
                    yield _sse("heartbeat")
                    continue
                for chunk in _persisted_chunks(persisted):
                    yield chunk
                if emitted_done:
                    return
                yield _sse("heartbeat")
                continue
            except StopAsyncIteration:
                persisted, ok = _pull()
                if ok:
                    for chunk in _persisted_chunks(persisted):
                        yield chunk
                    if emitted_done:
                        return
                try:
                    await subscription.aclose()
                except Exception:  # noqa: BLE001
                    pass
                subscription = None
                continue
            persisted, ok = _pull()
            if not ok:
                # PG unavailable: keep cursor, skip unpersisted wakeup, retry.
                await asyncio.sleep(0.05)
                continue
            if persisted:
                for chunk in _persisted_chunks(persisted):
                    yield chunk
                if emitted_done:
                    return
                continue
            if not isinstance(event, Mapping):
                continue
            if require_persisted:
                # Distributed Redis notifications are wakeups only: wait for
                # the durable row instead of forwarding an unpersisted payload.
                await asyncio.sleep(0.02)
                persisted, ok = _pull()
                if ok:
                    for chunk in _persisted_chunks(persisted):
                        yield chunk
                    if emitted_done:
                        return
                continue
            raw_event = dict(event)
            event_seq = raw_event.get("seq")
            if event_seq is not None:
                try:
                    if int(event_seq) <= last_seq:
                        continue
                    last_seq = int(event_seq)
                except (TypeError, ValueError):
                    pass
            else:
                raw_event.setdefault("batch_generation", generation)
            if _current_done(raw_event):
                emitted_done = True
            yield _sse(raw_event)
            if emitted_done:
                return
    finally:
        if subscription is not None:
            await subscription.aclose()


@router.get("/batches/{batch_id}/events")
async def batch_events(
    batch_id: str,
    request: Request,
    db: Any = Depends(get_db),
    events: Any = Depends(get_events),
) -> StreamingResponse:
    batch = db.get_batch(batch_id)  # raises 404 before headers are sent
    subscription = events.subscribe(batch_id)
    ready = getattr(subscription, "ready", None)
    if callable(ready):
        try:
            result = ready(timeout=5.0)
            if hasattr(result, "__await__"):
                await result
        except Exception:  # noqa: BLE001 - PG polling remains available
            pass
    # Snapshot is read only after the subscription is confirmed, so no event
    # committed between snapshot and SUBSCRIBE can be lost. Read batch, jobs
    # and the durable watermark in one repository transaction when available.
    snapshotter = getattr(db, "batch_stream_snapshot", None)
    if callable(snapshotter):
        batch, jobs, watermark = snapshotter(batch_id)
        snapshot = _batch_snapshot(
            db, batch_id, batch, jobs=jobs, watermark=watermark
        )
    else:
        jobs = db.list_jobs(batch_id=batch_id, limit=100_000)
        snapshot = _batch_snapshot(db, batch_id, batch)
    last_seq = _parse_last_event_id(
        request.headers.get("last-event-id")
        or request.query_params.get("last_event_id")
    )
    generation = int(getattr(batch, "batch_generation", 1) or 1)
    return StreamingResponse(
        _event_stream(
            db,
            events,
            subscription,
            batch_id,
            snapshot,
            _batch_is_done(jobs),
            after_seq=last_seq,
            generation=generation,
            require_persisted=bool(
                getattr(request.app.state.settings, "is_distributed", False)
            ),
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
