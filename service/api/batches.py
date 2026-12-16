"""Batch creation, inspection and SSE progress endpoints."""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from contextlib import nullcontext
from pathlib import Path
from typing import Any, AsyncIterator, Iterable

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from service import intake as intake_module
from service import kernel_env
from service.api import (
    get_adapter,
    get_db,
    get_events,
    get_worker,
)
from service.config import Settings
from service.db import Database
from service.events import EventBus, Subscription
from service.intake import Intake, IntakeError
from service.worker import WorkerManager, idempotency_key

router = APIRouter(tags=["batches"])

TERMINAL_STATUSES = ("completed", "failed", "cancelled")
STATUS_ORDER = ("queued", "running", "completed", "failed", "cancelled")
SSE_HEARTBEAT_SECONDS = 15.0


class PresetRequest(BaseModel):
    preset: str = "demo"
    rule_ids: list[str] | None = None
    mode: str | None = None
    use_idempotency: bool = True
    name: str | None = None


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


def _register_batch(
    db: Database,
    adapter: Any,
    *,
    batch_id: str,
    input_root: Path,
    source_type: str,
    tasks: list[dict[str, Any]],
    name: str,
) -> None:
    db.create_batch(
        batch_id=batch_id,
        name=name,
        source_type=source_type,
        mode=adapter.mode,
        artifact_sha256=adapter.version,
        total_jobs=len(tasks),
        input_root=str(input_root),
    )
    for index, task in enumerate(tasks, 1):
        db.create_job(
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
        )


async def _enqueue(
    worker: WorkerManager, batch_id: str, use_idempotency: bool
) -> None:
    await worker.enqueue_batch(batch_id, use_idempotency=use_idempotency)


def _release_guard(request: Request) -> Any:
    """Latch shared with activate/rollback; absent only in bare test apps."""
    guard = getattr(request.app.state, "release_guard", None)
    return guard.enqueue() if guard is not None else nullcontext()


@router.post("/batches/preset", status_code=202)
async def create_preset_batch(
    body: PresetRequest,
    request: Request,
    db: Database = Depends(get_db),
    adapter: Any = Depends(get_adapter),
    worker: WorkerManager = Depends(get_worker),
) -> dict[str, Any]:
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
    with _release_guard(request):
        _register_batch(
            db,
            adapter,
            batch_id=batch_id,
            input_root=demo_inputs,
            source_type="preset",
            tasks=tasks,
            name=body.name or f"preset:{body.preset}",
        )
        await _enqueue(worker, batch_id, body.use_idempotency)
    return {
        "batch_id": batch_id,
        "total_jobs": len(tasks),
        "mode": adapter.mode,
        "source_type": "preset",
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
    materials: list[UploadFile] | None = File(default=None),
    db: Database = Depends(get_db),
    adapter: Any = Depends(get_adapter),
    worker: WorkerManager = Depends(get_worker),
) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    intake = Intake.from_settings(settings)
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
        result = intake.create_from_zip(data)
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
        result = intake.create_single(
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
        intake.discard(result.batch_id)
        raise IntakeError(
            "too_many_tasks", f"batch exceeds {settings.audit_max_batch_tasks} tasks"
        )
    try:
        with _release_guard(request):
            _register_batch(
                db,
                adapter,
                batch_id=result.batch_id,
                input_root=result.input_root,
                source_type=result.source_type,
                tasks=tasks,
                name=f"upload:{result.source_type}",
            )
            await _enqueue(worker, result.batch_id, True)
    except Exception:
        # Never leave a half-registered upload behind: drop the intake tree so
        # the same client retry cannot collide with an orphaned directory.
        intake.discard(result.batch_id)
        raise

    return {
        "batch_id": result.batch_id,
        "total_jobs": len(tasks),
        "mode": adapter.mode,
        "source_type": result.source_type,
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
    return f"data: {json.dumps(event, ensure_ascii=False, default=str)}\n\n"


def _batch_snapshot(db: Database, batch_id: str, batch: Any) -> dict[str, Any]:
    jobs = db.list_jobs(batch_id=batch_id, limit=100_000)
    return {
        "type": "batch_snapshot",
        "batch_id": batch_id,
        "total_jobs": batch.total_jobs,
        "counts": _counts(jobs),
    }


def _batch_is_done(jobs: list[Any]) -> bool:
    return bool(jobs) and all(job.status in TERMINAL_STATUSES for job in jobs)


async def _event_stream(
    db: Database,
    events: EventBus,
    subscription: Subscription,
    batch_id: str,
    snapshot: dict[str, Any],
    done_now: bool,
) -> AsyncIterator[str]:
    try:
        yield _sse(snapshot)
        if done_now:
            yield _sse({"type": "batch_done", "batch_id": batch_id})
            return
        while True:
            try:
                event = await asyncio.wait_for(
                    subscription.__anext__(), timeout=SSE_HEARTBEAT_SECONDS
                )
            except asyncio.TimeoutError:
                yield _sse("heartbeat")
                continue
            except StopAsyncIteration:
                return
            yield _sse(event)
            if event.get("type") == "batch_done":
                return
    finally:
        await subscription.aclose()


@router.get("/batches/{batch_id}/events")
async def batch_events(
    batch_id: str,
    db: Database = Depends(get_db),
    events: EventBus = Depends(get_events),
) -> StreamingResponse:
    batch = db.get_batch(batch_id)  # raises 404 before headers are sent
    subscription = events.subscribe(batch_id)
    jobs = db.list_jobs(batch_id=batch_id, limit=100_000)
    snapshot = _batch_snapshot(db, batch_id, batch)
    return StreamingResponse(
        _event_stream(
            db, events, subscription, batch_id, snapshot, _batch_is_done(jobs)
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
