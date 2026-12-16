"""Job inspection plus cancel/retry state transitions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends

from service.api import get_db, get_worker
from service.api.batches import _job_payload
from service.db import Database
from service.worker import WorkerManager

router = APIRouter(tags=["jobs"])


def find_task(input_root: Path, audit_unit_id: str) -> dict[str, Any] | None:
    """Read the batch's tasks.jsonl and return the matching protocol task."""
    tasks_path = Path(input_root) / "tasks.jsonl"
    try:
        lines = tasks_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        if not line.strip():
            continue
        task = json.loads(line)
        if task.get("audit_unit_id") == audit_unit_id:
            return task
    return None


def _trace_payload(trace: Any) -> dict[str, Any]:
    return {
        "trace_id": trace.trace_id,
        "artifact_version": trace.artifact_version,
        "model": trace.model,
        "call_count": trace.call_count,
        "steps": trace.steps,
        "trace": trace.trace,
        "created_at": trace.created_at,
        "cache_hit": bool(trace.trace.get("cache_hit")),
        "reused_from_job_id": trace.trace.get("reused_from_job_id"),
        "reused_from_trace_id": trace.trace.get("reused_from_trace_id"),
        "event": trace.trace.get("event"),
    }


def _materials(db: Database, job: Any) -> list[dict[str, Any]]:
    batch = db.get_batch(job.batch_id)
    task = find_task(Path(batch.input_root), job.audit_unit_id) if batch.input_root else None
    if task is None:
        return []
    materials = []
    for material in task.get("materials", []):
        item = dict(material)
        item["url"] = f"/api/v1/materials/{job.job_id}/{material['material_id']}"
        materials.append(item)
    return materials


@router.get("/jobs/{job_id}")
def get_job(job_id: str, db: Database = Depends(get_db)) -> dict[str, Any]:
    job = db.get_job(job_id)
    traces = db.list_traces_for_job(job_id)
    latest = traces[-1] if traces else None
    return {
        "job": _job_payload(job),
        "prediction": job.prediction,
        "trace": None if latest is None else _trace_payload(latest),
        "traces": [_trace_payload(trace) for trace in traces],
        "materials": _materials(db, job),
    }


@router.post("/jobs/{job_id}/cancel")
def cancel_job(
    job_id: str, worker: WorkerManager = Depends(get_worker)
) -> dict[str, Any]:
    job = worker.cancel(job_id)
    return {"job": _job_payload(job)}


@router.post("/jobs/{job_id}/retry")
async def retry_job(
    job_id: str, worker: WorkerManager = Depends(get_worker)
) -> dict[str, Any]:
    job = await worker.retry(job_id)
    return {"job": _job_payload(job)}
