"""Job inspection plus cancel/retry state transitions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, Request

from service.api import get_commands, get_db
from service.api.batches import _job_payload
from service.db import Database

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


def _public_material(job: Any, material: dict[str, Any]) -> dict[str, Any]:
    item = dict(material)
    for internal in ("object_key", "sha256", "size", "staging_key"):
        item.pop(internal, None)
    item["url"] = f"/api/v1/materials/{job.job_id}/{material['material_id']}"
    return item


def _task_materials(db: Database, job: Any) -> list[dict[str, Any]]:
    if isinstance(job.task_json, dict):
        materials = job.task_json.get("materials", [])
        if isinstance(materials, list) and materials:
            return [item for item in materials if isinstance(item, dict)]
    if isinstance(job.materials_json, list) and job.materials_json:
        return [item for item in job.materials_json if isinstance(item, dict)]
    if isinstance(job.task_json, dict):
        return []
    batch = db.get_batch(job.batch_id)
    task = find_task(Path(batch.input_root), job.audit_unit_id) if batch.input_root else None
    if task is None:
        return []
    return [item for item in task.get("materials", []) if isinstance(item, dict)]


def _materials(db: Database, job: Any) -> list[dict[str, Any]]:
    return [
        _public_material(job, material)
        for material in _task_materials(db, job)
        if material.get("material_id") is not None
    ]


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
    job_id: str, commands: Any = Depends(get_commands)
) -> dict[str, Any]:
    job = commands.cancel_job(job_id)
    return {"job": _job_payload(job)}


@router.post("/jobs/{job_id}/retry")
async def retry_job(
    job_id: str,
    request: Request,
    commands: Any = Depends(get_commands),
) -> dict[str, Any]:
    job = await commands.retry_job(
        job_id, authorization=request.headers.get("authorization")
    )
    return {"job": _job_payload(job)}
