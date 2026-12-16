"""Serve whitelisted source materials for a job's protocol task."""

from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Depends, Request
from fastapi.responses import Response

from service.api import error_response, get_db, kernel_module
from service.api.jobs import find_task
from service.db import Database

router = APIRouter(tags=["materials"])


def _audit_status(code: str) -> int:
    if code in {"material_unavailable", "unsafe_material_path"}:
        return 404
    return 422


@router.get("/materials/{job_id}/{material_id}")
def get_material(
    job_id: str,
    material_id: str,
    request: Request,
    db: Database = Depends(get_db),
) -> Response:
    job = db.get_job(job_id)  # KeyError -> 404
    batch = db.get_batch(job.batch_id)
    if not batch.input_root:
        return error_response(404, "material_not_found", "batch has no input root")
    task = find_task(Path(batch.input_root), job.audit_unit_id)
    if task is None:
        return error_response(404, "material_not_found", "task is not available")
    material = next(
        (
            item
            for item in task.get("materials", [])
            if item.get("material_id") == material_id
        ),
        None,
    )
    # The URL's material id is honoured only when it is listed on this job's
    # own task; nothing else can be turned into a filesystem path.
    if material is None:
        return error_response(
            404,
            "material_not_found",
            f"material {material_id!r} does not belong to job {job_id}",
        )
    vision = kernel_module("vision", request.app.state.settings)
    try:
        raw, media_type = vision.material_image(Path(batch.input_root), material)
    except vision.AuditError as exc:
        status = _audit_status(exc.code)
        return error_response(status, exc.code, str(exc))
    return Response(
        content=raw,
        media_type=media_type,
        headers={"Cache-Control": "private, max-age=60"},
    )
