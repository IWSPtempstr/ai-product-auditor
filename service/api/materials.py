"""Serve whitelisted source materials for a job's protocol task."""

from __future__ import annotations

import hashlib
import tempfile
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import Response

from service.api import error_response, get_db, get_material_store, kernel_module
from service.api.jobs import find_task
from service.backends.storage import (
    MaterialNotFoundError,
    MaterialTooLargeError,
)
from service.db import Database
from service.intake import MAX_MATERIAL_BYTES

router = APIRouter(tags=["materials"])


def _audit_status(code: str) -> int:
    if code in {"material_unavailable", "unsafe_material_path"}:
        return 404
    return 422


def _safe_relative(relative_path: Any) -> str | None:
    if not isinstance(relative_path, str) or not relative_path or len(relative_path) > 4096:
        return None
    if "\\" in relative_path or "\x00" in relative_path or ":" in relative_path:
        return None
    if relative_path.startswith("/"):
        return None
    if any(part in {"", ".", ".."} for part in relative_path.split("/")):
        return None
    return relative_path


def _find_material(job: Any, batch: Any, db: Database, material_id: str):
    if isinstance(job.materials_json, list):
        material = next(
            (
                item
                for item in job.materials_json
                if isinstance(item, dict) and item.get("material_id") == material_id
            ),
            None,
        )
        return material, True
    if isinstance(job.task_json, dict):
        material = next(
            (
                item
                for item in job.task_json.get("materials", [])
                if isinstance(item, dict) and item.get("material_id") == material_id
            ),
            None,
        )
        return material, True
    if not batch.input_root:
        return None, False
    task = find_task(Path(batch.input_root), job.audit_unit_id)
    if task is None:
        return None, False
    material = next(
        (
            item
            for item in task.get("materials", [])
            if isinstance(item, dict) and item.get("material_id") == material_id
        ),
        None,
    )
    return material, False


def _render_material(
    request: Request, material: dict[str, Any], data: bytes
) -> Response:
    vision = kernel_module("vision", request.app.state.settings)
    relative_path = _safe_relative(material.get("relative_path"))
    if relative_path is None:
        return error_response(
            404, "unsafe_material_path", "material path is not allowed"
        )
    expected_sha = material.get("sha256")
    if isinstance(expected_sha, str) and expected_sha:
        if hashlib.sha256(data).hexdigest() != expected_sha.lower():
            return error_response(
                404, "material_unavailable", "material checksum mismatch"
            )
    with tempfile.TemporaryDirectory(prefix="audit-material-") as temporary:
        root = Path(temporary)
        target = root.joinpath(*relative_path.split("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        try:
            raw, media_type = vision.material_image(root, material)
        except vision.AuditError as exc:
            status = _audit_status(exc.code)
            return error_response(status, exc.code, str(exc))
    return Response(
        content=raw,
        media_type=media_type,
        headers={"Cache-Control": "private, max-age=60"},
    )


@router.get("/materials/{job_id}/{material_id}")
def get_material(
    job_id: str,
    material_id: str,
    request: Request,
    db: Database = Depends(get_db),
    store: Any = Depends(get_material_store),
) -> Response:
    job = db.get_job(job_id)  # KeyError -> 404
    batch = db.get_batch(job.batch_id)
    material, metadata_backed = _find_material(job, batch, db, material_id)
    # The URL's material id is honoured only when it is listed on this job's
    # own task; nothing else can be turned into a filesystem path.
    if material is None:
        return error_response(
            404,
            "material_not_found",
            f"material {material_id!r} does not belong to job {job_id}",
        )
    object_key = material.get("object_key")
    if metadata_backed and isinstance(object_key, str) and object_key:
        try:
            data = store.get_bytes(object_key, max_bytes=MAX_MATERIAL_BYTES)
        except MaterialNotFoundError:
            return error_response(
                404, "material_unavailable", "material object is missing"
            )
        except MaterialTooLargeError:
            return error_response(
                413, "material_too_large", "material exceeds the retrieval limit"
            )
        return _render_material(request, material, data)

    if not batch.input_root:
        return error_response(404, "material_not_found", "batch has no input root")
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
