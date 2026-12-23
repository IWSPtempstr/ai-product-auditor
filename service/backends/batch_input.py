"""Reconstruct immutable distributed batch inputs from PG + object storage.

Distributed governance (evaluation, feedback, evidence) must never read an API
replica's private ``batch.input_root``.  It reads the manifest and per-job
material object descriptors from PostgreSQL, downloads each object into a
bounded temporary directory, and verifies path safety, size, SHA256 and budget
before yielding the temporary input root.  The temporary directory is always
removed by the context manager.
"""

from __future__ import annotations

import json
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Mapping

from service.errors import GovernanceError

DEFAULT_MAX_UPLOAD_MB = 30


def _input_error(code: str, message: str, *, status: int = 409) -> GovernanceError:
    return GovernanceError(code, message, status=status)


def _safe_relative(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 4096:
        raise _input_error("invalid_material_path", "material path is unsafe")
    if "\\" in value or "\x00" in value or ":" in value or value.startswith("/"):
        raise _input_error("invalid_material_path", "material path is unsafe")
    if any(part in {"", ".", ".."} for part in value.split("/")):
        raise _input_error("invalid_material_path", "material path is unsafe")
    return value


def _safe_object_key(value: Any, *, batch_id: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 4096:
        raise _input_error("invalid_object_key", "material object key is unsafe")
    if "\\" in value or "\x00" in value or ":" in value or value.startswith("/"):
        raise _input_error("invalid_object_key", "material object key is unsafe")
    if ".." in value.split("/"):
        raise _input_error("invalid_object_key", "material object key is unsafe")
    prefix = f"intakes/{batch_id}/"
    if not value.startswith(prefix):
        raise _input_error(
            "invalid_object_key", "material object key escapes its batch prefix"
        )
    return value


def _normalize_sha(value: Any) -> str:
    if not isinstance(value, str):
        raise _input_error("invalid_checksum", "checksum is required")
    text = value.strip().lower()
    if text.startswith("sha256:"):
        text = text[7:]
    if len(text) != 64:
        raise _input_error("invalid_checksum", "checksum is malformed")
    try:
        int(text, 16)
    except ValueError as exc:
        raise _input_error("invalid_checksum", "checksum is malformed") from exc
    return text


def _parse_tasks(payload: bytes) -> list[dict[str, Any]]:
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _input_error("batch_input_missing", "manifest is not valid UTF-8") from exc
    tasks: list[dict[str, Any]] = []
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError as exc:
            raise _input_error(
                "batch_input_missing", f"manifest line {number} is not valid JSON"
            ) from exc
        if not isinstance(row, dict) or not isinstance(row.get("audit_unit_id"), str):
            raise _input_error(
                "batch_input_missing", f"manifest line {number} is not a task"
            )
        tasks.append(row)
    if not tasks:
        raise _input_error("batch_input_missing", "manifest contains no tasks")
    return tasks


@contextmanager
def distributed_batch_input(
    repository: Any,
    store: Any,
    batch: Any,
    settings: Any = None,
) -> Iterator[tuple[list[dict[str, Any]], Path]]:
    """Yield ``(tasks, temporary_input_root)`` rebuilt from PG + store."""
    if store is None:
        raise _input_error(
            "batch_input_missing", "object store is unavailable for batch input"
        )
    batch_id = str(getattr(batch, "batch_id", "") or "")
    manifest_key = getattr(batch, "manifest_key", None)
    manifest_sha = getattr(batch, "manifest_sha256", None)
    if not batch_id or not manifest_key or not manifest_sha:
        raise _input_error(
            "batch_input_missing",
            "batch has no immutable manifest object reference",
        )
    manifest_key = _safe_object_key(manifest_key, batch_id=batch_id)
    expected_manifest_sha = _normalize_sha(manifest_sha)
    budget = (
        int(getattr(settings, "audit_max_upload_mb", DEFAULT_MAX_UPLOAD_MB) or DEFAULT_MAX_UPLOAD_MB)
        * 1024
        * 1024
    )
    try:
        manifest_bytes = store.get_bytes(manifest_key, max_bytes=budget)
    except Exception as exc:  # noqa: BLE001 - never expose store credentials/paths
        raise _input_error(
            "batch_input_missing", "manifest object could not be read"
        ) from exc
    import hashlib

    if hashlib.sha256(manifest_bytes).hexdigest().lower() != expected_manifest_sha:
        raise _input_error(
            "batch_input_missing", "manifest object checksum mismatch"
        )
    tasks = _parse_tasks(manifest_bytes)

    declared_paths: set[str] = set()
    for task in tasks:
        raw_materials = task.get("materials")
        if raw_materials is None:
            continue
        if not isinstance(raw_materials, list):
            raise _input_error("batch_input_missing", "task materials are malformed")
        for material in raw_materials:
            if not isinstance(material, Mapping):
                raise _input_error("batch_input_missing", "task material is malformed")
            declared_paths.add(
                _safe_relative(material.get("relative_path"))
            )

    material_meta: dict[str, dict[str, Any]] = {}
    declared_size_total = 0
    jobs = repository.list_jobs(batch_id=batch_id, limit=100000)
    for job in jobs:
        rows = getattr(job, "materials_json", None)
        if rows is None:
            continue
        if not isinstance(rows, list):
            raise _input_error("batch_input_missing", "material metadata is malformed")
        for entry in rows:
            if not isinstance(entry, Mapping):
                raise _input_error("batch_input_missing", "material metadata is malformed")
            relative = _safe_relative(entry.get("relative_path"))
            object_key = _safe_object_key(entry.get("object_key"), batch_id=batch_id)
            if len(object_key) <= len(f"intakes/{batch_id}/"):
                raise _input_error(
                    "invalid_object_key", "material object key does not match its path"
                )
            sha256 = _normalize_sha(entry.get("sha256"))
            size = entry.get("size")
            if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                raise _input_error("batch_input_missing", "material size is malformed")
            descriptor = {
                "relative_path": relative,
                "object_key": object_key,
                "sha256": sha256,
                "size": size,
            }
            existing = material_meta.get(relative)
            if existing is not None and existing != descriptor:
                raise _input_error(
                    "batch_input_missing", "conflicting material metadata in batch"
                )
            if existing is None:
                material_meta[relative] = descriptor
                declared_size_total += size
                if declared_size_total > budget:
                    raise _input_error(
                        "batch_input_missing", "material metadata exceeds byte budget"
                    )
    missing = sorted(declared_paths - set(material_meta))
    if missing:
        raise _input_error(
            "batch_input_missing",
            "material object metadata is missing for task materials",
            status=409,
        )

    with tempfile.TemporaryDirectory(prefix="audit-governance-input-") as tmp:
        root = Path(tmp)
        (root / "tasks.jsonl").write_bytes(manifest_bytes)
        consumed = 0
        for relative, descriptor in sorted(material_meta.items()):
            size = int(descriptor["size"])
            if consumed + size > budget:
                raise _input_error(
                    "batch_input_missing", "material objects exceed byte budget"
                )
            destination = root.joinpath(*relative.split("/"))
            destination.parent.mkdir(parents=True, exist_ok=True)
            try:
                store.download_to(
                    descriptor["object_key"],
                    destination,
                    expected_sha256=descriptor["sha256"],
                    max_bytes=max(1, budget - consumed),
                )
            except Exception as exc:  # noqa: BLE001 - integrity failure -> 409
                raise _input_error(
                    "batch_input_missing", "material object could not be verified"
                ) from exc
            try:
                actual = destination.stat().st_size
            except OSError as exc:
                raise _input_error(
                    "batch_input_missing", "material object was not materialized"
                ) from exc
            if actual != size:
                raise _input_error(
                    "batch_input_missing", "material size does not match metadata"
                )
            consumed += actual
        yield tasks, root


__all__ = ["distributed_batch_input"]
