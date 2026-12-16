"""Safe intake of audit material: one-off uploads and ZIP batches.

Every byte is written under ``AUDIT_DATA_DIR/intakes/<batch_id>`` and only after
the batch's tasks pass protocol 1.3.1 validation. A batch is assembled in a
private staging directory and renamed into place atomically, so a rejected
upload never leaves a half-written task tree behind.

ZIP archives are inspected entry by entry (no ``extractall``):

* absolute paths, ``..`` segments, backslashes, drive/ADS prefixes and NUL are
  rejected (ZipSlip);
* symlink and other non-regular entries are rejected;
* file count, compressed upload size, per-file size and total uncompressed size
  are bounded (Zip Bomb);
* image/PDF files must match their declared magic number (forged type).

Only the public ``protocol.contracts`` validator is used, resolved read-only
through :mod:`service.kernel_env`; the engine tree is never written to.
"""

from __future__ import annotations

import io
import json
import re
import stat
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence
from uuid import uuid4

from service import kernel_env
from service.config import Settings

DEFAULT_MAX_UNCOMPRESSED_BYTES = 100 * 1024 * 1024
MAX_MATERIAL_BYTES = 64 * 1024 * 1024

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
JPEG_MAGIC = b"\xff\xd8\xff"
PDF_MAGIC = b"%PDF-"

_MEDIA_SUFFIX = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "application/pdf": ".pdf",
}
_BATCH_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


class IntakeError(ValueError):
    """A rejected upload. ``code`` is stable; ``detail`` is safe to log."""

    def __init__(self, code: str, message: str, detail: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail


@dataclass(frozen=True)
class MaterialInput:
    """One uploaded file before it is assigned a protocol material entry."""

    content: bytes
    role: str = "product"
    page_index: int = 1
    media_type: str | None = None
    material_id: str | None = None


@dataclass(frozen=True)
class IntakeResult:
    batch_id: str
    input_root: Path
    source_type: str
    tasks: tuple[dict[str, Any], ...]


def _kernel_module(name: str, settings: Settings | None = None) -> Any:
    """Resolve a protocol module for the configured engine backend."""
    return kernel_env.kernel_module(name, settings)


def input_errors(task: Any, settings: Settings | None = None) -> list[str]:
    return _kernel_module("protocol.contracts", settings).input_errors(task)


def _read_rows(
    path: Path, settings: Settings | None = None
) -> list[dict[str, Any]]:
    contracts = _kernel_module("protocol.contracts", settings)
    try:
        return contracts.read_rows(path, missing_ok=False)
    except contracts.ContractError as exc:
        raise IntakeError("invalid_tasks_jsonl", str(exc)) from exc


def detect_media_type(data: bytes) -> str | None:
    if data.startswith(PNG_MAGIC):
        return "image/png"
    if data.startswith(JPEG_MAGIC):
        return "image/jpeg"
    if data.startswith(PDF_MAGIC):
        return "application/pdf"
    return None


def _validated_media_type(data: bytes, declared: str | None) -> str:
    detected = detect_media_type(data)
    if detected is None:
        raise IntakeError(
            "unsupported_material_type", "material is not a PNG, JPEG or PDF file"
        )
    if declared is not None and declared != detected:
        raise IntakeError(
            "material_type_mismatch",
            "declared media type does not match the file header",
            {"declared": declared, "detected": detected},
        )
    return detected


def _validate_batch_id(batch_id: str) -> str:
    if not isinstance(batch_id, str) or not _BATCH_ID.fullmatch(batch_id):
        raise IntakeError("invalid_batch_id", "batch_id must be a safe path component")
    return batch_id


def _zip_entry_is_safe(name: str) -> bool:
    if not name or "\x00" in name or "\\" in name or ":" in name:
        return False
    if name.startswith("/"):
        return False
    parts = name[:-1].split("/") if name.endswith("/") else name.split("/")
    return bool(parts) and all(part not in ("", ".", "..") for part in parts)


def _entry_mode(info: zipfile.ZipInfo) -> int:
    return (info.external_attr >> 16) & 0xFFFF


def _entry_file_type(info: zipfile.ZipInfo) -> int:
    """Return the entry's file-type bits (0 when the archive stores none)."""
    return stat.S_IFMT(_entry_mode(info))


def _is_directory(info: zipfile.ZipInfo) -> bool:
    return info.filename.endswith("/") or _entry_file_type(info) == stat.S_IFDIR


def _copy_member(
    source: Any,
    sink: Any,
    *,
    entry: str,
    max_file_bytes: int,
    max_total_bytes: int,
    total_so_far: int,
) -> int:
    """Stream one ZIP member and enforce limits on the bytes actually read.

    ``ZipInfo.file_size`` is only a header hint; a crafted archive can
    under-report it. The hard limits therefore count the bytes handed to us by
    the reader. Returns the archive-wide running total after this member.
    """
    written = 0
    while True:
        chunk = source.read(1024 * 1024)
        if not chunk:
            break
        written += len(chunk)
        if written > max_file_bytes:
            raise IntakeError(
                "material_too_large",
                "ZIP entry expanded beyond the per-file limit",
                {"entry": entry},
            )
        total_so_far += len(chunk)
        if total_so_far > max_total_bytes:
            raise IntakeError(
                "zip_uncompressed_too_large",
                "ZIP uncompressed size exceeds the limit",
                {"entry": entry},
            )
        sink.write(chunk)
    return total_so_far


def _parse_metadata(metadata: Any) -> dict[str, Any]:
    if isinstance(metadata, str):
        try:
            parsed = json.loads(metadata)
        except (json.JSONDecodeError, ValueError) as exc:
            raise IntakeError("invalid_metadata", "metadata is not valid JSON") from exc
    elif isinstance(metadata, Mapping):
        parsed = dict(metadata)
    else:
        raise IntakeError("invalid_metadata", "metadata must be a JSON object")
    if not isinstance(parsed, dict):
        raise IntakeError("invalid_metadata", "metadata must be a JSON object")
    try:
        json.dumps(parsed, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise IntakeError("invalid_metadata", "metadata is not JSON serializable") from exc
    return parsed


def _write_tasks(root: Path, tasks: Sequence[dict[str, Any]]) -> None:
    lines = [json.dumps(task, ensure_ascii=False) for task in tasks]
    (root / "tasks.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _check_tasks(
    tasks: list[dict[str, Any]], settings: Settings | None = None
) -> None:
    if not tasks:
        raise IntakeError("empty_batch", "a batch must contain at least one task")
    seen: set[str] = set()
    for index, task in enumerate(tasks):
        issues = input_errors(task, settings)
        if issues:
            raise IntakeError(
                "invalid_task", "task failed protocol validation", {"index": index, "issues": issues}
            )
        audit_unit_id = task["audit_unit_id"]
        if audit_unit_id in seen:
            raise IntakeError(
                "duplicate_task_id", "duplicate audit_unit_id in batch", {"index": index}
            )
        seen.add(audit_unit_id)


class Intake:
    """Create batches inside a single intake root."""

    def __init__(
        self,
        intake_dir: str | Path,
        *,
        max_files: int = 200,
        max_tasks: int = 100,
        max_upload_bytes: int = 30 * 1024 * 1024,
        max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
        max_material_bytes: int = MAX_MATERIAL_BYTES,
        settings: Settings | None = None,
    ) -> None:
        self.intake_dir = Path(intake_dir)
        self.max_files = max_files
        self.max_tasks = max_tasks
        self.max_upload_bytes = max_upload_bytes
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.max_material_bytes = max_material_bytes
        self.settings = settings

    @classmethod
    def from_settings(cls, settings: Settings) -> "Intake":
        return cls(
            settings.intake_dir,
            max_files=settings.audit_max_zip_files,
            max_tasks=settings.audit_max_batch_tasks,
            max_upload_bytes=settings.audit_max_upload_mb * 1024 * 1024,
            settings=settings,
        )

    # -- single upload -------------------------------------------------------

    def create_single(
        self,
        *,
        rule_id: str,
        rule_version: str,
        metadata: Mapping[str, Any] | str,
        materials: Sequence[MaterialInput],
        audit_unit_id: str | None = None,
        sample_id: str | None = None,
        review_date: str | None = None,
        batch_id: str | None = None,
    ) -> IntakeResult:
        batch_id = _validate_batch_id(uuid4().hex if batch_id is None else batch_id)
        parsed_metadata = _parse_metadata(metadata)

        if not materials:
            raise IntakeError("invalid_materials", "at least one material is required")
        if len(materials) > self.max_files:
            raise IntakeError("too_many_materials", "material count exceeds the limit")

        total = 0
        prepared: list[tuple[MaterialInput, bytes, str, str]] = []
        seen_material_ids: set[str] = set()
        for index, material in enumerate(materials, 1):
            if not isinstance(material, MaterialInput):
                raise IntakeError("invalid_materials", "materials must be MaterialInput values")
            data = bytes(material.content)
            if len(data) > self.max_material_bytes:
                raise IntakeError("material_too_large", "material exceeds the per-file limit")
            total += len(data)
            if total > self.max_upload_bytes:
                raise IntakeError("upload_too_large", "upload exceeds the configured limit")
            media_type = _validated_media_type(data, material.media_type)
            material_id = material.material_id or f"m{index}"
            if not isinstance(material_id, str) or not material_id.strip():
                raise IntakeError("invalid_materials", "material_id must be a non-empty string")
            if material_id in seen_material_ids:
                raise IntakeError("duplicate_material_id", "material_id is reused")
            seen_material_ids.add(material_id)
            prepared.append(
                (material, data, media_type, f"materials/{material_id}{_MEDIA_SUFFIX[media_type]}")
            )

        audit_unit_id = audit_unit_id or uuid4().hex
        task = {
            "audit_unit_id": audit_unit_id,
            "sample_id": sample_id or audit_unit_id,
            "rule_id": rule_id,
            "rule_version": rule_version,
            "review_date": review_date or datetime.now(timezone.utc).date().isoformat(),
            "metadata": parsed_metadata,
            "materials": [
                {
                    "material_id": material.material_id or f"m{index}",
                    "role": material.role,
                    "relative_path": relative_path,
                    "media_type": media_type,
                    "page_index": material.page_index,
                }
                for index, (material, _, media_type, relative_path) in enumerate(prepared, 1)
            ],
        }
        _check_tasks([task], self.settings)

        staging = self._staging_dir(batch_id)
        try:
            for _, data, _, relative_path in prepared:
                target = staging / relative_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
            _write_tasks(staging, [task])
            return self._commit(batch_id, staging, "single", [task])
        except BaseException:
            self._discard_staging(staging)
            raise

    # -- ZIP batch -----------------------------------------------------------

    def create_from_zip(
        self,
        archive: bytes | str | Path,
        *,
        batch_id: str | None = None,
    ) -> IntakeResult:
        batch_id = _validate_batch_id(uuid4().hex if batch_id is None else batch_id)
        raw = self._read_archive(archive)

        staging = self._staging_dir(batch_id)
        try:
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as bundle:
                    self._extract(bundle, staging)
            except zipfile.BadZipFile as exc:
                raise IntakeError("invalid_zip", "archive is not a valid ZIP file") from exc
            tasks_path = staging / "tasks.jsonl"
            if not tasks_path.is_file():
                raise IntakeError("missing_tasks_jsonl", "ZIP must contain tasks.jsonl")
            tasks = _read_rows(tasks_path, self.settings)
            if len(tasks) > self.max_tasks:
                raise IntakeError("too_many_tasks", "task count exceeds the limit")
            _check_tasks(tasks, self.settings)
            for task in tasks:
                self._validate_task_materials(staging, task)
            return self._commit(batch_id, staging, "zip", tasks)
        except BaseException:
            self._discard_staging(staging)
            raise
        finally:
            raw = b""

    def _read_archive(self, archive: bytes | str | Path) -> bytes:
        if isinstance(archive, (bytes, bytearray)):
            data = bytes(archive)
        else:
            path = Path(archive)
            if path.is_symlink() or not path.is_file():
                raise IntakeError("invalid_zip", "archive path is not a regular file")
            size = path.stat().st_size
            if size > self.max_upload_bytes:
                raise IntakeError("upload_too_large", "upload exceeds the configured limit")
            data = path.read_bytes()
        if len(data) > self.max_upload_bytes:
            raise IntakeError("upload_too_large", "upload exceeds the configured limit")
        return data

    def _extract(self, bundle: zipfile.ZipFile, staging: Path) -> None:
        infos = bundle.infolist()
        if len(infos) > self.max_files * 2 + 1:
            # Cheap pre-check before inspecting every entry.
            raise IntakeError("zip_too_many_files", "ZIP contains too many entries")

        files = 0
        declared_total = 0
        actual_total = 0
        seen: set[str] = set()
        for info in infos:
            if not _zip_entry_is_safe(info.filename):
                raise IntakeError(
                    "zip_unsafe_path", "ZIP entry path is not allowed", {"entry": info.filename}
                )
            if info.flag_bits & 0x1:
                raise IntakeError("zip_encrypted", "encrypted ZIP entries are not supported")
            file_type = _entry_file_type(info)
            if file_type == stat.S_IFLNK:
                raise IntakeError(
                    "zip_symlink", "ZIP entry is a symbolic link", {"entry": info.filename}
                )
            if _is_directory(info):
                continue
            if file_type not in (0, stat.S_IFREG):
                raise IntakeError(
                    "zip_special_file", "ZIP entry is not a regular file", {"entry": info.filename}
                )

            files += 1
            if files > self.max_files:
                raise IntakeError("zip_too_many_files", "ZIP contains too many files")
            if info.filename in seen:
                raise IntakeError("zip_duplicate_entry", "ZIP contains duplicate entries")
            seen.add(info.filename)
            if info.file_size > self.max_material_bytes:
                raise IntakeError(
                    "material_too_large", "ZIP entry exceeds the per-file limit", {"entry": info.filename}
                )
            declared_total += info.file_size
            if declared_total > self.max_uncompressed_bytes:
                raise IntakeError(
                    "zip_uncompressed_too_large", "ZIP uncompressed size exceeds the limit"
                )

            target = staging.joinpath(*info.filename.split("/"))
            target.parent.mkdir(parents=True, exist_ok=True)
            with bundle.open(info) as source, target.open("wb") as sink:
                actual_total = _copy_member(
                    source,
                    sink,
                    entry=info.filename,
                    max_file_bytes=self.max_material_bytes,
                    max_total_bytes=self.max_uncompressed_bytes,
                    total_so_far=actual_total,
                )
        if files == 0:
            raise IntakeError("empty_batch", "ZIP contains no files")

    def _validate_task_materials(self, root: Path, task: Mapping[str, Any]) -> None:
        resolved_root = root.resolve()
        for material in task["materials"]:
            path = root
            for part in material["relative_path"].split("/"):
                path = path / part
                if path.is_symlink():
                    raise IntakeError(
                        "unsafe_material_path", "material path contains a link"
                    )
            if not path.is_file():
                raise IntakeError(
                    "material_missing", "task references a missing material",
                    {"relative_path": material["relative_path"]},
                )
            if not path.resolve().is_relative_to(resolved_root):
                raise IntakeError("unsafe_material_path", "material path leaves the batch root")
            size = path.stat().st_size
            if size > self.max_material_bytes:
                raise IntakeError("material_too_large", "material exceeds the per-file limit")
            with path.open("rb") as stream:
                head = stream.read(8)
            if detect_media_type(head) != material["media_type"]:
                raise IntakeError(
                    "material_type_mismatch",
                    "material header does not match the declared media type",
                    {"relative_path": material["relative_path"]},
                )

    # -- lifecycle -----------------------------------------------------------

    def _staging_dir(self, batch_id: str) -> Path:
        self.intake_dir.mkdir(parents=True, exist_ok=True)
        staging = self.intake_dir / f".staging-{batch_id}-{uuid4().hex}"
        staging.mkdir()
        return staging

    def _commit(
        self,
        batch_id: str,
        staging: Path,
        source_type: str,
        tasks: list[dict[str, Any]],
    ) -> IntakeResult:
        final = self.intake_dir / batch_id
        if final.exists():
            raise IntakeError("batch_exists", "batch directory already exists")
        staging.rename(final)
        return IntakeResult(
            batch_id=batch_id,
            input_root=final,
            source_type=source_type,
            tasks=tuple(tasks),
        )

    @staticmethod
    def _discard_staging(staging: Path) -> None:
        import shutil

        shutil.rmtree(staging, ignore_errors=True)

    def discard(self, batch_id: str) -> None:
        """Remove a batch tree created by this intake root."""
        _validate_batch_id(batch_id)
        target = self.intake_dir / batch_id
        if target.parent != self.intake_dir or not target.is_dir() or target.is_symlink():
            return
        import shutil

        shutil.rmtree(target, ignore_errors=True)
