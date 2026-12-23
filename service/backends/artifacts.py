"""Immutable distributed artifact packaging/download helpers (B-06).

Build directories are stored as deterministic zip objects in MaterialStore;
downloads verify safe archive members, size limits and the frozen engine
directory digest before becoming an atomically visible local directory.
"""

from __future__ import annotations

import io
import os
import shutil
import tempfile
import zipfile
from pathlib import Path, PurePosixPath
from typing import Any

MAX_ARTIFACT_BYTES = 1024 * 1024 * 1024


class ArtifactIntegrityError(RuntimeError):
    """A distributed artifact failed archive, digest or version validation."""


def _digest(path: Path) -> str:
    from service.api import kernel_module

    module = kernel_module("protocol.artifact_hash")
    engine = path / "engine"
    target = engine if engine.is_dir() else path
    return str(module.path_digest(target))


def _normalize_sha(expected: str) -> str:
    value = str(expected).strip().lower()
    return value[7:] if value.startswith("sha256:") else value


def pack_directory(directory: str | Path) -> bytes:
    root = Path(directory).resolve()
    if not root.is_dir():
        raise ArtifactIntegrityError("artifact directory is missing")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(root.rglob("*")):
            relative = path.relative_to(root)
            if path.is_symlink():
                raise ArtifactIntegrityError("artifact tree contains symlink")
            if path.is_dir():
                continue
            if not path.is_file():
                raise ArtifactIntegrityError("artifact tree contains special file")
            info = zipfile.ZipInfo(relative.as_posix())
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            archive.writestr(info, path.read_bytes())
    return buffer.getvalue()


def publish_artifact(
    directory: str | Path,
    store: Any,
    *,
    prefix: str = "governance/artifacts",
    name: str | None = None,
) -> tuple[str, str]:
    root = Path(directory)
    digest = _digest(root)
    version = "sha256:" + digest
    object_name = name or digest
    object_key = f"{prefix}/{object_name}.zip"
    data = pack_directory(root)
    if len(data) > MAX_ARTIFACT_BYTES:
        raise ArtifactIntegrityError("artifact archive exceeds size limit")
    store.put_bytes(object_key, data, media_type="application/zip")
    return object_key, version


def _safe_extract(data: bytes, target: Path) -> None:
    if len(data) > MAX_ARTIFACT_BYTES:
        raise ArtifactIntegrityError("artifact download exceeds size limit")
    total = 0
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        members = archive.infolist()
        if len(members) > 20000:
            raise ArtifactIntegrityError("artifact archive has too many files")
        for member in members:
            name = member.filename
            pure = PurePosixPath(name)
            if pure.is_absolute() or ".." in pure.parts or "\\" in name:
                raise ArtifactIntegrityError("artifact archive path is unsafe")
            if (member.external_attr >> 16) & 0o170000 == 0o120000:
                raise ArtifactIntegrityError("artifact archive contains symlink")
            total += int(member.file_size or 0)
            if total > MAX_ARTIFACT_BYTES:
                raise ArtifactIntegrityError("artifact uncompressed size exceeds limit")
        for member in members:
            if member.is_dir():
                continue
            destination = target.joinpath(*PurePosixPath(member.filename).parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member) as source, destination.open("wb") as sink:
                shutil.copyfileobj(source, sink)


def materialize_artifact(
    store: Any,
    *,
    object_key: str,
    expected_sha256: str,
    target_root: str | Path,
) -> Path:
    if not object_key or not expected_sha256:
        raise ArtifactIntegrityError("artifact object key and checksum are required")
    expected = _normalize_sha(expected_sha256)
    if len(expected) != 64:
        raise ArtifactIntegrityError("artifact checksum is malformed")
    root = Path(target_root)
    root.mkdir(parents=True, exist_ok=True)
    destination = root / expected
    if destination.is_dir():
        try:
            if _digest(destination) == expected:
                return destination
        except Exception:  # noqa: BLE001 - re-download corrupt cache
            pass
        shutil.rmtree(destination, ignore_errors=True)
    data = store.get_bytes(object_key, max_bytes=MAX_ARTIFACT_BYTES)
    temporary = Path(tempfile.mkdtemp(prefix="artifact-dl-", dir=root))
    try:
        _safe_extract(data, temporary)
        actual = _digest(temporary)
        if actual != expected:
            raise ArtifactIntegrityError("artifact checksum mismatch")
        if destination.exists():
            shutil.rmtree(destination, ignore_errors=True)
        os.replace(temporary, destination)
        temporary = None
    finally:
        if temporary is not None and temporary.exists():
            shutil.rmtree(temporary, ignore_errors=True)
    return destination


__all__ = [
    "ArtifactIntegrityError",
    "materialize_artifact",
    "pack_directory",
    "publish_artifact",
]
