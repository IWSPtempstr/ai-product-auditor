"""Material object stores: local filesystem and MinIO (S3).

Both implementations share strict object-key validation, bounded reads,
temporary-file + SHA256 + atomic-replace downloads and prefix cleanup. The
optional ``minio`` driver is imported lazily only when a real client is needed.
"""

from __future__ import annotations

import hashlib
import io
import ipaddress
import os
import re
import tempfile
import threading
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

DEFAULT_CHUNK_BYTES = 1024 * 1024


class MaterialStoreConnectionError(RuntimeError):
    """Raised when a real MinIO client cannot be constructed."""


class MaterialStoreError(ValueError):
    """Base class for material storage validation failures."""


class InvalidObjectKeyError(MaterialStoreError):
    """The object key or prefix is not a safe relative path."""


class MaterialTooLargeError(MaterialStoreError):
    """Reading an object would exceed the configured byte ceiling."""


class MaterialChecksumError(MaterialStoreError):
    """Downloaded bytes do not match the expected SHA256 digest."""


class MaterialNotFoundError(FileNotFoundError):
    """The requested object is absent from the store."""


@dataclass(frozen=True)
class StoredObject:
    key: str
    sha256: str
    size: int


def _validate_segments(key: str, *, allow_prefix: bool) -> list[str]:
    if not isinstance(key, str) or not key:
        raise InvalidObjectKeyError("object key must be a non-empty string")
    if len(key) > 1024:
        raise InvalidObjectKeyError("object key is too long")
    if "\x00" in key or "\\" in key or ":" in key:
        raise InvalidObjectKeyError("object key contains an illegal character")
    if key.startswith("/"):
        raise InvalidObjectKeyError("object key must be relative")
    body = key
    if allow_prefix and body.endswith("/"):
        body = body[:-1]
    if not body:
        raise InvalidObjectKeyError("object key must not be empty")
    parts = body.split("/")
    for part in parts:
        if part in {"", ".", ".."}:
            raise InvalidObjectKeyError(
                "object key must not contain empty, '.' or '..' segments"
            )
    return parts


_HOST_LABEL = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\Z")


def validate_host_port_endpoint(endpoint: str) -> str:
    """Validate a strict ``host:port`` endpoint (no scheme, path or spaces)."""
    if not isinstance(endpoint, str) or not endpoint:
        raise ValueError("endpoint must be a non-empty host:port value")
    if endpoint != endpoint.strip() or any(ch.isspace() for ch in endpoint):
        raise ValueError("endpoint must not contain whitespace")
    if "://" in endpoint or any(ch in endpoint for ch in "/@?#\\"):
        raise ValueError("endpoint must be host:port without scheme or path")
    if endpoint.startswith("["):
        end = endpoint.find("]")
        if end == -1 or endpoint[end + 1 : end + 2] != ":":
            raise ValueError("IPv6 endpoints must be bracketed as [addr]:port")
        host = endpoint[1:end]
        port_text = endpoint[end + 2 :]
        if not host or "%" in host:
            raise ValueError("invalid IPv6 host in endpoint")
        try:
            ipaddress.IPv6Address(host)
        except ValueError as exc:
            raise ValueError("invalid IPv6 host in endpoint") from exc
    else:
        if endpoint.count(":") != 1:
            raise ValueError("endpoint must be host:port")
        host, port_text = endpoint.rsplit(":", 1)
        if not host:
            raise ValueError("endpoint host must be non-empty")
        if all(ch.isdigit() or ch == "." for ch in host):
            try:
                ipaddress.IPv4Address(host)
            except ValueError as exc:
                raise ValueError("invalid IPv4 host in endpoint") from exc
        else:
            candidate = host[:-1] if host.endswith(".") else host
            if not candidate or len(candidate) > 253:
                raise ValueError("invalid hostname in endpoint")
            labels = candidate.split(".")
            if any(not _HOST_LABEL.fullmatch(label) for label in labels):
                raise ValueError("invalid hostname in endpoint")
            if candidate.isdigit():
                raise ValueError("invalid hostname in endpoint")
    if not re.fullmatch(r"[0-9]{1,5}", port_text):
        raise ValueError("endpoint port must be numeric")
    port = int(port_text)
    if not 0 < port < 65536:
        raise ValueError("endpoint port is out of range")
    return endpoint


def validate_object_key(key: str) -> str:
    _validate_segments(key, allow_prefix=False)
    return key


def validate_prefix(prefix: str) -> str:
    _validate_segments(prefix, allow_prefix=True)
    if not prefix:
        raise InvalidObjectKeyError("prefix must not be empty")
    return prefix


class _BaseMaterialStore:
    """Shared bounded-download implementation."""

    def put_bytes(
        self, key: str, data: bytes, *, media_type: str | None = None
    ) -> StoredObject:
        raise NotImplementedError

    def put_file(
        self, key: str, source: str | Path, *, media_type: str | None = None
    ) -> StoredObject:
        raise NotImplementedError

    def iter_bytes(
        self,
        key: str,
        *,
        chunk_size: int = DEFAULT_CHUNK_BYTES,
        max_bytes: int | None = None,
    ) -> Iterator[bytes]:
        raise NotImplementedError

    def copy(self, source_key: str, destination_key: str) -> StoredObject:
        raise NotImplementedError

    def exists(self, key: str) -> bool:
        raise NotImplementedError

    def delete_prefix(self, prefix: str) -> int:
        raise NotImplementedError

    def get_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes:
        chunks: list[bytes] = []
        total = 0
        for chunk in self.iter_bytes(
            key, chunk_size=DEFAULT_CHUNK_BYTES, max_bytes=max_bytes
        ):
            total += len(chunk)
            if max_bytes is not None and total > max_bytes:
                raise MaterialTooLargeError(
                    f"object {key!r} exceeds max_bytes={max_bytes}"
                )
            chunks.append(chunk)
        return b"".join(chunks)

    def download_to(
        self,
        key: str,
        destination: str | Path,
        *,
        expected_sha256: str | None = None,
        max_bytes: int | None = None,
    ) -> Path:
        destination_path = Path(destination)
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination_path.parent / (
            f".{destination_path.name}.{uuid4().hex}.part"
        )
        digest = hashlib.sha256()
        total = 0
        try:
            with temporary.open("wb") as sink:
                for chunk in self.iter_bytes(key, max_bytes=max_bytes):
                    total += len(chunk)
                    if max_bytes is not None and total > max_bytes:
                        raise MaterialTooLargeError(
                            f"object {key!r} exceeds max_bytes={max_bytes}"
                        )
                    digest.update(chunk)
                    sink.write(chunk)
            if expected_sha256 is not None and (
                digest.hexdigest() != expected_sha256.lower()
            ):
                raise MaterialChecksumError(
                    f"checksum mismatch for {key!r}: expected {expected_sha256}"
                )
            os.replace(temporary, destination_path)
            return destination_path
        except BaseException:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
            raise


class LocalMaterialStore(_BaseMaterialStore):
    """Filesystem-backed immutable object store rooted at one directory."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        parts = _validate_segments(key, allow_prefix=False)
        root = self.root.resolve()
        candidate = self.root.joinpath(*parts)
        resolved = candidate.resolve()
        if resolved != root and root not in resolved.parents:
            raise InvalidObjectKeyError("object key escapes the store root")
        return candidate

    def _write(self, key: str, source: io.BufferedIOBase | bytes) -> StoredObject:
        target = self._path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.parent / f".{target.name}.{uuid4().hex}.part"
        digest = hashlib.sha256()
        total = 0
        try:
            with temporary.open("wb") as sink:
                if isinstance(source, (bytes, bytearray, memoryview)):
                    payload = bytes(source)
                    digest.update(payload)
                    total = len(payload)
                    sink.write(payload)
                else:
                    while True:
                        chunk = source.read(DEFAULT_CHUNK_BYTES)
                        if not chunk:
                            break
                        if isinstance(chunk, str):
                            chunk = chunk.encode("utf-8")
                        digest.update(chunk)
                        total += len(chunk)
                        sink.write(chunk)
            os.replace(temporary, target)
        except BaseException:
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
            raise
        return StoredObject(key=key, sha256=digest.hexdigest(), size=total)

    def put_bytes(
        self, key: str, data: bytes, *, media_type: str | None = None
    ) -> StoredObject:
        del media_type
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        return self._write(key, bytes(data))

    def put_file(
        self, key: str, source: str | Path, *, media_type: str | None = None
    ) -> StoredObject:
        del media_type
        source_path = Path(source)
        if source_path.is_symlink() or not source_path.is_file():
            raise MaterialNotFoundError(f"source file not found: {source_path}")
        with source_path.open("rb") as handle:
            return self._write(key, handle)

    def iter_bytes(
        self,
        key: str,
        *,
        chunk_size: int = DEFAULT_CHUNK_BYTES,
        max_bytes: int | None = None,
    ) -> Iterator[bytes]:
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1")
        path = self._path(key)
        if not path.is_file():
            raise MaterialNotFoundError(f"object not found: {key}")
        if max_bytes is not None and path.stat().st_size > max_bytes:
            raise MaterialTooLargeError(
                f"object {key!r} exceeds max_bytes={max_bytes}"
            )
        total = 0
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(chunk_size)
                if not chunk:
                    break
                total += len(chunk)
                if max_bytes is not None and total > max_bytes:
                    raise MaterialTooLargeError(
                        f"object {key!r} exceeds max_bytes={max_bytes}"
                    )
                yield chunk

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def copy(self, source_key: str, destination_key: str) -> StoredObject:
        source = self._path(source_key)
        self._path(destination_key)
        if not source.is_file():
            raise MaterialNotFoundError(f"object not found: {source_key}")
        with source.open("rb") as handle:
            return self._write(destination_key, handle)

    def delete_prefix(self, prefix: str) -> int:
        validate_prefix(prefix)
        if not self.root.exists():
            return 0
        root = self.root.resolve()
        removed = 0
        directories: list[Path] = []
        if prefix.endswith("/"):
            scope = self.root.joinpath(*prefix.rstrip("/").split("/"))
            if not scope.exists() or scope.is_symlink():
                return 0
            resolved_scope = scope.resolve()
            if root not in resolved_scope.parents and resolved_scope != root:
                raise InvalidObjectKeyError("prefix escapes the store root")
            walk_root = scope
        else:
            walk_root = self.root
        for dirpath, dirnames, filenames in os.walk(walk_root, followlinks=False):
            current = Path(dirpath)
            for dirname in list(dirnames):
                if (current / dirname).is_symlink():
                    dirnames.remove(dirname)
            for filename in filenames:
                path = current / filename
                relative = path.relative_to(self.root).as_posix()
                if not relative.startswith(prefix):
                    continue
                if path.is_symlink() or root not in path.resolve().parents:
                    continue
                path.unlink()
                removed += 1
            directories.append(current)
        for directory in sorted(
            directories, key=lambda item: len(item.parts), reverse=True
        ):
            if directory == self.root:
                continue
            if prefix.endswith("/") and directory != Path(walk_root):
                if Path(walk_root) not in directory.parents:
                    continue
            with suppress(OSError):
                directory.rmdir()
        return removed


class _HashingReader:
    """Bounded-memory stream wrapper that hashes exactly the bytes consumed."""

    def __init__(self, source: Any) -> None:
        self._source = source
        self._digest = hashlib.sha256()
        self.total = 0

    def read(self, amount: int = -1) -> bytes:
        chunk = self._source.read(amount)
        if chunk:
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8")
            self._digest.update(chunk)
            self.total += len(chunk)
        return chunk

    def __getattr__(self, name: str) -> Any:
        return getattr(self._source, name)

    @property
    def hexdigest(self) -> str:
        return self._digest.hexdigest()


class MinioMaterialStore(_BaseMaterialStore):
    """MinIO/S3-backed immutable object store with lazy driver import."""

    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        *,
        secure: bool = False,
        client: object | None = None,
    ) -> None:
        try:
            validate_host_port_endpoint(endpoint)
        except ValueError as exc:
            raise ValueError(
                "MinIO endpoint must be a valid host:port without a scheme"
            ) from exc
        if not bucket:
            raise ValueError("bucket must be non-empty")
        self.endpoint = endpoint
        self._access_key = access_key
        self._secret_key = secret_key
        self.bucket = bucket
        self.secure = bool(secure)
        self._client_obj = client
        self._lock = threading.Lock()
        self._bucket_ready = False

    @classmethod
    def from_settings(cls, settings: object) -> "MinioMaterialStore":
        def secret_value(name: str) -> str:
            value = getattr(settings, name, None)
            if hasattr(value, "get_secret_value"):
                return value.get_secret_value()
            return str(value or "")

        return cls(
            endpoint=str(getattr(settings, "audit_minio_endpoint", "") or ""),
            access_key=secret_value("audit_minio_access_key"),
            secret_key=secret_value("audit_minio_secret_key"),
            bucket=str(getattr(settings, "audit_minio_bucket", "") or ""),
            secure=bool(getattr(settings, "audit_minio_secure", False)),
        )

    def _client(self) -> object:
        if self._client_obj is not None:
            return self._client_obj
        with self._lock:
            if self._client_obj is None:
                try:
                    from minio import Minio
                except ImportError as exc:  # pragma: no cover - clean local env
                    raise MaterialStoreConnectionError(
                        "minio package is not installed; install "
                        "requirements-distributed.txt for distributed mode"
                    ) from exc
                self._client_obj = Minio(
                    self.endpoint,
                    access_key=self._access_key,
                    secret_key=self._secret_key,
                    secure=self.secure,
                )
        return self._client_obj

    def _ensure_bucket(self) -> object:
        client = self._client()
        if not self._bucket_ready:
            with self._lock:
                if not self._bucket_ready:
                    if not client.bucket_exists(self.bucket):
                        try:
                            client.make_bucket(self.bucket)
                        except Exception as exc:
                            if getattr(exc, "code", None) != "BucketAlreadyOwnedByYou":
                                raise
                            if not client.bucket_exists(self.bucket):
                                raise
                    self._bucket_ready = True
        return client

    def ensure_bucket(self) -> None:
        """Create the configured bucket when it does not exist yet."""
        self._ensure_bucket()

    @staticmethod
    def _is_not_found(exc: Exception) -> bool:
        code = getattr(exc, "code", None)
        return code in {
            "NoSuchKey",
            "NoSuchObject",
            "NoSuchBucket",
            "NoSuchUpload",
            "NotFound",
        } or getattr(exc, "status", None) == 404

    @staticmethod
    def _close_response(response: object) -> None:
        with suppress(Exception):
            close = getattr(response, "close", None)
            if callable(close):
                close()
        with suppress(Exception):
            release = getattr(response, "release_conn", None)
            if callable(release):
                release()

    def put_bytes(
        self, key: str, data: bytes, *, media_type: str | None = None
    ) -> StoredObject:
        validate_object_key(key)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data must be bytes-like")
        payload = bytes(data)
        client = self._ensure_bucket()
        client.put_object(
            self.bucket,
            key,
            data=io.BytesIO(payload),
            length=len(payload),
            content_type=media_type or "application/octet-stream",
        )
        return StoredObject(
            key=key, sha256=hashlib.sha256(payload).hexdigest(), size=len(payload)
        )

    def put_file(
        self, key: str, source: str | Path, *, media_type: str | None = None
    ) -> StoredObject:
        validate_object_key(key)
        source_path = Path(source)
        if source_path.is_symlink() or not source_path.is_file():
            raise MaterialNotFoundError(f"source file not found: {source_path}")
        client = self._ensure_bucket()
        with tempfile.TemporaryDirectory(prefix="audit-minio-put-") as temp_dir:
            snapshot = Path(temp_dir) / "snapshot.bin"
            digest = hashlib.sha256()
            total = 0
            with source_path.open("rb") as source_handle, snapshot.open(
                "wb"
            ) as snapshot_handle:
                while True:
                    chunk = source_handle.read(DEFAULT_CHUNK_BYTES)
                    if not chunk:
                        break
                    digest.update(chunk)
                    snapshot_handle.write(chunk)
                    total += len(chunk)
            with snapshot.open("rb") as upload_handle:
                client.put_object(
                    self.bucket,
                    key,
                    data=upload_handle,
                    length=total,
                    content_type=media_type or "application/octet-stream",
                )
        return StoredObject(key=key, sha256=digest.hexdigest(), size=total)

    def iter_bytes(
        self,
        key: str,
        *,
        chunk_size: int = DEFAULT_CHUNK_BYTES,
        max_bytes: int | None = None,
    ) -> Iterator[bytes]:
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1")
        validate_object_key(key)
        client = self._ensure_bucket()
        try:
            response = client.get_object(self.bucket, key)
        except Exception as exc:
            if self._is_not_found(exc):
                raise MaterialNotFoundError(f"object not found: {key}") from exc
            raise
        total = 0
        try:
            while True:
                chunk = response.read(chunk_size)
                if not chunk:
                    break
                if isinstance(chunk, str):
                    chunk = chunk.encode("utf-8")
                total += len(chunk)
                if max_bytes is not None and total > max_bytes:
                    raise MaterialTooLargeError(
                        f"object {key!r} exceeds max_bytes={max_bytes}"
                    )
                yield chunk
        finally:
            self._close_response(response)

    def exists(self, key: str) -> bool:
        validate_object_key(key)
        client = self._ensure_bucket()
        try:
            client.stat_object(self.bucket, key)
        except Exception as exc:
            if self._is_not_found(exc):
                return False
            raise
        return True

    def copy(self, source_key: str, destination_key: str) -> StoredObject:
        validate_object_key(source_key)
        validate_object_key(destination_key)
        client = self._ensure_bucket()
        try:
            stat = client.stat_object(self.bucket, source_key)
        except Exception as exc:
            if self._is_not_found(exc):
                raise MaterialNotFoundError(f"object not found: {source_key}") from exc
            raise
        size = int(getattr(stat, "size", 0) or 0)
        content_type = getattr(stat, "content_type", None) or "application/octet-stream"
        try:
            response = client.get_object(self.bucket, source_key)
        except Exception as exc:
            if self._is_not_found(exc):
                raise MaterialNotFoundError(f"object not found: {source_key}") from exc
            raise
        reader = _HashingReader(response)
        try:
            client.put_object(
                self.bucket,
                destination_key,
                data=reader,
                length=size,
                content_type=content_type,
            )
            if reader.total != size:
                raise MaterialChecksumError(
                    f"copy length mismatch for {source_key!r}: expected {size}, "
                    f"read {reader.total}"
                )
        finally:
            self._close_response(response)
        return StoredObject(
            key=destination_key, sha256=reader.hexdigest, size=size
        )

    def delete_prefix(self, prefix: str) -> int:
        validate_prefix(prefix)
        client = self._ensure_bucket()
        removed = 0
        for item in client.list_objects(self.bucket, prefix=prefix, recursive=True):
            name = getattr(item, "object_name", None) or getattr(item, "name", None)
            if not isinstance(name, str) or not name:
                continue
            client.remove_object(self.bucket, name)
            removed += 1
        return removed
