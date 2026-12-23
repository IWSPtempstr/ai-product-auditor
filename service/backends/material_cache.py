"""Worker-local material cache with reference counting and LRU capacity.

Capacity applies to unreferenced entries. A referenced entry is never evicted
or unlinked, even when a single object is larger than the configured capacity
(including ``max_bytes == 0``); once the last reference is released, LRU
enforcement evicts unreferenced entries back to the limit. Deletion failures
keep the ledger intact, are logged, and suppress repeated selection of the
same failing entry until a later successful access re-enables it.
"""

from __future__ import annotations

import hashlib
import os
import re
import threading
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from uuid import uuid4

from service.backends.storage import (
    DEFAULT_CHUNK_BYTES,
    MaterialChecksumError,
    MaterialTooLargeError,
    validate_object_key,
)
from service.observability import get_logger

logger = get_logger("service.material_cache")
TEMP_DIR_NAME = "_tmp"
_MANAGED_TEMP = re.compile(
    r"^\.(?P<target>.+)\.[0-9a-f]{32}\.part\Z"
)


def _legacy_temp_target(relative: str) -> str | None:
    """Derive the old pre-``_tmp`` target name for safety checks only.

    New downloads never create temp files inside the object namespace. This
    helper keeps orphan deletion conservative for caches created by older
    builds that wrote ``.<name>.<uuid>.part`` next to the destination.
    """
    parent, _, name = relative.rpartition("/")
    match = _MANAGED_TEMP.fullmatch(name)
    if match is None:
        return None
    combined = f"{parent}/{match.group('target')}" if parent else match.group("target")
    try:
        validate_object_key(combined)
    except ValueError:
        return None
    return combined


def _is_temp_relative(relative: str) -> bool:
    return relative == TEMP_DIR_NAME or relative.startswith(f"{TEMP_DIR_NAME}/")


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(DEFAULT_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


class MaterialCache:
    """Bounded cache of verified material objects under ``AUDIT_WORKER_CACHE_DIR``.

    Files are downloaded via the store's temporary-file + SHA256 + atomic
    replace path. In-use entries are reference counted so LRU eviction and
    orphan cleanup never delete a file a worker still holds.
    """

    def __init__(
        self,
        cache_dir: str | Path,
        *,
        max_bytes: int | None = None,
        store: object | None = None,
    ) -> None:
        if max_bytes is not None and int(max_bytes) < 0:
            raise ValueError("max_bytes must be >= 0")
        self.cache_dir = Path(cache_dir)
        self.max_bytes = None if max_bytes is None else int(max_bytes)
        self.store = store
        self._lock = threading.RLock()
        self._references: dict[str, int] = {}
        self._sizes: dict[str, int] = {}
        self._last_used: dict[str, float] = {}
        self._failed_deletions: set[str] = set()
        self.delete_errors: dict[str, str] = {}
        self._scanned = False

    @classmethod
    def from_settings(cls, settings: object) -> "MaterialCache":
        max_mb = getattr(settings, "audit_worker_cache_max_mb", 1024)
        cache_dir = getattr(settings, "audit_worker_cache_dir")
        return cls(cache_dir, max_bytes=int(max_mb) * 1024 * 1024)

    # -- path helpers ---------------------------------------------------------

    def cached_path(self, object_key: str) -> Path:
        validate_object_key(object_key)
        if _is_temp_relative(object_key):
            raise ValueError("object key uses the reserved cache temp directory")
        root = self.cache_dir.resolve()
        candidate = self.cache_dir.joinpath(*object_key.split("/"))
        resolved = candidate.resolve()
        if resolved != root and root not in resolved.parents:
            raise ValueError("cache path escapes the cache root")
        return candidate

    @property
    def current_size_bytes(self) -> int:
        with self._lock:
            return sum(self._sizes.values())

    def reference_count(self, object_key: str) -> int:
        validate_object_key(object_key)
        with self._lock:
            return self._references.get(object_key, 0)

    def is_cached(self, object_key: str) -> bool:
        return self.cached_path(object_key).is_file()

    def _record_delete_failure(self, key: str, exc: OSError) -> None:
        self._failed_deletions.add(key)
        self.delete_errors[key] = f"{type(exc).__name__}: {exc}"[:200]
        logger.warning(
            "material_cache.delete_failed",
            extra={"object_key": key, "error_type": type(exc).__name__},
        )

    # -- startup scan and orphan cleanup --------------------------------------

    def _clear_temp_directory(self) -> int:
        temp_root = self.cache_dir / TEMP_DIR_NAME
        if temp_root.is_symlink() or not temp_root.is_dir():
            return 0
        removed = 0
        for path in sorted(temp_root.rglob("*"), key=lambda item: len(item.parts), reverse=True):
            if path.is_symlink() or path.is_file():
                try:
                    path.unlink()
                    removed += 1
                except OSError:
                    continue
            elif path.is_dir():
                with suppress(OSError):
                    path.rmdir()
        return removed

    def startup_scan(self) -> int:
        """Clean the dedicated temp directory and index cached objects."""
        with self._lock:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            removed_temp = self._clear_temp_directory()
            root = self.cache_dir.resolve()
            current_files: set[str] = set()
            for path in list(self.cache_dir.rglob("*")):
                if path.is_symlink() or not path.is_file():
                    continue
                try:
                    relative = path.relative_to(root).as_posix()
                except ValueError:
                    continue
                if _is_temp_relative(relative):
                    continue
                try:
                    validate_object_key(relative)
                except ValueError:
                    # Never delete files outside the managed object namespace.
                    continue
                stat = path.stat()
                self._sizes[relative] = stat.st_size
                self._last_used[relative] = stat.st_mtime
                self._failed_deletions.discard(relative)
                self.delete_errors.pop(relative, None)
                current_files.add(relative)
            for key in list(self._sizes):
                if key not in current_files:
                    self._sizes.pop(key, None)
                    self._last_used.pop(key, None)
            for key in list(self._references):
                if key not in current_files and self._references[key] == 0:
                    self._references.pop(key, None)
            self._scanned = True
            self._enforce_limit_locked()
        return removed_temp

    @staticmethod
    def _is_managed_object(path: Path, root: Path) -> str | None:
        try:
            relative = path.relative_to(root).as_posix()
        except ValueError:
            return None
        if _is_temp_relative(relative):
            return None
        try:
            validate_object_key(relative)
        except ValueError:
            return None
        return relative

    def cleanup_orphans(self, referenced_keys: Iterable[str] | None = None) -> int:
        """Delete unreferenced cached objects outside ``referenced_keys``.

        Deletions always reconcile the actual object key, the legacy temp
        target name (when applicable), references and the external keep set.
        """
        if referenced_keys is None:
            keep: set[str] | None = None
        else:
            keep = {validate_object_key(key) for key in referenced_keys}
        removed = 0
        with self._lock:
            if not self.cache_dir.exists():
                return 0
            removed += self._clear_temp_directory()
            root = self.cache_dir.resolve()
            for path in list(self.cache_dir.rglob("*")):
                if path.is_symlink() or not path.is_file():
                    continue
                relative = self._is_managed_object(path, root)
                if relative is None:
                    continue
                legacy_target = _legacy_temp_target(relative)
                if keep is not None and (
                    relative in keep
                    or (legacy_target is not None and legacy_target in keep)
                ):
                    continue
                if self._references.get(relative, 0) > 0:
                    continue
                if legacy_target is not None and self._references.get(legacy_target, 0) > 0:
                    continue
                if relative in self._failed_deletions:
                    continue
                try:
                    path.unlink()
                except OSError as exc:
                    # Keep the size ledger so capacity reflects real disk use.
                    self._record_delete_failure(relative, exc)
                    continue
                removed += 1
                self._sizes.pop(relative, None)
                self._last_used.pop(relative, None)
                self._failed_deletions.discard(relative)
                self.delete_errors.pop(relative, None)
            self._remove_empty_directories()
        return removed

    def _remove_empty_directories(self) -> None:
        if not self.cache_dir.exists():
            return
        directories = sorted(
            (path for path in self.cache_dir.rglob("*") if path.is_dir()),
            key=lambda item: len(item.parts),
            reverse=True,
        )
        temp_root = self.cache_dir / TEMP_DIR_NAME
        for directory in directories:
            if directory == temp_root:
                continue
            with suppress(OSError):
                directory.rmdir()

    # -- materialize / reference counting / LRU --------------------------------

    def _resolve_store(self, store: object | None) -> object:
        selected = store if store is not None else self.store
        if selected is None:
            raise ValueError("a MaterialStore is required to download materials")
        return selected

    def _verify(self, path: Path, expected_sha256: str) -> bool:
        if not path.is_file():
            return False
        if not expected_sha256:
            return False
        try:
            return _sha256_path(path) == expected_sha256.lower()
        except OSError:
            return False

    def _ensure_locked(
        self,
        object_key: str,
        expected_sha256: str,
        store: object,
        max_bytes: int | None,
    ) -> Path:
        if not expected_sha256:
            raise ValueError("expected_sha256 is required")
        destination = self.cached_path(object_key)
        pinned = self._references.get(object_key, 0) > 0
        if destination.is_file() and self._verify(destination, expected_sha256):
            size = destination.stat().st_size
            if max_bytes is not None and size > max_bytes:
                raise MaterialTooLargeError(
                    f"cached object {object_key!r} exceeds max_bytes={max_bytes}"
                )
        else:
            if destination.exists() and pinned:
                # An active lease pins the existing bytes; a different digest
                # must be rejected without unlinking or downloading over it.
                raise MaterialChecksumError(
                    f"cached digest conflict for referenced object {object_key!r}"
                )
            staging_dir = self.cache_dir / TEMP_DIR_NAME
            staging_dir.mkdir(parents=True, exist_ok=True)
            staging = staging_dir / f"{uuid4().hex}.download"
            try:
                store.download_to(
                    object_key,
                    staging,
                    expected_sha256=expected_sha256,
                    max_bytes=max_bytes,
                )
                if not self._verify(staging, expected_sha256):
                    raise MaterialChecksumError(
                        f"cached checksum mismatch for {object_key!r}"
                    )
                size = staging.stat().st_size
                if max_bytes is not None and size > max_bytes:
                    raise MaterialTooLargeError(
                        f"object {object_key!r} exceeds max_bytes={max_bytes}"
                    )
                destination.parent.mkdir(parents=True, exist_ok=True)
                os.replace(staging, destination)
            except BaseException:
                with suppress(OSError):
                    staging.unlink(missing_ok=True)
                raise
        self._sizes[object_key] = size
        self._last_used[object_key] = time.time()
        self._failed_deletions.discard(object_key)
        self.delete_errors.pop(object_key, None)
        return destination

    def materialize(
        self,
        object_key: str,
        *,
        sha256: str,
        store: object | None = None,
        max_bytes: int | None = None,
    ) -> Path:
        """Ensure a verified local copy exists; caller must not expect a pin.

        Unreferenced objects must fit the cache budget. When a direct
        materialize cannot keep the object under ``max_bytes`` it raises
        :class:`MaterialTooLargeError` after removing the unpublished bytes.
        """
        selected = self._resolve_store(store)
        with self._lock:
            path = self._ensure_locked(object_key, sha256, selected, max_bytes)
            if self._references.get(object_key, 0) == 0:
                self._enforce_limit_locked(keep=object_key)
                size = self._sizes.get(object_key)
                if (
                    size is not None
                    and self.max_bytes is not None
                    and size > self.max_bytes
                ):
                    try:
                        path.unlink(missing_ok=True)
                    except OSError as exc:
                        # Keep the size ledger so capacity reflects real disk use.
                        self._record_delete_failure(object_key, exc)
                    else:
                        self._sizes.pop(object_key, None)
                        self._last_used.pop(object_key, None)
                    raise MaterialTooLargeError(
                        f"object {object_key!r} cannot be retained under "
                        f"max_bytes={self.max_bytes}"
                    )
            return path

    def acquire(
        self,
        object_key: str,
        *,
        sha256: str,
        store: object | None = None,
        max_bytes: int | None = None,
    ) -> Path:
        """Materialize and increment the reference count for ``object_key``."""
        validate_object_key(object_key)
        selected = self._resolve_store(store)
        with self._lock:
            path = self._ensure_locked(object_key, sha256, selected, max_bytes)
            self._references[object_key] = self._references.get(object_key, 0) + 1
            self._enforce_limit_locked()
            return path

    def release(self, object_key: str) -> int:
        validate_object_key(object_key)
        with self._lock:
            current = self._references.get(object_key, 0)
            if current <= 1:
                self._references.pop(object_key, None)
            else:
                self._references[object_key] = current - 1
            self._last_used[object_key] = time.time()
            self._failed_deletions.discard(object_key)
            self._enforce_limit_locked()
            return max(0, current - 1)

    @contextmanager
    def lease(
        self,
        object_key: str,
        *,
        sha256: str,
        store: object | None = None,
        max_bytes: int | None = None,
    ) -> Iterator[Path]:
        path = self.acquire(
            object_key, sha256=sha256, store=store, max_bytes=max_bytes
        )
        try:
            yield path
        finally:
            self.release(object_key)

    def _enforce_limit_locked(self, *, keep: str | None = None) -> int:
        if self.max_bytes is None:
            return 0
        evicted = 0
        while sum(self._sizes.values()) > self.max_bytes:
            candidates = [
                key
                for key in self._sizes
                if key != keep
                and self._references.get(key, 0) == 0
                and key not in self._failed_deletions
            ]
            if not candidates:
                break
            victim = min(candidates, key=lambda key: self._last_used.get(key, 0.0))
            path = self.cache_dir.joinpath(*victim.split("/"))
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                self._record_delete_failure(victim, exc)
                continue
            self._sizes.pop(victim, None)
            self._last_used.pop(victim, None)
            self.delete_errors.pop(victim, None)
            evicted += 1
        return evicted

    def evict_lru(self) -> int:
        """Evict least-recently-used unreferenced entries until under capacity."""
        with self._lock:
            return self._enforce_limit_locked()

    def evict_unreferenced(self) -> int:
        """Evict every unreferenced entry (useful before graceful shutdown)."""
        removed = 0
        with self._lock:
            for key in list(self._sizes):
                if self._references.get(key, 0) > 0:
                    continue
                if key in self._failed_deletions:
                    continue
                path = self.cache_dir.joinpath(*key.split("/"))
                try:
                    path.unlink(missing_ok=True)
                except OSError as exc:
                    self._record_delete_failure(key, exc)
                    continue
                removed += 1
                self._sizes.pop(key, None)
                self._last_used.pop(key, None)
                self._failed_deletions.discard(key)
                self.delete_errors.pop(key, None)
            self._remove_empty_directories()
        return removed


__all__ = ["MaterialCache", "MaterialChecksumError", "MaterialTooLargeError"]
