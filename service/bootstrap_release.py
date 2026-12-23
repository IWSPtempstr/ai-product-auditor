"""Explicit one-time distributed release pointer bootstrap (B-RR-03).

Normal distributed API startup is stateless and fail-closed: it requires an
existing PG release pointer with an immutable artifact object key.  Cluster
initialisation is a deliberate single-instance operation:

    python -m service.bootstrap_release [--artifacts-dir PATH]

The command uploads the baseline build as an immutable object, verifies its
SHA256 and performs the repository initialize CAS.  It is idempotent only when
the existing pointer already names the exact same artifact.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from service.backends.artifacts import publish_artifact
from service.backends.protocols import build_material_store, build_repository
from service.config import Settings, get_settings
from service.release_guard import ReleaseInProgress


def _adapter_version(settings: Settings, artifacts_dir: Path) -> str | None:
    """Return the real engine version for a build when constructible."""
    try:
        from service import kernel_env

        if kernel_env.is_standalone(settings):
            from service.standalone_kernel import standalone_adapter

            adapter = standalone_adapter(
                kernel_env.resolve_standalone_artifacts_dir(artifacts_dir),
                settings=settings,
            )
        else:
            from service.adapter import AuditorAdapter

            copy = settings.model_copy(update={"audit_artifacts_dir": artifacts_dir})
            adapter = AuditorAdapter.from_settings(copy)
        try:
            version = getattr(adapter, "version", None)
            return version if isinstance(version, str) and version else None
        finally:
            close = getattr(adapter, "close", None)
            if callable(close):
                close()
    except Exception:  # noqa: BLE001 - digest verification below is authoritative
        return None


def bootstrap_release(
    settings: Settings | None = None,
    *,
    repository: Any | None = None,
    store: Any | None = None,
    artifacts_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Upload baseline artifact and CAS-initialise the PG release pointer."""
    if settings is None:
        settings = get_settings()
    if not getattr(settings, "is_distributed", False):
        raise ValueError("bootstrap_release requires AUDIT_BACKEND=distributed")
    if repository is None:
        repository = build_repository(settings)
    migrate = getattr(repository, "migrate", None)
    if callable(migrate):
        migrate()
    if store is None:
        store = build_material_store(settings)
    configured = getattr(settings, "audit_artifacts_dir", None)
    if artifacts_dir is None and configured is None:
        raise ValueError("baseline artifact directory is not configured")
    source = Path(artifacts_dir or configured)
    if not source.is_dir():
        raise FileNotFoundError("baseline artifact directory is missing")
    key, artifact_sha = publish_artifact(
        source,
        store,
        prefix="governance/baselines",
    )
    engine_version = _adapter_version(settings, source)
    if engine_version is not None and engine_version != artifact_sha:
        raise ReleaseInProgress(
            "baseline artifact digest does not match the loaded engine version"
        )
    try:
        pointer = repository.get_release_pointer()
    except KeyError:
        pointer = None
    except RuntimeError as exc:
        if "singleton row" not in str(exc).lower():
            raise
        pointer = None
    existing_sha = getattr(pointer, "active_sha256", None) if pointer else None
    existing_key = getattr(pointer, "active_object_key", None) if pointer else None
    if existing_sha:
        if existing_sha == artifact_sha and existing_key == key:
            return {
                "action": "bootstrap_release",
                "status": "already_initialized",
                "active_sha256": artifact_sha,
                "active_object_key": key,
                "release_epoch": int(getattr(pointer, "release_epoch", 1)),
            }
        raise ReleaseInProgress(
            "release pointer is already initialized with another artifact"
        )
    pointer = repository.initialize_release_pointer(
        artifact_sha,
        active_object_key=key,
        active_path=None,
        baseline_sha256=artifact_sha,
        baseline_object_key=key,
    )
    return {
        "action": "bootstrap_release",
        "status": "initialized",
        "active_sha256": getattr(pointer, "active_sha256", artifact_sha),
        "active_object_key": getattr(pointer, "active_object_key", key),
        "release_epoch": int(getattr(pointer, "release_epoch", 1)),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m service.bootstrap_release",
        description="Upload baseline artifact and initialize PG release pointer",
    )
    parser.add_argument("--artifacts-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        result = bootstrap_release(artifacts_dir=args.artifacts_dir)
    except Exception as exc:  # noqa: BLE001 - CLI fail-closed with safe reason
        payload = {
            "action": "bootstrap_release",
            "status": "failed",
            "error_type": type(exc).__name__,
        }
        print(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
        return 1
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
