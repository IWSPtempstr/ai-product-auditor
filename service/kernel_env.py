"""Runtime environment probes for the bundled audit engine.

This public build ships a single engine: the original, rules-only
implementation in :mod:`service.standalone_kernel`. ``AUDIT_ENGINE_BACKEND``
still accepts ``auto``, ``kernel`` and ``standalone`` so deployment manifests
written for other builds keep working; every value resolves to the same engine
here. The module also owns the cached artifact digest probe, so the FastAPI
layer does not need to know how the engine is wired.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent

BACKENDS = ("auto", "kernel", "standalone")
DEFAULT_BACKEND = "auto"


def kernel_available() -> bool:
    """Report whether an alternative engine is installed.

    The public build never bundles one, so this is always ``False``. It stays
    a function (not a constant) because callers probe it on demand.
    """
    return False


def engine_backend(settings: Any = None) -> str:
    """Resolve the configured backend, ignoring unknown values."""
    value: Any = None
    if settings is not None:
        value = getattr(settings, "audit_engine_backend", None)
    if value is None:
        value = os.environ.get("AUDIT_ENGINE_BACKEND", DEFAULT_BACKEND)
    value = str(value).strip().lower()
    return value if value in BACKENDS else DEFAULT_BACKEND


def is_standalone(settings: Any = None) -> bool:
    """True when the original rules engine should serve the request."""
    backend = engine_backend(settings)
    if backend == "standalone":
        return True
    if backend == "kernel":
        return False
    return not kernel_available()


def state_forbidden_roots() -> tuple[Path, ...]:
    """Directories service state must never be written into."""
    return ()


def default_artifacts_dir() -> Path:
    """Artifact root for the bundled engine."""
    return REPO_ROOT / "local-runs" / "standalone-engine"


def resolve_standalone_artifacts_dir(path: Path | str | None = None) -> Path:
    """Return the engine's own artifact directory."""
    fallback = REPO_ROOT / "local-runs" / "standalone-engine"
    if path is None:
        return fallback
    return Path(path).resolve()


def kernel_module(name: str, settings: Any = None) -> Any:
    """Return a protocol/vision shim provided by the bundled engine."""
    from service import standalone_kernel

    return standalone_kernel.shim_module(name)


def demo_inputs(settings: Any = None) -> Path:
    """Input root of the demo dataset, synthesised on first use."""
    from service import standalone_kernel

    return standalone_kernel.ensure_standalone_demo_dataset(
        standalone_kernel.dataset_root(settings)
    )


def rule_rows(settings: Any = None) -> list[dict[str, Any]]:
    """Rule catalogue rows for the bundled engine."""
    from service import standalone_kernel

    return standalone_kernel.rule_rows(settings)


def is_program(rule_id: str, settings: Any = None) -> bool:
    """True when a rule runs through the program-specific computation path."""
    from service import standalone_kernel

    return standalone_kernel.is_program(rule_id, settings)


@lru_cache(maxsize=16)
def engine_state(artifacts_dir: Path, backend: str | None = None) -> dict[str, Any]:
    """Load the active build read-only and report its real digest.

    Cached because an artifact tree is immutable for a process lifetime; a
    release activation clears the cache explicitly (:func:`reset_engine_state`).
    """
    from service import standalone_kernel

    return standalone_kernel.engine_state(artifacts_dir)


def reset_engine_state() -> None:
    """Forget cached engine digests after a release activation/rollback."""
    engine_state.cache_clear()


__all__ = [
    "REPO_ROOT",
    "engine_backend",
    "engine_state",
    "default_artifacts_dir",
    "demo_inputs",
    "is_program",
    "is_standalone",
    "kernel_available",
    "kernel_module",
    "reset_engine_state",
    "resolve_standalone_artifacts_dir",
    "rule_rows",
    "state_forbidden_roots",
]
