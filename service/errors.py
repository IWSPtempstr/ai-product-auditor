"""Stable, log-safe error types shared across the service layer.

Keeping these types in a leaf module means every import site (adapters,
governance, API routers) can share them without pulling in a heavyweight
dependency graph. ``AdapterError`` surfaces construction/execution problems
from the engine adapter; ``GovernanceError`` does the same for the release
governance workflow.
"""

from __future__ import annotations

from typing import Any


class AdapterError(ValueError):
    """A construction-time adapter failure. ``code`` is stable and log-safe."""

    def __init__(self, code: str, message: str, detail: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail


class GovernanceError(RuntimeError):
    """A governance workflow failure mapped onto a safe HTTP status."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status: int = 400,
        detail: Any = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.detail = detail


__all__ = ["AdapterError", "GovernanceError"]
