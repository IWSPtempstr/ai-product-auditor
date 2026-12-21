"""Evaluation and release governance facade.

The public build ships one engine, so this module simply re-exports the
governance implementation from :mod:`service.standalone_kernel` behind the
same interface the HTTP layer expects: a ``PLUGINS`` tuple, a ``Governance``
class and a ``build_governance(app)`` factory. The re-exported class performs
``activate()`` and ``rollback()`` inside the shared
``release_guard.switch()`` window so concurrent batch intake is rejected with
``409 release_in_progress``.
"""

from __future__ import annotations

from typing import Any

from service.standalone_kernel import StandaloneGovernance

PLUGINS = ("conclusion", "evidence")

Governance = StandaloneGovernance

__all__ = ["PLUGINS", "Governance", "build_governance"]


def build_governance(app: Any) -> Any:
    """Return the app-scoped governance object, creating it on first use."""
    database = getattr(app.state, "db", None)
    if database is None:
        from service.errors import GovernanceError

        raise GovernanceError("governance_unavailable", "database is not available", status=503)
    governance = getattr(app.state, "governance", None)
    if governance is None:
        governance = StandaloneGovernance(app, database)
        app.state.governance = governance
    return governance
