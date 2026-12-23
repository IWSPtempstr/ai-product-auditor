"""Operational management endpoints: DLQ inspection and Outbox recovery.

In ``distributed`` mode these endpoints require the configured
``AUDIT_ADMIN_TOKEN`` as a Bearer token (fail-closed) unless the explicit
``AUDIT_ALLOW_INSECURE_ADMIN=true`` smoke-test override is set.
"""

from __future__ import annotations

import hmac
from typing import Any

from fastapi import APIRouter, Depends, Request

from service.api import error_response, get_commands
from service.errors import AdminAuthError

router = APIRouter(tags=["ops"])


def require_admin(request: Request) -> None:
    settings = getattr(request.app.state, "settings", None)
    if settings is None:
        raise AdminAuthError("admin_unavailable", "settings are not available", status=503)
    raw = getattr(settings, "audit_admin_token", None)
    expected = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw or "")
    distributed = bool(getattr(settings, "is_distributed", False))
    insecure_allowed = bool(getattr(settings, "audit_allow_insecure_admin", False))
    if distributed and not expected.strip():
        if insecure_allowed:
            return
        raise AdminAuthError(
            "admin_unavailable",
            "AUDIT_ADMIN_TOKEN is required for distributed management endpoints",
            status=503,
        )
    if not expected.strip():
        # Local mode without a configured token keeps its existing open surface.
        return
    header = request.headers.get("authorization", "")
    scheme, _, supplied = header.partition(" ")
    if scheme.lower() != "bearer" or not supplied.strip():
        raise AdminAuthError()
    if not hmac.compare_digest(supplied.strip(), expected.strip()):
        raise AdminAuthError("admin_forbidden", "admin token is not valid", status=403)


def _dlq_job_payload(job: Any) -> dict[str, Any]:
    return {
        "job_id": job.job_id,
        "batch_id": job.batch_id,
        "audit_unit_id": job.audit_unit_id,
        "rule_id": job.rule_id,
        "rule_version": job.rule_version,
        "status": job.status,
        "execution_status": job.execution_status,
        "error_code": job.error_code,
        "reason": job.reason,
        "retry_count": job.retry_count,
        "generation": job.generation,
        "priority": job.priority,
        "dead_lettered": job.dead_lettered,
        "attempt_count": job.attempt_count,
        "created_at": job.created_at,
        "updated_at": job.updated_at,
    }


def _outbox_payload(event: Any) -> dict[str, Any]:
    return {
        "event_id": event.event_id,
        "message_id": event.message_id,
        "event_type": event.event_type,
        "aggregate_id": event.aggregate_id,
        "job_generation": event.job_generation,
        "retry_attempt": event.retry_attempt,
        "exchange_name": event.exchange_name,
        "routing_key": event.routing_key,
        "priority": event.priority,
        "payload": event.payload,
        "status": event.status,
        "attempts": event.attempts,
        "last_error": event.last_error,
        "available_at": event.available_at,
        "created_at": event.created_at,
        "published_at": event.published_at,
    }


@router.get("/ops/dlq")
def list_dlq(
    request: Request,
    limit: int = 100,
    offset: int = 0,
    commands: Any = Depends(get_commands),
    _: None = Depends(require_admin),
) -> dict[str, Any]:
    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))
    jobs = commands.list_dlq(limit=limit, offset=offset)
    return {
        "count": len(jobs),
        "limit": limit,
        "offset": offset,
        "jobs": [_dlq_job_payload(job) for job in jobs],
    }


@router.get("/ops/outbox")
def list_outbox(
    request: Request,
    status: str = "failed",
    limit: int = 100,
    offset: int = 0,
    commands: Any = Depends(get_commands),
    _: None = Depends(require_admin),
) -> dict[str, Any]:
    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))
    events = commands.list_outbox(status=status, limit=limit, offset=offset)
    return {
        "count": len(events),
        "status": status,
        "limit": limit,
        "offset": offset,
        "events": [_outbox_payload(event) for event in events],
    }


@router.post("/ops/outbox/{event_id}/requeue")
def requeue_outbox_event(
    event_id: int,
    request: Request,
    commands: Any = Depends(get_commands),
    _: None = Depends(require_admin),
) -> Any:
    if not commands.requeue_outbox_event(event_id):
        return error_response(
            409,
            "outbox_event_not_requeueable",
            f"outbox event {event_id} is not a requeueable failed event",
        )
    return {"event_id": event_id, "requeued": True}
