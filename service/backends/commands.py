"""Command service decoupling API handlers from an in-process worker.

``local`` mode delegates cancel/retry to the existing ``WorkerManager`` while
``distributed`` mode operates directly on the authoritative repository so an
API replica can run without starting any worker. Terminal accounting always
goes through repository CAS methods (``cancel_job`` / ``replay_dlq_job``),
never the legacy generic ``transition_job``.
"""

from __future__ import annotations

import hmac
from typing import Any

from service.errors import AdminAuthError, JobReplayError
from service.worker import WorkerError


class JobCommandService:
    """Thin orchestration layer over a Repository and optional local worker."""

    def __init__(
        self,
        repository: Any,
        *,
        worker: Any | None = None,
        settings: Any | None = None,
        adapter: Any | None = None,
        material_store: Any | None = None,
        events: Any | None = None,
        release_guard: Any | None = None,
    ) -> None:
        self.repository = repository
        self.worker = worker
        self.settings = settings
        self.adapter = adapter
        self.material_store = material_store
        self.events = events
        self.release_guard = release_guard

    @classmethod
    def from_app(cls, app: Any) -> "JobCommandService":
        state = app.state
        return cls(
            state.db,
            worker=getattr(state, "worker_manager", None),
            settings=getattr(state, "settings", None),
            adapter=getattr(state, "adapter", None),
            material_store=getattr(state, "material_store", None),
            events=getattr(state, "events", None),
            release_guard=getattr(state, "release_guard", None),
        )

    @property
    def _distributed(self) -> bool:
        return bool(
            self.settings is not None
            and getattr(self.settings, "is_distributed", False)
        )

    # -- local enqueue / finalize delegation --------------------------------

    def begin_finalize(self, batch_id: str) -> None:
        marker = getattr(self.worker, "begin_finalize", None)
        if callable(marker):
            marker(batch_id)

    def end_finalize(self, batch_id: str) -> None:
        marker = getattr(self.worker, "end_finalize", None)
        if callable(marker):
            marker(batch_id)

    async def enqueue_batch(
        self, batch_id: str, *, use_idempotency: bool = True
    ) -> list[str]:
        if self._distributed:
            return []
        if self.worker is None:
            raise WorkerError("worker_not_started", "worker manager is not available")
        return await self.worker.enqueue_batch(
            batch_id, use_idempotency=use_idempotency
        )

    # -- job commands --------------------------------------------------------

    def cancel_job(self, job_id: str) -> Any:
        if self.worker is not None and not self._distributed:
            return self.worker.cancel(job_id)
        try:
            job = self.repository.get_job(job_id)
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc
        if job.status == "running":
            raise WorkerError("job_not_cancellable", f"job {job_id} is running")
        if job.status != "queued":
            raise WorkerError(
                "job_not_cancellable", f"job {job_id} is {job.status}"
            )
        updated = self.repository.cancel_job(
            job_id, expected_generation=job.generation
        )
        if updated is None:
            current = self._reload_job(job_id)
            raise WorkerError(
                "job_not_cancellable", f"job {job_id} is {current.status}"
            )
        self._publish_cancelled(updated)
        return updated

    def _admin_authorization_state(
        self, authorization: str | None
    ) -> tuple[bool, str | None]:
        """Return (authorized, error_code) for distributed admin operations."""
        if self.settings is None:
            return True, None
        raw = getattr(self.settings, "audit_admin_token", None)
        expected = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw or "")
        if not self._distributed:
            return True, None
        if not expected.strip():
            if getattr(self.settings, "audit_allow_insecure_admin", False):
                return True, None
            return False, "admin_unavailable"
        header = (authorization or "").strip()
        scheme, _, supplied = header.partition(" ")
        if scheme.lower() != "bearer" or not supplied.strip():
            return False, "admin_unauthorized"
        if not hmac.compare_digest(supplied.strip(), expected.strip()):
            return False, "admin_forbidden"
        return True, None

    async def retry_job(
        self,
        job_id: str,
        *,
        use_idempotency: bool | None = None,
        priority: int | None = None,
        authorization: str | None = None,
    ) -> Any:
        if self.worker is not None and not self._distributed:
            return await self.worker.retry(
                job_id, use_idempotency=use_idempotency
            )
        try:
            job = self.repository.get_job(job_id)
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc
        if job.status == "cancelled":
            raise WorkerError(
                "job_not_retryable", f"job {job_id} is cancelled"
            )
        if job.status != "failed":
            raise WorkerError(
                "job_not_retryable", f"job {job_id} is {job.status}"
            )
        authorized, auth_error = self._admin_authorization_state(authorization)
        try:
            updated = self.repository.replay_dlq_job(
                job_id,
                priority=priority,
                require_admin=self._distributed,
                admin_authorized=authorized,
            )
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc
        except JobReplayError as exc:
            if getattr(exc, "code", "") == "admin_forbidden":
                if auth_error == "admin_unavailable":
                    raise AdminAuthError(
                        "admin_unavailable",
                        "admin token is not configured",
                        status=503,
                    ) from exc
                raise AdminAuthError(
                    auth_error or "admin_unauthorized",
                    "admin authorization is required for DLQ replay",
                    status=401 if auth_error == "admin_unauthorized" else 403,
                ) from exc
            if getattr(exc, "status", 409) == 403:
                raise AdminAuthError(
                    auth_error or "admin_forbidden",
                    "admin authorization is required for DLQ replay",
                    status=403,
                ) from exc
            raise WorkerError("job_not_retryable", str(exc)) from exc
        return updated

    def list_dlq(self, limit: int = 100, offset: int = 0) -> Any:
        return self.repository.list_dlq_jobs(limit=limit, offset=offset)

    def replay_dlq_job(
        self, job_id: str, *, priority: int | None = None
    ) -> Any:
        try:
            return self.repository.replay_dlq_job(job_id, priority=priority)
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc
        except JobReplayError as exc:
            raise WorkerError("job_not_retryable", str(exc)) from exc

    def list_outbox(
        self, status: str = "failed", limit: int = 100, offset: int = 0
    ) -> Any:
        if status != "failed":
            raise WorkerError(
                "invalid_outbox_status", "only status=failed is supported"
            )
        return self.repository.list_failed_outbox_events(
            limit=limit, offset=offset
        )

    def requeue_outbox_event(self, event_id: int) -> bool:
        return bool(self.repository.requeue_failed_outbox_event(event_id))

    # -- helpers -------------------------------------------------------------

    def _reload_job(self, job_id: str) -> Any:
        try:
            return self.repository.get_job(job_id)
        except KeyError as exc:
            raise WorkerError("job_not_found", f"job not found: {job_id}") from exc

    def _publish_cancelled(self, job: Any) -> None:
        events = self.events
        if events is None:
            return
        try:
            events.publish(
                job.batch_id, {"type": "job_cancelled", "job_id": job.job_id}
            )
        except Exception:  # noqa: BLE001 - event fan-out is not authoritative
            pass


__all__ = ["JobCommandService"]
