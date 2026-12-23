"""HTTP API surface for the audit service.

The package keeps engine internals at arm's length: caller-visible payloads
are validated here, while rule execution itself stays inside ``service/``
modules (worker/adapter) or read-only protocol shims resolved through
:mod:`service.kernel_env`.
"""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from service import kernel_env
from service.db import Database
from service.errors import AdapterError, AdminAuthError, GovernanceError
from service.events import EventBus
from service.intake import IntakeError
from service.release_guard import ReleaseInProgress
from service.worker import WorkerError

API_PREFIX = "/api/v1"

__all__ = [
    "API_PREFIX",
    "error_response",
    "get_adapter",
    "get_commands",
    "get_db",
    "get_events",
    "get_material_store",
    "get_worker",
    "install_error_handlers",
    "kernel_module",
    "router",
]


def kernel_module(name: str, settings: Any = None) -> Any:
    """Resolve a protocol module for the configured engine backend."""
    return kernel_env.kernel_module(name, settings)


def error_response(
    status: int, code: str, message: str, detail: Any = None
) -> JSONResponse:
    payload: dict[str, Any] = {"error": {"code": code, "message": message}}
    if detail is not None:
        payload["error"]["detail"] = detail
    return JSONResponse(status_code=status, content=payload)


UNSAFE_ARCHIVE_CODES = frozenset(
    {
        "unsafe_material_path",
        "invalid_zip",
        "zip_slip",
        "zip_unsafe_path",
        "zip_encrypted",
        "zip_symlink",
        "zip_special_file",
        "zip_duplicate_entry",
        "zip_too_many_files",
        "zip_uncompressed_too_large",
    }
)


def _intake_status(exc: IntakeError) -> int:
    if exc.code in {"upload_too_large", "material_too_large"}:
        return 413
    if exc.code in {"invalid_priority", "invalid_roles"}:
        return 422
    if exc.code in UNSAFE_ARCHIVE_CODES:
        return 422
    return 400


def _worker_status(exc: WorkerError) -> int:
    if exc.code == "job_not_found":
        return 404
    if exc.code == "worker_not_started":
        return 503
    return 409


def install_error_handlers(application: FastAPI) -> None:
    """Return one JSON envelope for every expected service failure."""

    @application.exception_handler(IntakeError)
    async def _intake(_: Request, exc: IntakeError) -> JSONResponse:
        return error_response(_intake_status(exc), exc.code, exc.message, exc.detail)

    @application.exception_handler(WorkerError)
    async def _worker(_: Request, exc: WorkerError) -> JSONResponse:
        return error_response(_worker_status(exc), exc.code, str(exc), exc.detail)

    @application.exception_handler(AdapterError)
    async def _adapter(_: Request, exc: AdapterError) -> JSONResponse:
        detail = getattr(exc, "detail", None)
        return error_response(422, exc.code, exc.message, detail)

    @application.exception_handler(GovernanceError)
    async def _governance(_: Request, exc: GovernanceError) -> JSONResponse:
        return error_response(exc.status, exc.code, exc.message, exc.detail)

    @application.exception_handler(AdminAuthError)
    async def _admin(_: Request, exc: AdminAuthError) -> JSONResponse:
        return error_response(exc.status, exc.code, exc.message, exc.detail)

    @application.exception_handler(ReleaseInProgress)
    async def _release(_: Request, exc: ReleaseInProgress) -> JSONResponse:
        return error_response(409, exc.code, str(exc))

    @application.exception_handler(KeyError)
    async def _missing(_: Request, exc: KeyError) -> JSONResponse:
        # sqlite helpers raise KeyError("batch not found: ..."); keep the
        # identifier wording but never echo stack/paths.
        message = str(exc.args[0]) if exc.args else "not found"
        return error_response(404, "not_found", message[:300])


def get_db(request: Request) -> Database:
    database = getattr(request.app.state, "db", None)
    if database is None:
        raise WorkerError("worker_not_started", "database is not available")
    return database


def get_events(request: Request) -> EventBus:
    events = getattr(request.app.state, "events", None)
    if events is None:
        raise WorkerError("worker_not_started", "event bus is not available")
    return events


def get_worker(request: Request) -> Any:
    worker = getattr(request.app.state, "worker_manager", None)
    if worker is None:
        raise WorkerError("worker_not_started", "worker manager is not available")
    return worker


def get_commands(request: Request) -> Any:
    """Return the API-side JobCommandService (local or distributed)."""
    commands = getattr(request.app.state, "command_service", None)
    if commands is None:
        from service.backends.commands import JobCommandService

        commands = JobCommandService.from_app(request.app)
        request.app.state.command_service = commands
    return commands


def get_material_store(request: Request) -> Any:
    store = getattr(request.app.state, "material_store", None)
    if store is None:
        from service.backends.protocols import build_material_store

        store = build_material_store(request.app.state.settings)
        request.app.state.material_store = store
    return store


def get_adapter(request: Request) -> Any:
    adapter = getattr(request.app.state, "adapter", None)
    if adapter is None:
        settings = getattr(request.app.state, "settings", None)
        if bool(getattr(settings, "is_distributed", False)):
            raise ReleaseInProgress(
                "distributed release is not ready: "
                + str(getattr(request.app.state, "adapter_error", "unknown"))
            )
        raise AdapterError(
            "artifact_unavailable",
            "audit artifacts are not loadable",
            getattr(request.app.state, "adapter_error", None),
        )
    return adapter


def build_router() -> Any:
    from fastapi import APIRouter

    from service.api import batches, governance, jobs, materials, ops

    root = APIRouter(prefix=API_PREFIX)
    root.include_router(batches.router)
    root.include_router(governance.router)
    root.include_router(jobs.router)
    root.include_router(materials.router)
    root.include_router(ops.router)
    return root


router = build_router()
