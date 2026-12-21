"""FastAPI application factory for the audit service.

The engine backend is resolved by :mod:`service.kernel_env`, so this module
never imports a concrete engine directly and works with either backend.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles

from service import kernel_env
from service.api import API_PREFIX, error_response, install_error_handlers, router
from service.config import REPO_ROOT, Settings, get_settings
from service.db import Database
from service.events import EventBus
from service.observability import (
    CIRCUIT_STATE_VALUES,
    MetricsRegistry,
    configure_json_logging,
    install_observability,
)
from service.release_guard import ReleaseGuard
from service.worker import WorkerManager

SERVICE_TITLE = "AI Product Auditor Service"
SERVICE_VERSION = "0.1.0"
PROTOCOL_VERSION = "1.3.1"
FRONTEND_DIST = REPO_ROOT / "frontend" / "dist"

WRITE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
LOOPBACK_HOSTNAMES = {"127.0.0.1", "localhost", "::1", "testserver"}
DEFAULT_PORTS = {"http": 80, "https": 443}

_NOT_GIVEN = object()


def engine_state(
    artifacts_dir: Path, backend: str | None = None
) -> dict[str, Any]:
    """Load the active artifact build read-only and report its real digest."""
    return kernel_env.engine_state(artifacts_dir, backend)


def reset_engine_state() -> None:
    """Forget the cached engine digest after a release activation/rollback."""
    kernel_env.reset_engine_state()


def _queue_depth(application: FastAPI) -> int:
    worker = getattr(application.state, "worker_manager", None)
    if worker is None:
        worker = getattr(application.state, "worker", None)
    if worker is None:
        return 0
    depth = getattr(worker, "queue_depth", None)
    value = depth() if callable(depth) else depth
    return value if isinstance(value, int) and value >= 0 else 0


def _circuit_state_value(application: FastAPI) -> int:
    adapter = getattr(application.state, "adapter", None)
    breaker = getattr(adapter, "circuit_breaker", None)
    snapshot = getattr(breaker, "snapshot", None)
    if not callable(snapshot):
        return CIRCUIT_STATE_VALUES["closed"]
    try:
        state = snapshot().get("state")
    except Exception:  # noqa: BLE001 - metrics must never break a request
        return CIRCUIT_STATE_VALUES["closed"]
    return CIRCUIT_STATE_VALUES.get(state, CIRCUIT_STATE_VALUES["closed"])


def _refresh_runtime_gauges(application: FastAPI) -> None:
    metrics = getattr(application.state, "metrics", None)
    if metrics is None:
        return
    metrics.set_gauge("audit_queue_depth", _queue_depth(application))
    metrics.set_gauge("audit_circuit_breaker_state", _circuit_state_value(application))


def _hostname(value: str | None) -> str | None:
    parsed = _parse_host(value)
    return parsed[0] if parsed is not None else None


def _parse_host(value: str | None) -> tuple[str, int | None] | None:
    """Split a Host header into (hostname, explicit port)."""
    if not value:
        return None
    raw = value.strip()
    if not raw:
        return None
    if raw.startswith("["):  # IPv6 literal with optional port
        end = raw.find("]")
        if end == -1:
            return None
        host = raw[1:end]
        rest = raw[end + 1 :]
        if rest.startswith(":"):
            port_raw: str | None = rest[1:]
        elif rest:
            return None
        else:
            port_raw = None
    else:
        if raw.count(":") > 1:  # unbracketed IPv6 is ambiguous
            return None
        if ":" in raw:
            host, port_raw = raw.rsplit(":", 1)
        else:
            host, port_raw = raw, None
    if not host:
        return None
    port: int | None = None
    if port_raw not in (None, ""):
        if not port_raw.isdigit():
            return None
        port = int(port_raw)
        if not 0 < port < 65536:
            return None
    return host.lower(), port


def _parse_origin(value: str) -> tuple[str, str, int] | None:
    """Normalise an Origin header to (scheme, hostname, port)."""
    raw = value.strip()
    if not raw or raw == "null":
        return None
    try:
        parts = urlsplit(raw)
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    if scheme not in DEFAULT_PORTS:
        return None
    if parts.username or parts.password:
        return None
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        return None
    try:
        host = parts.hostname
        port = parts.port
    except ValueError:
        return None
    if not host:
        return None
    return (scheme, host.lower(), port or DEFAULT_PORTS[scheme])


def _configured_origins(settings: Settings) -> list[str]:
    return [
        item.strip()
        for item in settings.audit_allowed_origins.split(",")
        if item.strip()
    ]


def _allowed_hosts(settings: Settings) -> set[str]:
    allowed = set(LOOPBACK_HOSTNAMES)
    configured = _hostname(settings.audit_host)
    if configured:
        allowed.add(configured)
    if configured in {"0.0.0.0", "::"}:
        allowed.add("127.0.0.1")
    return allowed


def _install_security_middleware(application: FastAPI, settings: Settings) -> None:
    allowed_hosts = _allowed_hosts(settings)
    extra_origins = {
        origin
        for origin in (_parse_origin(value) for value in _configured_origins(settings))
        if origin is not None
    }

    @application.middleware("http")
    async def guard_host_and_origin(request: Request, call_next: Any) -> Any:
        host_header = request.headers.get("host")
        parsed_host = _parse_host(host_header)
        if parsed_host is None:
            if host_header is not None or request.method.upper() in WRITE_METHODS:
                return error_response(403, "invalid_host", "host is not allowed")
        elif parsed_host[0] not in allowed_hosts:
            return error_response(
                403, "invalid_host", f"host {parsed_host[0]!r} is not allowed"
            )
        if request.method.upper() in WRITE_METHODS:
            origin = request.headers.get("origin")
            if origin is not None:
                scheme = request.url.scheme.lower()
                if scheme not in DEFAULT_PORTS or parsed_host is None:
                    return error_response(
                        403, "invalid_origin", "cross-origin writes are not allowed"
                    )
                request_origin = (
                    scheme,
                    parsed_host[0],
                    parsed_host[1] or DEFAULT_PORTS[scheme],
                )
                supplied = _parse_origin(origin)
                if supplied is None or (
                    supplied != request_origin and supplied not in extra_origins
                ):
                    return error_response(
                        403, "invalid_origin", "cross-origin writes are not allowed"
                    )
        return await call_next(request)


def _lifespan(
    settings: Settings,
    injected_adapter: Any,
):
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        settings.ensure_directories()
        database = Database(settings.db_path)
        database.connect()
        events = EventBus()
        metrics = app.state.metrics
        adapter = injected_adapter

        if adapter is _NOT_GIVEN:
            try:
                if kernel_env.is_standalone(settings):
                    from service.standalone_kernel import standalone_adapter

                    artifacts = kernel_env.resolve_standalone_artifacts_dir(
                        settings.audit_artifacts_dir
                    )
                    settings.audit_artifacts_dir = artifacts
                    adapter = standalone_adapter(
                        artifacts, metrics=metrics, settings=settings
                    )
                else:
                    from service.adapter import AuditorAdapter

                    adapter = AuditorAdapter.from_settings(settings, metrics=metrics)
            except Exception as exc:  # noqa: BLE001 - degrade, never crash
                adapter = None
                app.state.adapter_error = f"{type(exc).__name__}: {exc}"[:300]
        else:
            app.state.adapter_error = None
            attach_metrics = getattr(adapter, "attach_metrics", None)
            if callable(attach_metrics):
                attach_metrics(metrics)

        app.state.db = database
        app.state.events = events
        app.state.adapter = adapter
        app.state.worker_manager = None

        # In live mode the adapter may derive its own build from the configured
        # one; health must report the engine actually loaded by the worker.
        loaded_artifacts = getattr(adapter, "artifacts_dir", None)
        if loaded_artifacts is not None:
            settings.audit_artifacts_dir = Path(loaded_artifacts)

        if adapter is not None:
            worker = WorkerManager(
                database,
                adapter,
                max_concurrency=settings.audit_max_concurrency,
                events=events,
            )
            app.state.worker_manager = worker
            await worker.start()

        try:
            yield
        finally:
            worker = getattr(app.state, "worker_manager", None)
            if worker is not None:
                await worker.stop(timeout=30)
            if adapter is not None and hasattr(adapter, "close"):
                adapter.close()
            events.close()
            database.close()

    return lifespan


def create_app(
    settings: Settings | None = None, *, adapter: Any = _NOT_GIVEN
) -> FastAPI:
    resolved = settings if settings is not None else get_settings()
    application = FastAPI(
        title=SERVICE_TITLE,
        version=SERVICE_VERSION,
        lifespan=_lifespan(resolved, adapter),
    )
    configure_json_logging()
    application.state.settings = resolved
    application.state.adapter_error = None
    application.state.metrics = MetricsRegistry()
    application.state.release_guard = ReleaseGuard()
    _install_security_middleware(application, resolved)
    # Added last so it wraps the security guard and stamps every response.
    install_observability(application, metrics=application.state.metrics)
    install_error_handlers(application)

    @application.get(f"{API_PREFIX}/health", tags=["health"])
    def health(request: Request) -> dict[str, Any]:
        active: Settings = request.app.state.settings
        state = engine_state(
            Path(active.audit_artifacts_dir),
            kernel_env.engine_backend(active),
        )
        problems = list(state["problems"])
        problems.extend(active.live_credential_problems())
        adapter_error = getattr(request.app.state, "adapter_error", None)
        if adapter_error:
            problems.append(f"adapter_unavailable: {adapter_error}")
        return {
            "status": "ok" if not problems else "degraded",
            "mode": active.audit_mode,
            "active_artifact_sha256": state["active_artifact_sha256"],
            "loaded_engine": state["loaded_engine"],
            "queue_depth": _queue_depth(request.app),
            "protocol_version": PROTOCOL_VERSION,
            "problems": problems,
        }

    application.include_router(router)

    @application.get(f"{API_PREFIX}/metrics", tags=["observability"])
    def metrics(request: Request) -> Response:
        registry: MetricsRegistry = request.app.state.metrics
        _refresh_runtime_gauges(request.app)
        requested = (request.query_params.get("format") or "").strip().lower()
        accept = request.headers.get("accept", "").lower()
        wants_json = requested == "json" or (
            not requested and "application/json" in accept
        )
        if wants_json:
            return JSONResponse(registry.snapshot())
        return Response(
            registry.render_prometheus(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    # Served only once the T-009 frontend build exists; API routes stay first.
    if FRONTEND_DIST.is_dir():
        application.mount(
            "/", StaticFiles(directory=str(FRONTEND_DIST), html=True), name="frontend"
        )
    return application


app = create_app()


def main() -> None:
    import uvicorn

    settings = get_settings()
    uvicorn.run("service.main:app", host=settings.audit_host, port=settings.audit_port)


if __name__ == "__main__":
    main()
