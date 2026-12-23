"""FastAPI application factory for the audit service.

The engine backend is resolved by :mod:`service.kernel_env`, so this module
never imports a concrete engine directly and works with either backend.
"""

from __future__ import annotations

import asyncio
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
from service.intake import IntakeOrphanReclaimer
from service.observability import (
    CIRCUIT_STATE_VALUES,
    MetricsRegistry,
    configure_json_logging,
    get_logger,
    install_observability,
)
from service.release_guard import ReleaseGuard, ReleaseInProgress
from service.worker import WorkerManager

SERVICE_TITLE = "AI Product Auditor Service"
SERVICE_VERSION = "0.1.0"
PROTOCOL_VERSION = "1.3.1"
FRONTEND_DIST = REPO_ROOT / "frontend" / "dist"
logger = get_logger("service.main")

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


PROBE_TIMEOUT_SECONDS = 1.0


def _circuit_state_value(application: FastAPI) -> int:
    adapter = getattr(application.state, "adapter", None)
    breaker = getattr(adapter, "circuit_breaker", None)
    snapshot = getattr(breaker, "snapshot", None)
    if not callable(snapshot):
        return -1
    try:
        data = snapshot()
    except Exception:  # noqa: BLE001 - unknown must not pretend closed
        return -1
    if not isinstance(data, dict) or data.get("degraded") is True:
        return -1
    return CIRCUIT_STATE_VALUES.get(str(data.get("state")), -1)


async def _probe_sync(func: Any, *args: Any, timeout: float = PROBE_TIMEOUT_SECONDS, **kwargs: Any) -> Any:
    return await asyncio.wait_for(
        asyncio.to_thread(func, *args, **kwargs), timeout=timeout
    )


def _refresh_runtime_gauges(application: FastAPI) -> None:
    metrics = getattr(application.state, "metrics", None)
    if metrics is None:
        return
    metrics.set_gauge("audit_queue_depth", _queue_depth(application))
    metrics.set_gauge("audit_circuit_breaker_state", _circuit_state_value(application))


async def _probe_distributed_dependencies(
    application: FastAPI,
) -> tuple[dict[str, str], list[str]]:
    """Time-bounded real dependency probes; failures never report ok."""

    dependencies: dict[str, str] = {}
    problems: list[str] = []
    database = getattr(application.state, "db", None)
    try:
        if database is None:
            raise RuntimeError("repository unavailable")
        await _probe_sync(database.list_batches, limit=1)
        dependencies["postgres"] = "ok"
    except Exception as exc:  # noqa: BLE001
        dependencies["postgres"] = "unavailable"
        problems.append(f"dependency_unavailable: postgres ({type(exc).__name__})")

    events = getattr(application.state, "events", None)
    coordination = getattr(application.state, "coordination", None)
    redis_ok = False
    try:
        ping = getattr(events, "ping", None)
        if callable(ping):
            redis_ok = bool(await _probe_sync(ping))
        elif coordination is not None:
            coord_ping = getattr(coordination, "ping", None)
            redis_ok = bool(await _probe_sync(coord_ping)) if callable(coord_ping) else False
    except Exception:  # noqa: BLE001
        redis_ok = False
    dependencies["redis"] = "ok" if redis_ok else "unavailable"
    if not redis_ok:
        problems.append("dependency_unavailable: redis")

    broker = getattr(application.state, "broker", None)
    mq_ok = False
    if broker is not None:
        try:
            ping = getattr(broker, "ping", None)
            if callable(ping):
                result = ping()
                if hasattr(result, "__await__"):
                    result = await asyncio.wait_for(
                        result, timeout=PROBE_TIMEOUT_SECONDS
                    )
                mq_ok = bool(result)
        except Exception:  # noqa: BLE001
            mq_ok = False
    dependencies["rabbitmq"] = "ok" if mq_ok else "unavailable"
    if not mq_ok:
        problems.append("dependency_unavailable: rabbitmq")

    store = getattr(application.state, "material_store", None)
    minio_ok = False
    if store is not None:
        try:
            checker = getattr(store, "exists", None)
            if callable(checker):
                # Reaching the object store is enough; absence of this sentinel
                # is a healthy false answer, only transport errors fail.
                exists = await _probe_sync(checker, "__audit_health_sentinel__")
                minio_ok = exists in (True, False)
            else:
                health = getattr(store, "health_check", None)
                minio_ok = bool(await _probe_sync(health)) if callable(health) else False
        except Exception:  # noqa: BLE001
            minio_ok = False
    dependencies["minio"] = "ok" if minio_ok else "unavailable"
    if not minio_ok:
        problems.append("dependency_unavailable: minio")
    return dependencies, problems


async def _refresh_cluster_metrics(application: FastAPI) -> None:
    metrics = getattr(application.state, "metrics", None)
    settings = getattr(application.state, "settings", None)
    if metrics is None or settings is None:
        return
    _refresh_runtime_gauges(application)
    if not getattr(settings, "is_distributed", False):
        return
    database = getattr(application.state, "db", None)
    try:
        pointer = await _probe_sync(database.get_release_pointer)
        metrics.set_gauge(
            "audit_release_epoch", float(getattr(pointer, "release_epoch", -1))
        )
    except Exception:  # noqa: BLE001 - unknown must not masquerade as zero
        metrics.set_gauge("audit_release_epoch", -1.0)
    try:
        counter = getattr(database, "count_dlq_jobs", None)
        if callable(counter):
            total = int(await _probe_sync(counter))
        else:
            total = int(await _probe_sync(database.list_dlq_jobs, limit=100000))
        metrics.set_gauge("audit_dlq_messages", float(total))
    except Exception:  # noqa: BLE001
        metrics.set_gauge("audit_dlq_messages", -1.0)
    try:
        stats = getattr(database, "outbox_pending_stats", None)
        if callable(stats):
            pending, oldest = await _probe_sync(stats)
            metrics.set_gauge("audit_outbox_pending_total", float(pending))
            metrics.set_gauge(
                "audit_outbox_oldest_pending_seconds",
                -1.0 if oldest is None else float(oldest),
            )
        else:
            metrics.set_gauge("audit_outbox_pending_total", -1.0)
            metrics.set_gauge("audit_outbox_oldest_pending_seconds", -1.0)
    except Exception:  # noqa: BLE001
        metrics.set_gauge("audit_outbox_pending_total", -1.0)
        metrics.set_gauge("audit_outbox_oldest_pending_seconds", -1.0)

    coordination = getattr(application.state, "coordination", None)
    worker_metric_rows: list[dict[str, Any]] = []
    try:
        if coordination is None:
            raise RuntimeError("coordination unavailable")
        ping = getattr(coordination, "ping", None)
        if callable(ping) and not await _probe_sync(ping):
            raise RuntimeError("redis unavailable")
        info_getter = getattr(coordination, "list_worker_heartbeat_info", None)
        if callable(info_getter):
            infos = await _probe_sync(info_getter)
        else:
            ages = await _probe_sync(coordination.list_worker_heartbeats)
            infos = {
                worker_id: {"age": age, "ready": True, "metrics": {}}
                for worker_id, age in ages.items()
            }
        evaluated = [
            info
            for info in infos.values()
            if isinstance(info, dict) and isinstance(info.get("age"), (int, float))
        ]
        ready = sum(
            1
            for info in evaluated
            if float(info["age"]) <= 30.0 and bool(info.get("ready", True))
        )
        # The oldest heartbeat exposes the slow/stale replica instead of a
        # fresh replica hiding it behind min().
        age = max((float(info["age"]) for info in evaluated), default=-1.0)
        metrics.set_gauge("audit_worker_ready_total", float(ready))
        metrics.set_gauge("audit_worker_heartbeat_age_seconds", float(age))
        for info in evaluated:
            if isinstance(info.get("metrics"), dict):
                worker_metric_rows.append(info["metrics"])
    except Exception:  # noqa: BLE001
        metrics.set_gauge("audit_worker_ready_total", -1.0)
        metrics.set_gauge("audit_worker_heartbeat_age_seconds", -1.0)

    broker = getattr(application.state, "broker", None)
    try:
        if broker is None:
            raise RuntimeError("broker unavailable")
        result = broker.queue_counts("audit.jobs")
        counts = (
            await asyncio.wait_for(result, timeout=PROBE_TIMEOUT_SECONDS)
            if hasattr(result, "__await__")
            else result
        )
        if not isinstance(counts, dict) or "ready" not in counts:
            raise RuntimeError("invalid queue counts")
        metrics.set_gauge("audit_mq_messages_ready", float(counts["ready"]))
        unacked = counts.get("unacked")
        metrics.set_gauge(
            "audit_mq_messages_unacked",
            -1.0 if unacked is None or int(unacked) < 0 else float(unacked),
        )
    except Exception:  # noqa: BLE001
        metrics.set_gauge("audit_mq_messages_ready", -1.0)
        metrics.set_gauge("audit_mq_messages_unacked", -1.0)

    worker = getattr(application.state, "worker_manager", None)
    manager_metrics = (
        worker.metrics() if callable(getattr(worker, "metrics", None)) else None
    )
    if isinstance(manager_metrics, dict):
        worker_metric_rows.append(manager_metrics)

    def _aggregate(name: str, *, mode: str = "sum") -> float:
        values = [
            float(row[name])
            for row in worker_metric_rows
            if isinstance(row.get(name), (int, float))
            and not isinstance(row.get(name), bool)
        ]
        if not values:
            return -1.0
        if mode == "max":
            return max(values)
        return float(sum(values))

    metrics.set_gauge(
        "audit_job_lease_recovered_total",
        _aggregate("job_lease_recovered_total"),
    )
    metrics.set_gauge(
        "audit_job_fencing_rejected_total",
        _aggregate("job_fencing_rejected_total"),
    )
    metrics.set_gauge(
        "audit_singleflight_wait_seconds",
        _aggregate("singleflight_wait_seconds"),
    )
    metrics.set_gauge(
        "audit_low_priority_wait_seconds",
        _aggregate("low_priority_wait_seconds", mode="max"),
    )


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


async def _orphan_reaper_loop(reclaimer: IntakeOrphanReclaimer) -> None:
    while True:
        try:
            interval = max(0.01, float(getattr(reclaimer, "poll_interval_seconds", 1.0)))
            await asyncio.sleep(interval)
            await asyncio.to_thread(reclaimer.reap)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - background maintenance must survive
            logger.warning(
                "intake.orphan_reaper_error",
                extra={"error_type": type(exc).__name__},
            )


async def _queued_rescan_loop(worker: WorkerManager) -> None:
    while True:
        try:
            interval = max(0.01, float(getattr(worker, "rescan_interval_seconds", 0.5)))
            await asyncio.sleep(interval)
            await worker.rescan_queued()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - retryable local queue sweep
            logger.warning(
                "worker.queued_rescan_error",
                extra={"error_type": type(exc).__name__},
            )


def _lifespan(
    settings: Settings,
    injected_adapter: Any,
):
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        settings.ensure_directories()
        if settings.is_distributed:
            from service.backends.protocols import (
                build_event_bus,
                build_material_store as _build_store,
                build_repository,
                build_shared_coordination,
                build_task_broker,
            )

            database = build_repository(settings)
            migrate = getattr(database, "migrate", None)
            if callable(migrate):
                migrate()
            events = build_event_bus(settings)
        else:
            database = Database(settings.db_path)
            database.connect()
            events = EventBus()
        metrics = app.state.metrics
        adapter = injected_adapter
        coordination = None
        store = getattr(app.state, "material_store", None)
        if settings.is_distributed:
            try:
                coordination = build_shared_coordination(settings)
            except Exception:  # noqa: BLE001 - health degrades explicitly
                coordination = None
            if store is None:
                try:
                    store = _build_store(settings)
                except Exception:  # noqa: BLE001 - material store stays unavailable
                    store = None
        elif store is None:
            try:
                from service.backends.protocols import build_material_store

                store = build_material_store(settings)
            except Exception:  # noqa: BLE001 - material store stays unavailable
                store = None

        injected = adapter is not _NOT_GIVEN

        def _close_adapter(candidate: Any) -> None:
            close = getattr(candidate, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001
                    pass

        def _build_distributed_adapter(path: Path) -> Any:
            if kernel_env.is_standalone(settings):
                from service.standalone_kernel import standalone_adapter

                resolved = kernel_env.resolve_standalone_artifacts_dir(path)
                settings.audit_artifacts_dir = resolved
                return standalone_adapter(
                    resolved,
                    metrics=metrics,
                    settings=settings,
                    shared_coordination=coordination,
                )
            from service.adapter import AuditorAdapter

            settings.audit_artifacts_dir = path
            return AuditorAdapter.from_settings(
                settings,
                metrics=metrics,
                shared_coordination=coordination,
            )

        if injected:
            app.state.adapter_error = None
            attach_metrics = getattr(adapter, "attach_metrics", None)
            if callable(attach_metrics):
                attach_metrics(metrics)

        if settings.is_distributed:
            # Ordinary distributed API startup is stateless: the PG release
            # pointer must already reference a verifiable immutable object.
            # Implicit local bootstrap is forbidden; use
            # ``python -m service.bootstrap_release`` or the explicit
            # AUDIT_BOOTSTRAP_RELEASE=true one-time compatibility switch.
            pointer = None
            pointer_error: Exception | None = None
            try:
                pointer = database.get_release_pointer()
            except Exception as exc:  # noqa: BLE001 - fail closed below
                pointer_error = exc
            pointer_sha = getattr(pointer, "active_sha256", None)
            pointer_key = getattr(pointer, "active_object_key", None)
            if pointer_error is not None:
                _close_adapter(adapter)
                adapter = None
                app.state.adapter_error = (
                    "ReleaseUnavailable: release pointer is unavailable "
                    f"({type(pointer_error).__name__})"
                )
            elif pointer_sha and pointer_key:
                try:
                    if store is None:
                        raise RuntimeError(
                            "material store is unavailable for the release artifact"
                        )
                    from service.backends.artifacts import materialize_artifact

                    path = materialize_artifact(
                        store,
                        object_key=pointer_key,
                        expected_sha256=pointer_sha,
                        target_root=Path(settings.audit_data_dir) / "release-artifacts",
                    )
                    if injected:
                        if adapter is None or getattr(adapter, "version", None) != pointer_sha:
                            raise RuntimeError(
                                "release_pointer_conflict: loaded adapter does not "
                                "match the verified active artifact"
                            )
                        settings.audit_artifacts_dir = (
                            kernel_env.resolve_standalone_artifacts_dir(path)
                            if kernel_env.is_standalone(settings)
                            else path
                        )
                    else:
                        adapter = _build_distributed_adapter(path)
                        if getattr(adapter, "version", None) != pointer_sha:
                            raise RuntimeError(
                                "materialized release artifact version mismatch"
                            )
                except Exception as exc:  # noqa: BLE001 - fail closed
                    _close_adapter(adapter)
                    adapter = None
                    app.state.adapter_error = (
                        f"ReleaseUnavailable: {type(exc).__name__}: {exc}"
                    )[:300]
            elif settings.audit_bootstrap_release:
                # Explicit controlled one-time bootstrap compatibility path:
                # upload baseline, verify the same SHA, then CAS initialise.
                try:
                    if adapter is _NOT_GIVEN:
                        if kernel_env.is_standalone(settings):
                            from service.standalone_kernel import standalone_adapter

                            artifacts = kernel_env.resolve_standalone_artifacts_dir(
                                settings.audit_artifacts_dir
                            )
                            settings.audit_artifacts_dir = artifacts
                            adapter = standalone_adapter(
                                artifacts,
                                metrics=metrics,
                                settings=settings,
                                shared_coordination=coordination,
                            )
                        else:
                            from service.adapter import AuditorAdapter

                            adapter = AuditorAdapter.from_settings(
                                settings,
                                metrics=metrics,
                                shared_coordination=coordination,
                            )
                    if adapter is None or adapter is _NOT_GIVEN:
                        raise RuntimeError("bootstrap adapter is unavailable")
                    bootstrap_version = getattr(adapter, "version", None)
                    if not isinstance(bootstrap_version, str) or not bootstrap_version.strip():
                        raise RuntimeError("bootstrap adapter has an empty version")
                    if store is None:
                        raise RuntimeError("bootstrap material store is unavailable")
                    from service.backends.artifacts import publish_artifact

                    base_dir = Path(
                        getattr(adapter, "artifacts_dir", None)
                        or settings.audit_artifacts_dir
                    )
                    key, published_sha = publish_artifact(
                        base_dir,
                        store,
                        prefix="governance/baselines",
                    )
                    if published_sha != bootstrap_version:
                        raise RuntimeError("bootstrap artifact digest mismatch")
                    try:
                        pointer = database.initialize_release_pointer(
                            bootstrap_version,
                            active_object_key=key,
                            active_path=None,
                            baseline_sha256=bootstrap_version,
                            baseline_object_key=key,
                        )
                    except ReleaseInProgress as exc:
                        raced = database.get_release_pointer()
                        if (
                            getattr(raced, "active_sha256", None) != bootstrap_version
                            or getattr(raced, "active_object_key", None) != key
                        ):
                            raise RuntimeError(
                                "release_pointer_conflict during explicit bootstrap"
                            ) from exc
                        pointer = raced
                    if getattr(pointer, "active_sha256", None) != bootstrap_version:
                        raise RuntimeError("bootstrap release pointer mismatch")
                except Exception as exc:  # noqa: BLE001 - fail closed
                    _close_adapter(adapter)
                    adapter = None
                    app.state.adapter_error = (
                        f"ReleaseUnavailable: {type(exc).__name__}: {exc}"
                    )[:300]
            else:
                _close_adapter(adapter)
                adapter = None
                app.state.adapter_error = (
                    "ReleaseUnavailable: release pointer is not initialized; "
                    "run python -m service.bootstrap_release"
                )
        elif not injected:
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

        app.state.db = database
        app.state.events = events
        app.state.adapter = adapter
        app.state.worker_manager = None
        app.state.command_service = None
        app.state.coordination = coordination
        app.state.broker = None
        app.state.material_store = store
        if settings.is_distributed:
            try:
                app.state.broker = build_task_broker(settings)
            except Exception:  # noqa: BLE001 - health degrades explicitly
                app.state.broker = None
        active_version = (
            getattr(adapter, "version", None) if adapter is not None else None
        )
        if not settings.is_distributed and isinstance(active_version, str) and active_version:
            try:
                database.initialize_release_pointer(active_version)
            except ReleaseInProgress:
                pass

        # In live mode the adapter may derive its own build from the configured
        # one; health must report the engine actually loaded by the worker.
        loaded_artifacts = getattr(adapter, "artifacts_dir", None)
        if loaded_artifacts is not None:
            settings.audit_artifacts_dir = Path(loaded_artifacts)

        reclaimer = getattr(app.state, "intake_orphan_reclaimer", None)
        if (
            reclaimer is None
            and store is not None
            and hasattr(database, "verify_batch_registration")
        ):
            reclaimer = IntakeOrphanReclaimer(
                store, database, intake_dir=settings.intake_dir
            )
            app.state.intake_orphan_reclaimer = reclaimer

        worker = None
        if not settings.is_distributed and adapter is not None:
            worker = WorkerManager(
                database,
                adapter,
                max_concurrency=settings.audit_max_concurrency,
                events=events,
            )
            app.state.worker_manager = worker
            await worker.start()

        maintenance_tasks: list[asyncio.Task[Any]] = []
        if reclaimer is not None:
            maintenance_tasks.append(
                asyncio.create_task(
                    _orphan_reaper_loop(reclaimer), name="intake-orphan-reaper"
                )
            )
        if worker is not None:
            maintenance_tasks.append(
                asyncio.create_task(
                    _queued_rescan_loop(worker), name="worker-queued-rescan"
                )
            )

        try:
            yield
        finally:
            for task in maintenance_tasks:
                task.cancel()
            if maintenance_tasks:
                await asyncio.gather(*maintenance_tasks, return_exceptions=True)
            finalize_tasks = list(
                getattr(app.state, "finalize_tasks", None) or ()
            )
            if finalize_tasks:
                _done, still_pending = await asyncio.wait(
                    finalize_tasks, timeout=30
                )
                for task in still_pending:
                    task.cancel()
                await asyncio.gather(*finalize_tasks, return_exceptions=True)
            worker = getattr(app.state, "worker_manager", None)
            if worker is not None:
                await worker.stop(timeout=30)
            if adapter is not None and hasattr(adapter, "close"):
                adapter.close()
            broker = getattr(app.state, "broker", None)
            if broker is not None and hasattr(broker, "close"):
                close_result = broker.close()
                if asyncio.iscoroutine(close_result):
                    await close_result
            events.close()
            close_db = getattr(database, "close", None)
            if callable(close_db):
                close_db()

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
    async def health(request: Request) -> dict[str, Any]:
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
        payload: dict[str, Any] = {
            "status": "ok" if not problems else "degraded",
            "mode": active.audit_mode,
            "active_artifact_sha256": state["active_artifact_sha256"],
            "loaded_engine": state["loaded_engine"],
            "queue_depth": _queue_depth(request.app),
            "protocol_version": PROTOCOL_VERSION,
            "problems": problems,
        }
        if active.is_distributed:
            dependencies, dependency_problems = await _probe_distributed_dependencies(
                request.app
            )
            payload["role"] = active.audit_role
            payload["backend"] = active.audit_backend
            payload["dependencies"] = dependencies
            payload["problems"] = [*problems, *dependency_problems]
            payload["ready"] = bool(
                not payload["problems"]
                and getattr(request.app.state, "adapter", None) is not None
            )
            payload["status"] = (
                "ok" if not payload["problems"] else "degraded"
            )
        return payload

    application.include_router(router)

    @application.get(f"{API_PREFIX}/metrics", tags=["observability"])
    async def metrics(request: Request) -> Response:
        registry: MetricsRegistry = request.app.state.metrics
        await _refresh_cluster_metrics(request.app)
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
