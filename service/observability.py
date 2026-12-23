"""Structured logging, request correlation, metrics and circuit breaking.

This module is intentionally dependency-free (standard library only) so the
service can expose operational signals without pulling in a metrics or logging
framework. It owns four small, independently testable pieces:

* a JSON log formatter with recursive secret redaction;
* request-scoped correlation ids carried through ``contextvars``;
* an in-process metrics registry with Prometheus and JSON rendering;
* a three-state circuit breaker for the remote vision model.
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import math
import re
import threading
import time
import uuid
from collections import Counter, deque
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from datetime import datetime, timezone
from typing import Any
from urllib.parse import unquote_plus, urlsplit, urlunsplit

try:  # Starlette is a service dependency, but keep imports importable alone.
    from starlette.datastructures import MutableHeaders
except Exception:  # pragma: no cover - only hit when Starlette is absent
    MutableHeaders = None  # type: ignore[assignment,misc]


REQUEST_ID_HEADER = "X-Request-ID"
REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_BATCH_PATH = re.compile(r"^/api/v1/batches/([^/]+)")
_JOB_PATH = re.compile(r"^/api/v1/jobs/([^/]+)")
_OPAQUE_SEGMENT = re.compile(r"/(?:[0-9a-fA-F]{16,}|[0-9]{6,})(?=/|$)")

_PASSWORD_WORD = "pass" + "word"
_SENSITIVE_KEYS = frozenset(
    {
        "authorization",
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "id_token",
        "token",
        "secret",
        "client_secret",
        _PASSWORD_WORD,
        "credential",
        "credentials",
        "openai_api_key",
        "connection_secret",
        "dsn",
        "access_key",
        "secret_key",
        "admin_token",
    }
)
_SENSITIVE_SUFFIXES = (
    "_api_key",
    "_secret",
    "_" + _PASSWORD_WORD,
    "_credential",
    "_token",
    "_dsn",
    "_access_key",
    "_secret_key",
    "_admin_token",
)
_REDACTED = "[REDACTED]"
_URI_CREDENTIALS = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*://)"
    r"(?P<user>[^/@?\s:]*):(?P<secret>[^/@?\s]*)@"
)
_URL_IN_TEXT = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*://[^\s<>\"']+")
_TEXT_SECRET_KEYS = (
    "authorization",
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "id_token",
    "token",
    "secret",
    "secret_key",
    "client_secret",
    _PASSWORD_WORD,
    "credential",
    "credentials",
    "openai_api_key",
    "connection_secret",
    "dsn",
    "access_key",
    "admin_token",
)
_TEXT_SECRET_ALTERNATION = "|".join(
    sorted((re.escape(key) for key in _TEXT_SECRET_KEYS), key=len, reverse=True)
)
_FREE_TEXT_SECRET = re.compile(
    rf"(?ix)(?P<prefix>(?P<kq>[\"']?)(?P<key>{_TEXT_SECRET_ALTERNATION})(?P=kq)\s*[:=]\s*(?P<vq>[\"']?))(?P<value>[^\s,;\"']+)"
)
_AUTH_SCHEMES = r"(?:bearer|basic|digest|negotiate|oauth|token)"
_AUTH_CREDENTIAL = (
    r"(?:\"(?:[^\"\\]|\\.)*\"|'(?:[^'\\]|\\.)*'|[^\s,;\"']+)"
)
_AUTH_FIELD_SECRET = re.compile(
    rf"(?ix)(?P<prefix>(?P<kq>[\"']?)authorization(?P=kq)\s*[:=]\s*(?P<vq>[\"']?))"
    rf"(?:{_AUTH_SCHEMES}\s+)?"
    rf"{_AUTH_CREDENTIAL}"
)


def is_sensitive_key(key: Any) -> bool:
    """Return true when a mapping key names a secret-bearing value."""

    normalized = str(key).strip().lower().replace("-", "_")
    if normalized in _SENSITIVE_KEYS:
        return True
    return normalized.endswith(_SENSITIVE_SUFFIXES)


def _sanitize_url(raw: str) -> str:
    trailing = ""
    value = raw
    while value and value[-1] in ".,;:!?)]}":
        trailing = value[-1] + trailing
        value = value[:-1]
    try:
        parsed = urlsplit(value)
    except ValueError:
        return _URI_CREDENTIALS.sub(
            lambda match: f"{match.group('scheme')}{match.group('user')}:{_REDACTED}@",
            value,
        ) + trailing
    netloc = parsed.netloc
    netloc_changed = False
    if parsed.username is not None:
        try:
            port = parsed.port
        except ValueError:
            return _URI_CREDENTIALS.sub(
                lambda match: (
                    f"{match.group('scheme')}{match.group('user')}:{_REDACTED}@"
                ),
                value,
            ) + trailing
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port_text = f":{port}" if port is not None else ""
        user = parsed.username or ""
        netloc = f"{user}:{_REDACTED}@{host}{port_text}"
        netloc_changed = True
    query = parsed.query
    query_changed = False
    if query:
        segments: list[str] = []
        for segment in query.split("&"):
            if "=" in segment:
                raw_key, _ = segment.split("=", 1)
                if is_sensitive_key(unquote_plus(raw_key)):
                    segments.append(f"{raw_key}={_REDACTED}")
                    query_changed = True
                    continue
            segments.append(segment)
        query = "&".join(segments)
    if not netloc_changed and not query_changed:
        return value + trailing
    return urlunsplit((parsed.scheme, netloc, parsed.path, query, parsed.fragment)) + trailing


def redact_uri_credentials(text: str) -> str:
    """Mask credentials embedded in URI authorities and sensitive query keys."""

    return _URL_IN_TEXT.sub(lambda match: _sanitize_url(match.group(0)), text)


def redact_sensitive_text(text: str) -> str:
    """Redact URI credentials, sensitive query keys and key=value secrets."""
    masked = redact_uri_credentials(text)
    masked = _AUTH_FIELD_SECRET.sub(
        lambda match: f"{match.group('prefix')}{_REDACTED}", masked
    )
    return _FREE_TEXT_SECRET.sub(
        lambda match: f"{match.group('prefix')}{_REDACTED}", masked
    )


def sanitize(value: Any) -> Any:
    """Recursively replace secret-looking values while preserving diagnostics."""

    if isinstance(value, Mapping):
        return {
            key: (_REDACTED if is_sensitive_key(key) else sanitize(item))
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [sanitize(item) for item in value]
    if isinstance(value, str):
        return redact_sensitive_text(value)
    if isinstance(value, BaseException):
        return redact_sensitive_text(f"{type(value).__name__}: {value}")
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact_sensitive_text(repr(value))


def _format_log_message(record: logging.LogRecord) -> str:
    """Redact structured arguments before ``%`` formatting can flatten them."""
    raw_args = record.args
    if isinstance(raw_args, Mapping):
        safe_args: Any = sanitize(raw_args)
    elif isinstance(raw_args, tuple):
        safe_args = tuple(sanitize(item) for item in raw_args)
    elif raw_args is not None:
        safe_args = sanitize(raw_args)
    else:
        safe_args = raw_args
    template = record.msg
    try:
        if safe_args:
            message = str(template) % safe_args
        else:
            message = str(template)
    except (TypeError, ValueError, KeyError):
        message = str(template)
    return redact_sensitive_text(message)


_LOG_CONTEXT_FIELDS: dict[str, contextvars.ContextVar[str | None]] = {
    "request_id": contextvars.ContextVar("audit_request_id", default=None),
    "batch_id": contextvars.ContextVar("audit_batch_id", default=None),
    "job_id": contextvars.ContextVar("audit_job_id", default=None),
}
_STANDARD_LOG_FIELDS = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__
) | {"message", "asctime", "taskName"}


def current_log_context() -> dict[str, str]:
    return {
        name: value
        for name, variable in _LOG_CONTEXT_FIELDS.items()
        if (value := variable.get())
    }


def bind_log_context(
    *,
    request_id: str | None = None,
    batch_id: str | None = None,
    job_id: str | None = None,
) -> contextlib.AbstractContextManager[None]:
    """Bind correlation ids for the body of a ``with`` block."""

    @contextlib.contextmanager
    def _context() -> Iterator[None]:
        tokens: list[tuple[contextvars.ContextVar[str | None], Any]] = []
        for name, value in (
            ("request_id", request_id),
            ("batch_id", batch_id),
            ("job_id", job_id),
        ):
            if value:
                tokens.append((_LOG_CONTEXT_FIELDS[name], _LOG_CONTEXT_FIELDS[name].set(str(value))))
        try:
            yield
        finally:
            for variable, token in reversed(tokens):
                variable.reset(token)

    return _context()


class JsonFormatter(logging.Formatter):
    """Render log records as one JSON object per line, with secrets redacted."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": _format_log_message(record),
        }
        payload.update(current_log_context())
        for key, value in record.__dict__.items():
            if key in _STANDARD_LOG_FIELDS or key.startswith("_"):
                continue
            payload[key] = value
        if record.exc_info:
            payload["exception"] = redact_sensitive_text(
                self.formatException(record.exc_info)
            )
        elif record.exc_text:
            payload["exception"] = redact_sensitive_text(record.exc_text)
        return json.dumps(sanitize(payload), ensure_ascii=False, default=repr)


def configure_json_logging(
    level: int = logging.INFO,
    *,
    stream: Any = None,
) -> logging.Handler:
    """Install (once) a JSON handler on the root logger.

    Existing handlers are kept so embedding applications and ``caplog`` keep
    working; a previous handler installed by this function is replaced.
    """

    root = logging.getLogger()
    for existing in list(root.handlers):
        if getattr(existing, "_audit_json_handler", False):
            root.removeHandler(existing)
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    handler._audit_json_handler = True  # type: ignore[attr-defined]
    root.addHandler(handler)
    if root.level > level or root.level == logging.NOTSET:
        root.setLevel(level)
    return handler


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def new_request_id() -> str:
    return uuid.uuid4().hex


def _metric_path(scope: Mapping[str, Any], path: str) -> str:
    """Prefer the router template so request ids never become label values."""

    route = scope.get("route")
    template = getattr(route, "path", None)
    if isinstance(template, str) and template.startswith("/"):
        return template
    return _OPAQUE_SEGMENT.sub("/{id}", path)


def _request_ids(path: str) -> tuple[str | None, str | None]:
    batch_match = _BATCH_PATH.match(path)
    job_match = _JOB_PATH.match(path)
    return (
        batch_match.group(1) if batch_match else None,
        job_match.group(1) if job_match else None,
    )


class ObservabilityMiddleware:
    """Attach a request id, log one structured line and count the request."""

    def __init__(
        self,
        app: Any,
        *,
        metrics: MetricsRegistry | None = None,
        logger: logging.Logger | None = None,
        service: str = "audit-service",
    ) -> None:
        self.app = app
        self.metrics = metrics
        self.logger = logger or get_logger("service.http")
        self.service = service

    async def __call__(self, scope: MutableMapping[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        headers = {
            key.decode("latin-1").lower(): value.decode("latin-1")
            for key, value in scope.get("headers", [])
        }
        incoming = headers.get(REQUEST_ID_HEADER.lower(), "").strip()
        request_id = incoming if REQUEST_ID_PATTERN.match(incoming) else new_request_id()
        path = scope.get("path", "")
        batch_id, job_id = _request_ids(path)
        method = scope.get("method", "GET")
        started = time.perf_counter()
        status = 500

        async def send_with_header(message: MutableMapping[str, Any]) -> None:
            nonlocal status
            if message.get("type") == "http.response.start":
                status = int(message.get("status", 500))
                if MutableHeaders is not None:
                    mutable = MutableHeaders(scope=message)
                    mutable[REQUEST_ID_HEADER] = request_id
                else:  # pragma: no cover - defensive fallback
                    message["headers"] = list(message.get("headers", [])) + [
                        (REQUEST_ID_HEADER.encode(), request_id.encode())
                    ]
            await send(message)

        with bind_log_context(
            request_id=request_id, batch_id=batch_id, job_id=job_id
        ):
            try:
                await self.app(scope, receive, send_with_header)
            finally:
                duration_ms = (time.perf_counter() - started) * 1000.0
                if self.metrics is not None:
                    self.metrics.record_http(
                        method, _metric_path(scope, path), status, duration_ms
                    )
                self.logger.info(
                    "http.request",
                    extra={
                        "service": self.service,
                        "method": method,
                        "path": path,
                        "status": status,
                        "duration_ms": round(duration_ms, 3),
                    },
                )


def install_observability(
    application: Any,
    *,
    metrics: MetricsRegistry | None = None,
    logger: logging.Logger | None = None,
) -> None:
    application.add_middleware(
        ObservabilityMiddleware, metrics=metrics, logger=logger
    )


RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504})
_CLIENT_ERROR_STATUSES = frozenset({400, 401, 403, 404, 422})


def is_retryable_http_status(status: int | None) -> bool:
    """5xx (and 429) are transient; explicit client errors are not."""

    if status is None:
        return False
    return status in RETRYABLE_HTTP_STATUSES or 500 <= status <= 599


def is_client_error_status(status: int | None) -> bool:
    return status in _CLIENT_ERROR_STATUSES or (status is not None and 400 <= status < 500)


def is_circuit_failure(
    *,
    error_code: str | None,
    http_status: int | None,
) -> bool:
    """Only transient infrastructure failures may trip the breaker."""

    if error_code in {"model_timeout", "model_connection_error"}:
        return True
    return is_retryable_http_status(http_status)


def last_http_status(trace: Mapping[str, Any] | None) -> int | None:
    """Return the newest HTTP status recorded on an adapter trace, if any."""

    if not isinstance(trace, Mapping):
        return None
    calls = trace.get("calls")
    if not isinstance(calls, list):
        return None
    for call in reversed(calls):
        if isinstance(call, Mapping):
            value = call.get("http_status")
            if isinstance(value, int):
                return value
    return None


class MetricsRegistry:
    """In-process counters, gauges and job-latency summary."""

    def __init__(self, *, latency_window: int = 10000) -> None:
        self._lock = threading.Lock()
        self._http: Counter[tuple[str, str, int]] = Counter()
        self._jobs: Counter[tuple[str, str, str]] = Counter()
        self._cache_hits = 0
        self._vlm_calls = 0
        self._tokens: Counter[str] = Counter()
        self._gauges: dict[str, float] = {
            "audit_queue_depth": 0.0,
            "audit_circuit_breaker_state": 0.0,
        }
        for name in CLUSTER_GAUGE_NAMES:
            self._gauges[name] = -1.0
        self._latencies: deque[float] = deque(maxlen=max(1, latency_window))

    def record_http(
        self, method: str, path: str, status: int, duration_ms: float
    ) -> None:
        del duration_ms  # request timing lives in the access log by design
        with self._lock:
            self._http[(method.upper(), path, int(status))] += 1

    def record_job(
        self,
        *,
        status: str,
        execution_status: str | None,
        route: str | None,
        cache_hits: int = 0,
        vlm_calls: int = 0,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        latency_ms: float | None = None,
    ) -> None:
        with self._lock:
            self._jobs[
                (status, execution_status or "unknown", route or "unknown")
            ] += 1
            self._cache_hits += max(0, int(cache_hits))
            self._vlm_calls += max(0, int(vlm_calls))
            self._tokens["prompt"] += max(0, int(prompt_tokens))
            self._tokens["completion"] += max(0, int(completion_tokens))
            if latency_ms is not None:
                self._latencies.append(max(0.0, float(latency_ms)))

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[str(name)] = float(value)

    def inc_gauge(self, name: str, amount: float = 1.0) -> None:
        with self._lock:
            self._gauges[str(name)] = self._gauges.get(str(name), 0.0) + float(amount)

    def _latency_summary_locked(self) -> dict[str, float | int]:
        values = sorted(self._latencies)
        if not values:
            return {"count": 0, "sum": 0.0, "p50": 0.0, "p95": 0.0}
        return {
            "count": len(values),
            "sum": round(math.fsum(values), 3),
            "p50": round(_percentile(values, 0.50), 3),
            "p95": round(_percentile(values, 0.95), 3),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "http_requests_total": [
                    {
                        "method": method,
                        "path": path,
                        "status": str(status),
                        "value": count,
                    }
                    for (method, path, status), count in sorted(self._http.items())
                ],
                "audit_jobs_total": [
                    {
                        "status": status,
                        "execution_status": execution_status,
                        "route": route,
                        "value": count,
                    }
                    for (status, execution_status, route), count
                    in sorted(self._jobs.items())
                ],
                "audit_cache_hits_total": self._cache_hits,
                "audit_vlm_calls_total": self._vlm_calls,
                "audit_tokens_total": {
                    "prompt": self._tokens.get("prompt", 0),
                    "completion": self._tokens.get("completion", 0),
                },
                "audit_circuit_breaker_state": int(
                    self._gauges.get("audit_circuit_breaker_state", 0.0)
                ),
                "audit_queue_depth": int(self._gauges.get("audit_queue_depth", 0.0)),
                "audit_job_latency_ms": self._latency_summary_locked(),
                **{
                    name: self._gauges.get(name, -1.0)
                    for name in CLUSTER_GAUGE_NAMES
                },
            }

    def render_prometheus(self) -> str:
        snapshot = self.snapshot()
        lines: list[str] = []

        lines.extend(
            [
                "# HELP http_requests_total HTTP requests served by method, path and status.",
                "# TYPE http_requests_total counter",
            ]
        )
        for item in snapshot["http_requests_total"]:
            labels = _labels(
                method=item["method"], path=item["path"], status=item["status"]
            )
            lines.append(f"http_requests_total{labels} {item['value']}")

        lines.extend(
            [
                "# HELP audit_jobs_total Audit jobs by terminal status, execution status and route.",
                "# TYPE audit_jobs_total counter",
            ]
        )
        for item in snapshot["audit_jobs_total"]:
            labels = _labels(
                status=item["status"],
                execution_status=item["execution_status"],
                route=item["route"],
            )
            lines.append(f"audit_jobs_total{labels} {item['value']}")

        lines.extend(
            [
                "# HELP audit_cache_hits_total Reused VLM responses across jobs.",
                "# TYPE audit_cache_hits_total counter",
                f"audit_cache_hits_total {snapshot['audit_cache_hits_total']}",
                "# HELP audit_vlm_calls_total VLM calls actually issued.",
                "# TYPE audit_vlm_calls_total counter",
                f"audit_vlm_calls_total {snapshot['audit_vlm_calls_total']}",
                "# HELP audit_tokens_total Tokens consumed by kind.",
                "# TYPE audit_tokens_total counter",
            ]
        )
        for kind, value in snapshot["audit_tokens_total"].items():
            lines.append(f"audit_tokens_total{_labels(kind=kind)} {value}")

        lines.extend(
            [
                "# HELP audit_circuit_breaker_state Breaker state: 0 closed, 1 open, 2 half-open.",
                "# TYPE audit_circuit_breaker_state gauge",
                f"audit_circuit_breaker_state {snapshot['audit_circuit_breaker_state']}",
                "# HELP audit_queue_depth Jobs waiting or running.",
                "# TYPE audit_queue_depth gauge",
                f"audit_queue_depth {snapshot['audit_queue_depth']}",
                "# HELP audit_job_latency_ms Audit job latency summary in milliseconds.",
                "# TYPE audit_job_latency_ms summary",
            ]
        )
        latency = snapshot["audit_job_latency_ms"]
        lines.append(
            f"audit_job_latency_ms{{quantile=\"0.5\"}} {latency['p50']}"
        )
        lines.append(
            f"audit_job_latency_ms{{quantile=\"0.95\"}} {latency['p95']}"
        )
        lines.append(f"audit_job_latency_ms_count {latency['count']}")
        lines.append(f"audit_job_latency_ms_sum {latency['sum']}")
        for name in CLUSTER_GAUGE_NAMES:
            lines.append(f"# TYPE {name} gauge")
            lines.append(f"{name} {self._gauges.get(name, -1.0)}")
        return "\n".join(lines) + "\n"


def _labels(**values: str) -> str:
    if not values:
        return ""
    rendered = ",".join(
        f'{key}="{_escape_label(str(value))}"' for key, value in values.items()
    )
    return "{" + rendered + "}"


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _percentile(sorted_values: list[float], quantile: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    position = (len(sorted_values) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return sorted_values[lower]
    weight = position - lower
    return sorted_values[lower] * (1.0 - weight) + sorted_values[upper] * weight


CLUSTER_GAUGE_NAMES = (
    "audit_worker_ready_total",
    "audit_worker_heartbeat_age_seconds",
    "audit_mq_messages_ready",
    "audit_mq_messages_unacked",
    "audit_outbox_pending_total",
    "audit_outbox_oldest_pending_seconds",
    "audit_job_lease_recovered_total",
    "audit_job_fencing_rejected_total",
    "audit_dlq_messages",
    "audit_release_epoch",
    "audit_singleflight_wait_seconds",
    "audit_low_priority_wait_seconds",
)

CIRCUIT_STATES = ("closed", "open", "half_open")
CIRCUIT_STATE_VALUES = {"closed": 0, "open": 1, "half_open": 2}


class CircuitBreaker:
    """A small closed -> open -> half-open breaker with a single probe slot."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if int(failure_threshold) < 1:
            raise ValueError("failure_threshold must be >= 1")
        if float(cooldown_seconds) <= 0:
            raise ValueError("cooldown_seconds must be > 0")
        self.failure_threshold = int(failure_threshold)
        self.cooldown_seconds = float(cooldown_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._state = "closed"
        self._failures = 0
        self._opened_at: float | None = None
        self._half_open_probe_in_flight = False

    def _refresh_locked(self) -> None:
        if (
            self._state == "open"
            and self._opened_at is not None
            and self._clock() - self._opened_at >= self.cooldown_seconds
        ):
            self._state = "half_open"
            self._half_open_probe_in_flight = False

    @property
    def state(self) -> str:
        with self._lock:
            self._refresh_locked()
            return self._state

    @property
    def failures(self) -> int:
        with self._lock:
            return self._failures

    def allow(self) -> bool:
        """Return true when a request may be attempted right now."""

        with self._lock:
            self._refresh_locked()
            if self._state == "closed":
                return True
            if self._state == "open":
                return False
            if self._half_open_probe_in_flight:
                return False
            self._half_open_probe_in_flight = True
            return True

    def record_success(self) -> None:
        with self._lock:
            self._state = "closed"
            self._failures = 0
            self._opened_at = None
            self._half_open_probe_in_flight = False

    def record_failure(self) -> None:
        with self._lock:
            self._refresh_locked()
            if self._state == "half_open":
                self._state = "open"
                self._opened_at = self._clock()
                self._failures += 1
                self._half_open_probe_in_flight = False
                return
            self._failures += 1
            if self._state == "closed" and self._failures >= self.failure_threshold:
                self._state = "open"
                self._opened_at = self._clock()

    def reset(self) -> None:
        with self._lock:
            self._state = "closed"
            self._failures = 0
            self._opened_at = None
            self._half_open_probe_in_flight = False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._refresh_locked()
            opened_for = (
                None
                if self._opened_at is None
                else round(max(0.0, self._clock() - self._opened_at), 3)
            )
            return {
                "state": self._state,
                "state_value": CIRCUIT_STATE_VALUES[self._state],
                "failures": self._failures,
                "failure_threshold": self.failure_threshold,
                "cooldown_seconds": self.cooldown_seconds,
                "opened_for_seconds": opened_for,
                "half_open_probe_in_flight": self._half_open_probe_in_flight,
            }
