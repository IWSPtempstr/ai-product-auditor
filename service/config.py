"""Typed service configuration.

Values come from environment variables (or a local `.env` copied from
`.env.example`). Secrets are held as `SecretStr` and are never serialized or
logged; provider credentials are read by the model-backed adapter directly from
the process environment and are not persisted anywhere.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl, urlsplit

from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from service import kernel_env
from service.backends.storage import validate_host_port_endpoint
from service.observability import is_sensitive_key

REPO_ROOT = Path(__file__).resolve().parent.parent

RunMode = Literal["recorded", "mock", "live", "standalone"]
EngineBackend = Literal["auto", "kernel", "standalone"]
InfraBackend = Literal["local", "distributed"]
ProcessRole = Literal["all", "api", "worker", "relay"]


class SafeValidationError(ValidationError):
    """ValidationError whose default text/JSON never exposes input values."""

    def json(  # type: ignore[override]
        self,
        *,
        indent: int | None = None,
        include_url: bool = True,
        include_context: bool = True,
        include_input: bool = True,
    ) -> str:
        return super().json(
            indent=indent,
            include_url=include_url,
            include_context=include_context,
            include_input=False,
        )

    def errors(  # type: ignore[override]
        self,
        *,
        include_url: bool = True,
        include_context: bool = True,
        include_input: bool = True,
    ) -> list[dict[str, object]]:
        return super().errors(
            include_url=include_url,
            include_context=include_context,
            include_input=False,
        )

    def __str__(self) -> str:
        return super().json(
            include_url=False, include_context=False, include_input=False
        )


def _hide_validation_inputs(exc: ValidationError) -> SafeValidationError:
    line_errors: list[dict[str, object]] = []
    for error in exc.errors(include_url=False, include_context=True, include_input=True):
        item: dict[str, object] = {
            "type": error["type"],
            "loc": error["loc"],
            "msg": error["msg"],
            "input": None,
        }
        if "ctx" in error:
            item["ctx"] = error["ctx"]
        line_errors.append(item)
    return SafeValidationError.from_exception_data("Settings", line_errors)


class Settings(BaseSettings):
    """Process-wide settings for `service/`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        hide_input_in_errors=True,
    )

    audit_host: str = "127.0.0.1"
    audit_port: int = Field(default=8080, ge=1, le=65535)
    audit_mode: RunMode = "recorded"
    audit_backend: InfraBackend = "local"
    audit_role: ProcessRole = "all"
    # Which engine serves tasks: ``auto`` prefers the reference build and falls
    # back to the original standalone engine when it is not present.
    audit_engine_backend: EngineBackend = "auto"
    # Optional live-mode override. Empty means "use the baseline build unchanged".
    audit_live_model: str | None = None
    # Optional provider-facing reasoning_effort. The baseline policy uses ``none``;
    # some aggregators only accept ``off``. Live builds map known values.
    audit_live_reasoning_effort: str | None = None
    audit_data_dir: Path = Path("local-runs/service-data")
    audit_artifacts_dir: Path = Field(default_factory=kernel_env.default_artifacts_dir)
    audit_max_concurrency: int = Field(default=4, ge=1, le=16)
    audit_max_upload_mb: int = Field(default=30, ge=1, le=1024)
    audit_max_zip_files: int = Field(default=200, ge=1, le=10000)
    audit_max_batch_tasks: int = Field(default=100, ge=1, le=10000)
    # Extra full origins allowed to write (comma separated). Empty = same-origin only.
    audit_allowed_origins: str = ""
    # OCR/VLM collaboration. Both default to off so VLM-only behavior is unchanged.
    audit_ocr_grounding: bool = False
    audit_ocr_fast_path: bool = False
    audit_ocr_min_confidence: float = Field(default=0.85, gt=0.0, le=1.0)
    audit_ocr_fast_min_confidence: float = Field(default=0.90, gt=0.0, le=1.0)
    # Bounded retries for invalid_model_response / transient model timeout (0..2).
    audit_live_max_retries: int = Field(default=1, ge=0, le=2)
    # Circuit breaker and exponential backoff for transient VLM failures.
    audit_circuit_failure_threshold: int = Field(default=5, ge=1, le=20)
    audit_circuit_cooldown_seconds: float = Field(default=30.0, gt=0, le=3600)
    audit_backoff_base_seconds: float = Field(default=0.2, ge=0, le=30)
    audit_backoff_max_seconds: float = Field(default=2.0, ge=0, le=300)

    # Distributed production backend (PostgreSQL + RabbitMQ + Redis + MinIO).
    # All fields use explicit names (no global env_prefix) so legacy variables
    # keep mapping to their existing Settings names.
    audit_postgres_dsn: SecretStr | None = None
    audit_rabbitmq_url: SecretStr | None = None
    audit_redis_url: SecretStr | None = None
    audit_redis_prefix: str = "auditor"
    audit_minio_endpoint: str | None = None
    audit_minio_secure: bool = False
    audit_minio_bucket: str = "auditor-materials"
    audit_minio_access_key: SecretStr | None = None
    audit_minio_secret_key: SecretStr | None = None
    audit_job_lease_seconds: int = Field(default=60, ge=1)
    audit_mq_max_retries: int = Field(default=3, ge=0)
    audit_mq_prefetch: int = Field(default=4, ge=1)
    audit_outbox_poll_interval_ms: int = Field(default=200, ge=1)
    audit_outbox_lease_seconds: int = Field(default=30, ge=1)
    audit_outbox_max_attempts: int = Field(default=10, ge=1)
    audit_rate_limit_rpm: int = Field(default=0, ge=0)
    audit_worker_cache_dir: Path = Path("local-runs/worker-cache")
    audit_worker_cache_max_mb: int = Field(default=1024, ge=0)
    audit_admin_token: SecretStr | None = None
    audit_allow_insecure_admin: bool = False
    # Explicit one-time compatibility switch for controlled deployments that
    # initialise the distributed release pointer from this node's build.
    # Normal distributed API startup never bootstraps implicitly.
    audit_bootstrap_release: bool = False

    openai_base_url: str | None = None
    openai_api_key: SecretStr | None = None

    def __init__(self, **values: object) -> None:
        try:
            super().__init__(**values)
        except ValidationError as exc:
            raise _hide_validation_inputs(exc) from None

    @classmethod
    def model_validate(cls, obj: Any, *args: Any, **kwargs: Any) -> "Settings":
        try:
            return super().model_validate(obj, *args, **kwargs)
        except ValidationError as exc:
            raise _hide_validation_inputs(exc) from None

    @classmethod
    def model_validate_json(cls, json_data: Any, *args: Any, **kwargs: Any) -> "Settings":
        try:
            return super().model_validate_json(json_data, *args, **kwargs)
        except ValidationError as exc:
            raise _hide_validation_inputs(exc) from None

    @field_validator(
        "audit_data_dir", "audit_artifacts_dir", "audit_worker_cache_dir", mode="after"
    )
    @classmethod
    def _resolve_repo_relative(cls, value: Path) -> Path:
        return value if value.is_absolute() else REPO_ROOT / value

    @field_validator(
        "audit_live_model",
        "audit_live_reasoning_effort",
        "openai_base_url",
        "openai_api_key",
        "audit_postgres_dsn",
        "audit_rabbitmq_url",
        "audit_redis_url",
        "audit_minio_endpoint",
        "audit_minio_access_key",
        "audit_minio_secret_key",
        "audit_admin_token",
        mode="before",
    )
    @classmethod
    def _blank_to_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        if isinstance(value, SecretStr) and not value.get_secret_value().strip():
            return None
        return value

    @field_validator("openai_base_url", mode="after")
    @classmethod
    def _require_http_scheme(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value.startswith(("http://", "https://")):
            raise ValueError("OPENAI_BASE_URL must start with http:// or https://")
        try:
            parsed = urlsplit(value)
        except ValueError as exc:
            raise ValueError("OPENAI_BASE_URL must be a valid URL") from exc
        if parsed.username is not None:
            raise ValueError("OPENAI_BASE_URL must not embed credentials")
        if not parsed.hostname:
            raise ValueError("OPENAI_BASE_URL must include a host")
        for raw_key, _raw_value in parse_qsl(
            parsed.query, keep_blank_values=True
        ):
            if is_sensitive_key(raw_key):
                raise ValueError(
                    "OPENAI_BASE_URL must not contain sensitive query parameters"
                )
        return value

    @field_validator("audit_postgres_dsn", mode="after")
    @classmethod
    def _validate_postgres_dsn(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        if not value.get_secret_value().startswith(("postgres://", "postgresql://")):
            raise ValueError(
                "AUDIT_POSTGRES_DSN must start with postgres:// or postgresql://"
            )
        return value

    @field_validator("audit_rabbitmq_url", mode="after")
    @classmethod
    def _validate_rabbitmq_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        if not value.get_secret_value().startswith(("amqp://", "amqps://")):
            raise ValueError("AUDIT_RABBITMQ_URL must start with amqp:// or amqps://")
        return value

    @field_validator("audit_redis_url", mode="after")
    @classmethod
    def _validate_redis_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        if not value.get_secret_value().startswith(("redis://", "rediss://")):
            raise ValueError("AUDIT_REDIS_URL must start with redis:// or rediss://")
        return value

    @field_validator("audit_minio_endpoint", mode="after")
    @classmethod
    def _validate_minio_endpoint(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            return validate_host_port_endpoint(value)
        except ValueError as exc:
            raise ValueError(
                "AUDIT_MINIO_ENDPOINT must be a strict host:port endpoint; "
                "use AUDIT_MINIO_SECURE for TLS"
            ) from exc

    @model_validator(mode="after")
    def _keep_state_out_of_engine(self) -> Settings:
        data_dir = self.audit_data_dir.resolve()
        for root in kernel_env.state_forbidden_roots():
            if data_dir == root or root in data_dir.parents:
                raise ValueError(
                    "AUDIT_DATA_DIR must not be inside the reference engine tree"
                )
        cache_dir = self.audit_worker_cache_dir.resolve()
        if (
            cache_dir == data_dir
            or data_dir in cache_dir.parents
            or cache_dir in data_dir.parents
        ):
            raise ValueError(
                "AUDIT_WORKER_CACHE_DIR must not overlap AUDIT_DATA_DIR"
            )
        for root in kernel_env.state_forbidden_roots():
            if (
                cache_dir == root
                or root in cache_dir.parents
                or cache_dir in root.parents
            ):
                raise ValueError(
                    "AUDIT_WORKER_CACHE_DIR must not overlap the frozen engine tree"
                )
        return self

    @model_validator(mode="after")
    def _validate_distributed_contract(self) -> Settings:
        if self.audit_backend == "local":
            if self.audit_role != "all":
                raise ValueError(
                    "AUDIT_ROLE must be 'all' when AUDIT_BACKEND=local"
                )
        else:
            if self.audit_role == "all":
                raise ValueError(
                    "AUDIT_ROLE must be 'api', 'worker' or 'relay' "
                    "when AUDIT_BACKEND=distributed"
                )
        standalone = kernel_env.is_standalone(self)
        if standalone:
            if self.audit_mode != "standalone":
                raise ValueError(
                    "AUDIT_ENGINE_BACKEND=standalone requires AUDIT_MODE=standalone"
                )
        else:
            if not (REPO_ROOT / "service" / "adapter.py").is_file():
                raise ValueError(
                    "AUDIT_ENGINE_BACKEND=kernel is not available in this "
                    "repository build (service/adapter.py is missing)"
                )
            if not kernel_env.kernel_available():
                raise ValueError(
                    "AUDIT_ENGINE_BACKEND=kernel requires the frozen reference kernel"
                )
            if self.audit_mode not in {"recorded", "mock", "live"}:
                raise ValueError(
                    "AUDIT_MODE must be recorded, mock or live when using the "
                    "kernel engine"
                )
        if self.audit_backend == "local":
            return self
        missing: list[str] = []
        problems = (
            (self.audit_postgres_dsn, "AUDIT_POSTGRES_DSN"),
            (self.audit_rabbitmq_url, "AUDIT_RABBITMQ_URL"),
            (self.audit_redis_url, "AUDIT_REDIS_URL"),
        )
        for value, name in problems:
            if value is None or not value.get_secret_value().strip():
                missing.append(name)
        if self.audit_role in {"api", "worker"}:
            if not self.audit_minio_endpoint:
                missing.append("AUDIT_MINIO_ENDPOINT")
            for value, name in (
                (self.audit_minio_access_key, "AUDIT_MINIO_ACCESS_KEY"),
                (self.audit_minio_secret_key, "AUDIT_MINIO_SECRET_KEY"),
            ):
                if value is None or not value.get_secret_value().strip():
                    missing.append(name)
        if self.audit_role == "api":
            token = (
                self.audit_admin_token.get_secret_value()
                if self.audit_admin_token is not None
                else ""
            )
            if not token.strip() and not self.audit_allow_insecure_admin:
                raise ValueError(
                    "AUDIT_ADMIN_TOKEN is required for AUDIT_BACKEND=distributed "
                    "API mode unless AUDIT_ALLOW_INSECURE_ADMIN=true"
                )
        if self.audit_role == "worker" and self.audit_mode == "live":
            missing.extend(self.live_credential_problems())
        if missing:
            raise ValueError(
                "AUDIT_BACKEND=distributed is missing required configuration: "
                + ", ".join(missing)
            )
        return self

    @property
    def db_path(self) -> Path:
        return self.audit_data_dir / "platform.sqlite3"

    @property
    def intake_dir(self) -> Path:
        return self.audit_data_dir / "intakes"

    @property
    def vision_cache_dir(self) -> Path:
        return self.audit_data_dir / "vision-cache"

    @property
    def live_builds_dir(self) -> Path:
        """Where live-mode model overrides are compiled (outside engine trees)."""
        return self.audit_data_dir / "live-builds"

    @property
    def ocr_cache_dir(self) -> Path:
        return self.audit_data_dir / "ocr-cache"

    @property
    def is_distributed(self) -> bool:
        return self.audit_backend == "distributed"

    def ensure_directories(self) -> None:
        for path in (
            self.audit_data_dir,
            self.intake_dir,
            self.vision_cache_dir,
            self.ocr_cache_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def live_credential_problems(self) -> list[str]:
        """Names of missing live-mode settings. Never returns secret values."""
        if self.audit_mode != "live":
            return []
        problems: list[str] = []
        if self.openai_base_url is None:
            problems.append("OPENAI_BASE_URL is not set")
        secret = self.openai_api_key.get_secret_value() if self.openai_api_key else ""
        if not secret.strip():
            problems.append("OPENAI_API_KEY is not set")
        return problems


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
