"""Typed service configuration.

Values come from environment variables (or a local `.env` copied from
`.env.example`). Secrets are held as `SecretStr` and are never serialized or
logged; provider credentials are read by the model-backed adapter directly from
the process environment and are not persisted anywhere.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from service import kernel_env

REPO_ROOT = Path(__file__).resolve().parent.parent

RunMode = Literal["recorded", "mock", "live", "standalone"]
EngineBackend = Literal["auto", "kernel", "standalone"]


class Settings(BaseSettings):
    """Process-wide settings for `service/`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    audit_host: str = "127.0.0.1"
    audit_port: int = Field(default=8080, ge=1, le=65535)
    audit_mode: RunMode = "recorded"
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

    openai_base_url: str | None = None
    openai_api_key: SecretStr | None = None

    @field_validator("audit_data_dir", "audit_artifacts_dir", mode="after")
    @classmethod
    def _resolve_repo_relative(cls, value: Path) -> Path:
        return value if value.is_absolute() else REPO_ROOT / value

    @field_validator(
        "audit_live_model",
        "audit_live_reasoning_effort",
        "openai_base_url",
        "openai_api_key",
        mode="before",
    )
    @classmethod
    def _blank_to_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("openai_base_url", mode="after")
    @classmethod
    def _require_http_scheme(cls, value: str | None) -> str | None:
        if value is not None and not value.startswith(("http://", "https://")):
            raise ValueError("OPENAI_BASE_URL must start with http:// or https://")
        return value

    @model_validator(mode="after")
    def _keep_state_out_of_engine(self) -> Settings:
        data_dir = self.audit_data_dir.resolve()
        for root in kernel_env.state_forbidden_roots():
            if data_dir == root or root in data_dir.parents:
                raise ValueError(
                    "AUDIT_DATA_DIR must not be inside the reference engine tree"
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
