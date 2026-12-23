"""Typed records shared by the storage layer and the HTTP API.

The service keeps two independent vocabularies:

* ``JobStatus`` is the scheduler state machine (``queued`` / ``running`` /
  ``completed`` / ``failed`` / ``cancelled``).
* ``ExecutionStatus`` + ``VerdictLabel`` are the audit protocol 1.3.1 result.

They are never mixed: a model exception is stored as
``execution_status="error"`` with ``label=null`` and is never recorded as a
business ``reject`` or ``ambiguous`` judgement.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, model_validator

RunMode = Literal["recorded", "mock", "live", "standalone"]
JobStatus = Literal["queued", "running", "completed", "failed", "cancelled"]
ExecutionStatus = Literal["completed", "error"]
VerdictLabel = Literal["pass", "reject", "ambiguous"]
Applicability = Literal["applicable", "not_applicable", "unknown"]
TraceKind = Literal["execution", "replay", "recovery", "dead_letter"]


def _load_json(value: Any) -> Any:
    """Decode JSON text; pass through values already decoded by JSONB."""
    if value is None:
        return None
    if isinstance(value, (str, bytes, bytearray)):
        return json_loads(value)
    return value


def json_loads(value: str | bytes | bytearray) -> Any:
    import json

    return json.loads(value)


class _RowModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class BatchRecord(_RowModel):
    batch_id: str
    name: str
    source_type: str
    mode: RunMode
    artifact_sha256: str | None = None
    total_jobs: int = 0
    created_at: str
    input_root: str | None = None
    # Distributed backend columns (lossless defaults keep legacy rows valid).
    manifest_key: str | None = None
    manifest_sha256: str | None = None
    terminal_jobs: int = 0
    batch_generation: int = 1
    event_seq: int = 0
    completed_at: str | None = None
    # Persisted local scheduling option so enqueue, rescan and recovery agree.
    use_idempotency: bool = True

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "BatchRecord":
        data = dict(row)
        data["use_idempotency"] = bool(data.get("use_idempotency", 1))
        return cls(**data)


class JobRecord(_RowModel):
    job_id: str
    batch_id: str
    audit_unit_id: str
    rule_id: str
    rule_version: str
    idempotency_key: str
    status: JobStatus
    attempt_count: int = 0
    execution_status: ExecutionStatus | None = None
    label: VerdictLabel | None = None
    applicability: Applicability | None = None
    reason: str | None = None
    error_code: str | None = None
    latency_ms: float | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    cache_hit: bool = False
    prediction: dict[str, Any] | None = None
    created_at: str
    updated_at: str
    # Distributed backend columns.
    priority: int = 5
    generation: int = 1
    retry_count: int = 0
    next_retry_at: str | None = None
    dead_lettered: bool = False
    worker_id: str | None = None
    lease_token: int = 0
    lease_expires_at: str | None = None
    artifact_sha256: str | None = None
    task_json: dict[str, Any] | None = None
    materials_json: list[dict[str, Any]] | None = None
    started_at: str | None = None
    finished_at: str | None = None

    @property
    def task(self) -> dict[str, Any] | None:
        return self.task_json

    @property
    def materials(self) -> list[dict[str, Any]] | None:
        return self.materials_json

    @model_validator(mode="after")
    def _protocol_result_is_consistent(self) -> "JobRecord":
        if self.execution_status == "error" and self.label is not None:
            raise ValueError("execution_status='error' requires label=null")
        if self.status == "completed" and self.execution_status is None:
            raise ValueError("a completed job must record execution_status")
        return self

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "JobRecord":
        data = dict(row)
        data["prediction"] = _load_json(data.pop("prediction_json", None))
        data["cache_hit"] = bool(data.get("cache_hit", 0))
        data["dead_lettered"] = bool(data.get("dead_lettered", False))
        data["task_json"] = _load_json(data.get("task_json"))
        data["materials_json"] = _load_json(data.get("materials_json"))
        data.setdefault("priority", 5)
        data.setdefault("generation", 1)
        data.setdefault("retry_count", 0)
        data.setdefault("lease_token", 0)
        return cls(**data)


class TraceRecord(_RowModel):
    trace_id: str
    job_id: str
    artifact_version: str
    model: str
    call_count: int = 0
    steps: list[dict[str, Any]] = Field(default_factory=list)
    trace: dict[str, Any] = Field(default_factory=dict)
    created_at: str
    job_generation: int = 1
    lease_token: int | None = None
    trace_kind: TraceKind = "execution"

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "TraceRecord":
        data = dict(row)
        data["steps"] = _load_json(data.pop("steps_json", None)) or []
        data["trace"] = _load_json(data.pop("trace_json", None)) or {}
        data.setdefault("job_generation", 1)
        data.setdefault("trace_kind", "execution")
        return cls(**data)


class EvalReportRecord(_RowModel):
    eval_id: str
    batch_id: str
    plugin_id: str
    status: str
    metrics: dict[str, Any] = Field(default_factory=dict)
    diagnostics_count: int = 0
    report_path: str | None = None
    created_at: str
    report_object_key: str | None = None
    report_sha256: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "EvalReportRecord":
        data = dict(row)
        data["metrics"] = _load_json(data.pop("metrics_json", None)) or {}
        return cls(**data)


class ReleaseEventRecord(_RowModel):
    event_id: str
    action: str
    baseline_sha256: str | None = None
    candidate_sha256: str | None = None
    active_sha256: str | None = None
    loaded_engine: str | None = None
    promotion_eligible: bool | None = None
    gate_report_path: str | None = None
    detail: dict[str, Any] = Field(default_factory=dict)
    created_at: str
    release_epoch: int | None = None
    gate_report_object_key: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ReleaseEventRecord":
        data = dict(row)
        eligible = data.get("promotion_eligible")
        data["promotion_eligible"] = None if eligible is None else bool(eligible)
        data["detail"] = _load_json(data.pop("detail_json", None)) or {}
        return cls(**data)


@dataclass(frozen=True)
class LeaseResult:
    """Outcome of an atomic job lease acquisition."""

    job_id: str
    batch_id: str
    worker_id: str
    lease_token: int
    generation: int
    lease_expires_at: str
    was_recovered: bool = False
    job: JobRecord | None = None
    release_epoch: int = 1
    active_sha256: str = ""


class OutboxEvent(_RowModel):
    event_id: int
    message_id: str
    event_type: str
    aggregate_id: str
    job_generation: int
    retry_attempt: int = 0
    exchange_name: str
    routing_key: str
    priority: int = 5
    payload: dict[str, Any] = Field(default_factory=dict)
    status: str = "pending"
    lock_owner: str | None = None
    claim_token: str | None = None
    locked_until: str | None = None
    attempts: int = 0
    last_error: str | None = None
    available_at: str | None = None
    created_at: str | None = None
    published_at: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "OutboxEvent":
        data = dict(row)
        data["payload"] = _load_json(data.pop("payload_json", None)) or {}
        return cls(**data)


class BatchEvent(_RowModel):
    event_id: int
    batch_id: str
    batch_generation: int
    seq: int
    event_type: str
    job_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "BatchEvent":
        data = dict(row)
        data["payload"] = _load_json(data.pop("payload_json", None)) or {}
        return cls(**data)

    def as_sse_event(self) -> dict[str, Any]:
        event = dict(self.payload)
        event.setdefault("type", self.event_type)
        event["batch_id"] = self.batch_id
        event["batch_generation"] = self.batch_generation
        event["seq"] = self.seq
        if self.job_id is not None:
            event.setdefault("job_id", self.job_id)
        return event


class ReleasePointerRecord(_RowModel):
    singleton_id: int = 1
    release_epoch: int = 1
    state: str = "idle"
    switch_owner: str | None = None
    switch_token: str | None = None
    switch_locked_until: str | None = None
    baseline_sha256: str = ""
    baseline_object_key: str | None = None
    active_sha256: str = ""
    active_object_key: str | None = None
    active_path: str | None = None
    updated_at: str | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ReleasePointerRecord":
        return cls(**dict(row))
