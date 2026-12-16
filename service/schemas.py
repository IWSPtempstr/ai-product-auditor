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

import json
from typing import Any, Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, model_validator

RunMode = Literal["recorded", "mock", "live", "standalone"]
JobStatus = Literal["queued", "running", "completed", "failed", "cancelled"]
ExecutionStatus = Literal["completed", "error"]
VerdictLabel = Literal["pass", "reject", "ambiguous"]
Applicability = Literal["applicable", "not_applicable", "unknown"]


def _load_json(value: str | None) -> Any:
    return None if value is None else json.loads(value)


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

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "BatchRecord":
        return cls(**dict(row))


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

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "TraceRecord":
        data = dict(row)
        data["steps"] = _load_json(data.pop("steps_json", None)) or []
        data["trace"] = _load_json(data.pop("trace_json", None)) or {}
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

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ReleaseEventRecord":
        data = dict(row)
        eligible = data.get("promotion_eligible")
        data["promotion_eligible"] = None if eligible is None else bool(eligible)
        data["detail"] = _load_json(data.pop("detail_json", None)) or {}
        return cls(**data)
