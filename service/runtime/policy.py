"""Per-run working memory and the four execution guardrails.

``RunContext`` is created for exactly one audit task and is never reused. It
owns the task metadata slice, observations produced by tools, the consumed
step / VLM-call / token counters and the ordered runtime event log. The
``ExecutionPolicy`` is an immutable description of the hard limits; the loop
checks it before and after every tool invocation.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ExecutionPolicy:
    """Hard limits enforced by :class:`AgentRuntime`.

    Defaults are deliberately small enough for one product-audit task: the
    pipeline has five tools, at most one retry per VLM call and a 90 second
    wall-clock budget.
    """

    max_steps: int = 6
    max_vlm_calls: int = 3
    max_tokens_per_job: int = 64000
    timeout_s: float = 90.0

    def __post_init__(self) -> None:
        for name in ("max_steps", "max_vlm_calls", "max_tokens_per_job"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if (
            isinstance(self.timeout_s, bool)
            or not isinstance(self.timeout_s, (int, float))
            or self.timeout_s <= 0
        ):
            raise ValueError("timeout_s must be positive")

    def as_dict(self) -> dict[str, Any]:
        return {
            "max_steps": self.max_steps,
            "max_vlm_calls": self.max_vlm_calls,
            "max_tokens_per_job": self.max_tokens_per_job,
            "timeout_s": self.timeout_s,
        }


@dataclass
class RuntimeEvent:
    """One ordered entry in the runtime trace."""

    seq: int
    kind: str
    tool: str | None = None
    status: str | None = None
    elapsed_ms: float = 0.0
    reason: str | None = None
    detail: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "seq": self.seq,
            "kind": self.kind,
            "elapsed_ms": round(float(self.elapsed_ms), 2),
        }
        if self.tool is not None:
            payload["tool"] = self.tool
        if self.status is not None:
            payload["status"] = self.status
        if self.reason is not None:
            payload["reason"] = self.reason
        if self.detail:
            payload["detail"] = self.detail
        return payload


class GuardrailTrip(RuntimeError):
    """Raised internally when a policy limit is exceeded."""

    def __init__(self, reason: str, detail: Mapping[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = dict(detail or {})


class RuntimeAbort(Exception):
    """A terminal condition that prevents a usable prediction."""

    def __init__(
        self,
        code: str,
        reason: str,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(reason)
        self.code = code
        self.reason = reason
        self.detail = dict(detail or {})

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "reason": self.reason, "detail": self.detail}


@dataclass
class RunContext:
    """Single-task working memory passed to every tool handler."""

    task: Mapping[str, Any]
    input_root: Any = None
    clock: Callable[[], float] = time.monotonic
    observations: dict[str, Any] = field(default_factory=dict)
    events: list[RuntimeEvent] = field(default_factory=list)
    steps: int = 0
    vlm_calls: int = 0
    total_tokens: int = 0
    aborted: RuntimeAbort | None = None
    started_at: float = field(init=False)

    def __post_init__(self) -> None:
        self.started_at = self.clock()

    # -- counters ------------------------------------------------------------

    def reserve_step(self, policy: ExecutionPolicy) -> None:
        if self.steps >= policy.max_steps:
            raise GuardrailTrip(
                "max_steps",
                {"limit": policy.max_steps, "used": self.steps},
            )
        self.steps += 1

    def reserve_vlm_call(self, policy: ExecutionPolicy) -> None:
        if self.vlm_calls >= policy.max_vlm_calls:
            raise GuardrailTrip(
                "max_vlm_calls",
                {"limit": policy.max_vlm_calls, "used": self.vlm_calls},
            )
        self.vlm_calls += 1

    def add_tokens(self, count: int) -> None:
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError("token count must be a non-negative integer")
        self.total_tokens += count

    def elapsed_s(self) -> float:
        return max(0.0, self.clock() - self.started_at)

    def check_usage(self, policy: ExecutionPolicy) -> None:
        if self.total_tokens > policy.max_tokens_per_job:
            raise GuardrailTrip(
                "max_tokens_per_job",
                {
                    "limit": policy.max_tokens_per_job,
                    "used": self.total_tokens,
                },
            )
        elapsed = self.elapsed_s()
        if elapsed > policy.timeout_s:
            raise GuardrailTrip(
                "timeout_s",
                {"limit_s": policy.timeout_s, "elapsed_s": round(elapsed, 3)},
            )

    # -- events --------------------------------------------------------------

    def add_event(
        self,
        kind: str,
        *,
        tool: str | None = None,
        status: str | None = None,
        elapsed_ms: float = 0.0,
        reason: str | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> RuntimeEvent:
        event = RuntimeEvent(
            seq=len(self.events) + 1,
            kind=kind,
            tool=tool,
            status=status,
            elapsed_ms=elapsed_ms,
            reason=reason,
            detail=dict(detail) if detail else None,
        )
        self.events.append(event)
        return event

    # -- reporting -----------------------------------------------------------

    def guardrails_snapshot(self, policy: ExecutionPolicy) -> dict[str, Any]:
        trip = None
        if self.aborted is not None:
            trip = self.aborted.detail.get("guardrail", self.aborted.reason)
        return {
            "policy": policy.as_dict(),
            "steps": {"used": self.steps, "limit": policy.max_steps},
            "vlm_calls": {"used": self.vlm_calls, "limit": policy.max_vlm_calls},
            "tokens": {"used": self.total_tokens, "limit": policy.max_tokens_per_job},
            "elapsed_s": round(self.elapsed_s(), 3),
            "timeout_s": policy.timeout_s,
            "tripped": trip,
            "aborted": self.aborted is not None,
        }
