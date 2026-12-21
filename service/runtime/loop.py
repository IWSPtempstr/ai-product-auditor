"""Bounded state-machine loop that executes registered tools in order."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from service.runtime.policy import (
    ExecutionPolicy,
    GuardrailTrip,
    RunContext,
    RuntimeAbort,
    RuntimeEvent,
)
from service.runtime.tools import ToolRegistry

StepPredicate = Callable[[RunContext], bool]


@dataclass(frozen=True)
class RuntimeStep:
    """One tool invocation in the plan, optionally guarded by a predicate."""

    tool: str
    run_if: StepPredicate | None = None


@dataclass
class AgentRunResult:
    """Terminal result of :meth:`AgentRuntime.run`."""

    completed: bool
    aborted: RuntimeAbort | None
    steps: int
    vlm_calls: int
    total_tokens: int
    events: list[RuntimeEvent]
    guardrails: dict[str, Any]

    def trace_fields(self) -> dict[str, Any]:
        return {
            "runtime_events": [event.to_dict() for event in self.events],
            "guardrails": self.guardrails,
        }


class AgentRuntime:
    """Run a fixed sequence of tools under an execution policy."""

    def __init__(self, registry: ToolRegistry) -> None:
        if not isinstance(registry, ToolRegistry):
            raise TypeError("AgentRuntime expects a ToolRegistry")
        self.registry = registry

    def run(
        self,
        context: RunContext,
        steps: Sequence[RuntimeStep],
        policy: ExecutionPolicy,
    ) -> AgentRunResult:
        context.add_event(
            "run_started",
            detail={"planned_steps": len(steps), "tools": [step.tool for step in steps]},
        )
        try:
            for step in steps:
                context.check_usage(policy)
                if step.run_if is not None and not step.run_if(context):
                    context.add_event("tool_skipped", tool=step.tool, status="skipped")
                    continue
                context.reserve_step(policy)
                context.add_event("tool_started", tool=step.tool, status="running")
                result = self.registry.call(step.tool, context)
                if result.status == "failed":
                    context.add_event(
                        "tool_failed",
                        tool=step.tool,
                        status="failed",
                        elapsed_ms=result.elapsed_ms,
                        detail=result.error,
                    )
                    raise RuntimeAbort(
                        "runtime_tool_error",
                        "tool_failed",
                        {
                            "tool": step.tool,
                            "error": result.error,
                        },
                    )
                if result.timed_out:
                    raise GuardrailTrip(
                        "tool_timeout",
                        {
                            "tool": step.tool,
                            "limit_s": self.registry.get(step.tool).timeout_s,
                            "elapsed_s": round(result.elapsed_s, 3),
                        },
                    )
                degraded = result.status == "degraded" or (
                    isinstance(result.output, Mapping)
                    and result.output.get("execution_status") == "error"
                )
                if degraded:
                    reason = None
                    if isinstance(result.output, Mapping):
                        error_code = result.output.get("error_code")
                        if isinstance(error_code, str):
                            reason = error_code
                    context.add_event(
                        "tool_completed",
                        tool=step.tool,
                        status="degraded",
                        elapsed_ms=result.elapsed_ms,
                        reason=reason,
                        detail=_summarize(result.output),
                    )
                else:
                    context.add_event(
                        "tool_completed",
                        tool=step.tool,
                        status="completed",
                        elapsed_ms=result.elapsed_ms,
                        detail=_summarize(result.output),
                    )
                context.check_usage(policy)
        except GuardrailTrip as trip:
            context.add_event(
                "guardrail_tripped",
                status="tripped",
                reason=trip.reason,
                detail=trip.detail,
            )
            context.aborted = RuntimeAbort(
                "guardrail_tripped",
                trip.reason,
                {"guardrail": trip.reason, **trip.detail},
            )
            context.add_event(
                "run_aborted",
                status="aborted",
                reason="guardrail_tripped",
                detail={"guardrail": trip.reason},
            )
        except RuntimeAbort as abort:
            context.aborted = abort
            context.add_event(
                "run_aborted",
                status="aborted",
                reason=abort.reason,
                detail=abort.detail,
            )
        else:
            context.add_event(
                "run_completed",
                status="completed",
                detail={
                    "steps": context.steps,
                    "vlm_calls": context.vlm_calls,
                    "total_tokens": context.total_tokens,
                },
            )
        return AgentRunResult(
            completed=context.aborted is None,
            aborted=context.aborted,
            steps=context.steps,
            vlm_calls=context.vlm_calls,
            total_tokens=context.total_tokens,
            events=list(context.events),
            guardrails=context.guardrails_snapshot(policy),
        )


def _summarize(output: Any) -> dict[str, Any] | None:
    """Keep only a small, JSON-safe summary of a tool's output."""

    if not isinstance(output, Mapping):
        return None
    summary: dict[str, Any] = {}
    for key in sorted(output):
        if len(summary) >= 8:
            break
        value = output[key]
        if value is None or isinstance(value, (bool, int, float)):
            summary[str(key)] = value
        elif isinstance(value, str) and len(value) <= 120:
            summary[str(key)] = value
    return summary or None
