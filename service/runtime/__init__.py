"""A tiny hand-written agent runtime.

The package is intentionally dependency-free: working memory, tool
declarations, guardrails and the bounded loop are all plain dataclasses and
standard-library control flow.
"""

from service.runtime.invoker import GuardedModelInvoker
from service.runtime.loop import AgentRunResult, AgentRuntime, RuntimeStep
from service.runtime.policy import (
    ExecutionPolicy,
    GuardrailTrip,
    RunContext,
    RuntimeAbort,
    RuntimeEvent,
)
from service.runtime.tools import ToolRegistry, ToolResult, ToolSpec

__all__ = [
    "AgentRunResult",
    "AgentRuntime",
    "ExecutionPolicy",
    "GuardrailTrip",
    "GuardedModelInvoker",
    "RunContext",
    "RuntimeAbort",
    "RuntimeEvent",
    "RuntimeStep",
    "ToolRegistry",
    "ToolResult",
    "ToolSpec",
]
