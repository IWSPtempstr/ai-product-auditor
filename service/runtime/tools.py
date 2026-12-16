"""Explicit tool declarations and a tiny synchronous tool registry.

The registry intentionally stays close to the standard library: a tool is a
named callable plus a small metadata envelope. It centrally measures elapsed
time and converts unexpected handler exceptions into a structured failure so
the loop can abort the task without leaking a traceback into the API.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from service.runtime.policy import GuardrailTrip, RunContext, RuntimeAbort

ToolHandler = Callable[[RunContext], Any]


@dataclass(frozen=True)
class ToolSpec:
    """Declaration for one callable step in the agent loop."""

    name: str
    description: str
    handler: ToolHandler
    input_schema: Mapping[str, Any] = field(default_factory=dict)
    timeout_s: float = 30.0

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("tool name must be a non-empty string")
        if not isinstance(self.description, str) or not self.description.strip():
            raise ValueError(f"tool {self.name!r} must have a description")
        if not callable(self.handler):
            raise ValueError(f"tool {self.name!r} handler must be callable")
        if (
            isinstance(self.timeout_s, bool)
            or not isinstance(self.timeout_s, (int, float))
            or self.timeout_s <= 0
        ):
            raise ValueError(f"tool {self.name!r} timeout_s must be positive")

    def describe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "input_schema": dict(self.input_schema),
            "timeout_s": self.timeout_s,
        }


@dataclass
class ToolResult:
    """Outcome of a single registry call."""

    tool: str
    status: str
    output: Any = None
    error: dict[str, Any] | None = None
    elapsed_ms: float = 0.0


class ToolRegistry:
    """Register tools by name and invoke them with uniform bookkeeping."""

    def __init__(self, specs: Iterable[ToolSpec] = ()) -> None:
        self._tools: dict[str, ToolSpec] = {}
        for spec in specs:
            self.register(spec)

    def register(self, spec: ToolSpec, *, replace: bool = False) -> None:
        if not isinstance(spec, ToolSpec):
            raise TypeError("register() expects a ToolSpec")
        if spec.name in self._tools and not replace:
            raise ValueError(f"tool {spec.name!r} is already registered")
        self._tools[spec.name] = spec

    def get(self, name: str) -> ToolSpec:
        try:
            return self._tools[name]
        except KeyError as exc:
            raise KeyError(f"unknown tool: {name}") from exc

    def names(self) -> tuple[str, ...]:
        return tuple(self._tools)

    def describe(self) -> list[dict[str, Any]]:
        return [self._tools[name].describe() for name in self._tools]

    def __len__(self) -> int:
        return len(self._tools)

    def __contains__(self, name: object) -> bool:
        return name in self._tools

    def call(self, name: str, context: RunContext) -> ToolResult:
        spec = self.get(name)
        started = time.monotonic()
        try:
            output = spec.handler(context)
        except (RuntimeAbort, GuardrailTrip):
            # Control-flow exceptions are handled by the loop, which records
            # the guardrail / abort event itself.
            raise
        except Exception as exc:  # noqa: BLE001 - surfaced as a structured failure
            elapsed = round((time.monotonic() - started) * 1000, 2)
            return ToolResult(
                tool=name,
                status="failed",
                error={
                    "type": type(exc).__name__,
                    "message": str(exc)[:500],
                },
                elapsed_ms=elapsed,
            )
        elapsed = round((time.monotonic() - started) * 1000, 2)
        return ToolResult(tool=name, status="completed", output=output, elapsed_ms=elapsed)
