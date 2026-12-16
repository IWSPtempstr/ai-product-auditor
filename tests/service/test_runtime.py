"""Tests for the hand-written agent runtime."""

import pytest

from service.runtime import (
    AgentRuntime,
    ExecutionPolicy,
    GuardrailTrip,
    RunContext,
    RuntimeAbort,
    RuntimeStep,
    ToolRegistry,
    ToolSpec,
)


# -- helpers ---------------------------------------------------------------


def add_tool(name: str, value=None, *, exc=None) -> ToolSpec:
    def handler(_context):
        if exc is not None:
            raise exc
        return value if value is not None else {"tool": name}

    return ToolSpec(name=name, description=f"test tool {name}", handler=handler)


# -- policy and working memory ---------------------------------------------


def test_execution_policy_defaults_match_the_contract():
    policy = ExecutionPolicy()

    assert policy.as_dict() == {
        "max_steps": 6,
        "max_vlm_calls": 3,
        "max_tokens_per_job": 64000,
        "timeout_s": 90.0,
    }


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_steps": 0},
        {"max_vlm_calls": -1},
        {"max_tokens_per_job": 0},
        {"timeout_s": 0},
        {"max_steps": True},
    ],
)
def test_execution_policy_rejects_invalid_limits(kwargs):
    with pytest.raises(ValueError):
        ExecutionPolicy(**kwargs)


def test_run_context_counters_are_isolated_per_task():
    policy = ExecutionPolicy()
    first = RunContext(task={"audit_unit_id": "a"})
    second = RunContext(task={"audit_unit_id": "b"})

    first.reserve_step(policy)
    first.reserve_vlm_call(policy)
    first.add_tokens(42)

    assert (first.steps, first.vlm_calls, first.total_tokens) == (1, 1, 42)
    assert (second.steps, second.vlm_calls, second.total_tokens) == (0, 0, 0)
    assert second.observations == {}


def test_run_context_trips_each_counter_guardrail():
    context = RunContext(task={})
    policy = ExecutionPolicy(max_steps=1, max_vlm_calls=1, max_tokens_per_job=10)

    context.reserve_step(policy)
    with pytest.raises(GuardrailTrip) as step_trip:
        context.reserve_step(policy)
    assert step_trip.value.reason == "max_steps"

    context.reserve_vlm_call(policy)
    with pytest.raises(GuardrailTrip) as vlm_trip:
        context.reserve_vlm_call(policy)
    assert vlm_trip.value.reason == "max_vlm_calls"

    context.add_tokens(11)
    with pytest.raises(GuardrailTrip) as token_trip:
        context.check_usage(policy)
    assert token_trip.value.reason == "max_tokens_per_job"

    with pytest.raises(ValueError):
        context.add_tokens(-1)


def test_run_context_enforces_the_wall_clock_budget():
    now = [100.0]
    context = RunContext(task={}, clock=lambda: now[0])
    policy = ExecutionPolicy(timeout_s=5.0)

    now[0] = 104.0
    context.check_usage(policy)

    now[0] = 106.0
    with pytest.raises(GuardrailTrip) as trip:
        context.check_usage(policy)
    assert trip.value.reason == "timeout_s"
    assert trip.value.detail["elapsed_s"] == 6.0


def test_run_context_records_ordered_events():
    context = RunContext(task={})

    context.add_event("run_started")
    context.add_event("tool_started", tool="a", status="running")
    context.add_event("tool_completed", tool="a", status="completed", elapsed_ms=1.234)

    assert [event.seq for event in context.events] == [1, 2, 3]
    assert context.events[2].to_dict() == {
        "seq": 3,
        "kind": "tool_completed",
        "elapsed_ms": 1.23,
        "tool": "a",
        "status": "completed",
    }


# -- tool registry ----------------------------------------------------------


def test_registry_registers_describes_and_invokes_tools():
    registry = ToolRegistry([add_tool("alpha", {"value": 1})])

    assert "alpha" in registry
    assert registry.names() == ("alpha",)
    assert len(registry) == 1
    assert registry.describe()[0]["description"] == "test tool alpha"

    result = registry.call("alpha", RunContext(task={}))
    assert result.status == "completed"
    assert result.output == {"value": 1}
    assert result.elapsed_ms >= 0


def test_registry_rejects_duplicate_and_unknown_tools():
    registry = ToolRegistry([add_tool("alpha")])

    with pytest.raises(ValueError):
        registry.register(add_tool("alpha"))
    with pytest.raises(KeyError):
        registry.call("missing", RunContext(task={}))


def test_registry_converts_unexpected_errors_to_failed_results():
    registry = ToolRegistry([add_tool("boom", exc=RuntimeError("broken"))])

    result = registry.call("boom", RunContext(task={}))

    assert result.status == "failed"
    assert result.error == {"type": "RuntimeError", "message": "broken"}


def test_registry_rethrows_control_flow_exceptions():
    registry = ToolRegistry(
        [
            add_tool("guard", exc=GuardrailTrip("max_steps", {"limit": 1})),
            add_tool("abort", exc=RuntimeAbort("invalid_task", "invalid_task")),
        ]
    )

    with pytest.raises(GuardrailTrip):
        registry.call("guard", RunContext(task={}))
    with pytest.raises(RuntimeAbort):
        registry.call("abort", RunContext(task={}))


# -- bounded state machine --------------------------------------------------


def test_runtime_runs_tools_in_order_and_skips_guarded_steps():
    registry = ToolRegistry([add_tool("one"), add_tool("two")])
    runtime = AgentRuntime(registry)
    context = RunContext(task={})

    run = runtime.run(
        context,
        [
            RuntimeStep("one"),
            RuntimeStep("two", run_if=lambda _ctx: False),
        ],
        ExecutionPolicy(),
    )

    assert run.completed is True
    assert run.steps == 1
    assert [event.kind for event in run.events] == [
        "run_started",
        "tool_started",
        "tool_completed",
        "tool_skipped",
        "run_completed",
    ]
    assert run.trace_fields()["guardrails"]["steps"] == {"used": 1, "limit": 6}


def test_runtime_stops_on_a_guardrail_and_reports_the_snapshot():
    runtime = AgentRuntime(ToolRegistry([add_tool("one"), add_tool("two")]))
    context = RunContext(task={})

    run = runtime.run(
        context,
        [RuntimeStep("one"), RuntimeStep("two")],
        ExecutionPolicy(max_steps=1),
    )

    assert run.completed is False
    assert run.aborted is not None and run.aborted.code == "guardrail_tripped"
    assert [event.kind for event in run.events][-2:] == [
        "guardrail_tripped",
        "run_aborted",
    ]
    snapshot = run.trace_fields()["guardrails"]
    assert snapshot["tripped"] == "max_steps"
    assert snapshot["aborted"] is True


def test_runtime_stops_on_a_tool_abort():
    runtime = AgentRuntime(
        ToolRegistry([add_tool("bad", exc=RuntimeAbort("invalid_task", "invalid_task"))])
    )
    context = RunContext(task={})

    run = runtime.run(context, [RuntimeStep("bad")], ExecutionPolicy())

    assert run.completed is False
    assert run.aborted is not None and run.aborted.code == "invalid_task"
    assert [event.kind for event in run.events] == [
        "run_started",
        "tool_started",
        "run_aborted",
    ]


def test_runtime_turns_a_failed_tool_into_an_abort():
    runtime = AgentRuntime(
        ToolRegistry([add_tool("boom", exc=RuntimeError("kaboom"))])
    )
    run = runtime.run(RunContext(task={}), [RuntimeStep("boom")], ExecutionPolicy())

    assert run.aborted is not None
    assert run.aborted.code == "runtime_tool_error"
    assert [event.kind for event in run.events] == [
        "run_started",
        "tool_started",
        "tool_failed",
        "run_aborted",
    ]
