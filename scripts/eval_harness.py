#!/usr/bin/env python3
"""Declarative evaluation harness for CI and release gates.

The harness runs a dataset through the bundled rules engine and asserts the
resulting metrics against a declarative gate policy. It is deliberately small
and dependency-free.

Dataset
-------
Without ``--dataset-dir`` the harness synthesises the bundled demo dataset in
a temporary directory for every run. Point ``--dataset-dir`` at a directory
containing ``tasks.jsonl`` (or ``inputs/audit_inputs.jsonl``) plus
``references.jsonl`` to evaluate your own data.

Exit codes
----------
``0``  every gate passed.
``1``  at least one gate failed (accuracy, protocol validity, execution error
       rate, P95 latency or a new baseline regression).
``2``  invalid configuration, dataset or engine start-up failure.

The structured JSON report is written to ``--json-out`` (default under
``local-runs/evals/``) and the same information is printed as a table.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import importlib
import json
import math
import sys
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
DEFAULT_JSON_DIR = REPO_ROOT / "local-runs" / "evals"

SCHEMA_VERSION = "1.0"
MODES = ("standalone",)
LABELS = ("pass", "reject", "ambiguous", "not_applicable")
APPLICABILITY = ("applicable", "not_applicable", "unknown")


class HarnessError(Exception):
    """Configuration or execution problem that is not a gate failure."""


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")


def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    target = Path(path)
    try:
        handle = target.open("r", encoding="utf-8")
    except OSError as exc:
        raise HarnessError(f"无法读取 JSONL：{target}") from exc
    with handle:
        for line_no, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                row = json.loads(text)
            except json.JSONDecodeError as exc:
                raise HarnessError(
                    f"JSONL 解析失败：{target.name}:{line_no}"
                ) from exc
            if not isinstance(row, dict):
                raise HarnessError(f"JSONL 行必须是对象：{target.name}:{line_no}")
            rows.append(row)
    return rows


def write_json(path: str | Path, payload: Mapping[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        target.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
            + "\n",
            encoding="utf-8",
        )
    except OSError as exc:
        raise HarnessError(f"无法写入报告：{target}") from exc


def percentile(values: Sequence[float], q: float) -> float | None:
    """Nearest-rank percentile, matching the benchmark implementation."""
    if not values:
        return None
    ordered = sorted(float(value) for value in values)
    if q <= 0:
        return ordered[0]
    if q >= 100:
        return ordered[-1]
    index = max(0, math.ceil(q / 100.0 * len(ordered)) - 1)
    return ordered[index]


def _rate(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) and number >= 0 else None


# ---------------------------------------------------------------------------
# Protocol validation
# ---------------------------------------------------------------------------


def _standalone_module() -> Any:
    try:
        return importlib.import_module("service.standalone_kernel")
    except Exception as exc:
        raise HarnessError(
            "standalone 引擎不可用：未找到 service.standalone_kernel"
        ) from exc


class _Contracts:
    """Protocol validator backed by the bundled engine."""

    def __init__(self, module: Any) -> None:
        self._module = module

    def input_errors(self, task: Any) -> list[str]:
        return list(self._module.input_errors(task))

    def prediction_errors(
        self,
        prediction: Any,
        task: Mapping[str, Any],
        expected_artifact_version: str | None,
    ) -> list[str]:
        return list(
            self._module.prediction_errors(
                prediction, task, expected_artifact_version
            )
        )


def load_contracts() -> _Contracts:
    return _Contracts(_standalone_module())


# ---------------------------------------------------------------------------
# Dataset location
# ---------------------------------------------------------------------------


def prepare_standalone_dataset(workspace: Path) -> Path:
    module = _standalone_module()
    generator = getattr(module, "ensure_standalone_demo_dataset", None)
    if not callable(generator):
        raise HarnessError(
            "standalone 引擎未提供 ensure_standalone_demo_dataset()"
        )
    target = workspace / "standalone-dataset"
    result = generator(target)
    root = Path(result) if result is not None else target
    return root.resolve()


def locate_dataset(
    dataset_dir: str | Path,
    *,
    references: str | Path | None = None,
) -> dict[str, Any]:
    """Resolve a dataset directory into tasks, input root and references."""
    root = Path(dataset_dir).expanduser().resolve()
    if not root.is_dir():
        raise HarnessError(f"数据集目录不存在：{root}")

    if (root / "tasks.jsonl").is_file():
        inputs_root = root
        tasks_path = root / "tasks.jsonl"
    elif (root / "inputs" / "audit_inputs.jsonl").is_file():
        inputs_root = root / "inputs"
        tasks_path = inputs_root / "audit_inputs.jsonl"
    elif (root / "audit_inputs.jsonl").is_file():
        inputs_root = root
        tasks_path = root / "audit_inputs.jsonl"
    else:
        raise HarnessError(f"{root} 下没有 tasks.jsonl 或 audit_inputs.jsonl")

    candidates: list[Path] = []
    if references is not None:
        candidates.append(Path(references).expanduser())
    else:
        candidates.extend(
            [
                root / "references.jsonl",
                root / "references" / "audit_gold.jsonl",
                root.parent / "references" / "audit_gold.jsonl",
            ]
        )
    references_path = next(
        (candidate.resolve() for candidate in candidates if candidate.is_file()),
        None,
    )
    if references_path is None:
        raise HarnessError(f"{root} 下没有找到参考标签 references.jsonl")

    return {
        "root": root,
        "inputs_root": inputs_root,
        "tasks_path": tasks_path,
        "references_path": references_path,
    }


def load_dataset(
    dataset: Mapping[str, Any],
    contracts: _Contracts,
    *,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    tasks = read_jsonl(dataset["tasks_path"])
    if limit is not None:
        if limit <= 0:
            raise HarnessError("--limit 必须是正整数")
        tasks = tasks[:limit]
    if not tasks:
        raise HarnessError("数据集中没有审核任务")

    seen: set[str] = set()
    for task in tasks:
        issues = contracts.input_errors(task)
        if issues:
            raise HarnessError(
                f"任务 {task.get('audit_unit_id')!r} 未通过协议校验："
                f"{','.join(issues)}"
            )
        uid = task["audit_unit_id"]
        if uid in seen:
            raise HarnessError(f"重复的 audit_unit_id：{uid}")
        seen.add(uid)

    references = read_jsonl(dataset["references_path"])
    by_id: dict[str, dict[str, Any]] = {}
    for reference in references:
        uid = reference.get("audit_unit_id")
        if not isinstance(uid, str) or not uid:
            raise HarnessError("参考标签缺少 audit_unit_id")
        if uid in by_id:
            raise HarnessError(f"重复的参考标签：{uid}")
        by_id[uid] = reference
    if set(by_id) != seen:
        missing = sorted(seen - set(by_id))
        extra = sorted(set(by_id) - seen)
        raise HarnessError(
            "参考标签与任务不一致："
            f"missing={missing[:5]} extra={extra[:5]}"
        )
    for task in tasks:
        reference = by_id[task["audit_unit_id"]]
        if (
            reference.get("rule_id") != task["rule_id"]
            or reference.get("rule_version") != task["rule_version"]
        ):
            raise HarnessError(
                f"参考标签规则不匹配：{task['audit_unit_id']}"
            )
        if reference.get("label") not in LABELS:
            raise HarnessError(f"非法参考标签：{task['audit_unit_id']}")
        if reference.get("applicability") not in APPLICABILITY:
            raise HarnessError(f"非法参考适用性：{task['audit_unit_id']}")
    return tasks, by_id


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


class _Engine:
    """Small adapter over the bundled engine."""

    def __init__(self, mode: str) -> None:
        self.mode = mode
        module = _standalone_module()
        factory = getattr(module, "standalone_adapter", None)
        if not callable(factory):
            raise HarnessError(
                "standalone 引擎未提供 standalone_adapter()"
            )
        self._adapter = factory()

    @property
    def version(self) -> str | None:
        value = getattr(self._adapter, "version", None)
        return value if isinstance(value, str) and value else None

    def execute(
        self, task: Mapping[str, Any], input_root: Path
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        prediction, trace, _metrics = self._adapter.execute_unit(task, input_root)
        return prediction, trace

    def close(self) -> None:
        close = getattr(self._adapter, "close", None)
        if callable(close):
            close()


def run_cases(
    *,
    mode: str,
    dataset: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    references: Mapping[str, Mapping[str, Any]],
    contracts: _Contracts,
) -> tuple[list[dict[str, Any]], str | None]:
    engine = _Engine(mode)
    expected_version = engine.version
    cases: list[dict[str, Any]] = []
    try:
        for task in tasks:
            uid = task["audit_unit_id"]
            reference = references[uid]
            started = _dt.datetime.now(_dt.timezone.utc).timestamp()
            error: str | None = None
            prediction: dict[str, Any] = {}
            try:
                prediction, _trace = engine.execute(task, dataset["inputs_root"])
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
            elapsed_ms = round(
                (_dt.datetime.now(_dt.timezone.utc).timestamp() - started)
                * 1000,
                3,
            )
            issues = (
                contracts.prediction_errors(
                    prediction, task, expected_version
                )
                if prediction
                else ["execution_exception"]
            )
            protocol_valid = not issues
            execution_status = prediction.get("execution_status")
            if not protocol_valid:
                outcome = "invalid"
            elif execution_status == "error":
                outcome = "error"
            else:
                outcome = prediction.get("label")
            latency = _number(prediction.get("latency_ms"))
            if latency is None:
                latency = elapsed_ms
            correct = (
                protocol_valid
                and outcome in LABELS
                and outcome == reference.get("label")
                and prediction.get("applicability")
                == reference.get("applicability")
            )
            case = {
                "audit_unit_id": uid,
                "rule_id": task["rule_id"],
                "rule_version": task["rule_version"],
                "outcome": outcome,
                "expected_label": reference.get("label"),
                "expected_applicability": reference.get("applicability"),
                "label": prediction.get("label"),
                "applicability": prediction.get("applicability"),
                "execution_status": execution_status,
                "protocol_valid": protocol_valid,
                "protocol_issues": issues,
                "correct": bool(correct),
                "latency_ms": latency,
            }
            if error is not None:
                case["error"] = error
            cases.append(case)
    finally:
        engine.close()
    return cases, expected_version


def summarize(cases: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    total = len(cases)
    correct = sum(1 for case in cases if case.get("correct"))
    valid = sum(1 for case in cases if case.get("protocol_valid"))
    errors = sum(
        1
        for case in cases
        if case.get("execution_status") == "error"
    )
    latencies = [
        float(case["latency_ms"])
        for case in cases
        if _number(case.get("latency_ms")) is not None
    ]
    outcomes = Counter(str(case.get("outcome")) for case in cases)
    return {
        "task_count": total,
        "correct": correct,
        "accuracy": _rate(correct, total),
        "protocol_valid": valid,
        "protocol_valid_rate": _rate(valid, total),
        "execution_errors": errors,
        "execution_error_rate": _rate(errors, total),
        "p50_latency_ms": percentile(latencies, 50),
        "p95_latency_ms": percentile(latencies, 95),
        "outcome_counts": dict(sorted(outcomes.items())),
    }


# ---------------------------------------------------------------------------
# Gates and baseline comparison
# ---------------------------------------------------------------------------


DEFAULT_GATES = {
    "min_accuracy": 1.0,
    "min_protocol_valid_rate": 1.0,
    "max_exec_error_rate": 0.0,
    "max_p95_ms": None,
}

POLICY_KEYS = {
    "mode",
    "dataset_dir",
    "references",
    "limit",
    "min_accuracy",
    "min_protocol_valid_rate",
    "max_exec_error_rate",
    "max_p95_ms",
    "baseline_report",
    "json_out",
}


def load_policy(path: str | Path) -> dict[str, Any]:
    target = Path(path).expanduser()
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HarnessError(f"无法读取门禁策略：{target}") from exc
    if not isinstance(payload, dict):
        raise HarnessError("门禁策略必须是 JSON 对象")
    unknown = sorted(set(payload) - POLICY_KEYS)
    if unknown:
        raise HarnessError(f"门禁策略包含未知字段：{unknown}")
    return payload


def _gate(
    name: str,
    metric: str,
    actual: float | None,
    threshold: float,
    *,
    minimum: bool,
) -> dict[str, Any]:
    if actual is None:
        passed = False
    elif minimum:
        passed = actual >= threshold
    else:
        passed = actual <= threshold
    return {
        "name": name,
        "metric": metric,
        "actual": actual,
        "threshold": threshold,
        "operator": ">=" if minimum else "<=",
        "passed": bool(passed),
    }


def evaluate_gates(
    metrics: Mapping[str, Any],
    gates: Mapping[str, Any],
    regressions: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    results = [
        _gate(
            "min_accuracy",
            "accuracy",
            metrics.get("accuracy"),
            float(gates["min_accuracy"]),
            minimum=True,
        ),
        _gate(
            "min_protocol_valid_rate",
            "protocol_valid_rate",
            metrics.get("protocol_valid_rate"),
            float(gates["min_protocol_valid_rate"]),
            minimum=True,
        ),
        _gate(
            "max_exec_error_rate",
            "execution_error_rate",
            metrics.get("execution_error_rate"),
            float(gates["max_exec_error_rate"]),
            minimum=False,
        ),
    ]
    if gates.get("max_p95_ms") is not None:
        results.append(
            _gate(
                "max_p95_ms",
                "p95_latency_ms",
                metrics.get("p95_latency_ms"),
                float(gates["max_p95_ms"]),
                minimum=False,
            )
        )
    results.append(
        {
            "name": "baseline_no_new_regressions",
            "metric": "regression_count",
            "actual": len(regressions),
            "threshold": 0,
            "operator": "<=",
            "passed": not regressions,
        }
    )
    return results


def compare_baseline(
    baseline: Mapping[str, Any],
    cases: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    baseline_cases = baseline.get("cases")
    if not isinstance(baseline_cases, list):
        raise HarnessError("基线报告缺少 cases 数组")
    by_id: dict[str, Mapping[str, Any]] = {}
    for entry in baseline_cases:
        if not isinstance(entry, Mapping):
            raise HarnessError("基线报告 cases 必须是对象")
        uid = entry.get("audit_unit_id")
        if not isinstance(uid, str) or not uid:
            raise HarnessError("基线报告 case 缺少 audit_unit_id")
        by_id[uid] = entry

    regressions: list[dict[str, Any]] = []
    for case in cases:
        previous = by_id.get(case["audit_unit_id"])
        if previous is None:
            continue
        reasons: list[str] = []
        if bool(previous.get("correct")) and not case["correct"]:
            reasons.append("accuracy_regression")
        healthy = bool(previous.get("protocol_valid")) and (
            previous.get("execution_status") != "error"
        )
        degraded = (not case["protocol_valid"]) or (
            case.get("execution_status") == "error"
        )
        if healthy and degraded:
            reasons.append("protocol_or_execution_regression")
        if reasons:
            regressions.append(
                {
                    "audit_unit_id": case["audit_unit_id"],
                    "reasons": reasons,
                    "baseline": {
                        "outcome": previous.get("outcome"),
                        "correct": previous.get("correct"),
                        "protocol_valid": previous.get("protocol_valid"),
                        "execution_status": previous.get("execution_status"),
                    },
                    "current": {
                        "outcome": case.get("outcome"),
                        "correct": case.get("correct"),
                        "protocol_valid": case.get("protocol_valid"),
                        "execution_status": case.get("execution_status"),
                    },
                }
            )
    return regressions


# ---------------------------------------------------------------------------
# Report rendering
# ---------------------------------------------------------------------------


def _format_value(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.4f}"
    return str(value)


def format_table(report: Mapping[str, Any]) -> str:
    metrics = report["metrics"]
    lines = [
        "Eval Harness — mode={mode} tasks={tasks} engine={engine}".format(
            mode=report["mode"],
            tasks=metrics["task_count"],
            engine=report.get("artifact_version") or "-",
        ),
        "",
        f"{'Metric':24} {'Actual':>12} {'Threshold':>12} {'Status':>8}",
        f"{'-' * 24} {'-' * 12} {'-' * 12} {'-' * 8}",
    ]
    for gate in report["gates"]:
        threshold = f"{gate['operator']} {_format_value(gate['threshold'])}"
        lines.append(
            f"{gate['metric']:24} {_format_value(gate['actual']):>12} "
            f"{threshold:>12} {'PASS' if gate['passed'] else 'FAIL':>8}"
        )
    regressions = report.get("regressions", [])
    if regressions:
        lines.append("")
        lines.append(f"Regressions: {len(regressions)}")
        for item in regressions:
            lines.append(
                f"  - {item['audit_unit_id']} "
                f"{','.join(item['reasons'])}"
            )
    lines.append("")
    lines.append(
        "Result: {} (exit {})".format(
            "PASS" if report["passed"] else "FAIL", report["exit_code"]
        )
    )
    lines.append(f"JSON report: {report.get('json_out')}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _validate_rate(name: str, value: Any) -> float:
    number = _number(value)
    if number is None or number > 1.0:
        raise HarnessError(f"{name} 必须是 0 到 1 之间的数字")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="声明式离线评测与回归门禁",
    )
    parser.add_argument("--mode", choices=MODES, default=None)
    parser.add_argument("--dataset-dir", default=None)
    parser.add_argument("--references", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--policy", default=None, help="JSON 门禁策略文件")
    parser.add_argument("--min-accuracy", type=float, default=None)
    parser.add_argument("--min-protocol-valid-rate", type=float, default=None)
    parser.add_argument("--max-exec-error-rate", type=float, default=None)
    parser.add_argument("--max-p95-ms", type=float, default=None)
    parser.add_argument("--baseline-report", default=None)
    parser.add_argument(
        "--json-out",
        default=None,
        help="结构化 JSON 报告路径（默认 local-runs/evals/）",
    )
    return parser


def _resolve_option(
    args: argparse.Namespace,
    policy: Mapping[str, Any],
    name: str,
    default: Any,
) -> Any:
    value = getattr(args, name, None)
    if value is not None:
        return value
    if name in policy:
        return policy[name]
    return default


def run(args: argparse.Namespace) -> dict[str, Any]:
    policy: dict[str, Any] = {}
    if args.policy:
        policy = load_policy(args.policy)

    mode = _resolve_option(args, policy, "mode", "standalone")
    if mode not in MODES:
        raise HarnessError(f"不支持的模式：{mode}")

    gates = {
        "min_accuracy": _validate_rate(
            "min_accuracy",
            _resolve_option(
                args, policy, "min_accuracy", DEFAULT_GATES["min_accuracy"]
            ),
        ),
        "min_protocol_valid_rate": _validate_rate(
            "min_protocol_valid_rate",
            _resolve_option(
                args,
                policy,
                "min_protocol_valid_rate",
                DEFAULT_GATES["min_protocol_valid_rate"],
            ),
        ),
        "max_exec_error_rate": _validate_rate(
            "max_exec_error_rate",
            _resolve_option(
                args,
                policy,
                "max_exec_error_rate",
                DEFAULT_GATES["max_exec_error_rate"],
            ),
        ),
        "max_p95_ms": None,
    }
    p95 = _resolve_option(args, policy, "max_p95_ms", None)
    if p95 is not None:
        number = _number(p95)
        if number is None:
            raise HarnessError("max_p95_ms 必须是非负数字")
        gates["max_p95_ms"] = number

    limit = _resolve_option(args, policy, "limit", None)
    if limit is not None and (
        isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0
    ):
        raise HarnessError("limit 必须是正整数")

    workspace = Path(tempfile.mkdtemp(prefix="eval-harness-"))
    dataset_dir = _resolve_option(args, policy, "dataset_dir", None)
    try:
        if dataset_dir is None:
            dataset_dir = prepare_standalone_dataset(workspace)
        dataset = locate_dataset(
            dataset_dir,
            references=_resolve_option(args, policy, "references", None),
        )
        contracts = load_contracts()
        tasks, references = load_dataset(dataset, contracts, limit=limit)
        cases, artifact_version = run_cases(
            mode=mode,
            dataset=dataset,
            tasks=tasks,
            references=references,
            contracts=contracts,
        )
    finally:
        _cleanup(workspace)

    metrics = summarize(cases)

    baseline_path = _resolve_option(args, policy, "baseline_report", None)
    regressions: list[dict[str, Any]] = []
    baseline_summary: dict[str, Any] | None = None
    if baseline_path is not None:
        target = Path(baseline_path).expanduser()
        try:
            baseline = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HarnessError(f"无法读取基线报告：{target}") from exc
        if not isinstance(baseline, dict):
            raise HarnessError("基线报告必须是 JSON 对象")
        regressions = compare_baseline(baseline, cases)
        baseline_summary = {
            "path": str(target.resolve()),
            "mode": baseline.get("mode"),
            "accuracy": (baseline.get("metrics") or {}).get("accuracy"),
        }

    gate_results = evaluate_gates(metrics, gates, regressions)
    passed = all(item["passed"] for item in gate_results)
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": utc_now(),
        "mode": mode,
        "artifact_version": artifact_version,
        "dataset": {
            "root": str(dataset["root"]),
            "tasks": str(dataset["tasks_path"]),
            "references": str(dataset["references_path"]),
            "task_count": metrics["task_count"],
            "limit": limit,
        },
        "gate_policy": {
            key: value for key, value in gates.items() if value is not None
        },
        "metrics": metrics,
        "baseline": baseline_summary,
        "regressions": regressions,
        "gates": gate_results,
        "passed": passed,
        "exit_code": 0 if passed else 1,
        "cases": cases,
    }

    json_out = _resolve_option(args, policy, "json_out", None)
    if json_out is None:
        json_out = DEFAULT_JSON_DIR / f"eval-{mode}.json"
    report["json_out"] = str(Path(json_out).expanduser())
    write_json(report["json_out"], report)
    return report


def _cleanup(workspace: Path) -> None:
    import shutil

    shutil.rmtree(workspace, ignore_errors=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        report = run(args)
    except HarnessError as exc:
        print(f"eval_harness: {exc}", file=sys.stderr)
        return 2
    print(format_table(report))
    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
