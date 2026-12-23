"""Tests for the self-contained standalone engine and the public repo export.

The standalone engine ships an original rule set and a Pillow-generated demo
dataset, so these tests need neither recordings nor any external data.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from service import kernel_env, standalone_kernel as sk
from service.config import Settings
from service.errors import AdapterError
from service.main import create_app
from service.ocr_engine import OCRLine, OCRRead, OCRUnavailableError
from service.runtime import ExecutionPolicy

REPO_ROOT = Path(__file__).resolve().parents[2]
EXPORT_SCRIPT = REPO_ROOT / "scripts" / "export_public_repo.py"
TERMINAL = {"completed", "failed", "cancelled"}


def _settings(tmp_path: Path, **overrides) -> Settings:
    values = {
        "audit_data_dir": tmp_path / "data",
        "audit_artifacts_dir": tmp_path / "artifacts",
        "audit_engine_backend": "standalone",
        "audit_mode": "standalone",
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def _task(metadata: dict, role: str = "label") -> dict:
    return {
        "audit_unit_id": "unit-1",
        "sample_id": "sample-1",
        "rule_id": "COMM-NET-WEIGHT",
        "rule_version": "1.0",
        "review_date": sk.REVIEW_DATE,
        "metadata": metadata,
        "materials": [
            {
                "material_id": "m-1",
                "role": role,
                "relative_path": "inputs/unit-1/material.png",
                "media_type": "image/png",
                "page_index": 1,
            }
        ],
    }


def _facts(payload: dict) -> dict[str, dict]:
    return {"m-1": payload}


# -- rule boundaries -------------------------------------------------------


def test_net_weight_rule_boundaries():
    task = _task({"declared_net_weight": "500 g"})
    exact = sk._evaluate_net_weight(task, _facts({"net_weight_text": "500 g"}))
    assert (exact["label"], exact["applicability"]) == ("pass", "applicable")
    assert exact["reason_code"] == "net_weight_matches"
    assert exact["evidence"] and exact["evidence"][0]["material_id"] == "m-1"

    # 1% tolerance boundary: 495 g is within, 494 g is outside.
    within = sk._evaluate_net_weight(task, _facts({"net_weight_text": "495 g"}))
    assert within["label"] == "pass"
    outside = sk._evaluate_net_weight(task, _facts({"net_weight_text": "494 g"}))
    assert outside["label"] == "reject"
    assert outside["reason_code"] == "net_weight_mismatch"

    # Missing declaration -> not applicable.
    naive = sk._evaluate_net_weight(_task({}), _facts({"net_weight_text": "500 g"}))
    assert (naive["label"], naive["applicability"]) == ("pass", "not_applicable")
    assert naive["reason_code"] == "rule_not_applicable"

    # Unparseable or missing value -> ambiguous/unknown.
    unreadable = sk._evaluate_net_weight(task, _facts({"net_weight_text": "about 500 g"}))
    assert (unreadable["label"], unreadable["applicability"]) == ("ambiguous", "unknown")
    missing = sk._evaluate_net_weight(task, _facts({}))
    assert missing["label"] == "ambiguous"

    # Mass vs volume cannot be compared directly.
    mismatch = sk._evaluate_net_weight(task, _facts({"net_weight_text": "500 ml"}))
    assert mismatch["label"] == "ambiguous"
    assert mismatch["reason_code"] == "net_weight_unit_mismatch"


def test_certificate_validity_rule_boundaries():
    task = _task({}, role="certificate")
    valid = sk._evaluate_certificate(
        task,
        _facts({"valid_from": "2025-01-01", "valid_to": "2027-01-01"}),
    )
    assert (valid["label"], valid["applicability"]) == ("pass", "applicable")
    assert valid["reason_code"] == "certificate_valid"

    # Review date equals the last valid day -> still valid.
    last_day = sk._evaluate_certificate(
        task,
        _facts({"valid_from": "2025-01-01", "valid_to": sk.REVIEW_DATE}),
    )
    assert last_day["label"] == "pass"

    expired = sk._evaluate_certificate(
        task,
        _facts({"valid_from": "2024-01-01", "valid_to": "2025-12-31"}),
    )
    assert (expired["label"], expired["applicability"]) == ("reject", "applicable")
    assert expired["reason_code"] == "certificate_expired"

    early = sk._evaluate_certificate(
        task,
        _facts({"valid_from": "2026-06-02", "valid_to": "2027-06-01"}),
    )
    assert early["label"] == "reject"
    assert early["reason_code"] == "certificate_not_yet_valid"

    unreadable = sk._evaluate_certificate(
        task,
        _facts({"valid_from": "2025-13-01", "valid_to": "2027-01-01"}),
    )
    assert (unreadable["label"], unreadable["applicability"]) == ("ambiguous", "unknown")

    naive = sk._evaluate_certificate(_task({}, role="label"), {})
    assert (naive["label"], naive["applicability"]) == ("pass", "not_applicable")


def test_model_match_rule_boundaries():
    task = _task({"declared_model": "A-100"})
    same = sk._evaluate_model(task, _facts({"model_text": "A-100"}))
    assert (same["label"], same["applicability"]) == ("pass", "applicable")
    assert same["reason_code"] == "model_matches"

    # Case and separator normalization still count as a match.
    normalized = sk._evaluate_model(task, _facts({"model_text": "a_100"}))
    assert normalized["label"] == "pass"

    other = sk._evaluate_model(task, _facts({"model_text": "B-200"}))
    assert (other["label"], other["applicability"]) == ("reject", "applicable")
    assert other["reason_code"] == "model_mismatch"

    occluded = sk._evaluate_model(task, _facts({}))
    assert (occluded["label"], occluded["applicability"]) == ("ambiguous", "unknown")

    naive = sk._evaluate_model(_task({}), _facts({"model_text": "A-100"}))
    assert (naive["label"], naive["applicability"]) == ("pass", "not_applicable")


def test_rule_catalog_is_original_and_programmatic():
    rows = sk.rule_rows()
    assert {row["rule_id"] for row in rows} == {
        "COMM-NET-WEIGHT",
        "COMM-CERT-VALIDITY",
        "COMM-MODEL-MATCH",
    }
    catalog = sk.standalone_rule_catalog()
    assert len(catalog) == 3
    assert all(item["rule_version"] == "1.0" for item in catalog)
    assert all(item["execution_path"] == "generic_model" for item in catalog)
    assert all(item["rule_text"].strip() for item in catalog)
    assert sk.is_program("COMM-NET-WEIGHT") is False


# -- dataset synthesis ------------------------------------------------------


def test_demo_dataset_is_generated_with_pillow_pngs(tmp_path):
    target = tmp_path / "dataset"
    root = sk.ensure_standalone_demo_dataset(target)
    assert root == target.resolve()
    assert (root / ".dataset-version").read_text().strip() == sk.DATASET_VERSION

    tasks = [json.loads(line) for line in (root / "tasks.jsonl").read_text().splitlines()]
    references = [
        json.loads(line) for line in (root / "references.jsonl").read_text().splitlines()
    ]
    assert len(tasks) == len(references) == len(sk.CASES) == 16
    assert {item["label"] for item in references} >= {"pass", "reject", "ambiguous"}
    assert {item["applicability"] for item in references} >= {
        "applicable",
        "not_applicable",
        "unknown",
    }
    assert {item["rule_id"] for item in tasks} == set(sk._EVALUATORS)

    for task in tasks:
        assert sk.input_errors(task) == []
        material = task["materials"][0]
        image_path = root / material["relative_path"]
        assert image_path.is_file()
        with Image.open(image_path) as image:
            assert image.format == "PNG"
            assert image.size == (960, 640)
            assert len(image.convert("RGB").getcolors(maxcolors=1_000_000) or []) > 2
        facts_path = image_path.with_name("material.facts.json")
        facts = json.loads(facts_path.read_text())
        assert set(facts) >= {"kind"}

    # Re-invocation reuses the same directory and content.
    first_digest = sk._tree_digest(root)
    assert sk.ensure_standalone_demo_dataset(target) == root
    assert sk._tree_digest(root) == first_digest


def test_demo_dataset_refuses_to_overwrite_unmarked_directory(tmp_path):
    target = tmp_path / "occupied"
    target.mkdir()
    (target / "important.txt").write_text("keep me")
    with pytest.raises(AdapterError) as excinfo:
        sk.ensure_standalone_demo_dataset(target)
    assert excinfo.value.code == "dataset_conflict"
    assert (target / "important.txt").read_text() == "keep me"


# -- backend selection ------------------------------------------------------


def test_backend_selection_supports_standalone_and_auto_fallback(monkeypatch):
    standalone_settings = SimpleNamespace(audit_engine_backend="standalone")
    assert kernel_env.engine_backend(standalone_settings) == "standalone"
    assert kernel_env.is_standalone(standalone_settings) is True

    auto_settings = SimpleNamespace(audit_engine_backend="auto")
    monkeypatch.setattr(kernel_env, "kernel_available", lambda: False)
    assert kernel_env.is_standalone(auto_settings) is True
    monkeypatch.setattr(kernel_env, "kernel_available", lambda: True)
    assert kernel_env.is_standalone(auto_settings) is False

    bad_settings = SimpleNamespace(audit_engine_backend="nonsense")
    assert kernel_env.engine_backend(bad_settings) == "auto"
    monkeypatch.setattr(kernel_env, "kernel_available", lambda: False)
    assert kernel_env.is_standalone(bad_settings) is True
    monkeypatch.setattr(kernel_env, "kernel_available", lambda: True)
    assert kernel_env.is_standalone(bad_settings) is False


def test_engine_state_writes_only_to_the_standalone_artifact_root(tmp_path):
    state = sk.engine_state(tmp_path / "artifacts")
    assert state["problems"] == []
    assert state["active_artifact_sha256"]
    assert state["loaded_engine"] == "sha256:" + state["active_artifact_sha256"]
    assert (tmp_path / "artifacts" / "engine" / "kernel.json").is_file()
    assert (tmp_path / "artifacts" / "artifact_manifest.json").is_file()


# -- adapter and runtime contract ------------------------------------------


def test_standalone_adapter_emits_protocol_valid_prediction_trace_and_runtime(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    adapter = sk.standalone_adapter(tmp_path / "artifacts")
    tasks = sk.read_rows(dataset / "tasks.jsonl")
    references = {
        row["audit_unit_id"]: row for row in sk.read_rows(dataset / "references.jsonl")
    }
    for task in tasks:
        prediction, trace, metrics = adapter.execute_unit(task, dataset)
        assert sk.prediction_errors(prediction, task, adapter.version) == []
        assert prediction["execution_status"] == "completed"
        assert prediction["label"] == references[task["audit_unit_id"]]["label"]
        assert prediction["applicability"] == references[task["audit_unit_id"]]["applicability"]
        assert prediction["artifact_version"] == adapter.version
        assert prediction["trace_id"] == trace["trace_id"]
        assert trace["mode"] == "standalone"
        assert trace["model"] == adapter.model
        assert trace["route"] == "standalone_rules"
        assert trace["runtime_events"], "runtime events must be attached to the trace"
        assert isinstance(trace["guardrails"], dict)
        assert [step["step"] for step in metrics["steps"]] == list(sk.STEP_NAMES)
        assert all(step["status"] == "completed" for step in metrics["steps"])
        assert metrics["execution_status"] == "completed"
        assert metrics["call_count"] == 1
        assert metrics["retry_count"] == 0
        assert metrics["total_tokens"] > 0
        assert metrics["artifact_version"] == adapter.version


def test_standalone_adapter_returns_a_log_safe_error_result(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    adapter = sk.standalone_adapter(tmp_path / "artifacts")
    task = sk.read_rows(dataset / "tasks.jsonl")[0]
    broken = dict(task)
    broken["materials"] = [dict(task["materials"][0], relative_path="missing.png")]
    prediction, trace, metrics = adapter.execute_unit(broken, dataset)
    assert prediction["execution_status"] == "error"
    assert prediction["label"] is None
    assert prediction["error_code"] == "material_unavailable"
    assert trace["execution_status"] == "error"
    assert trace["runtime_events"]
    assert metrics["execution_status"] == "error"
    assert any(step["status"] == "error" for step in metrics["steps"])


# -- HTTP application in standalone mode -----------------------------------


def test_standalone_app_runs_demo_eval_and_release_flow(tmp_path):
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        health = client.get("/api/v1/health")
        assert health.status_code == 200
        body = health.json()
        assert body["status"] == "ok", body
        assert body["mode"] == "standalone"
        assert body["loaded_engine"].startswith("sha256:")
        assert body["protocol_version"] == sk.PROTOCOL_VERSION

        rules = client.get("/api/v1/rules").json()
        assert rules["count"] == 3
        assert {rule["rule_id"] for rule in rules["rules"]} == set(sk._EVALUATORS)

        created = client.post("/api/v1/batches/preset", json={"preset": "standalone-demo"})
        assert created.status_code == 202, created.text
        batch_id = created.json()["batch_id"]
        assert created.json()["total_jobs"] == 16

        detail: dict = {}
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            detail = client.get(f"/api/v1/batches/{batch_id}").json()
            counts = detail["counts"]
            if counts["completed"] + counts["failed"] + counts["cancelled"] == counts["total"]:
                break
            time.sleep(0.05)
        assert detail["counts"]["completed"] == 16, detail
        assert detail["counts"]["failed"] == 0

        jobs = detail["jobs"]
        assert {job["execution_status"] for job in jobs} == {"completed"}
        first = jobs[0]
        task = next(
            task
            for task in sk.read_rows(settings.audit_data_dir / "standalone-dataset" / "tasks.jsonl")
            if task["audit_unit_id"] == first["audit_unit_id"]
        )
        material_id = task["materials"][0]["material_id"]
        material = client.get(f"/api/v1/materials/{first['job_id']}/{material_id}")
        assert material.status_code == 200
        assert material.headers["content-type"].startswith("image/png")
        assert material.content.startswith(b"\x89PNG")

        job_detail = client.get(f"/api/v1/jobs/{first['job_id']}").json()
        assert job_detail["prediction"]["execution_status"] == "completed"
        assert job_detail["prediction"]["trace_id"]

        evaluated = client.post("/api/v1/evals", json={"batch_id": batch_id})
        assert evaluated.status_code == 200, evaluated.text
        plugins = {item["plugin_id"]: item for item in evaluated.json()["plugins"]}
        assert set(plugins) == {"conclusion", "evidence"}
        assert plugins["conclusion"]["status"] == "completed"
        assert plugins["conclusion"]["metrics"]["accuracy"] == 1.0
        assert plugins["evidence"]["status"] == "completed"

        feedback = client.post(
            "/api/v1/feedback",
            json={
                "batch_id": batch_id,
                "items": [
                    {
                        "audit_unit_id": first["audit_unit_id"],
                        "teacher_proposal": "pass",
                        "teacher_source": "reviewer",
                    }
                ],
            },
        )
        assert feedback.status_code == 200, feedback.text
        candidate_id = feedback.json()["candidate_id"]
        assert candidate_id

        activated = client.post(
            "/api/v1/releases/activate", json={"candidate_id": candidate_id}
        )
        assert activated.status_code == 200, activated.text
        assert activated.json()["promotion_eligible"] is True
        assert activated.json()["active"]["candidate_id"] == candidate_id
        assert activated.json()["probe"]["before"] == activated.json()["probe"]["after"]
        active_version = app.state.adapter.version
        assert app.state.db.get_release_pointer().active_sha256 == active_version

        from service.worker import idempotency_key

        after_activate = client.post(
            "/api/v1/batches/preset", json={"preset": "standalone-demo"}
        )
        assert after_activate.status_code == 202, after_activate.text
        batch_v2 = after_activate.json()["batch_id"]
        _wait_batch_complete(client, batch_v2)
        detail_v2 = client.get(f"/api/v1/batches/{batch_v2}").json()
        assert detail_v2["artifact_sha256"] == active_version
        job_v2 = app.state.db.get_job(f"{batch_v2}-0001")
        assert job_v2.artifact_sha256 == active_version
        assert job_v2.idempotency_key == idempotency_key(
            job_v2.task_json,
            input_root=Path(app.state.db.get_batch(batch_v2).input_root),
            artifact_sha256=active_version,
            mode=app.state.adapter.mode,
        )

        rolled = client.post("/api/v1/releases/rollback")
        assert rolled.status_code == 200, rolled.text
        assert rolled.json()["active"]["candidate_id"] is None
        assert rolled.json()["probe"]["match"] is True
        baseline_version = app.state.adapter.version
        assert baseline_version != active_version
        assert app.state.db.get_release_pointer().active_sha256 == baseline_version
        after_rollback = client.post(
            "/api/v1/batches/preset", json={"preset": "standalone-demo"}
        )
        assert after_rollback.status_code == 202, after_rollback.text
        batch_v1 = after_rollback.json()["batch_id"]
        _wait_batch_complete(client, batch_v1)
        detail_v1 = client.get(f"/api/v1/batches/{batch_v1}").json()
        assert detail_v1["artifact_sha256"] == baseline_version
        job_v1 = app.state.db.get_job(f"{batch_v1}-0001")
        assert job_v1.status == "completed"
        assert job_v1.artifact_sha256 == baseline_version
        assert job_v1.idempotency_key == idempotency_key(
            job_v1.task_json,
            input_root=Path(app.state.db.get_batch(batch_v1).input_root),
            artifact_sha256=baseline_version,
            mode=app.state.adapter.mode,
        )
        events = client.get("/api/v1/releases").json()["events"]
        assert len(events) >= 2



# -- guarded model extraction, OCR fast path and grounding ------------------


class FakeOCREngine:
    def __init__(self, lines=(), *, error=None):
        self.lines = tuple(lines)
        self.error = error
        self.calls: list[tuple[object, object]] = []

    def from_material(self, input_root, material):
        self.calls.append((material.get("material_id"), material.get("page_index")))
        if self.error is not None:
            raise self.error
        return OCRRead(lines=self.lines, cache_hit=False, image_sha256="0" * 64)


def ocr_line(text: str, bbox: list[float], score: float = 0.99) -> OCRLine:
    return OCRLine(raw_text=text, text_nfkc=text, bbox=bbox, score=score)


def dataset_task(root: Path, uid: str) -> dict:
    return next(
        row for row in sk.read_rows(root / "tasks.jsonl") if row["audit_unit_id"] == uid
    )


def model_settings(**overrides) -> SimpleNamespace:
    values = {
        "audit_backoff_base_seconds": 0.1,
        "audit_backoff_max_seconds": 0.25,
        "audit_circuit_failure_threshold": 2,
        "audit_circuit_cooldown_seconds": 30.0,
        "audit_live_max_retries": 2,
        "audit_ocr_grounding": False,
        "audit_ocr_fast_path": False,
        "audit_ocr_min_confidence": 0.85,
        "audit_ocr_fast_min_confidence": 0.90,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_standalone_adapter_reads_resilience_settings_and_retries_with_backoff(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")
    attempts: list[int] = []
    sleeps: list[float] = []

    def flaky_extractor(task_arg, root):
        attempts.append(len(attempts) + 1)
        if len(attempts) < 3:
            raise sk.StandaloneTransientError("transient upstream failure")
        return sk._local_facts_extractor(task_arg, root)

    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(),
        sleep=sleeps.append,
        model_extractor=flaky_extractor,
    )
    assert adapter.circuit_breaker.failure_threshold == 2
    assert adapter.circuit_breaker.cooldown_seconds == 30.0
    assert adapter.backoff_base_seconds == 0.1
    assert adapter.backoff_max_seconds == 0.25
    assert adapter.max_retries == 2

    prediction, trace, metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "completed"
    assert prediction["label"] == "pass"
    assert attempts == [1, 2, 3]
    assert sleeps == [0.1, 0.2]
    assert trace["retry_count"] == 2
    assert trace["call_count"] == 3
    assert [call["status"] for call in trace["calls"]] == [
        "error",
        "error",
        "completed",
    ]
    assert trace["guardrails"]["vlm_calls"] == {"used": 3, "limit": 3}
    assert trace["guardrails"]["tokens"]["used"] > 0
    assert adapter.circuit_breaker.state == "closed"
    assert adapter.circuit_breaker.failures == 0
    assert metrics["retry_count"] == 2
    adapter.close()


def test_standalone_circuit_breaker_opens_fast_fails_and_recovers_half_open(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")
    now = [100.0]
    state = {"fail": True, "calls": 0}

    def controlled_extractor(task_arg, root):
        state["calls"] += 1
        if state["fail"]:
            raise sk.StandaloneTransientError("upstream unavailable")
        return sk._local_facts_extractor(task_arg, root)

    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(
            audit_live_max_retries=0,
            audit_backoff_base_seconds=0.0,
            audit_backoff_max_seconds=0.0,
            audit_circuit_failure_threshold=2,
            audit_circuit_cooldown_seconds=30.0,
        ),
        clock=lambda: now[0],
        sleep=lambda _delay: None,
        model_extractor=controlled_extractor,
    )

    first, _, _ = adapter.execute_unit(task, dataset)
    second, _, _ = adapter.execute_unit(task, dataset)
    assert first["execution_status"] == "error"
    assert first["error_code"] == "model_extraction_failed"
    assert second["error_code"] == "model_extraction_failed"
    assert adapter.circuit_breaker.state == "open"

    blocked, blocked_trace, _ = adapter.execute_unit(task, dataset)
    assert blocked["execution_status"] == "error"
    assert blocked["label"] is None
    assert blocked["error_code"] == "model_circuit_open"
    assert blocked_trace["calls"] == []
    assert state["calls"] == 2

    now[0] += 30.0
    state["fail"] = False
    recovered, recovered_trace, metrics = adapter.execute_unit(task, dataset)
    assert recovered["execution_status"] == "completed"
    assert recovered["label"] == "pass"
    assert recovered_trace["retry_count"] == 0
    assert metrics["call_count"] == 1
    assert adapter.circuit_breaker.state == "closed"
    adapter.close()


def test_standalone_model_extraction_trips_vlm_call_guardrail(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")
    attempts: list[int] = []
    sleeps: list[float] = []

    def always_transient(_task, _root):
        attempts.append(len(attempts) + 1)
        raise sk.StandaloneTransientError("still failing")

    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(
            audit_backoff_base_seconds=0.0, audit_backoff_max_seconds=0.0
        ),
        sleep=sleeps.append,
        execution_policy=ExecutionPolicy(max_vlm_calls=1),
        model_extractor=always_transient,
    )

    prediction, trace, _metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "error"
    assert prediction["label"] is None
    assert prediction["error_code"] == "guardrail_tripped"
    assert trace["guardrails"]["tripped"] == "max_vlm_calls"
    assert trace["guardrails"]["vlm_calls"] == {"used": 1, "limit": 1}
    assert trace["error_detail"]["guardrail"] == "max_vlm_calls"
    assert attempts == [1]
    assert sleeps == []
    adapter.close()


def test_standalone_model_extraction_trips_token_budget_guardrail(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")

    def expensive_extractor(task_arg, root):
        facts, _usage = sk._local_facts_extractor(task_arg, root)
        return facts, {
            "prompt_tokens": 40,
            "completion_tokens": 40,
            "total_tokens": 80,
        }

    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(audit_live_max_retries=0),
        execution_policy=ExecutionPolicy(max_tokens_per_job=10),
        model_extractor=expensive_extractor,
    )

    prediction, trace, _metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "error"
    assert prediction["label"] is None
    assert prediction["error_code"] == "guardrail_tripped"
    assert trace["guardrails"]["tripped"] == "max_tokens_per_job"
    assert trace["guardrails"]["tokens"] == {"used": 80, "limit": 10}
    assert trace["error_detail"]["guardrail"] == "max_tokens_per_job"
    adapter.close()


@pytest.mark.parametrize(
    "uid,lines",
    [
        ("comm-net-001", [ocr_line("Net content: 500 g", [0.1, 0.2, 0.4, 0.3])]),
        (
            "comm-cert-001",
            [
                ocr_line("Valid from: 2025-01-01", [0.1, 0.2, 0.4, 0.3]),
                ocr_line("Valid to: 2027-01-01", [0.1, 0.35, 0.4, 0.45]),
            ],
        ),
        ("comm-model-001", [ocr_line("Model: A-100", [0.1, 0.2, 0.4, 0.3])]),
    ],
)
def test_standalone_ocr_fast_path_hits_all_three_original_rules(tmp_path, uid, lines):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, uid)
    fake = FakeOCREngine(lines)
    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(
            audit_ocr_fast_path=True, audit_ocr_fast_min_confidence=0.90
        ),
        ocr_engine=fake,
    )

    prediction, trace, metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "completed"
    assert prediction["label"] == "pass"
    assert sk.prediction_errors(prediction, task, adapter.version) == []
    assert trace["route"] == "ocr_fast_path"
    assert trace["fallback_reason"] is None
    assert trace["model"] == "local-ocr"
    assert trace["call_count"] == 0
    assert trace["ocr_line_count"] == len(lines)
    assert trace["ocr_cache_hit"] is False
    assert trace["ocr_latency_ms"] >= 0
    assert trace["bbox_refined_count"] == 0
    assert trace["retry_count"] == 0
    assert metrics["call_count"] == 0
    assert metrics["route"] == "ocr_fast_path"
    assert fake.calls
    events = {
        (event["kind"], event.get("tool"), event.get("status"))
        for event in trace["runtime_events"]
    }
    assert ("tool_completed", "ocr_extract", "completed") in events
    assert ("tool_completed", "rule_fast_eval", "completed") in events
    assert ("tool_skipped", "extract_material_facts", "skipped") in events
    assert ("tool_skipped", "ocr_grounding", "skipped") in events
    adapter.close()


@pytest.mark.parametrize(
    "error,expected_reason",
    [
        (None, "low_confidence"),
        (OCRUnavailableError("rapidocr missing"), "ocr_unavailable"),
    ],
)
def test_standalone_ocr_fast_path_degrades_safely_on_low_confidence_or_missing_ocr(
    tmp_path, error, expected_reason
):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")
    lines = (
        [ocr_line("Net content: 500 g", [0.1, 0.2, 0.4, 0.3], 0.50)]
        if error is None
        else []
    )
    fake = FakeOCREngine(lines, error=error)
    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(
            audit_ocr_fast_path=True, audit_ocr_fast_min_confidence=0.90
        ),
        ocr_engine=fake,
    )

    prediction, trace, metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "completed"
    assert prediction["label"] == "pass"
    assert trace["route"] == "vlm_slow_path"
    assert trace["fallback_reason"] == expected_reason
    assert trace["call_count"] == 1
    assert metrics["call_count"] == 1
    assert trace["ocr_latency_ms"] >= 0
    events = {
        (event["kind"], event.get("tool"))
        for event in trace["runtime_events"]
    }
    assert ("tool_completed", "extract_material_facts") in events
    assert ("tool_completed", "evaluate_rule") in events
    adapter.close()


def test_standalone_ocr_grounding_refines_evidence_and_exposes_route_fields(tmp_path):
    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    task = dataset_task(dataset, "comm-net-001")
    truth = [0.10, 0.14, 0.40, 0.22]
    fake = FakeOCREngine([ocr_line("Net content: 500 g", truth, 0.99)])
    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=model_settings(audit_ocr_grounding=True),
        ocr_engine=fake,
    )

    prediction, trace, metrics = adapter.execute_unit(task, dataset)

    assert prediction["execution_status"] == "completed"
    assert prediction["label"] == "pass"
    assert prediction["evidence"][0]["bbox"] == truth
    assert trace["route"] == "standalone_rules"
    assert trace["fallback_reason"] is None
    assert trace["bbox_refined_count"] == 1
    assert trace["ocr_cache_hit"] is False
    assert isinstance(trace["ocr_latency_ms"], (int, float))
    assert trace["retry_count"] == 0
    summary = trace["ocr_grounding"]
    assert summary["applied"] is True
    assert summary["refined_count"] == 1
    assert summary["details"][0]["bbox_source"] == "ocr"
    assert summary["details"][0]["raw_vlm_bbox"] == [0.05, 0.05, 0.55, 0.12]
    for field in (
        "route",
        "fallback_reason",
        "ocr_latency_ms",
        "ocr_cache_hit",
        "bbox_refined_count",
        "retry_count",
    ):
        assert field in trace
    assert metrics["bbox_refined_count"] == 1
    assert fake.calls
    adapter.close()


def _wait_batch_complete(client, batch_id: str) -> dict:
    deadline = time.monotonic() + 30.0
    detail: dict = {}
    while time.monotonic() < deadline:
        detail = client.get(f"/api/v1/batches/{batch_id}").json()
        counts = detail["counts"]
        if counts["completed"] + counts["failed"] + counts["cancelled"] == counts["total"]:
            return detail
        time.sleep(0.05)
    raise AssertionError(f"batch did not finish: {detail}")


def test_standalone_release_switch_blocks_concurrent_batch_intake(tmp_path, monkeypatch):
    from service.governance import build_governance

    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        created = client.post("/api/v1/batches/preset", json={"preset": "standalone-demo"})
        assert created.status_code == 202, created.text
        batch_id = created.json()["batch_id"]
        detail = _wait_batch_complete(client, batch_id)
        first_job = detail["jobs"][0]
        feedback = client.post(
            "/api/v1/feedback",
            json={
                "batch_id": batch_id,
                "items": [
                    {
                        "audit_unit_id": first_job["audit_unit_id"],
                        "teacher_proposal": "pass",
                        "teacher_source": "reviewer",
                    }
                ],
            },
        )
        assert feedback.status_code == 200, feedback.text
        candidate_id = feedback.json()["candidate_id"]

        governance = build_governance(app)
        entered = threading.Event()
        release = threading.Event()
        original_gate = governance._gate

        def blocking_gate(candidate_arg, candidate_build):
            entered.set()
            assert release.wait(5)
            return original_gate(candidate_arg, candidate_build)

        monkeypatch.setattr(governance, "_gate", blocking_gate)
        outcome: dict = {}

        def run_activate():
            try:
                outcome["activate"] = governance.activate(candidate_id)
            except BaseException as exc:  # pragma: no cover - asserted below
                outcome["activate_error"] = exc

        worker = threading.Thread(target=run_activate, daemon=True)
        worker.start()
        assert entered.wait(5)
        assert app.state.release_guard.switching is True

        blocked = client.post("/api/v1/batches/preset", json={"preset": "standalone-demo"})
        assert blocked.status_code == 409
        assert blocked.json()["error"]["code"] == "release_in_progress"
        release.set()
        worker.join(10)
        assert "activate" in outcome, outcome
        assert outcome["activate"]["action"] == "activate"

        entered.clear()
        release.clear()
        original_switch = governance._switch_runtime

        def blocking_switch(build):
            entered.set()
            assert release.wait(5)
            return original_switch(build)

        monkeypatch.setattr(governance, "_switch_runtime", blocking_switch)

        def run_rollback():
            try:
                outcome["rollback"] = governance.rollback()
            except BaseException as exc:  # pragma: no cover - asserted below
                outcome["rollback_error"] = exc

        worker2 = threading.Thread(target=run_rollback, daemon=True)
        worker2.start()
        assert entered.wait(5)
        assert app.state.release_guard.switching is True

        blocked_rollback = client.post(
            "/api/v1/batches/preset", json={"preset": "standalone-demo"}
        )
        assert blocked_rollback.status_code == 409
        assert blocked_rollback.json()["error"]["code"] == "release_in_progress"
        release.set()
        worker2.join(10)
        assert "rollback" in outcome, outcome
        assert outcome["rollback"]["action"] == "rollback"
        assert app.state.release_guard.switching is False

        accepted = client.post("/api/v1/batches/preset", json={"preset": "standalone-demo"})
        assert accepted.status_code == 202, accepted.text

# -- public repository export ----------------------------------------------


@pytest.mark.skipif(not EXPORT_SCRIPT.is_file(), reason="exporter only ships in the source tree")
def test_export_scanner_detects_forbidden_paths_and_secrets(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location("export_public_repo", EXPORT_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    clean = tmp_path / "clean"
    clean.mkdir()
    (clean / "readme.md").write_text("A clean original repository.\n")
    assert module.scan_tree(clean) == []

    dirty = tmp_path / "dirty"
    dirty.mkdir()
    blocked_path = "from " + "auditor" + " import thing"
    fixture_word = "fixture" + "-001"
    secret = "sk-" + "A" * 32
    private_key = "-----BEGIN " + "RSA PRIVATE KEY-----"
    (dirty / "module.py").write_text(
        "\n".join([blocked_path, fixture_word, secret, private_key]) + "\n"
    )
    findings = module.scan_tree(dirty)
    kinds = {item.kind for item in findings}
    assert "restricted-reference" in kinds
    assert "dataset-marker" in kinds
    assert "secret" in kinds
    rendered = module.format_findings(findings)
    assert secret not in rendered
    assert "RSA PRIVATE KEY" not in rendered


@pytest.mark.skipif(not EXPORT_SCRIPT.is_file(), reason="exporter only ships in the source tree")
def test_public_export_excludes_restricted_material(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location("export_public_repo", EXPORT_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    out = tmp_path / "public"
    summary = module.export_public_repo(REPO_ROOT, out)
    assert (out / "LICENSE").is_file()
    assert (out / "README.md").is_file()
    assert (out / ".env.example").is_file()
    names = {path.name for path in out.rglob("*")}
    assert "auditor" not in {part for path in out.rglob("*") for part in path.parts}
    assert ".env" not in names
    assert "local-runs" not in {part for path in out.rglob("*") for part in path.parts}
    assert "export_public_repo.py" not in names
    assert module.scan_tree(out) == []
    manifest = json.loads((out / ".public-export.json").read_text())
    assert manifest["files"] == summary["files"]
    assert manifest["digest"]
