"""Tests for conservative OCR evidence grounding refinement."""

from __future__ import annotations

from pathlib import Path

import pytest

from service.ocr_engine import OCRLine, OCRRead, OCRUnavailableError, _kernel_module
from service.ocr_grounding import refine_prediction_evidence

contracts = _kernel_module("protocol.contracts")


def make_task(material_ids: list[str] | None = None) -> dict:
    material_ids = material_ids or ["m1"]
    return {
        "audit_unit_id": "unit-ocr-grounding",
        "sample_id": "sample-ocr-grounding",
        "rule_id": "COMM-CERT-VALIDITY",
        "rule_version": "1.0",
        "review_date": "2026-01-01",
        "metadata": {},
        "materials": [
            {
                "material_id": material_id,
                "role": "certificate_pages",
                "relative_path": f"materials/{material_id}.png",
                "media_type": "image/png",
                "page_index": 1,
            }
            for material_id in material_ids
        ],
    }


def make_prediction(task: dict, evidence: list[dict]) -> dict:
    return {
        "audit_unit_id": task["audit_unit_id"],
        "rule_id": task["rule_id"],
        "rule_version": task["rule_version"],
        "execution_status": "completed",
        "label": "pass",
        "applicability": "applicable",
        "reason_code": "ok",
        "reason": "证据充分。",
        "evidence": evidence,
        "artifact_version": "3.0",
        "trace_id": "trace-ocr-grounding",
        "latency_ms": 1.0,
        "cost_units": None,
    }


def make_line(text: str, bbox: list[float], score: float = 0.99) -> OCRLine:
    return OCRLine(raw_text=text, text_nfkc=text, bbox=bbox, score=score)


class StubEngine:
    """Returns pre-baked lines; records page reads to prove memoization."""

    def __init__(self, lines: list[OCRLine], *, error: Exception | None = None) -> None:
        self.lines = lines
        self.error = error
        self.calls: list[tuple[str, int]] = []

    def from_material(self, input_root: Path | str, material: dict) -> OCRRead:
        self.calls.append((material["material_id"], material["page_index"]))
        if self.error is not None:
            raise self.error
        return OCRRead(lines=tuple(self.lines), cache_hit=False, image_sha256="stub")


def refine(task, prediction, engine, trace=None, min_confidence=0.85):
    trace = {} if trace is None else trace
    result = refine_prediction_evidence(
        task,
        Path("/tmp/does-not-matter"),
        prediction,
        trace,
        engine,
        min_confidence,
    )
    return result, trace


def test_offset_vlm_bbox_is_snapped_to_the_ocr_line() -> None:
    task = make_task()
    truth = [0.24, 0.40, 0.44, 0.46]
    raw = [0.10, 0.10, 0.20, 0.15]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "签发日：2029-01-01",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine([make_line("签发日：2029-01-01", truth)])

    result, trace = refine(task, prediction, engine)

    assert result is not prediction
    assert contracts.prediction_errors(result, task) == []
    refined_bbox = result["evidence"][0]["bbox"]
    assert refined_bbox == truth
    assert contracts.iou(refined_bbox, truth) == pytest.approx(1.0)
    # The public evidence contract stays clean: refinement metadata goes to trace.
    assert set(result["evidence"][0]) == {"material_id", "page_index", "fact", "bbox"}
    summary = trace["ocr_grounding"]
    assert summary["refined_count"] == 1
    assert summary["kept_raw_count"] == 0
    assert summary["applied"] is True
    detail = summary["details"][0]
    assert detail["bbox_source"] == "ocr"
    assert detail["raw_vlm_bbox"] == raw
    assert detail["matched_text"] == "签发日：2029-01-01"


def test_multiple_candidates_choose_the_nearest_to_the_raw_box() -> None:
    task = make_task()
    raw = [0.10, 0.10, 0.20, 0.15]
    near = [0.10, 0.10, 0.22, 0.16]
    far = [0.70, 0.70, 0.82, 0.76]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "2029-01-01",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine(
        [
            make_line("2029-01-01", far),
            make_line("2029-01-01", near),
        ]
    )

    result, trace = refine(task, prediction, engine)

    assert result["evidence"][0]["bbox"] == near
    assert trace["ocr_grounding"]["details"][0]["bbox_source"] == "ocr"


def test_non_text_evidence_keeps_the_raw_box_without_running_ocr() -> None:
    task = make_task()
    raw = [0.30, 0.30, 0.45, 0.40]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "型号区域有可见遮挡。",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine([make_line("型号：EDU-753", [0.30, 0.30, 0.45, 0.40])])

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    assert engine.calls == []
    summary = trace["ocr_grounding"]
    assert summary["refined_count"] == 0
    assert summary["kept_raw_count"] == 1
    assert summary["details"][0]["bbox_source"] == "raw_vlm"
    assert summary["details"][0]["reason"] == "non_text_evidence"


def test_low_confidence_lines_are_never_used() -> None:
    task = make_task()
    raw = [0.09, 0.19, 0.29, 0.25]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "签发日：2029-01-01",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine([make_line("签发日：2029-01-01", [0.24, 0.40, 0.44, 0.46], 0.80)])

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    summary = trace["ocr_grounding"]
    assert summary["refined_count"] == 0
    assert summary["details"][0]["reason"] == "no_text_candidates"


def test_quoted_fragment_matches_the_ocr_line() -> None:
    task = make_task()
    truth = [0.09, 0.21, 0.18, 0.25]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "可读原文“保持干燥”。",
                "bbox": [0.08, 0.20, 0.19, 0.26],
            }
        ],
    )
    engine = StubEngine([make_line("保持干燥", truth)])

    result, _trace = refine(task, prediction, engine)

    assert result["evidence"][0]["bbox"] == truth


def test_unique_value_token_can_ground_a_prose_fact() -> None:
    task = make_task()
    truth = [0.10, 0.17, 0.28, 0.22]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "外包装的型号字段为EDU-753。",
                "bbox": [0.11, 0.18, 0.27, 0.23],
            }
        ],
    )
    engine = StubEngine([make_line("型号：EDU-753", truth)])

    result, _trace = refine(task, prediction, engine)

    assert result["evidence"][0]["bbox"] == truth


def test_a_value_token_seen_twice_is_ambiguous_and_not_used() -> None:
    task = make_task()
    raw = [0.11, 0.18, 0.27, 0.23]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "外包装的型号字段为EDU-753。",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine(
        [
            make_line("型号：EDU-753", [0.10, 0.17, 0.28, 0.22]),
            make_line("批次：EDU-753", [0.50, 0.50, 0.68, 0.55]),
        ]
    )

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    assert trace["ocr_grounding"]["details"][0]["reason"] == "no_match"


def test_far_away_candidate_is_rejected() -> None:
    task = make_task()
    raw = [0.02, 0.02, 0.06, 0.05]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "2029-01-01",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine([make_line("2029-01-01", [0.80, 0.80, 0.90, 0.90])])

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    assert trace["ocr_grounding"]["details"][0]["reason"] == "too_far"


def test_contract_failure_rolls_the_whole_refinement_back() -> None:
    task = make_task()
    raw = [0.10, 0.10, 0.20, 0.15]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "签发日：2029-01-01",
                "bbox": raw,
            },
            {
                # This entry makes the prediction contract-invalid after
                # refinement has already changed the first box.
                "material_id": "m404",
                "page_index": 1,
                "fact": "型号 EDU-268",
                "bbox": [0.50, 0.50, 0.60, 0.60],
            },
        ],
    )
    engine = StubEngine([make_line("签发日：2029-01-01", [0.24, 0.40, 0.44, 0.46])])

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    assert result["evidence"][0]["bbox"] == raw
    summary = trace["ocr_grounding"]
    assert summary["rolled_back"] is True
    assert summary["rollback_reason"] == "prediction_contract"
    assert "evidence_material_page_not_in_input" in summary["rollback_issues"]


def test_missing_ocr_runtime_keeps_the_raw_box() -> None:
    task = make_task()
    raw = [0.10, 0.10, 0.20, 0.15]
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "签发日：2029-01-01",
                "bbox": raw,
            }
        ],
    )
    engine = StubEngine([], error=OCRUnavailableError("no runtime"))

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    summary = trace["ocr_grounding"]
    assert summary["refined_count"] == 0
    assert summary["details"][0]["reason"] == "ocr_unavailable"


def test_page_level_evidence_without_bbox_is_left_alone() -> None:
    task = make_task()
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "完整检查范围未见首页材料编号。",
            }
        ],
    )
    engine = StubEngine([])

    result, trace = refine(task, prediction, engine)

    assert result is prediction
    assert trace["ocr_grounding"]["skipped_no_bbox"] == 1
    assert engine.calls == []


def test_pages_are_read_once_per_refinement_call() -> None:
    task = make_task()
    prediction = make_prediction(
        task,
        [
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "签发日：2029-01-01",
                "bbox": [0.10, 0.10, 0.20, 0.15],
            },
            {
                "material_id": "m1",
                "page_index": 1,
                "fact": "有效起始日：2029-01-01",
                "bbox": [0.10, 0.30, 0.20, 0.35],
            },
        ],
    )
    engine = StubEngine(
        [
            make_line("签发日：2029-01-01", [0.24, 0.40, 0.44, 0.46]),
            make_line("有效起始日：2029-01-01", [0.24, 0.47, 0.44, 0.53]),
        ]
    )

    result, trace = refine(task, prediction, engine)

    assert engine.calls == [("m1", 1)]
    assert trace["ocr_grounding"]["pages_read"] == 1
    assert result["evidence"][0]["bbox"] == [0.24, 0.40, 0.44, 0.46]
    assert result["evidence"][1]["bbox"] == [0.24, 0.47, 0.44, 0.53]
