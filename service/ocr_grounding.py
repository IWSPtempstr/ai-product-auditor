"""Evidence grounding refinement: snap VLM text boxes onto real OCR pixels.

The VLM names the right fact but its normalized ``bbox`` is regularly a few
pixels (sometimes a whole caption) off. PP-OCRv4 gives exact line boxes, so for
*text* evidence we re-anchor the box on the OCR line the fact refers to.

Safety rules (deliberately conservative — a wrong box is worse than a loose
one):

* only completed predictions, only evidence that already carries a ``bbox``;
* non-text visual evidence (matrix cells, connectors, occluded/blank patches,
  borders, unreadable/absent fields) is never touched;
* only OCR lines at or above ``min_confidence`` are candidates;
* the fact must match exactly, match after stripping a ``字段：`` prefix, match
  a quoted fragment, or contain a *unique* short value token (``EDU-753``,
  ``2029-01-01``); weak matches stay on the raw VLM box;
* multiple candidates are disambiguated by distance to the raw VLM box center,
  and equidistant candidates are treated as ambiguous;
* the refined prediction must still pass ``prediction_errors()``; otherwise the
  whole refinement is rolled back to the original prediction.

``raw_vlm_bbox`` / ``bbox_source`` are written to ``trace["ocr_grounding"]``,
never into prediction evidence: the public contract only allows the keys
``material_id / page_index / fact / bbox / rule_quote`` there.
"""

from __future__ import annotations

import math
import re
import time
import unicodedata
from collections.abc import Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any

from service.ocr_engine import (
    LocalOCREngine,
    OCRLine,
    OCRRead,
    OCRUnavailableError,
    _kernel_module,
)

# Evidence that describes a visual condition rather than a readable field.
NON_TEXT_MARKERS = (
    "矩阵",
    "黑点",
    "空白",
    "斜纹",
    "遮挡",
    "连接",
    "边框",
    "四边",
    "网格",
    "条纹",
    "反光",
    "污渍",
    "仅能定位至源页",
)
# Evidence that reports the absence/unreadability of text: OCR must not
# "find" something the VLM declared missing.
ABSENCE_MARKERS = (
    "未见",
    "不可读",
    "不可确认",
    "无法确认",
    "无法读取",
    "缺失",
    "未读到",
    "未识别",
)

MIN_EXACT_CHARS = 2
MIN_CONTAIN_CHARS = 4
MIN_TOKEN_CHARS = 3
# Half-page center distance: anything farther is far more likely another
# occurrence than a box the VLM merely misplaced.
MAX_CENTER_DISTANCE = 0.5
# Two candidates this close to the raw box center are treated as ambiguous.
DISTANCE_EPSILON = 1e-6

_VALUE_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/%+\-]*[A-Za-z0-9%]")
_QUOTED = re.compile(r"[“\"'‘]([^“”\"'‘’]{2,40})[”\"'’]")
_WHITESPACE = re.compile(r"\s+")


def _contracts() -> Any:
    return _kernel_module("protocol.contracts")


def _collapse(text: str) -> str:
    return _WHITESPACE.sub("", unicodedata.normalize("NFKC", text)).casefold()


def _center(bbox: Sequence[float]) -> tuple[float, float]:
    return (bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2


def _center_distance(a: Sequence[float], b: Sequence[float]) -> float:
    ax, ay = _center(a)
    bx, by = _center(b)
    return math.hypot(ax - bx, ay - by)


def _is_non_text(fact: str) -> bool:
    folded = unicodedata.normalize("NFKC", fact)
    return any(marker in folded for marker in NON_TEXT_MARKERS + ABSENCE_MARKERS)


def _fact_variants(fact: str) -> list[tuple[int, str]]:
    """(tier, normalized variant) pairs, most specific first.

    Tier 0 is the whole fact, tier 1 the value after a field colon, tier 2 a
    quoted fragment. Exact matches use the tier as-is; containment matches add
    ``CONTAIN_TIER_OFFSET`` so an exact value always beats a loose substring.
    """
    collapsed = _collapse(fact)
    variants: list[tuple[int, str]] = []
    if len(collapsed) >= MIN_EXACT_CHARS:
        variants.append((0, collapsed))
    if ":" in collapsed:
        tail = collapsed.rsplit(":", 1)[1]
        if len(tail) >= MIN_EXACT_CHARS and all(tail != item for _, item in variants):
            variants.append((1, tail))
    for quoted in _QUOTED.findall(unicodedata.normalize("NFKC", fact)):
        value = _collapse(quoted)
        if len(value) >= MIN_EXACT_CHARS and all(value != item for _, item in variants):
            variants.append((2, value))
    return variants


def _fact_tokens(fact: str) -> list[str]:
    values: list[str] = []
    for token in _VALUE_TOKEN.findall(_collapse(fact)):
        if len(token) >= MIN_TOKEN_CHARS and token not in values:
            values.append(token)
    return values


def _line_tier(
    line_text: str,
    variants: Sequence[tuple[int, str]],
    unique_tokens: Mapping[str, OCRLine],
) -> tuple[int, int] | None:
    """Best (tier, -matched length) for one OCR line, or ``None``."""
    best: tuple[int, int] | None = None
    for tier, variant in variants:
        if line_text == variant:
            candidate = (tier, -len(variant))
        elif len(variant) >= MIN_CONTAIN_CHARS and (
            variant in line_text or line_text in variant
        ):
            candidate = (tier + 3, -len(variant))
        else:
            continue
        if best is None or candidate < best:
            best = candidate
    # A unique value token is the weakest signal and never overrides a textual
    # match, but it is still far better than a loose VLM box.
    for token in unique_tokens:
        if token in line_text:
            candidate = (6, -len(token))
            if best is None or candidate < best:
                best = candidate
    return best


def _bbox_valid(bbox: Any) -> bool:
    if not isinstance(bbox, Sequence) or isinstance(bbox, (str, bytes)):
        return False
    return _contracts().bbox_ok(list(bbox))


def _select(
    fact: str, raw_bbox: Sequence[float], lines: Sequence[OCRLine]
) -> tuple[OCRLine | None, str]:
    """Apply matching + nearest-center disambiguation + distance guard."""
    eligible = [line for line in lines if _bbox_valid(line.bbox)]
    if not eligible:
        return None, "no_text_candidates"
    token_lines: dict[str, OCRLine] = {}
    for token in _fact_tokens(fact):
        hits = [line for line in eligible if token in _collapse(line.text_nfkc)]
        if len(hits) == 1:
            token_lines[token] = hits[0]
    variants = _fact_variants(fact)
    ranked: list[tuple[int, int, OCRLine]] = []
    for line in eligible:
        tier = _line_tier(_collapse(line.text_nfkc), variants, token_lines)
        if tier is not None:
            ranked.append((tier[0], tier[1], line))
    if not ranked:
        return None, "no_match"
    ranked.sort(key=lambda item: (item[0], item[1]))
    best_tier, best_length, _ = ranked[0]
    contenders = [
        line for tier, length, line in ranked if tier == best_tier and length == best_length
    ]
    if len(contenders) > 1:
        ordered = sorted(
            contenders, key=lambda line: _center_distance(raw_bbox, line.bbox)
        )
        first = _center_distance(raw_bbox, ordered[0].bbox)
        second = _center_distance(raw_bbox, ordered[1].bbox)
        if abs(first - second) <= DISTANCE_EPSILON:
            return None, "ambiguous"
        chosen = ordered[0]
    else:
        chosen = contenders[0]
    if _center_distance(raw_bbox, chosen.bbox) > MAX_CENTER_DISTANCE:
        return None, "too_far"
    return chosen, "matched"


def refine_prediction_evidence(
    task: Mapping[str, Any],
    input_root: Path | str | None,
    prediction: dict[str, Any],
    trace: dict[str, Any] | None,
    ocr_engine: LocalOCREngine,
    min_confidence: float = 0.85,
) -> dict[str, Any]:
    """Refine text-evidence boxes; return the original prediction on any doubt.

    The returned prediction is either the untouched input object (no change,
    OCR unavailable, validation failure or unexpected error) or a deep copy
    whose evidence boxes were replaced. ``trace["ocr_grounding"]`` always
    carries the summary so the UI can show what happened.
    """
    started = time.monotonic()
    summary: dict[str, Any] = {
        "refined_count": 0,
        "kept_raw_count": 0,
        "skipped_no_bbox": 0,
        "details": [],
        "applied": False,
    }
    if trace is not None:
        trace["ocr_grounding"] = summary

    def finish() -> None:
        summary["ocr_latency_ms"] = round((time.monotonic() - started) * 1000, 2)

    if not isinstance(prediction, Mapping) or prediction.get("execution_status") != "completed":
        summary["skipped"] = "no_completed_prediction"
        finish()
        return prediction
    evidence = prediction.get("evidence")
    if not isinstance(evidence, list) or not evidence:
        summary["skipped"] = "no_evidence"
        finish()
        return prediction
    if input_root is None:
        summary["skipped"] = "no_input_root"
        finish()
        return prediction

    materials: dict[tuple[Any, Any], Mapping[str, Any]] = {}
    for material in task.get("materials", []):
        if isinstance(material, Mapping):
            materials[(material.get("material_id"), material.get("page_index"))] = material

    refined = deepcopy(prediction)
    reads: dict[tuple[Any, Any], OCRRead | str] = {}
    cache_hits = 0
    pages_read = 0
    try:
        for entry in refined["evidence"]:
            if not isinstance(entry, dict):
                continue
            raw_bbox = entry.get("bbox")
            if not _bbox_valid(raw_bbox):
                summary["skipped_no_bbox"] += 1
                continue
            raw_bbox = list(raw_bbox)
            fact = str(entry.get("fact") or "")
            detail: dict[str, Any] = {
                "material_id": entry.get("material_id"),
                "page_index": entry.get("page_index"),
                "fact": fact[:200],
                "raw_vlm_bbox": raw_bbox,
                "bbox_source": "raw_vlm",
            }
            chosen: OCRLine | None = None
            reason = "matched"
            if _is_non_text(fact):
                reason = "non_text_evidence"
            else:
                material = materials.get(
                    (entry.get("material_id"), entry.get("page_index"))
                )
                if material is None:
                    reason = "material_not_in_task"
                else:
                    key = (material.get("material_id"), material.get("page_index"))
                    read = reads.get(key)
                    if read is None:
                        try:
                            read = ocr_engine.from_material(input_root, material)
                        except OCRUnavailableError:
                            read = "unavailable"
                        except Exception:
                            read = "error"
                        reads[key] = read
                        if isinstance(read, OCRRead):
                            pages_read += 1
                            cache_hits += int(bool(read.cache_hit))
                    if isinstance(read, OCRRead):
                        lines = [
                            line
                            for line in read.lines
                            if line.score >= min_confidence and _bbox_valid(line.bbox)
                        ]
                        chosen, reason = _select(fact, raw_bbox, lines)
                    elif read == "unavailable":
                        reason = "ocr_unavailable"
                    else:
                        reason = "ocr_error"
            if chosen is not None:
                entry["bbox"] = list(chosen.bbox)
                detail.update(
                    {
                        "bbox_source": "ocr",
                        "bbox": list(chosen.bbox),
                        "matched_text": chosen.raw_text[:200],
                        "score": chosen.score,
                    }
                )
                summary["refined_count"] += 1
            else:
                detail["reason"] = reason
                summary["kept_raw_count"] += 1
            summary["details"].append(detail)
    except Exception as exc:  # never fail an audit because refinement broke
        summary["rolled_back"] = True
        summary["rollback_reason"] = "refinement_error"
        summary["error_type"] = type(exc).__name__
        finish()
        return prediction

    summary["pages_read"] = pages_read
    summary["ocr_cache_hit"] = pages_read > 0 and cache_hits == pages_read
    if summary["refined_count"] == 0:
        finish()
        return prediction

    issues = _contracts().prediction_errors(refined, task)
    if issues:
        summary["rolled_back"] = True
        summary["rollback_reason"] = "prediction_contract"
        summary["rollback_issues"] = issues
        finish()
        return prediction

    summary["applied"] = True
    finish()
    return refined
