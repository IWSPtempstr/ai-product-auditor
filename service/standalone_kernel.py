"""Self-contained audit engine for deployments without the optional kernel.

The module ships three original, general-purpose e-commerce compliance rules,
synthesises its own demo dataset with Pillow, and exposes the same adapter and
governance surface as the model-backed engine.  Everything here is deterministic
and offline: it is the reference implementation of the public standalone build.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
import shutil
import threading
import time
import unicodedata
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterable, Mapping, Sequence
from uuid import uuid4

from PIL import Image, ImageDraw, ImageFont

from service.backends.batch_input import distributed_batch_input
from service.db import Database
from service.errors import AdapterError, GovernanceError
from service.observability import CircuitBreaker
from service.release_guard import ReleaseInProgress
from service.ocr_engine import (
    DEFAULT_OCR_CACHE_DIR,
    LocalOCREngine,
    OCRLine,
    OCRUnavailableError,
)
from service.ocr_grounding import refine_prediction_evidence
from service.runtime import (
    AgentRuntime,
    ExecutionPolicy,
    RunContext,
    RuntimeAbort,
    RuntimeStep,
    ToolRegistry,
    ToolSpec,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
PROTOCOL_VERSION = "1.3.1"
ENGINE_ID = "standalone-kernel"
ENGINE_PROFILE = "baseline"
DATASET_VERSION = "comm-dataset-v1"
TOLERANCE_RATIO = 0.01
REVIEW_DATE = "2026-06-01"
MAX_TEXT_BYTES = 512 * 1024
RAW_MODEL_BBOX = (0.05, 0.05, 0.55, 0.12)

LABELS = ("pass", "reject", "ambiguous")
APPLICABILITY = ("applicable", "not_applicable", "unknown")
IDENTIFIER_FIELDS = (
    "audit_unit_id",
    "sample_id",
    "rule_id",
    "rule_version",
    "review_date",
)
TASK_FIELDS = frozenset(
    {
        "audit_unit_id",
        "sample_id",
        "rule_id",
        "rule_version",
        "review_date",
        "metadata",
        "materials",
    }
)
MATERIAL_FIELDS = frozenset(
    {"material_id", "role", "relative_path", "media_type", "page_index"}
)
PREDICTION_FIELDS = frozenset(
    {
        "audit_unit_id",
        "rule_id",
        "rule_version",
        "execution_status",
        "label",
        "applicability",
        "reason_code",
        "reason",
        "evidence",
        "artifact_version",
        "trace_id",
        "latency_ms",
        "cost_units",
    }
)
EVIDENCE_FIELDS = frozenset(
    {"material_id", "page_index", "fact", "bbox", "rule_quote"}
)

RULE_ROWS: tuple[dict[str, Any], ...] = (
    {
        "rule_id": "COMM-NET-WEIGHT",
        "version": "1.0",
        "title": "商品净含量标注一致性",
        "source_type": "原创通用电商合规规则",
        "general_policy_ref": "电商商品信息标注通用规范",
        "general_policy_version": "1.0",
        "rule_text": (
            "商品标签标注的净含量应与实际测得净含量一致，"
            "允许偏差不超过两者中较大值的 1%。"
        ),
    },
    {
        "rule_id": "COMM-CERT-VALIDITY",
        "version": "1.0",
        "title": "资质证书有效期核验",
        "source_type": "原创通用电商合规规则",
        "general_policy_ref": "电商资质审核通用规范",
        "general_policy_version": "1.0",
        "rule_text": (
            "商品详情中展示的资质证书应在审核日期覆盖的有效期内；"
            "早于生效日期或晚于失效日期均判为不通过。"
        ),
    },
    {
        "rule_id": "COMM-MODEL-MATCH",
        "version": "1.0",
        "title": "商品型号一致性核验",
        "source_type": "原创通用电商合规规则",
        "general_policy_ref": "电商商品信息标注通用规范",
        "general_policy_version": "1.0",
        "rule_text": (
            "商品图片中的型号标识应与页面声明的型号一致，"
            "比较时忽略大小写、空格、连字符与下划线。"
        ),
    },
)
RULE_INDEX = {row["rule_id"]: row for row in RULE_ROWS}
STEP_NAMES = ("applicability", "fact_extraction", "rule_decision", "evidence_check")
_STAGE_BY_ERROR = {
    "invalid_task": 0,
    "invalid_input_root": 0,
    "invalid_rule": 0,
    "material_unavailable": 1,
    "invalid_material_image": 1,
    "invalid_material_facts": 1,
    "guardrail_tripped": 2,
    "runtime_tool_error": 2,
    "model_circuit_open": 1,
    "model_extraction_failed": 1,
    "invalid_prediction": 3,
}


# ---------------------------------------------------------------------------
# Small deterministic helpers
# ---------------------------------------------------------------------------


def _read_json(path: Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _write_json(path: Path, payload: Any) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2)
    target.write_text(encoded + "\n", encoding="utf-8")


def _write_rows(path: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(dict(row), ensure_ascii=False) + "\n")


def _read_rows(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with Path(path).open("rb") as handle:
        for raw in handle:
            if len(raw) > MAX_TEXT_BYTES:
                raise ValueError("row_too_large")
            text = raw.decode("utf-8").strip()
            if not text:
                continue
            payload = json.loads(text)
            if not isinstance(payload, dict):
                raise ValueError("row_not_object")
            rows.append(payload)
    return rows


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _tree_digest(path: Path) -> str:
    root = Path(path)
    if root.is_symlink():
        raise AdapterError("artifact_invalid", "artifact directory must not be a symlink")
    if not root.is_dir():
        raise AdapterError("artifact_missing", f"artifact directory not found: {root}")
    digest = hashlib.sha256()
    files = [
        entry
        for entry in root.rglob("*")
        if entry.is_file() and not entry.is_symlink()
    ]
    for entry in sorted(files, key=lambda item: item.relative_to(root).as_posix()):
        relative = entry.relative_to(root).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\x00")
        digest.update(bytes.fromhex(_sha256_bytes(entry.read_bytes())))
    return digest.hexdigest()


def _path_digest(path: Path) -> str:
    target = Path(path)
    if target.is_file():
        return _sha256_bytes(target.read_bytes())
    return _tree_digest(target)


# ---------------------------------------------------------------------------
# Rule engine
# ---------------------------------------------------------------------------

_WEIGHT_PATTERN = re.compile(r"\s*(\d+(?:\.\d+)?)\s*(g|kg|ml|l)\s*", re.IGNORECASE)
_WEIGHT_UNITS = {
    "g": ("mass", 1.0),
    "kg": ("mass", 1000.0),
    "ml": ("volume", 1.0),
    "l": ("volume", 1000.0),
}
_DATE_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}")


def _parse_quantity(value: Any) -> tuple[str, float] | None:
    if not isinstance(value, str):
        return None
    match = _WEIGHT_PATTERN.fullmatch(value)
    if match is None:
        return None
    dimension, scale = _WEIGHT_UNITS[match.group(2).lower()]
    return dimension, float(match.group(1)) * scale


def _parse_date(value: Any) -> dt.date | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if _DATE_PATTERN.fullmatch(text) is None:
        return None
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        return None


def _canonical_model(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = value.strip().casefold()
    for character in (" ", "\t", "-", "_"):
        text = text.replace(character, "")
    return text


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _decision(
    label: str,
    applicability: str,
    reason_code: str,
    reason: str,
    evidence: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    return {
        "label": label,
        "applicability": applicability,
        "reason_code": reason_code,
        "reason": reason,
        "evidence": [dict(item) for item in evidence],
    }


def _primary_material(task: Mapping[str, Any], *, role: str) -> Mapping[str, Any] | None:
    materials = [
        item
        for item in task.get("materials", [])
        if isinstance(item, Mapping)
    ]
    for item in materials:
        if item.get("role") == role:
            return item
    return materials[0] if materials else None


def _evidence(
    material: Mapping[str, Any] | None,
    fact: str,
    quote: str,
) -> list[dict[str, Any]]:
    if material is None:
        return []
    return [
        {
            "material_id": material["material_id"],
            "page_index": material["page_index"],
            "fact": fact,
            "bbox": list(RAW_MODEL_BBOX),
            "rule_quote": quote,
        }
    ]


def _facts_for(
    facts_by_material: Mapping[str, Mapping[str, Any]],
    material: Mapping[str, Any] | None,
) -> Mapping[str, Any]:
    if material is None:
        return {}
    payload = facts_by_material.get(str(material.get("material_id")))
    return payload if isinstance(payload, Mapping) else {}


def _evaluate_net_weight(
    task: Mapping[str, Any],
    facts_by_material: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    rule = RULE_INDEX["COMM-NET-WEIGHT"]
    material = _primary_material(task, role="label")
    declared_text = (task.get("metadata") or {}).get("declared_net_weight")
    if _blank(declared_text):
        return _decision(
            "pass",
            "not_applicable",
            "rule_not_applicable",
            "页面未声明净含量，规则不适用。",
        )
    facts = _facts_for(facts_by_material, material)
    observed_text = facts.get("net_weight_text")
    declared = _parse_quantity(declared_text)
    observed = _parse_quantity(observed_text)
    if declared is None or observed is None:
        return _decision(
            "ambiguous",
            "unknown",
            "net_weight_unreadable",
            "无法可靠识别标签上的净含量/单位，需人工复核。",
            _evidence(
                material,
                f"declared={declared_text!r}, observed={observed_text!r}",
                rule["rule_text"],
            ),
        )
    if declared[0] != observed[0]:
        return _decision(
            "ambiguous",
            "unknown",
            "net_weight_unit_mismatch",
            "声明与实际测量分别使用质量/体积单位，无法直接比较。",
            _evidence(
                material,
                f"declared={declared_text!r}, observed={observed_text!r}",
                rule["rule_text"],
            ),
        )
    delta = abs(declared[1] - observed[1])
    allowed = max(declared[1], observed[1]) * TOLERANCE_RATIO
    fact = f"declared={str(declared_text).strip()}; observed={str(observed_text).strip()}"
    if delta <= allowed + 1e-9:
        return _decision(
            "pass",
            "applicable",
            "net_weight_matches",
            "净含量标注与实测值在允许偏差内。",
            _evidence(material, fact, rule["rule_text"]),
        )
    return _decision(
        "reject",
        "applicable",
        "net_weight_mismatch",
        "净含量标注与实测值偏差超过 1%。",
        _evidence(material, fact, rule["rule_text"]),
    )


def _evaluate_certificate(
    task: Mapping[str, Any],
    facts_by_material: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    rule = RULE_INDEX["COMM-CERT-VALIDITY"]
    materials = [
        item
        for item in task.get("materials", [])
        if isinstance(item, Mapping) and item.get("role") == "certificate"
    ]
    if not materials:
        return _decision(
            "pass",
            "not_applicable",
            "rule_not_applicable",
            "该审核单元未提交资质证书，规则不适用。",
        )
    material = materials[0]
    facts = _facts_for(facts_by_material, material)
    start = _parse_date(facts.get("valid_from"))
    end = _parse_date(facts.get("valid_to"))
    review = _parse_date(task.get("review_date"))
    if start is None or end is None or review is None:
        return _decision(
            "ambiguous",
            "unknown",
            "certificate_dates_unreadable",
            "证书有效期或审核日期无法解析，需人工复核。",
            _evidence(
                material,
                (
                    f"valid_from={facts.get('valid_from')!r}, "
                    f"valid_to={facts.get('valid_to')!r}, review={task.get('review_date')!r}"
                ),
                rule["rule_text"],
            ),
        )
    fact = f"valid_from={start.isoformat()}; valid_to={end.isoformat()}; review={review.isoformat()}"
    if review < start:
        return _decision(
            "reject",
            "applicable",
            "certificate_not_yet_valid",
            "审核日期早于证书生效日期。",
            _evidence(material, fact, rule["rule_text"]),
        )
    if review > end:
        return _decision(
            "reject",
            "applicable",
            "certificate_expired",
            "审核日期晚于证书失效日期。",
            _evidence(material, fact, rule["rule_text"]),
        )
    return _decision(
        "pass",
        "applicable",
        "certificate_valid",
        "证书在审核日期处于有效期内。",
        _evidence(material, fact, rule["rule_text"]),
    )


def _evaluate_model(
    task: Mapping[str, Any],
    facts_by_material: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    rule = RULE_INDEX["COMM-MODEL-MATCH"]
    material = _primary_material(task, role="label")
    declared = (task.get("metadata") or {}).get("declared_model")
    if _blank(declared):
        return _decision(
            "pass",
            "not_applicable",
            "rule_not_applicable",
            "页面未声明商品型号，规则不适用。",
        )
    facts = _facts_for(facts_by_material, material)
    observed = facts.get("model_text")
    if _blank(observed):
        return _decision(
            "ambiguous",
            "unknown",
            "model_unverified",
            "无法可靠识别图片中的型号，需人工复核。",
            _evidence(
                material,
                f"declared={declared!r}, observed={observed!r}",
                rule["rule_text"],
            ),
        )
    fact = f"declared={declared}; observed={observed}"
    if _canonical_model(declared) == _canonical_model(observed):
        return _decision(
            "pass",
            "applicable",
            "model_matches",
            "图片型号与页面声明一致。",
            _evidence(material, fact, rule["rule_text"]),
        )
    return _decision(
        "reject",
        "applicable",
        "model_mismatch",
        "图片型号与页面声明不一致。",
        _evidence(material, fact, rule["rule_text"]),
    )


_EVALUATORS: dict[str, Callable[..., dict[str, Any]]] = {
    "COMM-NET-WEIGHT": _evaluate_net_weight,
    "COMM-CERT-VALIDITY": _evaluate_certificate,
    "COMM-MODEL-MATCH": _evaluate_model,
}
reason_codes = {
    rule_id: {
        "rule_not_applicable",
        "execution_error",
    }
    for rule_id in _EVALUATORS
}
reason_codes["COMM-NET-WEIGHT"].update(
    {"net_weight_unreadable", "net_weight_unit_mismatch", "net_weight_matches", "net_weight_mismatch"}
)
reason_codes["COMM-CERT-VALIDITY"].update(
    {
        "certificate_dates_unreadable",
        "certificate_not_yet_valid",
        "certificate_expired",
        "certificate_valid",
    }
)
reason_codes["COMM-MODEL-MATCH"].update(
    {"model_unverified", "model_matches", "model_mismatch"}
)


# ---------------------------------------------------------------------------
# Demo dataset (Pillow-drawn, deterministic)
# ---------------------------------------------------------------------------


def _case(
    uid: str,
    rule_id: str,
    metadata: Mapping[str, Any],
    facts: Mapping[str, Any],
    label: str,
    applicability: str,
    lines: Sequence[str],
) -> dict[str, Any]:
    return {
        "uid": uid,
        "rule_id": rule_id,
        "metadata": dict(metadata),
        "facts": dict(facts),
        "label": label,
        "applicability": applicability,
        "lines": list(lines),
    }


CASES: tuple[dict[str, Any], ...] = (
    _case(
        "comm-net-001",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration shampoo", "declared_net_weight": "500 g"},
        {"kind": "label", "net_weight_text": "500 g"},
        "pass",
        "applicable",
        ["Net content: 500 g", "Store in a dry place", "Batch: DEMO-NET-001"],
    ),
    _case(
        "comm-net-002",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration shampoo", "declared_net_weight": "500 g"},
        {"kind": "label", "net_weight_text": "498 g"},
        "pass",
        "applicable",
        ["Net content: 498 g", "Store in a dry place", "Batch: DEMO-NET-002"],
    ),
    _case(
        "comm-net-003",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration shampoo", "declared_net_weight": "500 g"},
        {"kind": "label", "net_weight_text": "480 g"},
        "reject",
        "applicable",
        ["Net content: 480 g", "Store in a dry place", "Batch: DEMO-NET-003"],
    ),
    _case(
        "comm-net-004",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration flour", "declared_net_weight": "1 kg"},
        {"kind": "label", "net_weight_text": "990 g"},
        "pass",
        "applicable",
        ["Net content: 990 g", "Keep sealed", "Batch: DEMO-NET-004"],
    ),
    _case(
        "comm-net-005",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration shampoo", "declared_net_weight": "500 g"},
        {"kind": "label", "net_weight_text": "about 500 g"},
        "ambiguous",
        "unknown",
        ["Net content: about 500 g", "Store in a dry place", "Batch: DEMO-NET-005"],
    ),
    _case(
        "comm-net-006",
        "COMM-NET-WEIGHT",
        {"product_name": "Demonstration shampoo"},
        {"kind": "label", "net_weight_text": "500 g"},
        "pass",
        "not_applicable",
        ["Net content: 500 g", "Store in a dry place", "Batch: DEMO-NET-006"],
    ),
    _case(
        "comm-cert-001",
        "COMM-CERT-VALIDITY",
        {"product_name": "Demonstration food blender"},
        {"kind": "certificate", "valid_from": "2025-01-01", "valid_to": "2027-01-01"},
        "pass",
        "applicable",
        ["Certificate of conformity", "Valid from: 2025-01-01", "Valid to: 2027-01-01"],
    ),
    _case(
        "comm-cert-002",
        "COMM-CERT-VALIDITY",
        {"product_name": "Demonstration food blender"},
        {"kind": "certificate", "valid_from": "2024-01-01", "valid_to": "2025-12-31"},
        "reject",
        "applicable",
        ["Certificate of conformity", "Valid from: 2024-01-01", "Valid to: 2025-12-31"],
    ),
    _case(
        "comm-cert-003",
        "COMM-CERT-VALIDITY",
        {"product_name": "Demonstration food blender"},
        {"kind": "certificate", "valid_from": "2025-01-01", "valid_to": "2026-06-01"},
        "pass",
        "applicable",
        ["Certificate of conformity", "Valid from: 2025-01-01", "Valid to: 2026-06-01"],
    ),
    _case(
        "comm-cert-004",
        "COMM-CERT-VALIDITY",
        {"product_name": "Demonstration food blender"},
        {"kind": "label", "net_weight_text": "1.2 kg"},
        "pass",
        "not_applicable",
        ["Product label", "Net content: 1.2 kg", "Batch: DEMO-CERT-004"],
    ),
    _case(
        "comm-cert-005",
        "COMM-CERT-VALIDITY",
        {"product_name": "Demonstration food blender"},
        {"kind": "certificate", "valid_from": "2025-13-01", "valid_to": "2027-01-01"},
        "ambiguous",
        "unknown",
        ["Certificate of conformity", "Valid from: 2025-13-01", "Valid to: 2027-01-01"],
    ),
    _case(
        "comm-model-001",
        "COMM-MODEL-MATCH",
        {"product_name": "Demonstration kettle", "declared_model": "A-100"},
        {"kind": "label", "model_text": "A-100"},
        "pass",
        "applicable",
        ["Model: A-100", "Power: 1800 W", "Batch: DEMO-MODEL-001"],
    ),
    _case(
        "comm-model-002",
        "COMM-MODEL-MATCH",
        {"product_name": "Demonstration kettle", "declared_model": "A-100"},
        {"kind": "label", "model_text": "a_100"},
        "pass",
        "applicable",
        ["Model: a_100", "Power: 1800 W", "Batch: DEMO-MODEL-002"],
    ),
    _case(
        "comm-model-003",
        "COMM-MODEL-MATCH",
        {"product_name": "Demonstration kettle", "declared_model": "A-100"},
        {"kind": "label", "model_text": "B-200"},
        "reject",
        "applicable",
        ["Model: B-200", "Power: 1800 W", "Batch: DEMO-MODEL-003"],
    ),
    _case(
        "comm-model-004",
        "COMM-MODEL-MATCH",
        {"product_name": "Demonstration kettle"},
        {"kind": "label", "model_text": "A-100"},
        "pass",
        "not_applicable",
        ["Model: A-100", "Power: 1800 W", "Batch: DEMO-MODEL-004"],
    ),
    _case(
        "comm-model-005",
        "COMM-MODEL-MATCH",
        {"product_name": "Demonstration kettle", "declared_model": "A-100"},
        {"kind": "label"},
        "ambiguous",
        "unknown",
        ["Power: 1800 W", "Batch: DEMO-MODEL-005"],
    ),
)
CASE_INDEX = {case["uid"]: case for case in CASES}
GATE_UIDS = (
    "comm-net-003",
    "comm-net-005",
    "comm-cert-001",
    "comm-cert-002",
    "comm-model-002",
)


def _material_role(case: Mapping[str, Any]) -> str:
    return "certificate" if case["facts"].get("kind") == "certificate" else "label"


def _task_for(case: Mapping[str, Any]) -> dict[str, Any]:
    uid = case["uid"]
    return {
        "audit_unit_id": uid,
        "sample_id": f"sample-{uid}",
        "rule_id": case["rule_id"],
        "rule_version": RULE_INDEX[case["rule_id"]]["version"],
        "review_date": REVIEW_DATE,
        "metadata": dict(case["metadata"]),
        "materials": [
            {
                "material_id": f"m-{uid}",
                "role": _material_role(case),
                "relative_path": f"inputs/{uid}/material.png",
                "media_type": "image/png",
                "page_index": 1,
            }
        ],
    }


def _font(size: int) -> Any:
    try:
        return ImageFont.load_default(size=size)
    except Exception:  # noqa: BLE001 - older Pillow builds ignore ``size``
        return ImageFont.load_default()


def _render_card(path: Path, title: str, lines: Sequence[str]) -> None:
    width, height = 960, 640
    image = Image.new("RGB", (width, height), "#f7f7f2")
    draw = ImageDraw.Draw(image)
    draw.rectangle((24, 24, width - 24, height - 24), outline="#1f2a37", width=3)
    draw.text((64, 64), title, fill="#1f2a37", font=_font(40))
    y = 180
    for line in lines:
        draw.text((64, y), line, fill="#334155", font=_font(30))
        y += 64
    draw.text(
        (64, height - 80),
        "Standalone demo card - generated locally",
        fill="#64748b",
        font=_font(20),
    )
    image.save(path, format="PNG")


def _dataset_files(target: Path) -> list[Path]:
    expected = [target / "tasks.jsonl", target / "references.jsonl"]
    for case in CASES:
        directory = target / "inputs" / case["uid"]
        expected.append(directory / "material.png")
        expected.append(directory / "material.facts.json")
    return expected


def ensure_standalone_demo_dataset(target_dir: str | Path) -> Path:
    """Create (or reuse) the bundled demo dataset and return its root."""
    target = Path(target_dir).expanduser()
    marker = target / ".dataset-version"
    if target.is_dir() and marker.is_file():
        if marker.read_text(encoding="utf-8").strip() == DATASET_VERSION:
            return target.resolve()
    if target.exists():
        if not target.is_dir():
            raise AdapterError("dataset_invalid", f"dataset path is not a directory: {target}")
        if any(target.iterdir()) and not marker.is_file():
            raise AdapterError(
                "dataset_conflict",
                "refusing to overwrite a non-empty directory without a dataset marker",
            )
        shutil.rmtree(target)
    target.mkdir(parents=True, exist_ok=True)
    tasks: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    for case in CASES:
        directory = target / "inputs" / case["uid"]
        directory.mkdir(parents=True, exist_ok=True)
        title = {
            "certificate": "CERTIFICATE OF CONFORMITY",
            "label": "PRODUCT LABEL",
        }.get(str(case["facts"].get("kind")), "PRODUCT LABEL")
        _render_card(directory / "material.png", title, case["lines"])
        _write_json(directory / "material.facts.json", case["facts"])
        tasks.append(_task_for(case))
        references.append(
            {
                "audit_unit_id": case["uid"],
                "rule_id": case["rule_id"],
                "rule_version": RULE_INDEX[case["rule_id"]]["version"],
                "label": case["label"],
                "applicability": case["applicability"],
            }
        )
    _write_rows(target / "tasks.jsonl", tasks)
    _write_rows(target / "references.jsonl", references)
    marker.write_text(DATASET_VERSION + "\n", encoding="utf-8")
    return target.resolve()


def dataset_root(settings: Any = None) -> Path:
    base = getattr(settings, "audit_data_dir", None)
    if base is not None:
        return Path(base) / "standalone-dataset"
    return REPO_ROOT / "local-runs" / "standalone-dataset"


def rule_rows(settings: Any = None) -> list[dict[str, Any]]:
    return [dict(row) for row in RULE_ROWS]


def is_program(rule_id: str, settings: Any = None) -> bool:
    return False


def standalone_rule_catalog() -> list[dict[str, Any]]:
    return [
        {
            "rule_id": row["rule_id"],
            "rule_version": row["version"],
            "title": row["title"],
            "rule_text": row["rule_text"],
            "execution_path": "generic_model",
        }
        for row in RULE_ROWS
    ]


# ---------------------------------------------------------------------------
# Engine build and artifact state
# ---------------------------------------------------------------------------


def _engine_document(
    profile: str = ENGINE_PROFILE,
    revision: str | None = None,
) -> dict[str, Any]:
    document: dict[str, Any] = {
        "engine": ENGINE_ID,
        "protocol_version": PROTOCOL_VERSION,
        "profile": profile,
        "tolerance_ratio": TOLERANCE_RATIO,
        "review_date": REVIEW_DATE,
        "rules": {
            row["rule_id"]: {
                "version": row["version"],
                "title": row["title"],
                "reason_codes": sorted(reason_codes[row["rule_id"]]),
            }
            for row in RULE_ROWS
        },
    }
    if revision is not None:
        document["profile_revision"] = revision
    return document


def ensure_engine_build(
    artifacts_dir: str | Path,
    *,
    profile: str = ENGINE_PROFILE,
    revision: str | None = None,
) -> Path:
    root = Path(artifacts_dir).expanduser()
    engine = root / "engine"
    engine.mkdir(parents=True, exist_ok=True)
    document = engine / "kernel.json"
    if not document.is_file():
        _write_json(document, _engine_document(profile, revision))
    manifest = root / "artifact_manifest.json"
    if not manifest.is_file():
        _write_json(
            manifest,
            {
                "engine": ENGINE_ID,
                "protocol_version": PROTOCOL_VERSION,
                "profile": profile,
                "digest_algorithm": "sha256-tree",
                "components": ["engine"],
            },
        )
    return root.resolve()


def engine_state(artifacts_dir: str | Path) -> dict[str, Any]:
    try:
        root = ensure_engine_build(artifacts_dir)
        digest = _tree_digest(root / "engine")
        return {
            "active_artifact_sha256": digest,
            "loaded_engine": "sha256:" + digest,
            "problems": [],
        }
    except Exception as exc:  # noqa: BLE001 - health must never raise
        detail = f"{type(exc).__name__}: {exc}"[:300]
        return {
            "active_artifact_sha256": None,
            "loaded_engine": None,
            "problems": [f"artifact_load_failed: {detail}"],
        }


# ---------------------------------------------------------------------------
# Protocol shims (same semantics as protocol 1.3.1)
# ---------------------------------------------------------------------------


class ContractError(ValueError):
    """Raised when a batch file cannot be parsed as protocol JSONL."""


class AuditError(ValueError):
    """Raised when a material cannot be read safely."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _identifier(value: Any) -> bool:
    return isinstance(value, str) and 0 < len(value) <= 256


def _safe_relative(value: Any) -> bool:
    if not isinstance(value, str) or not value or len(value) > 4096:
        return False
    if "\\" in value or "\x00" in value or ":" in value:
        return False
    if value.startswith("/"):
        return False
    return all(part not in {".", "..", ""} for part in value.split("/"))


def _number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _bbox_ok(value: Any) -> bool:
    if not isinstance(value, list) or len(value) != 4:
        return False
    if not all(_number(item) and item <= 1 for item in value):
        return False
    return value[0] < value[2] and value[1] < value[3]


def _iou(a: Any, b: Any) -> float:
    if not _bbox_ok(a) or not _bbox_ok(b):
        return 0.0
    inter = max(0.0, min(a[2], b[2]) - max(a[0], b[0])) * max(
        0.0, min(a[3], b[3]) - max(a[1], b[1])
    )
    union = (
        (a[2] - a[0]) * (a[3] - a[1])
        + (b[2] - b[0]) * (b[3] - b[1])
        - inter
    )
    return inter / union if union else 0.0


def input_errors(task: Any) -> list[str]:
    if not isinstance(task, Mapping):
        return ["task_not_object"]
    if set(task) != TASK_FIELDS:
        return ["invalid_task_fields"]
    issues: list[str] = []
    for name in IDENTIFIER_FIELDS:
        if not _identifier(task.get(name)):
            issues.append(f"invalid_{name}")
    if issues:
        return issues
    if not isinstance(task.get("metadata"), Mapping):
        issues.append("invalid_metadata")
    materials = task.get("materials")
    if not isinstance(materials, list) or not materials:
        issues.append("invalid_materials")
        return issues
    seen: set[str] = set()
    for material in materials:
        if not isinstance(material, Mapping) or set(material) != MATERIAL_FIELDS:
            issues.append("invalid_material_fields")
            continue
        material_id = material.get("material_id")
        if not isinstance(material_id, str) or not 0 < len(material_id) <= 128:
            issues.append("invalid_material_id")
        elif material_id in seen:
            issues.append("duplicate_material_id")
        else:
            seen.add(material_id)
        role = material.get("role")
        if not isinstance(role, str) or not 0 < len(role) <= 128:
            issues.append("invalid_material_role")
        if not _safe_relative(material.get("relative_path")):
            issues.append("unsafe_material_path")
        if material.get("media_type") not in {"image/png", "image/jpeg", "application/pdf"}:
            issues.append("invalid_media_type")
        page = material.get("page_index")
        if isinstance(page, bool) or not isinstance(page, int) or page < 1:
            issues.append("invalid_page_index")
    return issues


def visual_evidence_required(task: Any, applicability: Any = None) -> bool:
    if not isinstance(task, Mapping):
        return False
    if applicability in ("not_applicable", "unknown"):
        return False
    if not task.get("materials"):
        return False
    return True


def prediction_errors(
    prediction: Any,
    task: Mapping[str, Any],
    expected_artifact_version: Any = None,
) -> list[str]:
    if not isinstance(prediction, Mapping):
        return ["prediction_not_object"]
    keys = set(prediction)
    if not PREDICTION_FIELDS <= keys:
        return ["missing_prediction_fields"]
    if keys - PREDICTION_FIELDS - {"error_code", "confidence"}:
        return ["unexpected_prediction_fields"]
    issues: list[str] = []
    for name in IDENTIFIER_FIELDS[:1] + ("sample_id", "rule_id", "rule_version", "trace_id"):
        if name not in prediction:
            continue
        if not _identifier(prediction.get(name)):
            issues.append(f"invalid_{name}")
    if issues:
        return issues
    for name in ("audit_unit_id", "rule_id", "rule_version"):
        if prediction.get(name) != task.get(name):
            issues.append(f"{name}_mismatch")
    if expected_artifact_version is not None:
        if prediction.get("artifact_version") != expected_artifact_version:
            issues.append("artifact_version_mismatch")
    if not isinstance(prediction.get("reason"), str) or not prediction["reason"].strip():
        issues.append("invalid_reason")
    if not isinstance(prediction.get("reason_code"), str) or not prediction[
        "reason_code"
    ].strip():
        issues.append("invalid_reason_code")
    if not _number(prediction.get("latency_ms")):
        issues.append("invalid_latency")
    cost = prediction.get("cost_units")
    if cost is not None and not _number(cost):
        issues.append("invalid_cost_units")
    if "confidence" in prediction:
        confidence = prediction["confidence"]
        if not _number(confidence) or confidence > 1:
            issues.append("invalid_confidence")
    status = prediction.get("execution_status")
    label = prediction.get("label")
    applicability = prediction.get("applicability")
    if status == "completed":
        if label not in LABELS:
            issues.append("invalid_label")
        if applicability not in APPLICABILITY:
            issues.append("invalid_applicability")
        if applicability == "not_applicable":
            if label != "pass" or prediction.get("reason_code") != "rule_not_applicable":
                issues.append("invalid_not_applicable")
        if applicability == "unknown" and label != "ambiguous":
            issues.append("unknown_must_be_ambiguous")
    elif status == "error":
        if label is not None:
            issues.append("error_must_not_have_label")
        if not isinstance(prediction.get("error_code"), str) or not prediction[
            "error_code"
        ].strip():
            issues.append("invalid_error_code")
    else:
        issues.append("invalid_execution_status")
    evidence = prediction.get("evidence")
    if not isinstance(evidence, list) or len(evidence) > 1000:
        return issues + ["invalid_evidence"]
    pages = {
        (material.get("material_id"), material.get("page_index"))
        for material in task.get("materials", [])
        if isinstance(material, Mapping)
    }
    seen: set[str] = set()
    for item in evidence:
        if not isinstance(item, Mapping) or not {"material_id", "page_index", "fact"} <= set(
            item
        ):
            issues.append("invalid_evidence_fields")
            continue
        if set(item) - EVIDENCE_FIELDS:
            issues.append("invalid_evidence_fields")
        if (item.get("material_id"), item.get("page_index")) not in pages:
            issues.append("evidence_material_page_not_in_input")
        if not isinstance(item.get("fact"), str) or not item["fact"].strip():
            issues.append("invalid_evidence_fact")
        if "rule_quote" in item and (
            not isinstance(item["rule_quote"], str) or not item["rule_quote"].strip()
        ):
            issues.append("invalid_rule_quote")
        if "bbox" in item and not _bbox_ok(item["bbox"]):
            issues.append("invalid_bbox")
        encoded = json.dumps(item, sort_keys=True, ensure_ascii=False)
        if encoded in seen:
            issues.append("duplicate_evidence")
        seen.add(encoded)
    if (
        status == "completed"
        and applicability == "applicable"
        and visual_evidence_required(task)
        and not evidence
    ):
        issues.append("applicability_requires_evidence")
    return issues


def read_rows(path: str | Path, missing_ok: bool = False) -> list[dict[str, Any]]:
    target = Path(path)
    if not target.is_file():
        if missing_ok:
            return []
        raise ContractError(f"dataset file not found: {target}")
    try:
        return _read_rows(target)
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise ContractError(f"invalid dataset rows: {target}") from exc


def material_image(
    input_root: str | Path,
    material: Mapping[str, Any],
) -> tuple[bytes, str]:
    root = Path(input_root).resolve()
    relative = material.get("relative_path")
    if not _safe_relative(relative):
        raise AuditError("unsafe_material_path")
    path = (root / str(relative)).resolve()
    if root not in path.parents:
        raise AuditError("unsafe_material_path")
    if path.is_symlink() or not path.is_file():
        raise AuditError("material_unavailable")
    data = path.read_bytes()
    media_type = material.get("media_type")
    if media_type == "image/png" and not data.startswith(b"\x89PNG\r\n\x1a\n"):
        raise AuditError("invalid_material_image")
    if media_type == "image/jpeg" and not data.startswith(b"\xff\xd8\xff"):
        raise AuditError("invalid_material_image")
    if media_type == "application/pdf" and not data.startswith(b"%PDF"):
        raise AuditError("invalid_material_image")
    return data, str(media_type)


def _contracts_module() -> SimpleNamespace:
    return SimpleNamespace(
        LABELS=LABELS,
        APPLICABILITY=APPLICABILITY,
        PREDICTION_FIELDS=PREDICTION_FIELDS,
        TASK_FIELDS=TASK_FIELDS,
        MATERIAL_FIELDS=MATERIAL_FIELDS,
        ContractError=ContractError,
        input_errors=input_errors,
        prediction_errors=prediction_errors,
        visual_evidence_required=visual_evidence_required,
        read_rows=read_rows,
        safe_relative=_safe_relative,
        bbox_ok=_bbox_ok,
        iou=_iou,
    )


def _vision_module() -> SimpleNamespace:
    return SimpleNamespace(
        AuditError=AuditError,
        material_image=material_image,
    )


def _artifact_hash_module() -> SimpleNamespace:
    return SimpleNamespace(path_digest=_path_digest)


def _advanced_module() -> SimpleNamespace:
    return SimpleNamespace(fact_schema=lambda rule_id: {})


_SHIMS: dict[str, Callable[[], SimpleNamespace]] = {
    "protocol.contracts": _contracts_module,
    "contracts": _contracts_module,
    "vision": _vision_module,
    "protocol.artifact_hash": _artifact_hash_module,
    "artifact_hash": _artifact_hash_module,
    "advanced": _advanced_module,
}


def shim_module(name: str) -> Any:
    factory = _SHIMS.get(name)
    if factory is None:
        raise ImportError(f"standalone engine has no module named {name!r}")
    return factory()


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class StandaloneTransientError(RuntimeError):
    """Injectable transient model failure for the standalone extraction path."""


class _ExtractionFailure(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = dict(detail or {})


class _OCRFallback(Exception):
    """Internal control flow for a conservative OCR Fast Path fallback."""

    def __init__(self, reason: str, detail: Mapping[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = dict(detail) if detail else None


_OCR_SUSPICION_MARKERS = (
    "遮挡",
    "污损",
    "破损",
    "模糊",
    "涂改",
    "重影",
    "无法辨认",
    "作废",
    "damaged",
    "obscured",
)


def _is_transient_model_error(exc: BaseException) -> bool:
    return isinstance(
        exc, (StandaloneTransientError, TimeoutError, ConnectionError)
    ) or bool(getattr(exc, "transient", False))


def _usage_counts(usage: Any) -> tuple[int, int, int]:
    if not isinstance(usage, Mapping):
        return 0, 0, 0

    def read(key: str) -> int | None:
        value = usage.get(key)
        if type(value) is int and value >= 0:
            return value
        return None

    prompt = read("prompt_tokens")
    completion = read("completion_tokens")
    total = read("total_tokens")
    if total is None:
        if prompt is not None and completion is not None:
            total = prompt + completion
        elif prompt is not None:
            total = prompt
        elif completion is not None:
            total = completion
        else:
            total = 0
    if prompt is None:
        prompt = total
    if completion is None:
        completion = 0
    return prompt, completion, total


def _trace_usage(calls: Any) -> tuple[int | None, int | None, int | None]:
    if not isinstance(calls, list) or not calls:
        return None, None, None
    prompt = completion = total = None
    found = False
    for call in calls:
        if not isinstance(call, Mapping):
            continue
        usage = call.get("usage")
        if not isinstance(usage, Mapping):
            continue
        p, c, t = _usage_counts(usage)
        if not found:
            prompt, completion, total = p, c, t
            found = True
        else:
            prompt += p
            completion += c
            total += t
    if not found:
        return None, None, None
    return prompt, completion, total


def _local_facts_extractor(
    task: Mapping[str, Any], input_root: str | Path
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    root = Path(input_root).resolve()
    facts: dict[str, dict[str, Any]] = {}
    for material in task["materials"]:
        material_id = material["material_id"]
        relative = material["relative_path"]
        path = (root / relative).resolve()
        if root not in path.parents or path.is_symlink() or not path.is_file():
            raise _ExtractionFailure(
                "material_unavailable",
                "material file is missing or outside the input root",
                {"material_id": material_id},
            )
        data = path.read_bytes()
        media_type = material.get("media_type")
        if media_type == "image/png" and not data.startswith(b"\x89PNG\r\n\x1a\n"):
            raise _ExtractionFailure(
                "invalid_material_image",
                "material does not match its declared media type",
                {"material_id": material_id},
            )
        if media_type == "image/jpeg" and not data.startswith(b"\xff\xd8\xff"):
            raise _ExtractionFailure(
                "invalid_material_image",
                "material does not match its declared media type",
                {"material_id": material_id},
            )
        facts_path = path.with_name(path.stem + ".facts.json")
        try:
            payload = _read_json(facts_path)
        except (OSError, ValueError) as exc:
            raise _ExtractionFailure(
                "invalid_material_facts",
                "material facts are missing or unreadable",
                {"material_id": material_id, "error": type(exc).__name__},
            ) from exc
        if not isinstance(payload, dict):
            raise _ExtractionFailure(
                "invalid_material_facts",
                "material facts must be an object",
                {"material_id": material_id},
            )
        facts[str(material_id)] = payload
    prompt_tokens = 24
    size = sum(
        len(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        for payload in facts.values()
    )
    completion_tokens = max(1, size // 4)
    return facts, {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
    }


def _normalize_extraction(
    raw: Any, task: Mapping[str, Any]
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    if isinstance(raw, tuple) and len(raw) == 2 and isinstance(raw[1], Mapping):
        facts, usage = raw
    elif isinstance(raw, Mapping):
        facts, usage = raw, {}
    else:
        raise _ExtractionFailure(
            "invalid_material_facts",
            "model extractor returned an unsupported payload",
        )
    if not isinstance(facts, Mapping):
        raise _ExtractionFailure(
            "invalid_material_facts", "material facts must be a mapping"
        )
    normalized: dict[str, dict[str, Any]] = {}
    for material_id, payload in facts.items():
        if not isinstance(payload, Mapping):
            raise _ExtractionFailure(
                "invalid_material_facts",
                "material facts must be objects",
                {"material_id": str(material_id)},
            )
        normalized[str(material_id)] = dict(payload)
    expected = {str(material["material_id"]) for material in task["materials"]}
    if not expected <= set(normalized):
        raise _ExtractionFailure(
            "invalid_material_facts",
            "material facts are incomplete",
            {"missing": sorted(expected - set(normalized))},
        )
    prompt, completion, total = _usage_counts(usage)
    return normalized, {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
    }


def _line_value(raw_text: Any, captions: Sequence[str]) -> str | None:
    if not isinstance(raw_text, str):
        return None
    text = unicodedata.normalize("NFKC", raw_text).strip()
    folded = text.casefold()
    for caption in captions:
        needle = caption.casefold()
        if not folded.startswith(needle):
            continue
        rest = text[len(caption):].lstrip()
        if not rest:
            return ""
        if not rest.startswith(":"):
            continue
        return rest[1:].strip()
    return None


def _ocr_field(
    lines: Sequence[OCRLine],
    captions: Sequence[str],
    minimum: float,
    field: str,
) -> tuple[str, OCRLine]:
    matches: list[tuple[str, OCRLine]] = []
    for line in lines:
        value = _line_value(line.raw_text, captions)
        if value is not None:
            matches.append((value, line))
    if not matches:
        raise _OCRFallback("missing_field", {"field": field})
    if any(line.score < minimum for _, line in matches):
        raise _OCRFallback("low_confidence", {"field": field})
    if any(value == "" for value, _ in matches):
        raise _OCRFallback("empty_value", {"field": field})
    values = {value for value, _ in matches}
    if len(values) > 1:
        raise _OCRFallback("conflicting_values", {"field": field})
    value, line = max(matches, key=lambda item: item[1].score)
    return value, line


def _ocr_summary(
    material: Mapping[str, Any], field: str, value: Any, line: OCRLine
) -> dict[str, Any]:
    return {
        "material_id": material["material_id"],
        "page_index": material["page_index"],
        "field": field,
        "value": value,
        "confidence": round(float(line.score), 6),
    }


class StandaloneAdapter:
    """Deterministic adapter implementing the same surface as the kernel one."""

    mode = "standalone"
    model = "standalone-rules@1.0"

    def __init__(
        self,
        artifacts_dir: str | Path | None = None,
        *,
        metrics: Any = None,
        settings: Any = None,
        backoff_base_seconds: float | None = None,
        backoff_max_seconds: float | None = None,
        circuit_failure_threshold: int | None = None,
        circuit_cooldown_seconds: float | None = None,
        max_retries: int | None = None,
        circuit_breaker: Any = None,
        shared_coordination: Any = None,
        rate_limiter: Any = None,
        ocr_shared_cache: Any = None,
        ocr_cache_version: int = 1,
        ocr_engine_fingerprint: Any | None = None,
        sleep: Any = time.sleep,
        clock: Any = time.monotonic,
        execution_policy: ExecutionPolicy | None = None,
        ocr_grounding: bool | None = None,
        ocr_fast_path: bool | None = None,
        ocr_min_confidence: float | None = None,
        ocr_fast_min_confidence: float | None = None,
        ocr_engine: Any = None,
        ocr_cache_dir: str | Path | None = None,
        model_extractor: Any = None,
    ) -> None:
        from service import kernel_env

        def resolve(explicit: Any, name: str, default: Any) -> Any:
            if explicit is not None:
                return explicit
            if settings is not None:
                value = getattr(settings, name, None)
                if value is not None:
                    return value
            return default

        backoff_base = resolve(
            backoff_base_seconds, "audit_backoff_base_seconds", 0.2
        )
        backoff_max = resolve(
            backoff_max_seconds, "audit_backoff_max_seconds", 2.0
        )
        threshold = resolve(
            circuit_failure_threshold, "audit_circuit_failure_threshold", 5
        )
        cooldown = resolve(
            circuit_cooldown_seconds, "audit_circuit_cooldown_seconds", 30.0
        )
        retries = resolve(max_retries, "audit_live_max_retries", 1)
        grounding = resolve(ocr_grounding, "audit_ocr_grounding", False)
        fast_path = resolve(ocr_fast_path, "audit_ocr_fast_path", False)
        min_conf = resolve(
            ocr_min_confidence, "audit_ocr_min_confidence", 0.85
        )
        fast_min_conf = resolve(
            ocr_fast_min_confidence, "audit_ocr_fast_min_confidence", 0.90
        )
        if isinstance(retries, bool) or not isinstance(retries, int) or not 0 <= retries <= 2:
            raise AdapterError("invalid_retry_option", "max_retries must be between 0 and 2")
        if isinstance(backoff_base, bool) or not isinstance(backoff_base, (int, float)) or backoff_base < 0:
            raise AdapterError("invalid_retry_option", "backoff_base_seconds must be >= 0")
        if isinstance(backoff_max, bool) or not isinstance(backoff_max, (int, float)) or backoff_max < backoff_base:
            raise AdapterError("invalid_retry_option", "backoff_max_seconds must be >= backoff_base_seconds")
        if not isinstance(grounding, bool) or not isinstance(fast_path, bool):
            raise AdapterError("invalid_ocr_option", "OCR switches must be booleans")
        for label, value in (
            ("ocr_min_confidence", min_conf),
            ("ocr_fast_min_confidence", fast_min_conf),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < float(value) <= 1:
                raise AdapterError("invalid_ocr_option", f"{label} must be in (0, 1]")
        if ocr_engine is not None and not callable(getattr(ocr_engine, "from_material", None)):
            raise AdapterError("invalid_ocr_engine", "ocr_engine must provide from_material()")
        if not callable(sleep):
            raise AdapterError("invalid_retry_option", "sleep must be callable")
        if not callable(clock):
            raise AdapterError("invalid_circuit_option", "clock must be callable")
        if execution_policy is not None and not isinstance(execution_policy, ExecutionPolicy):
            raise AdapterError("invalid_runtime_policy", "execution_policy must be an ExecutionPolicy")

        if artifacts_dir is None:
            resolved = kernel_env.default_artifacts_dir()
        else:
            resolved = kernel_env.resolve_standalone_artifacts_dir(artifacts_dir)
        self.artifacts_dir = ensure_engine_build(resolved)
        self.version = "sha256:" + _tree_digest(self.artifacts_dir / "engine")
        self.metrics = metrics
        self.settings = settings
        self.max_retries = int(retries)
        self.backoff_base_seconds = float(backoff_base)
        self.backoff_max_seconds = float(backoff_max)
        self._sleep = sleep
        resolved_rate_limiter = rate_limiter
        resolved_ocr_cache = ocr_shared_cache
        if shared_coordination is not None:
            scope = f"provider/{getattr(settings, 'audit_live_model', None) or 'default'}"
            if circuit_breaker is None:
                circuit_breaker = shared_coordination.circuit_breaker(
                    scope,
                    failure_threshold=int(threshold),
                    cooldown_seconds=float(cooldown),
                )
            if resolved_rate_limiter is None:
                resolved_rate_limiter = shared_coordination.rate_limiter(
                    scope,
                    rpm=int(getattr(settings, "audit_rate_limit_rpm", 0) or 0)
                    if settings is not None
                    else 0,
                )
            if resolved_ocr_cache is None:
                resolved_ocr_cache = shared_coordination.ocr_cache()
        self.circuit_breaker = circuit_breaker or CircuitBreaker(
            failure_threshold=int(threshold),
            cooldown_seconds=float(cooldown),
            clock=clock,
        )
        self._rate_limiter = resolved_rate_limiter
        self._ocr_shared_cache = resolved_ocr_cache
        self._ocr_cache_version = int(ocr_cache_version)
        self._ocr_fingerprint_option = ocr_engine_fingerprint
        self.execution_policy = execution_policy or ExecutionPolicy()
        self._policy = self.execution_policy
        self.ocr_grounding = grounding
        self.ocr_fast_path = fast_path
        self.ocr_min_confidence = float(min_conf)
        self.ocr_fast_min_confidence = float(fast_min_conf)
        self._ocr_engine_obj = ocr_engine
        self._ocr_lock = threading.Lock()
        if ocr_cache_dir is None and settings is not None:
            ocr_cache_dir = getattr(settings, "ocr_cache_dir", None)
        self.ocr_cache_dir = (
            Path(DEFAULT_OCR_CACHE_DIR) if ocr_cache_dir is None else Path(ocr_cache_dir)
        )
        self._model_extractor = model_extractor or _local_facts_extractor
        self._registry = ToolRegistry(
            [
                ToolSpec(
                    "task_preflight",
                    "Validate the task against protocol 1.3.1.",
                    self._tool_preflight,
                    timeout_s=5.0,
                ),
                ToolSpec(
                    "ocr_extract",
                    "Read the material page with local PP-OCRv4 for the conservative Fast Path.",
                    self._tool_ocr_extract,
                    timeout_s=30.0,
                ),
                ToolSpec(
                    "rule_fast_eval",
                    "Apply a whitelisted high-confidence OCR Fast Path verdict.",
                    self._tool_rule_fast_eval,
                    timeout_s=5.0,
                ),
                ToolSpec(
                    "extract_material_facts",
                    "Run guarded model extraction for per-material facts.",
                    self._tool_extract,
                    timeout_s=max(60.0, float(self._policy.timeout_s)),
                ),
                ToolSpec(
                    "evaluate_rule",
                    "Apply the registered compliance rule.",
                    self._tool_decide,
                    timeout_s=5.0,
                ),
                ToolSpec(
                    "ocr_grounding",
                    "Refine text evidence boxes with local PP-OCRv4 lines.",
                    self._tool_ocr_grounding,
                    timeout_s=30.0,
                ),
            ]
        )
        self._steps = (
            RuntimeStep("task_preflight"),
            RuntimeStep("ocr_extract", run_if=lambda _ctx: self.ocr_fast_path),
            RuntimeStep("rule_fast_eval", run_if=lambda _ctx: self.ocr_fast_path),
            RuntimeStep(
                "extract_material_facts",
                run_if=lambda ctx: not ctx.observations.get("fast_path_hit"),
            ),
            RuntimeStep(
                "evaluate_rule",
                run_if=lambda ctx: not ctx.observations.get("fast_path_hit"),
            ),
            RuntimeStep("ocr_grounding", run_if=self._should_ground),
        )

    # -- adapter surface -----------------------------------------------------

    def attach_metrics(self, metrics: Any) -> None:
        self.metrics = metrics

    def close(self) -> None:
        return None

    def __enter__(self) -> StandaloneAdapter:
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def _ocr_engine(self) -> Any:
        if self._ocr_engine_obj is None:
            with self._ocr_lock:
                if self._ocr_engine_obj is None:
                    self._ocr_engine_obj = LocalOCREngine(
                        self.ocr_cache_dir,
                        shared_cache=self._ocr_shared_cache,
                        cache_version=self._ocr_cache_version,
                        engine_fingerprint=(
                            str(self._ocr_fingerprint_option)
                            if self._ocr_fingerprint_option
                            else getattr(self, "version", "local")
                        ),
                    )
        return self._ocr_engine_obj

    def _should_ground(self, context: RunContext) -> bool:
        prediction = context.observations.get("prediction")
        return (
            self.ocr_grounding
            and not context.observations.get("fast_path_hit")
            and isinstance(prediction, Mapping)
            and prediction.get("execution_status") == "completed"
        )

    def execute_unit(
        self,
        task: Mapping[str, Any],
        input_root: str | Path,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        started = time.monotonic()
        trace_id = uuid4().hex
        task_map = task if isinstance(task, Mapping) else {}
        context: RunContext | None = None
        run = None
        try:
            context = RunContext(task=task_map, input_root=input_root)
            context.observations["trace_id"] = trace_id
            context.observations["artifact_version"] = self.version
            context.observations["model"] = self.model
            run = AgentRuntime(self._registry).run(context, self._steps, self._policy)
            if not run.completed:
                abort = run.aborted
                return self._error_result(
                    task_map,
                    trace_id,
                    abort.code if abort is not None else "runtime_tool_error",
                    abort.reason if abort is not None else "runtime aborted",
                    abort.detail if abort is not None else None,
                    started,
                    run=run,
                )
            prediction = dict(context.observations["prediction"])
            trace = dict(context.observations["trace"])
            trace.update(run.trace_fields())
            latency = round((time.monotonic() - started) * 1000, 2)
            prediction["latency_ms"] = latency
            trace["latency_ms"] = latency
            residual = prediction_errors(prediction, task_map, self.version)
            if residual:
                return self._error_result(
                    task_map,
                    trace_id,
                    "invalid_prediction",
                    "the engine produced a prediction that violates the protocol",
                    {"issues": residual},
                    started,
                    run=run,
                )
            metrics = self._metrics(prediction, trace)
            self._observe_job_metrics(metrics)
            return prediction, self._attach_runtime(trace, run), metrics
        except RuntimeAbort as abort:
            return self._error_result(
                task_map,
                trace_id,
                abort.code,
                abort.reason,
                abort.detail,
                started,
                run=run,
            )
        except Exception as exc:  # noqa: BLE001 - adapter must return a verdict
            return self._error_result(
                task_map,
                trace_id,
                "runtime_tool_error",
                "unexpected standalone engine failure",
                {"error": type(exc).__name__},
                started,
                run=run,
            )

    # -- tools ---------------------------------------------------------------

    def _tool_preflight(self, context: RunContext) -> Mapping[str, Any]:
        task = context.task
        issues = input_errors(task)
        if issues:
            raise RuntimeAbort("invalid_task", "task does not satisfy the protocol", {"issues": issues})
        root = Path(str(context.input_root)) if context.input_root is not None else None
        if root is None or not root.is_dir():
            raise RuntimeAbort(
                "invalid_input_root",
                "input root is missing or not a directory",
                {"input_root": str(context.input_root)},
            )
        rule_id = str(task.get("rule_id"))
        rule = RULE_INDEX.get(rule_id)
        if rule is None or task.get("rule_version") != rule["version"]:
            raise RuntimeAbort(
                "invalid_rule",
                "rule id/version is not served by this engine",
                {"rule_id": rule_id, "rule_version": task.get("rule_version")},
            )
        context.observations["root"] = root
        context.observations["rule"] = rule
        return {"rules": len(RULE_ROWS), "materials": len(task["materials"])}

    def _ocr_fast_decision(self, context: RunContext) -> dict[str, Any]:
        task = context.task
        trace: dict[str, Any] = {
            "route": "vlm_slow_path",
            "fallback_reason": None,
            "ocr_latency_ms": 0.0,
            "ocr_cache_hit": None,
            "ocr_line_count": 0,
            "confidence": None,
            "rule_id": task.get("rule_id") if isinstance(task, Mapping) else None,
        }
        started = time.monotonic()
        try:
            if not isinstance(task, Mapping):
                raise _OCRFallback("invalid_task")
            rule_id = str(task.get("rule_id"))
            if rule_id not in _EVALUATORS:
                raise _OCRFallback("not_whitelisted")
            rule = context.observations.get("rule") or RULE_INDEX.get(rule_id)
            if rule is None or task.get("rule_version") != rule["version"]:
                raise _OCRFallback("not_whitelisted")
            trace["rule_id"] = rule_id
            trace["rule_version"] = task.get("rule_version")
            role = "certificate" if rule_id == "COMM-CERT-VALIDITY" else "label"
            pages = [
                material
                for material in task.get("materials", [])
                if isinstance(material, Mapping) and material.get("role") == role
            ]
            if not pages:
                raise _OCRFallback("no_eligible_pages", {"role": role})
            if len(pages) != 1:
                raise _OCRFallback("page_set_mismatch")
            material = pages[0]
            engine = self._ocr_engine()
            read_started = time.monotonic()
            try:
                read = engine.from_material(context.observations["root"], material)
            except OCRUnavailableError:
                raise _OCRFallback("ocr_unavailable") from None
            except Exception:
                raise _OCRFallback(
                    "ocr_error",
                    {
                        "material_id": material.get("material_id"),
                        "page_index": material.get("page_index"),
                    },
                ) from None
            finally:
                trace["ocr_latency_ms"] = round(
                    (time.monotonic() - read_started) * 1000, 2
                )
            trace["ocr_cache_hit"] = bool(read.cache_hit)
            trace["ocr_line_count"] = len(read.lines)
            if not read.lines:
                raise _OCRFallback("no_ocr_lines")
            for line in read.lines:
                folded = unicodedata.normalize("NFKC", line.raw_text)
                for marker in _OCR_SUSPICION_MARKERS:
                    if marker in folded:
                        raise _OCRFallback("suspicious_text", {"marker": marker})
            minimum = self.ocr_fast_min_confidence
            material_id = str(material["material_id"])
            summary: list[dict[str, Any]] = []
            scores: list[float] = []
            if rule_id == "COMM-NET-WEIGHT":
                value, line = _ocr_field(
                    read.lines, ("net content", "净含量"), minimum, "net_weight"
                )
                if _parse_quantity(value) is None:
                    raise _OCRFallback("value_format", {"field": "net_weight"})
                facts_by_material = {material_id: {"net_weight_text": value}}
                summary.append(_ocr_summary(material, "net_weight", value, line))
                scores.append(line.score)
            elif rule_id == "COMM-CERT-VALIDITY":
                start_value, start_line = _ocr_field(
                    read.lines, ("valid from", "有效起始日"), minimum, "valid_from"
                )
                end_value, end_line = _ocr_field(
                    read.lines, ("valid to", "有效截止日"), minimum, "valid_to"
                )
                if _parse_date(start_value) is None:
                    raise _OCRFallback("value_format", {"field": "valid_from"})
                if _parse_date(end_value) is None:
                    raise _OCRFallback("value_format", {"field": "valid_to"})
                facts_by_material = {
                    material_id: {"valid_from": start_value, "valid_to": end_value}
                }
                summary.append(_ocr_summary(material, "valid_from", start_value, start_line))
                summary.append(_ocr_summary(material, "valid_to", end_value, end_line))
                scores.extend((start_line.score, end_line.score))
            else:
                value, line = _ocr_field(
                    read.lines, ("model", "型号"), minimum, "model"
                )
                if (
                    not value
                    or len(value) > 120
                    or ":" in value
                    or any(character.isspace() for character in value)
                ):
                    raise _OCRFallback("ambiguous_value", {"field": "model"})
                facts_by_material = {material_id: {"model_text": value}}
                summary.append(_ocr_summary(material, "model", value, line))
                scores.append(line.score)
            trace["confidence"] = round(min(float(score) for score in scores), 6)
            trace["fields"] = summary
            decision = _EVALUATORS[rule_id](task, facts_by_material)
            if decision.get("applicability") != "applicable" or decision.get("label") not in (
                "pass",
                "reject",
            ):
                raise _OCRFallback(
                    "undecidable",
                    {
                        "label": decision.get("label"),
                        "applicability": decision.get("applicability"),
                    },
                )
            latency = round((time.monotonic() - started) * 1000, 2)
            prediction = self._prediction(
                task,
                decision,
                artifact_version=context.observations["artifact_version"],
                trace_id=context.observations["trace_id"],
                latency_ms=latency,
            )
            errors = prediction_errors(
                prediction, task, context.observations["artifact_version"]
            )
            if errors:
                trace["contract_errors"] = errors
                raise _OCRFallback("contract_invalid")
            trace.update(
                {
                    "audit_unit_id": task["audit_unit_id"],
                    "trace_id": context.observations["trace_id"],
                    "artifact_version": context.observations["artifact_version"],
                    "model": "local-ocr",
                    "calls": [],
                    "observations": [
                        {
                            "material_id": material["material_id"],
                            "page_index": material["page_index"],
                            "ocr_line_count": len(read.lines),
                            "cache_hit": bool(read.cache_hit),
                        }
                    ],
                    "execution_status": "completed",
                    "latency_ms": latency,
                    "call_count": 0,
                    "findings": [],
                    "route": "ocr_fast_path",
                    "fallback_reason": None,
                    "bbox_refined_count": 0,
                    "retry_count": 0,
                    "rule": {
                        "rule_id": rule["rule_id"],
                        "rule_version": rule["version"],
                        "title": rule["title"],
                        "execution_path": "generic_model",
                    },
                    "tolerance_ratio": TOLERANCE_RATIO,
                }
            )
            return {
                "hit": True,
                "fallback_reason": None,
                "fallback_detail": None,
                "prediction": prediction,
                "trace": trace,
            }
        except _OCRFallback as exc:
            trace["fallback_reason"] = exc.reason
            if exc.detail:
                trace["fallback_detail"] = exc.detail
            trace["latency_ms"] = round((time.monotonic() - started) * 1000, 2)
            return {
                "hit": False,
                "fallback_reason": exc.reason,
                "fallback_detail": exc.detail,
                "prediction": None,
                "trace": trace,
            }
        except Exception as exc:  # never break the slow path audit
            trace["fallback_reason"] = "router_error"
            trace["fallback_detail"] = {"error": type(exc).__name__}
            trace["latency_ms"] = round((time.monotonic() - started) * 1000, 2)
            return {
                "hit": False,
                "fallback_reason": "router_error",
                "fallback_detail": {"error": type(exc).__name__},
                "prediction": None,
                "trace": trace,
            }

    def _tool_ocr_extract(self, context: RunContext) -> Mapping[str, Any]:
        decision = self._ocr_fast_decision(context)
        context.observations["route_decision"] = decision
        trace = decision["trace"]
        router_ocr = {
            "ocr_latency_ms": trace.get("ocr_latency_ms"),
            "ocr_cache_hit": trace.get("ocr_cache_hit"),
            "ocr_line_count": trace.get("ocr_line_count"),
        }
        context.observations["router_ocr"] = router_ocr
        if not decision["hit"]:
            context.observations["fallback_reason"] = decision["fallback_reason"]
            if decision.get("fallback_detail") is not None:
                context.observations["fallback_detail"] = decision["fallback_detail"]
        return {
            "hit": bool(decision["hit"]),
            "fallback_reason": decision.get("fallback_reason"),
            "ocr_cache_hit": router_ocr["ocr_cache_hit"],
        }

    def _tool_rule_fast_eval(self, context: RunContext) -> Mapping[str, Any]:
        decision = context.observations.get("route_decision")
        if decision is None:
            raise RuntimeError("ocr_extract did not produce a route decision")
        if decision.get("hit"):
            prediction = decision["prediction"]
            trace = decision["trace"]
            issues = prediction_errors(
                prediction, dict(context.task), self.version
            )
            if not issues:
                context.observations["prediction"] = prediction
                context.observations["trace"] = trace
                context.observations["fast_path_hit"] = True
                return {
                    "hit": True,
                    "label": prediction.get("label"),
                    "audit_unit_id": prediction.get("audit_unit_id"),
                }
            context.observations["fast_path_hit"] = False
            context.observations["fallback_reason"] = "prediction_invalid"
            context.observations["fallback_detail"] = {"issues": issues}
            return {"hit": False, "fallback_reason": "prediction_invalid"}
        context.observations["fast_path_hit"] = False
        reason = decision.get("fallback_reason") or "undecidable"
        context.observations["fallback_reason"] = reason
        detail = decision.get("fallback_detail")
        if detail is not None:
            context.observations["fallback_detail"] = detail
        return {"hit": False, "fallback_reason": reason}

    def _check_model_rate_limit(self) -> None:
        if self._rate_limiter is not None and not self._rate_limiter.allow():
            raise RuntimeAbort(
                "model_rate_limited",
                "model_rate_limited",
                {"scope": getattr(self._rate_limiter, "scope", None)},
            )

    def _check_model_attempt_gates(self) -> None:
        self._check_model_rate_limit()
        if not self.circuit_breaker.allow():
            raise RuntimeAbort(
                "model_circuit_open",
                "model_circuit_open",
                {"circuit_breaker": self.circuit_breaker.snapshot()},
            )

    def _tool_extract(self, context: RunContext) -> Mapping[str, Any]:
        task = context.task
        root = context.observations["root"]
        self._check_model_attempt_gates()
        context.reserve_vlm_call(self._policy)
        attempts: list[dict[str, Any]] = []
        retries = 0
        while True:
            try:
                raw = self._model_extractor(task, root)
            except _ExtractionFailure as exc:
                raise RuntimeAbort(
                    exc.code, exc.message, exc.detail
                ) from exc
            except Exception as exc:  # noqa: BLE001 - classified below
                if not _is_transient_model_error(exc):
                    raise RuntimeAbort(
                        "invalid_material_facts",
                        "material facts are missing or unreadable",
                        {"error": type(exc).__name__},
                    ) from exc
                self.circuit_breaker.record_failure()
                attempts.append(
                    {"status": "error", "error": type(exc).__name__}
                )
                if retries >= self.max_retries:
                    raise RuntimeAbort(
                        "model_extraction_failed",
                        "model extraction failed after bounded retries",
                        {"retries": retries, "error": type(exc).__name__},
                    ) from exc
                context.reserve_vlm_call(self._policy)
                self._check_model_rate_limit()
                delay = min(
                    self.backoff_max_seconds,
                    self.backoff_base_seconds * (2**retries),
                )
                if delay > 0:
                    self._sleep(delay)
                retries += 1
                continue
            facts, usage = _normalize_extraction(raw, task)
            prompt_tokens, completion_tokens, total_tokens = _usage_counts(usage)
            self.circuit_breaker.record_success()
            context.add_tokens(total_tokens)
            attempts.append(
                {
                    "status": "completed",
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens,
                        "total_tokens": total_tokens,
                    },
                }
            )
            break
        context.observations["facts"] = facts
        context.observations["model_calls"] = attempts
        context.observations["call_count"] = len(attempts)
        context.observations["retry_count"] = retries
        return {
            "materials": len(facts),
            "retry_count": retries,
            "call_count": len(attempts),
        }

    def _prediction(
        self,
        task: Mapping[str, Any],
        decision: Mapping[str, Any],
        *,
        artifact_version: str,
        trace_id: str,
        latency_ms: float,
    ) -> dict[str, Any]:
        return {
            "audit_unit_id": task["audit_unit_id"],
            "rule_id": task["rule_id"],
            "rule_version": task["rule_version"],
            "execution_status": "completed",
            "label": decision["label"],
            "applicability": decision["applicability"],
            "reason_code": decision["reason_code"],
            "reason": decision["reason"],
            "evidence": [dict(item) for item in decision.get("evidence", [])],
            "artifact_version": artifact_version,
            "trace_id": trace_id,
            "latency_ms": latency_ms,
            "cost_units": 0,
        }

    def _tool_decide(self, context: RunContext) -> Mapping[str, Any]:
        task = context.task
        rule = context.observations["rule"]
        facts = context.observations["facts"]
        evaluator = _EVALUATORS[rule["rule_id"]]
        decision = evaluator(task, facts)
        trace_id = str(context.observations["trace_id"])
        prediction = self._prediction(
            task,
            decision,
            artifact_version=context.observations["artifact_version"],
            trace_id=trace_id,
            latency_ms=0.0,
        )
        observations = [
            {
                "material_id": material_id,
                "kind": payload.get("kind"),
                "fact_keys": sorted(str(key) for key in payload),
            }
            for material_id, payload in sorted(
                facts.items(), key=lambda item: str(item[0])
            )
        ]
        calls = [
            dict(item)
            for item in (context.observations.get("model_calls") or [])
            if isinstance(item, Mapping)
        ]
        call_count = context.observations.get("call_count")
        if type(call_count) is not int or call_count < 0:
            call_count = len(calls)
        route = "vlm_slow_path" if self.ocr_fast_path else "standalone_rules"
        trace: dict[str, Any] = {
            "audit_unit_id": task["audit_unit_id"],
            "rule_id": task["rule_id"],
            "rule_version": task["rule_version"],
            "trace_id": trace_id,
            "artifact_version": context.observations["artifact_version"],
            "model": context.observations["model"],
            "mode": "standalone",
            "calls": calls,
            "observations": observations,
            "execution_status": "completed",
            "latency_ms": 0.0,
            "call_count": call_count,
            "findings": [],
            "route": route,
            "fallback_reason": context.observations.get("fallback_reason")
            if self.ocr_fast_path
            else None,
            "ocr_latency_ms": None,
            "ocr_cache_hit": None,
            "bbox_refined_count": 0,
            "retry_count": int(context.observations.get("retry_count") or 0),
            "rule": {
                "rule_id": rule["rule_id"],
                "rule_version": rule["version"],
                "title": rule["title"],
                "execution_path": "generic_model",
            },
            "tolerance_ratio": TOLERANCE_RATIO,
        }
        router_ocr = context.observations.get("router_ocr")
        if isinstance(router_ocr, Mapping):
            for key in ("ocr_latency_ms", "ocr_cache_hit", "ocr_line_count"):
                value = router_ocr.get(key)
                if value is not None:
                    trace[key] = value
        fallback_detail = context.observations.get("fallback_detail")
        if fallback_detail is not None:
            trace["fallback_detail"] = fallback_detail
        context.observations["prediction"] = prediction
        context.observations["trace"] = trace
        return {
            "label": decision["label"],
            "applicability": decision["applicability"],
            "reason_code": decision["reason_code"],
        }

    def _tool_ocr_grounding(self, context: RunContext) -> Mapping[str, Any]:
        prediction = context.observations["prediction"]
        trace = context.observations["trace"]
        root = context.observations.get("root")
        prediction = refine_prediction_evidence(
            dict(context.task),
            root,
            prediction,
            trace,
            self._ocr_engine(),
            min_confidence=self.ocr_min_confidence,
        )
        summary = trace.get("ocr_grounding")
        if isinstance(summary, Mapping):
            latency = summary.get("ocr_latency_ms")
            if isinstance(latency, (int, float)) and not isinstance(latency, bool):
                trace["ocr_latency_ms"] = round(
                    float(trace.get("ocr_latency_ms") or 0.0) + float(latency), 2
                )
            if summary.get("applied"):
                refined = summary.get("refined_count")
                if isinstance(refined, int) and not isinstance(refined, bool):
                    trace["bbox_refined_count"] = refined
            grounding_hit = (
                summary.get("ocr_cache_hit") if summary.get("pages_read") else None
            )
            if isinstance(grounding_hit, bool):
                existing = trace.get("ocr_cache_hit")
                trace["ocr_cache_hit"] = (
                    grounding_hit
                    if not isinstance(existing, bool)
                    else bool(existing and grounding_hit)
                )
        context.observations["prediction"] = prediction
        return {
            "applied": bool(summary.get("applied"))
            if isinstance(summary, Mapping)
            else False,
            "bbox_refined_count": trace.get("bbox_refined_count"),
        }

    # -- result shapes -------------------------------------------------------

    def _error_result(
        self,
        task: Mapping[str, Any],
        trace_id: str,
        code: str,
        message: str,
        detail: Any,
        started: float,
        *,
        run: Any = None,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        latency = round((time.monotonic() - started) * 1000, 2)
        prediction = {
            "audit_unit_id": task.get("audit_unit_id") or "",
            "rule_id": task.get("rule_id") or "",
            "rule_version": task.get("rule_version") or "",
            "execution_status": "error",
            "label": None,
            "applicability": None,
            "reason_code": "execution_error",
            "reason": message,
            "evidence": [],
            "artifact_version": self.version,
            "trace_id": trace_id,
            "latency_ms": latency,
            "cost_units": None,
            "error_code": code,
        }
        trace = {
            "audit_unit_id": prediction["audit_unit_id"],
            "rule_id": prediction["rule_id"],
            "rule_version": prediction["rule_version"],
            "trace_id": trace_id,
            "artifact_version": self.version,
            "model": self.model,
            "mode": self.mode,
            "calls": [],
            "observations": [],
            "execution_status": "error",
            "latency_ms": latency,
            "call_count": 0,
            "findings": [],
            "error_code": code,
            "route": "standalone_rules",
            "fallback_reason": None,
            "ocr_latency_ms": None,
            "ocr_cache_hit": None,
            "bbox_refined_count": 0,
            "retry_count": 0,
        }
        if detail is not None:
            trace["error_detail"] = detail
        if run is not None:
            trace.update(run.trace_fields())
        metrics = self._metrics(prediction, trace)
        self._observe_job_metrics(metrics)
        return prediction, trace, metrics

    @staticmethod
    def _attach_runtime(trace: dict[str, Any], run: Any) -> dict[str, Any]:
        if run is not None and hasattr(run, "trace_fields"):
            trace.update(run.trace_fields())
        return trace

    def _stage_steps(self, prediction: Mapping[str, Any]) -> list[dict[str, Any]]:
        status = prediction.get("execution_status")
        if status == "completed":
            return [{"step": name, "status": "completed"} for name in STEP_NAMES]
        index = _STAGE_BY_ERROR.get(str(prediction.get("error_code")), 2)
        steps: list[dict[str, Any]] = []
        for position, name in enumerate(STEP_NAMES):
            if position < index:
                steps.append({"step": name, "status": "completed"})
            elif position == index:
                steps.append(
                    {
                        "step": name,
                        "status": "error",
                        "error_code": prediction.get("error_code"),
                    }
                )
            else:
                steps.append({"step": name, "status": "skipped"})
        return steps

    def _metrics(
        self,
        prediction: Mapping[str, Any],
        trace: Mapping[str, Any],
    ) -> dict[str, Any]:
        steps = self._stage_steps(prediction)
        calls = trace.get("calls")
        prompt_tokens, completion_tokens, total_tokens = _trace_usage(calls)
        call_count = trace.get("call_count")
        if type(call_count) is not int or call_count < 0:
            call_count = len(calls) if isinstance(calls, list) else 0
        route = trace.get("route", "standalone_rules")
        return {
            "steps": steps,
            "steps_json": json.dumps(steps, ensure_ascii=False),
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "latency_ms": prediction.get("latency_ms"),
            "call_count": call_count,
            "cache_hits": 0,
            "cache_hit": False,
            "model": "local-ocr" if route == "ocr_fast_path" else self.model,
            "artifact_version": self.version,
            "mode": self.mode,
            "trace_id": prediction.get("trace_id"),
            "execution_status": prediction.get("execution_status"),
            "label": prediction.get("label"),
            "applicability": prediction.get("applicability"),
            "error_code": prediction.get("error_code"),
            "route": route,
            "fallback_reason": trace.get("fallback_reason"),
            "ocr_latency_ms": trace.get("ocr_latency_ms"),
            "ocr_cache_hit": trace.get("ocr_cache_hit"),
            "bbox_refined_count": trace.get("bbox_refined_count", 0),
            "retry_count": trace.get("retry_count", 0),
        }

    def _observe_job_metrics(self, metrics: Mapping[str, Any]) -> None:
        if self.metrics is None:
            return
        self.metrics.record_job(
            status="completed",
            execution_status=metrics.get("execution_status"),
            route=metrics.get("route"),
            cache_hits=int(metrics.get("cache_hits") or 0),
            vlm_calls=int(metrics.get("call_count") or 0),
            prompt_tokens=int(metrics.get("prompt_tokens") or 0),
            completion_tokens=int(metrics.get("completion_tokens") or 0),
            latency_ms=metrics.get("latency_ms"),
        )


def standalone_adapter(
    artifacts_dir: str | Path | None = None,
    *,
    metrics: Any = None,
    settings: Any = None,
    **options: Any,
) -> StandaloneAdapter:
    return StandaloneAdapter(
        artifacts_dir, metrics=metrics, settings=settings, **options
    )


# ---------------------------------------------------------------------------
# Governance (standalone release + feedback demo)
# ---------------------------------------------------------------------------


class StandaloneGovernance:
    """File-backed release management for the standalone engine."""

    def __init__(self, app: Any, database: Any) -> None:
        settings = app.state.settings
        base = Path(settings.audit_data_dir) / "governance-standalone"
        self.app = app
        self.db = database
        self.root = base
        self.candidates_dir = base / "candidates"
        self.evals_dir = base / "evals"
        self.feedback_dir = base / "feedback"
        self.gate_dir = base / "gate"
        self.state_path = base / "releases.json"
        self._lock = threading.RLock()
        for directory in (
            self.root,
            self.candidates_dir,
            self.evals_dir,
            self.feedback_dir,
            self.gate_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self._baseline = ensure_engine_build(base / "baseline-build")

    @property
    def release_guard(self) -> Any:
        """Shared intake latch owned by the application state."""
        return getattr(self.app.state, "release_guard", None)

    # -- state ---------------------------------------------------------------

    def _initial_state(self) -> dict[str, Any]:
        digest = _path_digest(self._baseline)
        return {
            "baseline": {"path": str(self._baseline), "sha256": digest},
            "active": {
                "path": str(self._baseline),
                "sha256": digest,
                "candidate_id": None,
            },
            "history": [],
        }

    def _state(self) -> dict[str, Any]:
        if not self.state_path.is_file():
            _write_json(self.state_path, self._initial_state())
        payload = _read_json(self.state_path)
        if not isinstance(payload, dict):
            raise GovernanceError("release_state_invalid", "release state is not an object", status=500)
        if self._is_distributed():
            try:
                pointer = self.db.get_release_pointer()
            except Exception:  # noqa: BLE001
                pointer = None
            if pointer is not None and getattr(pointer, "active_sha256", None):
                overlay = dict(payload)
                active = dict(payload.get("active") or {})
                active["sha256"] = pointer.active_sha256
                object_key = getattr(pointer, "active_object_key", None)
                if object_key:
                    active["object_key"] = object_key
                overlay["active"] = active
                payload = overlay
        return payload

    def _write_state(self, state: Mapping[str, Any]) -> None:
        _write_json(self.state_path, dict(state))

    def _baseline_path(self) -> Path:
        ensure_engine_build(self._baseline)
        state = self._state()
        expected = (state.get("baseline") or {}).get("sha256")
        if expected and expected != _path_digest(self._baseline):
            raise GovernanceError(
                "baseline_changed",
                "the baseline artifact no longer matches the release state",
                status=409,
            )
        return self._baseline

    def _cookie(self) -> Path:
        return self.root / ".session-cookie"

    def _worker_busy(self) -> bool:
        for status in ("queued", "running"):
            if self.db.list_jobs(status=status, limit=1):
                return True
        worker = getattr(self.app.state, "worker_manager", None)
        return bool(worker is not None and getattr(worker, "queue_depth", 0))

    @staticmethod
    def _event_json(record: Any) -> dict[str, Any]:
        return {
            "event_id": record.event_id,
            "action": record.action,
            "baseline_sha256": record.baseline_sha256,
            "candidate_sha256": record.candidate_sha256,
            "active_sha256": record.active_sha256,
            "loaded_engine": record.loaded_engine,
            "promotion_eligible": record.promotion_eligible,
            "gate_report_path": record.gate_report_path,
            "detail": record.detail,
            "created_at": record.created_at,
        }

    def _record_event(
        self,
        action: str,
        *,
        baseline_sha256: str | None = None,
        candidate_sha256: str | None = None,
        active_sha256: str | None = None,
        loaded_engine: str | None = None,
        promotion_eligible: bool | None = None,
        gate_report_path: str | None = None,
        detail: Any = None,
    ) -> None:
        self.db.add_release_event(
            event_id=f"rel_{uuid4().hex[:16]}",
            action=action,
            baseline_sha256=baseline_sha256,
            candidate_sha256=candidate_sha256,
            active_sha256=active_sha256,
            loaded_engine=loaded_engine,
            promotion_eligible=promotion_eligible,
            gate_report_path=gate_report_path,
            detail=detail,
        )

    def releases(self) -> dict[str, Any]:
        state = self._state()
        adapter = getattr(self.app.state, "adapter", None)
        return {
            "baseline": state["baseline"],
            "active": state["active"],
            "history": state.get("history", []),
            "loaded_engine": getattr(adapter, "version", None),
            "events": [
                self._event_json(record)
                for record in self.db.list_release_events(50)
            ],
        }

    # -- evaluation ----------------------------------------------------------

    @contextmanager
    def _batch_workspace(self, batch_id: str):
        batch = self.db.get_batch(batch_id)
        if batch is None:
            raise GovernanceError("batch_not_found", "batch not found", status=404)
        if self._is_distributed():
            store = getattr(self.app.state, "material_store", None)
            with distributed_batch_input(
                self.db,
                store,
                batch,
                getattr(self.app.state, "settings", None),
            ) as (tasks, root):
                yield batch, tasks, root
            return
        if not batch.input_root:
            raise GovernanceError(
                "batch_input_missing", "batch has no input root", status=409
            )
        input_root = Path(batch.input_root)
        tasks_path = input_root / "tasks.jsonl"
        if not tasks_path.is_file():
            raise GovernanceError(
                "batch_input_missing",
                "batch input root has no tasks.jsonl",
                status=409,
            )
        yield batch, _read_rows(tasks_path), input_root

    def _resolve_references(
        self,
        tasks: Sequence[Mapping[str, Any]],
        input_root: Path,
        references: Any,
    ) -> list[dict[str, Any]]:
        task_ids = [str(task["audit_unit_id"]) for task in tasks]
        allowed = set(task_ids)
        if references is not None:
            rows = list(references)
            resolved: dict[str, dict[str, Any]] = {}
            for row in rows:
                if not isinstance(row, Mapping):
                    raise GovernanceError("invalid_references", "reference row must be an object", status=422)
                uid = row.get("audit_unit_id")
                if uid in allowed:
                    resolved[str(uid)] = dict(row)
            if not resolved:
                raise GovernanceError(
                    "references_missing",
                    "no reference rows match the batch",
                    status=422,
                )
            return [resolved[uid] for uid in task_ids if uid in resolved]

        candidates = [
            input_root / "references.jsonl",
            input_root.parent / "references" / "audit_gold.jsonl",
        ]
        if self._is_distributed():
            try:
                candidates.append(
                    self._gate_input_root() / "references.jsonl"
                )
            except Exception:  # noqa: BLE001 - optional local fixture cache
                pass
        for candidate in candidates:
            if not candidate.is_file():
                continue
            resolved = {}
            for row in _read_rows(candidate):
                uid = row.get("audit_unit_id")
                if uid in allowed:
                    resolved[str(uid)] = row
            if resolved:
                return [resolved[uid] for uid in task_ids if uid in resolved]
        raise GovernanceError(
            "references_missing",
            "no reference rows match the batch",
            status=422,
        )

    @staticmethod
    def _conclusion_metrics(
        tasks: Sequence[Mapping[str, Any]],
        outputs: Mapping[str, Mapping[str, Any]],
        references: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, Any]:
        total = len(tasks)
        correct = 0
        protocol_valid = 0
        execution_errors = 0
        for task in tasks:
            uid = str(task["audit_unit_id"])
            prediction = outputs.get(uid)
            reference = references.get(uid, {})
            if prediction is None:
                continue
            issues = prediction_errors(prediction, task, prediction.get("artifact_version"))
            if prediction.get("execution_status") == "error":
                execution_errors += 1
                continue
            if not issues:
                protocol_valid += 1
            if (
                prediction.get("label") == reference.get("label")
                and prediction.get("applicability") == reference.get("applicability")
            ):
                correct += 1
        return {
            "task_count": total,
            "correct": correct,
            "accuracy": round(correct / total, 6) if total else 0.0,
            "protocol_valid_rate": round(protocol_valid / total, 6) if total else 0.0,
            "execution_error_rate": round(execution_errors / total, 6) if total else 0.0,
        }

    @staticmethod
    def _evidence_metrics(
        tasks: Sequence[Mapping[str, Any]],
        outputs: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, Any]:
        total = len(tasks)
        with_evidence = 0
        items = 0
        for task in tasks:
            prediction = outputs.get(str(task["audit_unit_id"])) or {}
            evidence = prediction.get("evidence")
            if isinstance(evidence, list) and evidence:
                with_evidence += 1
                items += len(evidence)
        return {
            "task_count": total,
            "with_evidence": with_evidence,
            "evidence_coverage": round(with_evidence / total, 6) if total else 0.0,
            "average_evidence_items": round(items / total, 6) if total else 0.0,
        }

    def evaluate_batch(
        self,
        batch_id: str,
        *,
        plugins: Sequence[str] = ("conclusion", "evidence"),
        references: Any = None,
    ) -> dict[str, Any]:
        selected = [str(plugin) for plugin in plugins]
        if not selected:
            raise GovernanceError(
                "invalid_plugins", "at least one plugin is required", status=422
            )
        with self._batch_workspace(batch_id) as (_batch, tasks, input_root):
            rows = self._resolve_references(tasks, input_root, references)
            resolved = {str(row["audit_unit_id"]): row for row in rows}
            outputs = {
                str(job.audit_unit_id): dict(job.prediction)
                for job in self.db.list_jobs(batch_id=batch_id, limit=10000)
                if job.prediction
            }
            eval_run_id = f"eval_{uuid4().hex[:16]}"
            directory = self.evals_dir / eval_run_id
            directory.mkdir(parents=True, exist_ok=True)
            _write_rows(directory / "inputs.jsonl", tasks)
            _write_rows(directory / "outputs.jsonl", outputs.values())
            _write_rows(directory / "references.jsonl", rows)
            results: list[dict[str, Any]] = []
            for plugin in selected:
                if plugin == "conclusion":
                    metrics = self._conclusion_metrics(tasks, outputs, resolved)
                elif plugin == "evidence":
                    metrics = self._evidence_metrics(tasks, outputs)
                else:
                    results.append(
                        {
                            "eval_id": f"{eval_run_id}_{plugin}",
                            "plugin_id": plugin,
                            "status": "failed",
                            "metrics": None,
                            "diagnostics_count": 0,
                            "report_path": None,
                            "detail": "unsupported_plugin",
                        }
                    )
                    continue
                report = {
                    "eval_run_id": eval_run_id,
                    "plugin_id": plugin,
                    "batch_id": batch_id,
                    "metrics": metrics,
                    "diagnostics": [],
                }
                report_path = directory / f"{plugin}.json"
                _write_json(report_path, report)
                eval_id = f"{eval_run_id}_{plugin}"
                report_object_key = None
                report_sha256 = None
                if self._is_distributed():
                    store = getattr(self.app.state, "material_store", None)
                    if store is not None:
                        report_bytes = report_path.read_bytes()
                        report_object_key = (
                            f"governance/reports/{eval_id}/{plugin}.json"
                        )
                        report_sha256 = hashlib.sha256(report_bytes).hexdigest()
                        store.put_bytes(
                            report_object_key,
                            report_bytes,
                            media_type="application/json",
                        )
                self.db.add_eval_report(
                    eval_id=eval_id,
                    batch_id=batch_id,
                    plugin_id=plugin,
                    status="completed",
                    metrics=metrics,
                    diagnostics_count=0,
                    report_path=str(report_path),
                    report_object_key=report_object_key,
                    report_sha256=report_sha256,
                )
                results.append(
                    {
                        "eval_id": eval_id,
                        "plugin_id": plugin,
                        "status": "completed",
                        "metrics": metrics,
                        "diagnostics_count": 0,
                        "report_path": str(report_path),
                        "report_object_key": report_object_key,
                        "report_sha256": report_sha256,
                    }
                )
            if not any(item["status"] == "completed" for item in results):
                raise GovernanceError(
                    "evaluation_failed",
                    "no evaluation plugin completed",
                    status=502,
                    detail=results,
                )
            return {
                "eval_run_id": eval_run_id,
                "batch_id": batch_id,
                "total_tasks": len(tasks),
                "plugins": results,
            }

    def get_eval(self, eval_id: str) -> dict[str, Any]:
        record = self.db.get_eval_report(eval_id)
        if record is None:
            raise GovernanceError("eval_not_found", "eval report not found", status=404)
        return {
            "eval_id": record.eval_id,
            "batch_id": record.batch_id,
            "plugin_id": record.plugin_id,
            "status": record.status,
            "metrics": record.metrics,
            "diagnostics_count": record.diagnostics_count,
            "report_path": record.report_path,
            "report_object_key": getattr(record, "report_object_key", None),
            "report_sha256": getattr(record, "report_sha256", None),
            "created_at": record.created_at,
        }

    # -- candidates ----------------------------------------------------------

    def _is_distributed(self) -> bool:
        settings = getattr(self.app.state, "settings", None)
        return bool(getattr(settings, "is_distributed", False))

    def _required_release_lock(self) -> Any:
        coordination = getattr(self.app.state, "coordination", None)
        if coordination is None:
            raise ReleaseInProgress("distributed release lock unavailable")
        getter = getattr(coordination, "release_lock", None)
        if not callable(getter):
            raise ReleaseInProgress("distributed release lock unavailable")
        lock = getter()
        if lock is None:
            raise ReleaseInProgress("distributed release lock unavailable")
        return lock

    def _start_guard_renewer(self, guard: Any) -> tuple[threading.Event, threading.Thread]:
        stop = threading.Event()

        def _loop() -> None:
            while not stop.wait(20.0):
                try:
                    if not guard.renew():
                        guard.lost = True
                        return
                except Exception:  # noqa: BLE001
                    guard.lost = True
                    return

        thread = threading.Thread(target=_loop, name="standalone-release-renew", daemon=True)
        thread.start()
        return stop, thread

    def _publish_distributed_artifact(self, directory: Path) -> dict[str, Any]:
        store = getattr(self.app.state, "material_store", None)
        if store is None:
            raise GovernanceError(
                "artifact_store_unavailable",
                "distributed material store is unavailable",
                status=503,
            )
        from service.backends.artifacts import publish_artifact

        key, sha = publish_artifact(
            Path(directory), store, prefix="governance/artifacts"
        )
        return {"active_object_key": key, "active_path": None}

    def _apply_standalone_adapter(self, replacement: Any) -> None:
        settings = self.app.state.settings
        previous = getattr(self.app.state, "adapter", None)
        settings.audit_artifacts_dir = Path(replacement.artifacts_dir)
        self.app.state.adapter = replacement
        self.app.state.adapter_error = None
        worker = getattr(self.app.state, "worker_manager", None)
        if worker is not None:
            worker.adapter = replacement
        if previous is not None and hasattr(previous, "metrics"):
            try:
                replacement.attach_metrics(previous.metrics)
            except Exception:  # noqa: BLE001
                pass
        from service import kernel_env

        kernel_env.reset_engine_state()
        if previous is not None and previous is not replacement and hasattr(previous, "close"):
            try:
                previous.close()
            except Exception:  # noqa: BLE001
                pass

    def register_candidate(self, build: str | Path) -> dict[str, Any]:
        source = Path(build).expanduser()
        if not (source / "artifact_manifest.json").is_file():
            raise GovernanceError(
                "candidate_invalid",
                "candidate build has no artifact_manifest.json",
                status=422,
            )
        candidate_id = _path_digest(source)[:16]
        destination = self.candidates_dir / candidate_id
        if destination.exists():
            shutil.rmtree(destination)
        self.candidates_dir.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination)
        receipt = {
            "candidate_id": candidate_id,
            "path": str(destination),
            "sha256": _path_digest(destination),
            "engine_sha256": "sha256:" + _tree_digest(destination / "engine"),
        }
        if self._is_distributed():
            store = getattr(self.app.state, "material_store", None)
            if store is None:
                raise GovernanceError(
                    "artifact_store_unavailable",
                    "distributed material store is unavailable",
                    status=503,
                )
            from service.backends.artifacts import publish_artifact

            key, sha = publish_artifact(
                destination, store, prefix="governance/candidates", name=candidate_id
            )
            receipt["object_key"] = key
            receipt["published_version"] = sha
            store.put_bytes(
                f"governance/candidates/{candidate_id}.json",
                json.dumps(receipt, ensure_ascii=False).encode("utf-8"),
                media_type="application/json",
            )
        _write_json(self.candidates_dir / f"{candidate_id}.json", receipt)
        return receipt

    def _candidate_path(self, candidate_id: str) -> Path:
        receipt_path = self.candidates_dir / f"{candidate_id}.json"
        if not receipt_path.is_file() and self._is_distributed():
            store = getattr(self.app.state, "material_store", None)
            if store is not None:
                try:
                    receipt = json.loads(
                        store.get_bytes(f"governance/candidates/{candidate_id}.json")
                    )
                    from service.backends.artifacts import materialize_artifact

                    materialized = materialize_artifact(
                        store,
                        object_key=receipt["object_key"],
                        expected_sha256=receipt["published_version"],
                        target_root=self.candidates_dir,
                    )
                    destination = self.candidates_dir / candidate_id
                    if materialized != destination:
                        if destination.exists():
                            shutil.rmtree(destination, ignore_errors=True)
                        shutil.move(str(materialized), str(destination))
                    receipt["path"] = str(destination)
                    _write_json(receipt_path, receipt)
                except Exception:  # noqa: BLE001 - fall through to not_found
                    pass
        if not receipt_path.is_file():
            raise GovernanceError("candidate_not_found", "unknown candidate", status=404)
        receipt = _read_json(receipt_path)
        path = Path(str(receipt.get("path", "")))
        if not path.is_dir():
            raise GovernanceError("candidate_not_found", "candidate build is missing", status=404)
        if _path_digest(path) != receipt.get("sha256"):
            raise GovernanceError(
                "candidate_changed",
                "candidate build no longer matches its receipt",
                status=409,
            )
        return path

    # -- feedback ------------------------------------------------------------

    def feedback(
        self,
        batch_id: str,
        items: Sequence[Mapping[str, Any]],
        *,
        feedback_id: str | None = None,
    ) -> dict[str, Any]:
        with self._batch_workspace(batch_id) as (_batch, tasks, input_root):
            known = {str(task["audit_unit_id"]): task for task in tasks}
            identifier = feedback_id or f"fb_{uuid4().hex[:16]}"
            pattern = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
            if not pattern.fullmatch(identifier):
                raise GovernanceError(
                    "invalid_feedback_id", "feedback id is not safe", status=422
                )
            directory = self.feedback_dir / identifier
            if directory.exists():
                raise GovernanceError(
                    "feedback_conflict", "feedback id already exists", status=409
                )
            inputs = directory / "inputs"
            inputs.mkdir(parents=True)
            decisions: list[dict[str, Any]] = []
            packets: list[dict[str, Any]] = []
            for index, item in enumerate(items):
                if not isinstance(item, Mapping):
                    raise GovernanceError(
                        "invalid_feedback",
                        "feedback item must be an object",
                        status=422,
                    )
                uid = item.get("audit_unit_id")
                task = known.get(str(uid))
                if task is None:
                    raise GovernanceError(
                        "unknown_audit_unit",
                        f"audit unit {uid!r} is not part of the batch",
                        status=422,
                    )
                packet_id = f"{identifier}-{index + 1}"
                for material in task.get("materials", []):
                    relative = Path(str(material["relative_path"]))
                    source = (input_root / relative).resolve()
                    if (
                        not relative.parts
                        or input_root.resolve() not in source.parents
                    ):
                        raise GovernanceError(
                            "unsafe_material_path",
                            "a feedback material escapes its input directory",
                            status=422,
                        )
                    target = inputs / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)
                packets.append(
                    {
                        "packet_id": packet_id,
                        "audit_unit_id": uid,
                        "teacher_proposal": item.get("teacher_proposal"),
                        "teacher_source": item.get(
                            "teacher_source", "manual_review"
                        ),
                    }
                )
                decisions.append({"audit_unit_id": uid, "action": "confirmed"})
            packet = {
                "schema_version": "1.0",
                "feedback_id": identifier,
                "base_artifact_sha256": _path_digest(self._baseline),
                "items": packets,
            }
            _write_json(directory / "packet.json", packet)
            candidate_build = directory / "candidate"
            shutil.copytree(self._baseline, candidate_build)
            document = _read_json(candidate_build / "engine" / "kernel.json")
            document["profile"] = "candidate"
            document["profile_revision"] = identifier
            _write_json(candidate_build / "engine" / "kernel.json", document)
            _write_json(
                candidate_build / "iteration_report.json",
                {"action": "accept", "decisions": decisions},
            )
            receipt = self.register_candidate(candidate_build)
            feedback_object_key = None
            feedback_sha256 = None
            if self._is_distributed():
                store = getattr(self.app.state, "material_store", None)
                if store is not None:
                    from service.backends.artifacts import pack_directory

                    package = pack_directory(directory)
                    feedback_object_key = f"governance/feedback/{identifier}.zip"
                    feedback_sha256 = hashlib.sha256(package).hexdigest()
                    store.put_bytes(
                        feedback_object_key,
                        package,
                        media_type="application/zip",
                    )
                    store.put_bytes(
                        f"governance/feedback/{identifier}.json",
                        json.dumps(
                            {
                                "feedback_id": identifier,
                                "candidate_id": receipt["candidate_id"],
                                "candidate_sha256": receipt["sha256"],
                                "object_key": feedback_object_key,
                                "sha256": feedback_sha256,
                            },
                            ensure_ascii=False,
                        ).encode("utf-8"),
                        media_type="application/json",
                    )
            return {
                "feedback_id": identifier,
                "base_artifact_sha256": packet["base_artifact_sha256"],
                "action": "accept",
                "candidate_id": receipt["candidate_id"],
                "candidate_sha256": receipt["sha256"],
                "candidate_engine": receipt["engine_sha256"],
                "decisions": decisions,
                "feedback_object_key": feedback_object_key,
                "feedback_sha256": feedback_sha256,
            }

    # -- gate, activate, rollback -------------------------------------------

    def _gate_cases(
        self,
    ) -> tuple[Path, list[dict[str, Any]], dict[str, str]]:
        settings = self.app.state.settings
        root = ensure_standalone_demo_dataset(dataset_root(settings))
        tasks = {
            str(task["audit_unit_id"]): task
            for task in _read_rows(root / "tasks.jsonl")
        }
        reference_labels = {
            str(row["audit_unit_id"]): str(row["label"])
            for row in _read_rows(root / "references.jsonl")
        }
        selected = [tasks[uid] for uid in GATE_UIDS if uid in tasks]
        expected = {
            str(task["audit_unit_id"]): reference_labels[str(task["audit_unit_id"])]
            for task in selected
        }
        return root, selected, expected

    def _labels(
        self,
        build: Path,
        tasks: Sequence[Mapping[str, Any]],
        input_root: Path,
    ) -> dict[str, str]:
        adapter = StandaloneAdapter(
            build, settings=getattr(self.app.state, "settings", None)
        )
        labels: dict[str, str] = {}
        try:
            for task in tasks:
                prediction, _trace, _metrics = adapter.execute_unit(task, input_root)
                labels[str(task["audit_unit_id"])] = str(prediction.get("label"))
        finally:
            adapter.close()
        return labels

    def _gate(self, candidate_id: str, candidate: Path) -> tuple[dict[str, Any], Path]:
        input_root, tasks, expected = self._gate_cases()
        suite = self.gate_dir / candidate_id
        if suite.exists():
            shutil.rmtree(suite)
        suite.mkdir(parents=True)
        baseline = self._baseline_path()
        before = self._labels(baseline, tasks, input_root)
        after = self._labels(candidate, tasks, input_root)
        eligible = before == expected and after == expected
        receipt = {
            "candidate_id": candidate_id,
            "comparison_inputs_valid": True,
            "promotion_eligible": eligible,
            "expected": expected,
            "baseline": before,
            "candidate": after,
        }
        _write_json(suite / "receipt.json", receipt)
        return receipt, suite

    def activate(self, candidate_id: str) -> dict[str, Any]:
        from contextlib import nullcontext

        from service.release_guard import DistributedReleaseGuard

        release_guard = self.release_guard
        guard = None
        stop = None
        thread = None
        if not self._is_distributed():
            ctx = release_guard.switch() if release_guard is not None else nullcontext()
            with ctx:
                return self._activate_locked(candidate_id)
        ctx = release_guard.switch() if release_guard is not None else nullcontext()
        with ctx:
            guard = DistributedReleaseGuard(
                self.db,
                release_lock=self._required_release_lock(),
                owner=f"standalone-governance:{uuid4().hex[:12]}",
                lease_seconds=60.0,
            )
            guard.begin()
            stop, thread = self._start_guard_renewer(guard)
            try:
                return self._activate_distributed_locked(candidate_id, guard)
            except BaseException:
                if guard is not None and getattr(guard, "active", False):
                    guard.abort()
                raise
            finally:
                if stop is not None:
                    stop.set()
                if thread is not None:
                    thread.join(timeout=2.0)

    def _activate_distributed_locked(
        self, candidate_id: str, guard: Any
    ) -> dict[str, Any]:
        with self._lock:
            state = self._state()
            baseline = self._baseline_path()
            baseline_sha = _path_digest(baseline)
            if self._worker_busy():
                raise GovernanceError(
                    "worker_busy",
                    "release state cannot change while audit jobs are in flight",
                    status=409,
                )
            candidate = self._candidate_path(candidate_id)
            receipt, suite = self._gate(candidate_id, candidate)
            candidate_sha = _path_digest(candidate)
            if not receipt.get("promotion_eligible"):
                self._record_event(
                    "activate_refused",
                    baseline_sha256=baseline_sha,
                    candidate_sha256=candidate_sha,
                    active_sha256=state["active"]["sha256"],
                    loaded_engine=getattr(self.app.state.adapter, "version", None),
                    promotion_eligible=False,
                    gate_report_path=str(suite / "receipt.json"),
                    detail={"reason": "protection_gate"},
                )
                raise GovernanceError(
                    "gate_rejected",
                    "candidate did not pass the protection gate",
                    status=409,
                    detail=receipt,
                )
            settings = self.app.state.settings
            replacement = StandaloneAdapter(
                candidate,
                settings=settings,
                shared_coordination=getattr(self.app.state, "coordination", None),
            )
            expected = dict(receipt.get("expected") or {})
            before = self._labels(baseline, self._gate_tasks(), self._gate_input_root())
            tasks = self._gate_tasks()
            input_root = self._gate_input_root()
            after = self._labels(candidate, tasks, input_root)
            if after != expected:
                replacement.close()
                raise GovernanceError(
                    "probe_mismatch",
                    "the candidate engine did not reproduce the expected verdicts",
                    status=502,
                    detail={"expected": expected, "observed": after},
                )
            if getattr(guard, "lost", False) or not guard.renew():
                replacement.close()
                raise ReleaseInProgress("distributed release switch lease was lost")
            fields = self._publish_distributed_artifact(candidate)
            if getattr(guard, "lost", False) or not guard.renew():
                replacement.close()
                raise ReleaseInProgress("distributed release switch lease was lost")
            pointer = guard.commit(replacement.version, **fields)
            if getattr(pointer, "active_sha256", None) != replacement.version:
                replacement.close()
                raise GovernanceError(
                    "release_pointer_mismatch",
                    "committed release pointer does not match the candidate",
                    status=409,
                )
            self._apply_standalone_adapter(replacement)
            # Local release metadata is a derived cache; PG pointer is authority.
            try:
                derived = dict(state)
                previous = dict(state.get("active") or {})
                derived["active"] = {
                    "path": str(candidate),
                    "sha256": replacement.version,
                    "candidate_id": candidate_id,
                    "object_key": fields["active_object_key"],
                }
                derived.setdefault("history", []).append(
                    {
                        "action": "activate",
                        "candidate_id": candidate_id,
                        "previous": previous,
                        "sha256": replacement.version,
                    }
                )
                self._write_state(derived)
            except Exception:  # noqa: BLE001
                pass
            self._record_event(
                "activate",
                baseline_sha256=baseline_sha,
                candidate_sha256=candidate_sha,
                active_sha256=replacement.version,
                loaded_engine=replacement.version,
                promotion_eligible=True,
                gate_report_path=str(suite / "receipt.json"),
                detail={"probe_labels_before": before, "probe_labels_after": after},
            )
            return {
                "action": "activate",
                "candidate_id": candidate_id,
                "baseline_sha256": baseline_sha,
                "candidate_sha256": candidate_sha,
                "active": self._state()["active"],
                "loaded_engine": replacement.version,
                "promotion_eligible": True,
                "gate_report": str(suite / "receipt.json"),
                "probe": {"before": before, "after": after},
            }

    def _activate_locked(self, candidate_id: str) -> dict[str, Any]:
        with self._lock:
            state = self._state()
            baseline = self._baseline_path()
            baseline_sha = _path_digest(baseline)
            if self._worker_busy():
                raise GovernanceError(
                    "worker_busy",
                    "release state cannot change while audit jobs are in flight",
                    status=409,
                )
            candidate = self._candidate_path(candidate_id)
            receipt, suite = self._gate(candidate_id, candidate)
            candidate_sha = _path_digest(candidate)
            if not receipt.get("promotion_eligible"):
                self._record_event(
                    "activate_refused",
                    baseline_sha256=baseline_sha,
                    candidate_sha256=candidate_sha,
                    active_sha256=state["active"]["sha256"],
                    loaded_engine=getattr(self.app.state.adapter, "version", None),
                    promotion_eligible=False,
                    gate_report_path=str(suite / "receipt.json"),
                    detail={"reason": "protection_gate"},
                )
                raise GovernanceError(
                    "gate_rejected",
                    "candidate did not pass the protection gate",
                    status=409,
                    detail=receipt,
                )
            expected = dict(receipt.get("expected") or {})
            before = self._labels(baseline, self._gate_tasks(), self._gate_input_root())
            previous = dict(state["active"])
            state["active"] = {
                "path": str(candidate),
                "sha256": candidate_sha,
                "candidate_id": candidate_id,
            }
            state.setdefault("history", []).append(
                {
                    "action": "activate",
                    "candidate_id": candidate_id,
                    "previous": previous,
                    "sha256": candidate_sha,
                }
            )
            self._write_state(state)
            try:
                loaded_engine = self._switch_runtime(candidate)
                after = self._labels(candidate, self._gate_tasks(), self._gate_input_root())
            except Exception as exc:  # noqa: BLE001 - recover before raising
                self._recover(state, previous)
                if isinstance(exc, GovernanceError):
                    raise
                raise GovernanceError(
                    "runtime_switch_failed",
                    "the service could not load the promoted engine",
                    status=500,
                    detail=type(exc).__name__,
                ) from exc
            if after != expected:
                self._recover(state, previous)
                raise GovernanceError(
                    "probe_mismatch",
                    "the activated engine did not reproduce the expected verdicts",
                    status=502,
                    detail={"expected": expected, "observed": after},
                )
            self._record_event(
                "activate",
                baseline_sha256=baseline_sha,
                candidate_sha256=candidate_sha,
                active_sha256=candidate_sha,
                loaded_engine=loaded_engine,
                promotion_eligible=True,
                gate_report_path=str(suite / "receipt.json"),
                detail={"probe_labels_before": before, "probe_labels_after": after},
            )
            return {
                "action": "activate",
                "candidate_id": candidate_id,
                "baseline_sha256": baseline_sha,
                "candidate_sha256": candidate_sha,
                "active": self._state()["active"],
                "loaded_engine": loaded_engine,
                "promotion_eligible": True,
                "gate_report": str(suite / "receipt.json"),
                "probe": {"before": before, "after": after},
            }

    def _gate_input_root(self) -> Path:
        settings = self.app.state.settings
        return ensure_standalone_demo_dataset(dataset_root(settings))

    def _gate_tasks(self) -> list[dict[str, Any]]:
        root = self._gate_input_root()
        rows = {str(task["audit_unit_id"]): task for task in _read_rows(root / "tasks.jsonl")}
        return [rows[uid] for uid in GATE_UIDS if uid in rows]

    def _recover(self, state: Mapping[str, Any], previous: Mapping[str, Any]) -> None:
        restored = dict(state)
        restored["active"] = dict(previous)
        restored.setdefault("history", []).append({"action": "recover", "active": dict(previous)})
        self._write_state(restored)
        try:
            self._switch_runtime(Path(str(previous["path"])))
        except Exception:  # noqa: BLE001 - best effort recovery
            pass

    def _sync_local_release_pointer(self, version: str) -> None:
        """Keep the SQLite release pointer aligned with the loaded adapter."""
        if not isinstance(self.db, Database) or not isinstance(version, str) or not version:
            return
        pointer = self.db.get_release_pointer()
        if pointer.active_sha256 == version:
            return
        if not pointer.active_sha256:
            self.db.initialize_release_pointer(version)
            return
        owner = f"governance-local:{uuid4().hex[:12]}"
        switch = self.db.enter_release_switch(owner, 60.0)
        try:
            self.db.commit_release_pointer(
                switch.release_epoch,
                active_sha256=version,
                owner=owner,
                switch_token=switch.switch_token,
            )
        except BaseException:
            try:
                self.db.abort_release_switch(owner, switch.switch_token)
            except Exception:  # noqa: BLE001 - best effort abort before raising
                pass
            raise

    def _switch_runtime(self, build: Path) -> str:
        settings = self.app.state.settings
        replacement = StandaloneAdapter(
            build,
            settings=settings,
            shared_coordination=getattr(self.app.state, "coordination", None),
        )
        previous = getattr(self.app.state, "adapter", None)
        if getattr(settings, "is_distributed", False):
            from service.release_guard import DistributedReleaseGuard, ReleaseInProgress

            coordination = getattr(self.app.state, "coordination", None)
            if coordination is None:
                raise ReleaseInProgress("distributed release lock unavailable")
            guard = DistributedReleaseGuard(
                self.db,
                release_lock=coordination.release_lock(),
                owner=f"governance-standalone:{uuid4().hex[:12]}",
                lease_seconds=60.0,
            )
            guard.begin()
            try:
                from service.backends.artifacts import publish_artifact

                fields: dict[str, Any] = {}
                store = getattr(self.app.state, "material_store", None)
                if store is not None:
                    key, sha = publish_artifact(
                        Path(build), store, prefix="governance/artifacts"
                    )
                    if sha != replacement.version:
                        raise ReleaseInProgress("artifact version mismatch")
                    fields = {"active_object_key": key, "active_path": None}
                guard.commit(replacement.version, **fields)
            except BaseException:
                guard.abort()
                raise
        else:
            self._sync_local_release_pointer(replacement.version)
        settings.audit_artifacts_dir = Path(replacement.artifacts_dir)
        self.app.state.adapter = replacement
        self.app.state.adapter_error = None
        worker = getattr(self.app.state, "worker_manager", None)
        if worker is not None:
            worker.adapter = replacement
        if previous is not None and hasattr(previous, "metrics"):
            replacement.attach_metrics(previous.metrics)
        from service import kernel_env

        kernel_env.reset_engine_state()
        if previous is not None and previous is not replacement and hasattr(previous, "close"):
            try:
                previous.close()
            except Exception:  # noqa: BLE001 - closing is best effort
                pass
        return replacement.version

    def rollback(self) -> dict[str, Any]:
        from contextlib import nullcontext

        from service.release_guard import DistributedReleaseGuard

        release_guard = self.release_guard
        if not self._is_distributed():
            ctx = release_guard.switch() if release_guard is not None else nullcontext()
            with ctx:
                return self._rollback_locked()
        guard = None
        stop = None
        thread = None
        ctx = release_guard.switch() if release_guard is not None else nullcontext()
        with ctx:
            guard = DistributedReleaseGuard(
                self.db,
                release_lock=self._required_release_lock(),
                owner=f"standalone-governance:{uuid4().hex[:12]}",
                lease_seconds=60.0,
            )
            guard.begin()
            stop, thread = self._start_guard_renewer(guard)
            try:
                return self._rollback_distributed_locked(guard)
            except BaseException:
                if guard is not None and getattr(guard, "active", False):
                    guard.abort()
                raise
            finally:
                if stop is not None:
                    stop.set()
                if thread is not None:
                    thread.join(timeout=2.0)

    def _rollback_distributed_locked(self, guard: Any) -> dict[str, Any]:
        with self._lock:
            state = self._state()
            baseline = self._baseline_path()
            baseline_path_sha = _path_digest(baseline)
            if self._worker_busy():
                raise GovernanceError(
                    "worker_busy",
                    "release state cannot change while audit jobs are in flight",
                    status=409,
                )
            active_before = dict(state.get("active") or {})
            settings = self.app.state.settings
            replacement = StandaloneAdapter(
                baseline,
                settings=settings,
                shared_coordination=getattr(self.app.state, "coordination", None),
            )
            tasks = self._gate_tasks()
            input_root = self._gate_input_root()
            labels = self._labels(baseline, tasks, input_root)
            _root, _tasks, expected = self._gate_cases()
            match = labels == expected
            if not match:
                replacement.close()
                raise GovernanceError(
                    "rollback_probe_mismatch",
                    "the baseline engine did not reproduce the expected verdicts",
                    status=502,
                    detail={"labels": labels, "expected": expected},
                )
            if getattr(guard, "lost", False) or not guard.renew():
                replacement.close()
                raise ReleaseInProgress("distributed release switch lease was lost")
            fields = self._publish_distributed_artifact(baseline)
            if getattr(guard, "lost", False) or not guard.renew():
                replacement.close()
                raise ReleaseInProgress("distributed release switch lease was lost")
            pointer = guard.commit(replacement.version, **fields)
            if getattr(pointer, "active_sha256", None) != replacement.version:
                replacement.close()
                raise GovernanceError(
                    "release_pointer_mismatch",
                    "committed rollback pointer does not match baseline",
                    status=409,
                )
            self._apply_standalone_adapter(replacement)
            try:
                derived = dict(state)
                derived["active"] = {
                    "path": str(baseline),
                    "sha256": replacement.version,
                    "candidate_id": None,
                    "object_key": fields["active_object_key"],
                }
                derived.setdefault("history", []).append(
                    {
                        "action": "rollback",
                        "previous": active_before,
                        "sha256": replacement.version,
                    }
                )
                self._write_state(derived)
            except Exception:  # noqa: BLE001
                pass
            self._record_event(
                "rollback",
                baseline_sha256=baseline_path_sha,
                candidate_sha256=active_before.get("sha256"),
                active_sha256=replacement.version,
                loaded_engine=replacement.version,
                promotion_eligible=None,
                detail={"probe_labels": labels, "match": match},
            )
            return {
                "action": "rollback",
                "active": self._state()["active"],
                "loaded_engine": replacement.version,
                "probe": {"labels": labels, "expected": expected, "match": match},
            }

    def _rollback_locked(self) -> dict[str, Any]:
        with self._lock:
            state = self._state()
            baseline = self._baseline_path()
            if self._worker_busy():
                raise GovernanceError(
                    "worker_busy",
                    "release state cannot change while audit jobs are in flight",
                    status=409,
                )
            previous = dict(state["active"])
            state["active"] = {
                "path": str(baseline),
                "sha256": _path_digest(baseline),
                "candidate_id": None,
            }
            state.setdefault("history", []).append(
                {
                    "action": "rollback",
                    "previous": previous,
                    "sha256": state["active"]["sha256"],
                }
            )
            self._write_state(state)
            loaded_engine = self._switch_runtime(baseline)
            tasks = self._gate_tasks()
            input_root = self._gate_input_root()
            labels = self._labels(baseline, tasks, input_root)
            _root, _tasks, expected = self._gate_cases()
            match = labels == expected
            self._record_event(
                "rollback",
                baseline_sha256=state["active"]["sha256"],
                candidate_sha256=previous.get("sha256"),
                active_sha256=state["active"]["sha256"],
                loaded_engine=loaded_engine,
                promotion_eligible=None,
                detail={"probe_labels": labels, "match": match},
            )
            return {
                "action": "rollback",
                "active": self._state()["active"],
                "loaded_engine": loaded_engine,
                "probe": {"labels": labels, "expected": expected, "match": match},
            }


__all__ = [
    "CASES",
    "DATASET_VERSION",
    "PROTOCOL_VERSION",
    "StandaloneAdapter",
    "StandaloneGovernance",
    "StandaloneTransientError",
    "dataset_root",
    "engine_state",
    "ensure_engine_build",
    "ensure_standalone_demo_dataset",
    "input_errors",
    "is_program",
    "material_image",
    "prediction_errors",
    "rule_rows",
    "shim_module",
    "standalone_adapter",
    "standalone_rule_catalog",
    "visual_evidence_required",
]
