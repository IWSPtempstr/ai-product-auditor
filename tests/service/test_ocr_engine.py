"""Local PP-OCRv4 wrapper: cache, ordering and graceful degradation.

These tests inject a fake OCR engine, so the default CI run never needs the
heavy RapidOCR/OpenCV wheels from ``requirements-ocr.txt``.
"""

from __future__ import annotations

import io
import json
import threading
import unicodedata
from pathlib import Path

import pytest
from PIL import Image

from service.ocr_engine import (
    CACHE_VERSION,
    LocalOCREngine,
    OCRLine,
    OCRUnavailableError,
    parse_engine_output,
)

MATERIAL = {
    "material_id": "m1",
    "page_index": 1,
    "role": "certificate",
    "relative_path": "page.png",
    "media_type": "image/png",
}


def _png_bytes(width: int = 200, height: int = 100) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (width, height), "white").save(buffer, format="PNG")
    return buffer.getvalue()


class _FakeEngine:
    def __init__(self, rows):
        self.rows = rows
        self.calls = 0

    def __call__(self, image_bytes):
        self.calls += 1
        return self.rows, [0.0]


def _make(tmp_path: Path, fake: _FakeEngine | None = None) -> LocalOCREngine:
    return LocalOCREngine(
        cache_dir=tmp_path,
        engine_factory=(lambda: fake) if fake is not None else None,
    )


def test_from_material_reads_image_and_normalizes_bbox(tmp_path):
    fake = _FakeEngine(
        [
            [
                [[10, 10], [90, 10], [90, 40], [10, 40]],
                "Valid from: 2025-01-01",
                0.97,
            ]
        ]
    )
    engine = _make(tmp_path / "cache", fake)
    input_root = tmp_path / "input"
    input_root.mkdir()
    (input_root / "page.png").write_bytes(_png_bytes())

    read = engine.from_material(input_root, MATERIAL)

    assert read.cache_hit is False
    assert [line.raw_text for line in read.lines] == ["Valid from: 2025-01-01"]
    line = read.lines[0]
    assert line.text_nfkc == unicodedata.normalize("NFKC", line.raw_text)
    assert line.bbox == [0.05, 0.1, 0.45, 0.4]


def test_second_call_hits_memory_and_disk_cache(tmp_path):
    fake = _FakeEngine(
        [[[[10, 10], [90, 10], [90, 40], [10, 40]], "ABC 123", 0.97]]
    )
    engine = _make(tmp_path, fake)
    image = _png_bytes()
    first = engine.recognize(image)
    second = engine.recognize(image)

    assert first.cache_hit is False
    assert second.cache_hit is True
    assert second.lines == first.lines
    assert fake.calls == 1

    cached = sorted(tmp_path.glob("*.json"))
    assert len(cached) == 1
    payload = json.loads(cached[0].read_text(encoding="utf-8"))
    assert payload["version"] == CACHE_VERSION
    assert payload["lines"][0]["text_nfkc"] == "ABC 123"

    fresh_fake = _FakeEngine([])
    fresh = _make(tmp_path, fresh_fake)
    replay = fresh.recognize(image)
    assert replay.cache_hit is True
    assert replay.lines == first.lines
    assert fresh_fake.calls == 0


def test_corrupt_cache_is_recomputed(tmp_path):
    fake = _FakeEngine(
        [[[[1, 1], [50, 1], [50, 20], [1, 20]], "HELLO", 0.9]]
    )
    engine = _make(tmp_path, fake)
    image = _png_bytes()
    key = engine.recognize(image).image_sha256
    (tmp_path / f"{key}.json").write_text("{not json", encoding="utf-8")

    replay = _make(tmp_path, fake).recognize(image)
    assert replay.cache_hit is False
    assert replay.lines[0].raw_text == "HELLO"
    assert fake.calls == 2


def test_parse_output_orders_and_drops_invalid_rows():
    width, height = 200, 100
    output = [
        [[[100, 50], [180, 50], [180, 70], [100, 70]], "second", 0.8],
        [[[10, 10], [80, 10], [80, 30], [10, 30]], "first", 0.9],
        [[[5, 5], [5, 5], [5, 5], [5, 5]], "degenerate", 0.7],
        [[[0, 0], [10, 0], [10, 10], [0, 10]], "   ", 0.6],
        [[[0, 0], [10, 0], [10, 10], [0, 10]], "bad-score", "n/a"],
    ]
    lines = parse_engine_output(output, width, height)
    assert [line.raw_text for line in lines] == ["first", "second"]
    assert lines[0].bbox == [0.05, 0.1, 0.4, 0.3]
    assert lines[1].bbox == [0.5, 0.5, 0.9, 0.7]


def test_missing_dependency_raises_ocr_unavailable(tmp_path):
    def explode():
        raise OCRUnavailableError("rapidocr-onnxruntime 未安装")

    engine = LocalOCREngine(cache_dir=tmp_path, engine_factory=explode)
    with pytest.raises(OCRUnavailableError):
        engine.recognize(_png_bytes())
    assert not list(tmp_path.glob("*.json"))


def test_concurrent_first_calls_infer_once(tmp_path):
    fake = _FakeEngine(
        [[[[10, 10], [90, 10], [90, 40], [10, 40]], "LOCKED", 0.9]]
    )
    engine = _make(tmp_path, fake)
    image = _png_bytes()
    results: list[bool] = []
    errors: list[BaseException] = []

    def run():
        try:
            results.append(engine.recognize(image).cache_hit)
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert fake.calls == 1
    assert results.count(False) == 1
    assert results.count(True) == 3


def test_ocr_line_round_trip():
    line = OCRLine(raw_text="Ａ１", text_nfkc="A1", bbox=[0.1, 0.2, 0.3, 0.4], score=0.95)
    assert OCRLine.from_dict(line.to_dict()) == line
