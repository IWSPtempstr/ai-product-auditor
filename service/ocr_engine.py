"""Local PP-OCRv4 (RapidOCR ONNX) engine wrapper for the service layer.

Image material is decoded through the active engine backend's ``vision``
module resolved read-only via :mod:`service.kernel_env` (PNG, JPEG and PDF page
render). OCR lines are cached by ``sha256(image_bytes)`` both in memory and as
atomic JSON files on disk, so repeated runs over the same page never pay twice.

The engine is deliberately optional: when ``rapidocr-onnxruntime`` (or its
OpenCV dependency) is not installed, constructing the wrapper still succeeds
and the first recognition raises :class:`OCRUnavailableError`. Callers fall
back to the model-only path instead of crashing the worker.
"""

from __future__ import annotations

import hashlib
import io
import json
import threading
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from service import kernel_env
from service.config import REPO_ROOT

DEFAULT_OCR_CACHE_DIR = REPO_ROOT / "local-runs" / "service-data" / "ocr-cache"
CACHE_VERSION = 1
# Boxes are normalized floats; six decimals is far beyond one pixel at 4K.
BBOX_PRECISION = 6

EngineFactory = Callable[[], Any]


class OCRUnavailableError(RuntimeError):
    """Raised when the optional local OCR runtime is not installed."""


def _kernel_module(name: str) -> Any:
    """Resolve a protocol/vision module through the active engine backend."""
    return kernel_env.kernel_module(name)


def _default_engine() -> Any:
    try:
        from rapidocr_onnxruntime import RapidOCR
    except ImportError as exc:  # pragma: no cover - exercised via factory injection
        raise OCRUnavailableError(
            "本地 OCR 未安装：请执行 pip install -r requirements-ocr.txt，"
            "或设置 AUDIT_OCR_* 开关保持模型基线。"
        ) from exc
    return RapidOCR()


@dataclass(frozen=True)
class OCRLine:
    """One recognized text line with a normalized ``[x1, y1, x2, y2]`` box."""

    raw_text: str
    text_nfkc: str
    bbox: list[float]
    score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "raw_text": self.raw_text,
            "text_nfkc": self.text_nfkc,
            "bbox": list(self.bbox),
            "score": self.score,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "OCRLine":
        bbox = payload["bbox"]
        if not isinstance(bbox, list) or len(bbox) != 4:
            raise ValueError("invalid cached bbox")
        return cls(
            raw_text=str(payload["raw_text"]),
            text_nfkc=str(payload["text_nfkc"]),
            bbox=[float(value) for value in bbox],
            score=float(payload["score"]),
        )


@dataclass(frozen=True)
class OCRRead:
    """Result of one page recognition."""

    lines: tuple[OCRLine, ...]
    cache_hit: bool
    image_sha256: str


def _image_size(image_bytes: bytes) -> tuple[int, int]:
    try:
        from PIL import Image
    except ImportError as exc:  # pragma: no cover - Pillow is a service dependency
        raise OCRUnavailableError("本地 OCR 需要 Pillow 读取图片尺寸。") from exc
    with Image.open(io.BytesIO(image_bytes)) as image:
        width, height = image.size
    if width <= 0 or height <= 0:
        raise ValueError("image has no pixels")
    return width, height


def _points_bbox(points: Sequence[Sequence[float]]) -> tuple[float, float, float, float] | None:
    xs = [float(point[0]) for point in points]
    ys = [float(point[1]) for point in points]
    if not xs or not ys:
        return None
    return min(xs), min(ys), max(xs), max(ys)


def _normalize_bbox(
    points: Sequence[Sequence[float]], width: int, height: int
) -> list[float] | None:
    box = _points_bbox(points)
    if box is None:
        return None
    x1, y1, x2, y2 = box
    # A degenerate polygon carries no usable evidence region.
    if x2 <= x1 or y2 <= y1:
        return None
    return [
        round(min(max(x1 / width, 0.0), 1.0), BBOX_PRECISION),
        round(min(max(y1 / height, 0.0), 1.0), BBOX_PRECISION),
        round(min(max(x2 / width, 0.0), 1.0), BBOX_PRECISION),
        round(min(max(y2 / height, 0.0), 1.0), BBOX_PRECISION),
    ]


def _reading_order(lines: Sequence[OCRLine]) -> list[OCRLine]:
    """Top-to-bottom, then left-to-right; tolerant to one-pixel jitter."""
    return sorted(lines, key=lambda line: (round(line.bbox[1], 2), round(line.bbox[0], 2)))


def parse_engine_output(
    output: Sequence[Sequence[Any]] | None, width: int, height: int
) -> list[OCRLine]:
    """Convert RapidOCR rows into normalized, ordered, NFKC-normalized lines."""
    if not output:
        return []
    lines: list[OCRLine] = []
    for row in output:
        if not isinstance(row, (list, tuple)) or len(row) < 3:
            continue
        points, text, score = row[0], row[1], row[2]
        raw = str(text).strip()
        if not raw:
            continue
        bbox = _normalize_bbox(points, width, height)
        if bbox is None:
            continue
        try:
            confidence = float(score)
        except (TypeError, ValueError):
            continue
        lines.append(
            OCRLine(
                raw_text=raw,
                text_nfkc=unicodedata.normalize("NFKC", raw),
                bbox=bbox,
                score=confidence,
            )
        )
    return _reading_order(lines)


class LocalOCREngine:
    """Thread-safe, content-addressed PP-OCRv4 wrapper.

    ``cache_dir=None`` keeps the cache in memory only (useful for tests). The
    inference lock serializes model calls because a single ONNX session is
    shared by every worker thread.
    """

    def __init__(
        self,
        cache_dir: Path | str | None = DEFAULT_OCR_CACHE_DIR,
        *,
        engine_factory: EngineFactory | None = None,
        shared_cache: Any | None = None,
        cache_version: int = CACHE_VERSION,
        engine_fingerprint: str = "local",
    ) -> None:
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.shared_cache = shared_cache
        self.cache_version = cache_version
        self.engine_fingerprint = engine_fingerprint
        if self.cache_dir is not None:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._engine_factory: EngineFactory = engine_factory or _default_engine
        self._engine: Any | None = None
        self._engine_lock = threading.Lock()
        # Reentrant: recognize() holds it across the cache double-check and the
        # nested _run_engine() call.
        self._infer_lock = threading.RLock()
        self._cache_lock = threading.Lock()
        self._memory: dict[str, tuple[OCRLine, ...]] = {}

    # -- cache ---------------------------------------------------------------
    def _cache_path(self, key: str) -> Path | None:
        if self.cache_dir is None:
            return None
        if self.cache_version == CACHE_VERSION and self.engine_fingerprint == "local":
            return self.cache_dir / f"{key}.json"
        return self.cache_dir / (
            f"v{self.cache_version}-{self.engine_fingerprint}-{key}.json"
        )

    def _read_memory(self, key: str) -> tuple[OCRLine, ...] | None:
        with self._cache_lock:
            return self._memory.get(key)

    def _read_disk(self, key: str) -> tuple[OCRLine, ...] | None:
        path = self._cache_path(key)
        if path is None:
            return None
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                return None
            if payload.get("version") != self.cache_version:
                return None
            stored_fp = payload.get("engine_fingerprint")
            if stored_fp is not None and stored_fp != self.engine_fingerprint:
                return None
            lines = tuple(OCRLine.from_dict(item) for item in payload["lines"])
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            # A truncated/hand-edited cache is ignored, then overwritten.
            return None
        with self._cache_lock:
            self._memory[key] = lines
        return lines

    def _write_cache(self, key: str, lines: Sequence[OCRLine]) -> None:
        with self._cache_lock:
            self._memory[key] = tuple(lines)
        path = self._cache_path(key)
        if path is None:
            return
        payload = {
            "version": self.cache_version,
            "engine_fingerprint": self.engine_fingerprint,
            "engine": "rapidocr-onnxruntime",
            "lines": [line.to_dict() for line in lines],
        }
        temporary: Path | None = None
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                dir=path.parent,
                prefix=f".{path.name}.",
                delete=False,
            ) as stream:
                temporary = Path(stream.name)
                json.dump(payload, stream, ensure_ascii=False)
                stream.flush()
            temporary.replace(path)
            temporary = None
        except OSError:
            # The disk cache is an optimization; a read-only volume must not
            # fail the audit.
            pass
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    # -- inference -----------------------------------------------------------
    def _load_engine(self) -> Any:
        if self._engine is None:
            with self._engine_lock:
                if self._engine is None:
                    self._engine = self._engine_factory()
        return self._engine

    def _run_engine(self, image_bytes: bytes, width: int, height: int) -> list[OCRLine]:
        engine = self._load_engine()
        with self._infer_lock:
            output, _elapsed = engine(image_bytes)
        return parse_engine_output(output, width, height)

    def recognize(self, image_bytes: bytes) -> OCRRead:
        """Recognize one encoded PNG/JPEG page, using the content cache first."""
        if not isinstance(image_bytes, (bytes, bytearray, memoryview)):
            raise TypeError("image_bytes must be bytes-like")
        raw = bytes(image_bytes)
        key = hashlib.sha256(raw).hexdigest()
        cached = self._read_memory(key)
        if cached is None:
            cached = self._read_disk(key)
        if cached is None:
            cached = self._read_shared(key)
        if cached is not None:
            return OCRRead(lines=cached, cache_hit=True, image_sha256=key)
        width, height = _image_size(raw)
        with self._infer_lock:
            # Another thread may have completed the same page while we waited.
            cached = self._read_memory(key)
            if cached is None:
                cached = self._read_disk(key)
            if cached is None:
                cached = self._read_shared(key)
            if cached is None:
                lines = self._run_engine(raw, width, height)
                self._write_cache(key, lines)
                self._write_shared(key, lines)
                return OCRRead(lines=tuple(lines), cache_hit=False, image_sha256=key)
        return OCRRead(lines=cached, cache_hit=True, image_sha256=key)

    def _read_shared(self, key: str) -> tuple[OCRLine, ...] | None:
        """Fail-open shared cache lookup (e.g. RedisOCRCache)."""
        if self.shared_cache is None:
            return None
        getter = getattr(self.shared_cache, "get", None)
        if not callable(getter):
            return None
        try:
            rows = getter(
                self.cache_version, self.engine_fingerprint, key
            )
            if not isinstance(rows, (list, tuple)):
                return None
            lines = tuple(OCRLine.from_dict(dict(row)) for row in rows)
        except Exception:  # noqa: BLE001 - shared OCR cache must fail open
            return None
        self._write_cache(key, lines)
        return lines

    def _write_shared(self, key: str, lines: Sequence[OCRLine]) -> None:
        if self.shared_cache is None:
            return
        setter = getattr(self.shared_cache, "set", None)
        if not callable(setter):
            return
        try:
            setter(
                self.cache_version,
                self.engine_fingerprint,
                key,
                [line.to_dict() for line in lines],
            )
        except Exception:  # noqa: BLE001 - shared OCR cache must fail open
            return

    def from_material(self, input_root: Path | str, material: Mapping[str, Any]) -> OCRRead:
        """Recognize the page referenced by a task material entry."""
        vision = _kernel_module("vision")
        raw, _media = vision.material_image(Path(input_root), material)
        return self.recognize(raw)
