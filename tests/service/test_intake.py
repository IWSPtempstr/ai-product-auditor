import io
import json
import stat
import zipfile
from pathlib import Path

import pytest

from service.intake import (
    DEFAULT_MAX_UNCOMPRESSED_BYTES,
    Intake,
    IntakeError,
    MaterialInput,
    _copy_member,
    _zip_entry_is_safe,
    detect_media_type,
    input_errors,
)

PNG = b"\x89PNG\r\n\x1a\n" + b"png-body"
JPEG = b"\xff\xd8\xff" + b"jpeg-body"
PDF = b"%PDF-1.4\n" + b"pdf-body"


def make_intake(tmp_path: Path, **overrides) -> Intake:
    return Intake(tmp_path / "intakes", **overrides)


def material(
    relative_path: str,
    media_type: str,
    material_id: str = "m1",
    role: str = "product",
    page_index: int = 1,
) -> dict:
    return {
        "material_id": material_id,
        "role": role,
        "relative_path": relative_path,
        "media_type": media_type,
        "page_index": page_index,
    }


def safe_task(materials: list[dict], audit_unit_id: str = "unit-1") -> dict:
    return {
        "audit_unit_id": audit_unit_id,
        "sample_id": f"sample-{audit_unit_id}",
        "rule_id": "rule-1",
        "rule_version": "1.0",
        "review_date": "2026-01-01",
        "metadata": {"channel": "web"},
        "materials": materials,
    }


def encode_tasks(tasks: list[dict]) -> bytes:
    return ("\n".join(json.dumps(task) for task in tasks) + "\n").encode()


def build_zip(
    files: dict[str, bytes] | list[tuple[str, bytes]],
    symlinks: tuple[str, ...] = (),
) -> bytes:
    items = list(files.items()) if isinstance(files, dict) else list(files)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as bundle:
        for name, data in items:
            bundle.writestr(name, data)
        for name in symlinks:
            info = zipfile.ZipInfo(name)
            info.external_attr = (stat.S_IFLNK | 0o777) << 16
            bundle.writestr(info, "target")
    return buffer.getvalue()


def no_leftovers(intake: Intake) -> None:
    if intake.intake_dir.exists():
        assert [path.name for path in intake.intake_dir.iterdir()] == []


def expect_error(code: str, call) -> IntakeError:
    with pytest.raises(IntakeError) as caught:
        call()
    assert caught.value.code == code
    return caught.value


# -- single upload ---------------------------------------------------------


def test_create_single_builds_protocol_1_3_1_task(tmp_path):
    intake = make_intake(tmp_path)
    result = intake.create_single(
        rule_id="rule-1",
        rule_version="1.0",
        metadata='{"channel": "web"}',
        materials=[
            MaterialInput(content=PNG, role="product", material_id="front"),
            MaterialInput(content=JPEG, role="detail", page_index=2, material_id="back"),
            MaterialInput(content=PDF, role="manual", material_id="doc"),
        ],
        audit_unit_id="unit-42",
        sample_id="sample-42",
        review_date="2026-02-03",
        batch_id="batch-single",
    )

    assert result.batch_id == "batch-single"
    assert result.source_type == "single"
    assert result.input_root == (intake.intake_dir / "batch-single")
    assert len(result.tasks) == 1
    task = result.tasks[0]
    assert set(task) == {
        "audit_unit_id",
        "sample_id",
        "rule_id",
        "rule_version",
        "review_date",
        "metadata",
        "materials",
    }
    assert task["audit_unit_id"] == "unit-42"
    assert task["sample_id"] == "sample-42"
    assert task["review_date"] == "2026-02-03"
    assert task["metadata"] == {"channel": "web"}
    assert input_errors(task) == []

    materials = {item["material_id"]: item for item in task["materials"]}
    assert materials["front"]["media_type"] == "image/png"
    assert materials["back"]["media_type"] == "image/jpeg"
    assert materials["back"]["page_index"] == 2
    assert materials["doc"]["media_type"] == "application/pdf"
    assert materials["front"]["relative_path"] == "materials/front.png"
    assert (result.input_root / "materials/front.png").read_bytes() == PNG
    assert (result.input_root / "materials/back.jpg").read_bytes() == JPEG
    assert (result.input_root / "materials/doc.pdf").read_bytes() == PDF

    persisted = [
        json.loads(line)
        for line in (result.input_root / "tasks.jsonl").read_text().splitlines()
    ]
    assert persisted == [task]

    intake.discard("batch-single")
    assert not result.input_root.exists()


def test_create_single_defaults_identifiers_and_detects_media_type(tmp_path):
    result = make_intake(tmp_path).create_single(
        rule_id="rule-1",
        rule_version="1.0",
        metadata={},
        materials=[MaterialInput(content=PNG)],
    )
    task = result.tasks[0]
    assert task["audit_unit_id"] == task["sample_id"]
    assert task["materials"][0]["material_id"] == "m1"
    assert task["materials"][0]["role"] == "product"
    assert task["materials"][0]["media_type"] == "image/png"


def test_detect_media_type_requires_real_magic_numbers():
    assert detect_media_type(PNG) == "image/png"
    assert detect_media_type(JPEG) == "image/jpeg"
    assert detect_media_type(PDF) == "application/pdf"
    assert detect_media_type(b"GIF89a") is None
    assert detect_media_type(b"") is None


def test_single_rejects_forged_or_mismatched_media_type(tmp_path):
    intake = make_intake(tmp_path)

    expect_error(
        "unsupported_material_type",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata={},
            materials=[MaterialInput(content=b"not an image", media_type="image/png")],
        ),
    )
    expect_error(
        "material_type_mismatch",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata={},
            materials=[MaterialInput(content=PNG, media_type="image/jpeg")],
        ),
    )
    no_leftovers(intake)


@pytest.mark.parametrize(
    "metadata",
    ["{not json", "[1, 2]", "42", {"score": float("nan")}, {"bad": object()}],
)
def test_single_rejects_invalid_metadata(tmp_path, metadata):
    intake = make_intake(tmp_path)
    expect_error(
        "invalid_metadata",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata=metadata,
            materials=[MaterialInput(content=PNG)],
        ),
    )
    no_leftovers(intake)


def test_single_rejects_empty_and_duplicate_materials(tmp_path):
    intake = make_intake(tmp_path)
    expect_error(
        "invalid_materials",
        lambda: intake.create_single(
            rule_id="rule-1", rule_version="1.0", metadata={}, materials=[]
        ),
    )
    expect_error(
        "duplicate_material_id",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata={},
            materials=[
                MaterialInput(content=PNG, material_id="same"),
                MaterialInput(content=JPEG, material_id="same"),
            ],
        ),
    )
    no_leftovers(intake)


def test_single_rejects_protocol_invalid_task(tmp_path):
    intake = make_intake(tmp_path)
    error = expect_error(
        "invalid_task",
        lambda: intake.create_single(
            rule_id="",
            rule_version="1.0",
            metadata={},
            materials=[MaterialInput(content=PNG)],
        ),
    )
    assert "invalid_rule_id" in error.detail["issues"]
    no_leftovers(intake)


def test_single_rejects_oversize_upload(tmp_path):
    intake = make_intake(tmp_path, max_upload_bytes=10)
    expect_error(
        "upload_too_large",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata={},
            materials=[MaterialInput(content=PNG)],
        ),
    )
    no_leftovers(intake)


def test_rejects_unsafe_batch_id(tmp_path):
    intake = make_intake(tmp_path)
    for batch_id in ("../escape", "a/b", ".hidden", ""):
        expect_error(
            "invalid_batch_id",
            lambda: intake.create_single(
                rule_id="rule-1",
                rule_version="1.0",
                metadata={},
                materials=[MaterialInput(content=PNG)],
                batch_id=batch_id,
            ),
        )
    no_leftovers(intake)


def test_existing_batch_id_is_never_overwritten(tmp_path):
    intake = make_intake(tmp_path)
    first = intake.create_single(
        rule_id="rule-1",
        rule_version="1.0",
        metadata={},
        materials=[MaterialInput(content=PNG)],
        batch_id="batch-1",
    )
    expect_error(
        "batch_exists",
        lambda: intake.create_single(
            rule_id="rule-1",
            rule_version="1.0",
            metadata={},
            materials=[MaterialInput(content=JPEG)],
            batch_id="batch-1",
        ),
    )
    assert (first.input_root / "materials/m1.png").is_file()
    assert sorted(path.name for path in intake.intake_dir.iterdir()) == ["batch-1"]


# -- ZIP batch -------------------------------------------------------------


def valid_zip_bundle() -> bytes:
    task = safe_task(
        [
            material("images/front.png", "image/png"),
            material("docs/manual.pdf", "application/pdf", material_id="m2", role="manual"),
        ]
    )
    return build_zip(
        {
            "tasks.jsonl": encode_tasks([task]),
            "images/front.png": PNG,
            "docs/manual.pdf": PDF,
        }
    )


def test_zip_batch_is_extracted_and_validated(tmp_path):
    intake = make_intake(tmp_path)
    result = intake.create_from_zip(valid_zip_bundle(), batch_id="batch-zip")

    assert result.batch_id == "batch-zip"
    assert result.source_type == "zip"
    assert result.input_root == intake.intake_dir / "batch-zip"
    assert len(result.tasks) == 1
    assert input_errors(result.tasks[0]) == []
    assert (result.input_root / "images/front.png").read_bytes() == PNG
    assert (result.input_root / "docs/manual.pdf").read_bytes() == PDF
    assert (result.input_root / "tasks.jsonl").is_file()


def test_zip_can_be_read_from_a_regular_file(tmp_path):
    archive = tmp_path / "upload.zip"
    archive.write_bytes(valid_zip_bundle())
    result = make_intake(tmp_path).create_from_zip(str(archive))
    assert (result.input_root / "images/front.png").is_file()


@pytest.mark.parametrize(
    "entry",
    [
        "../evil.png",
        "/etc/passwd",
        "C:/evil.png",
        "images\\..\\evil.png",
        "images/./evil.png",
        "images//evil.png",
    ],
)
def test_zip_blocks_slip_paths(tmp_path, entry: str):
    intake = make_intake(tmp_path)
    task = safe_task([material("images/front.png", "image/png")])
    archive = build_zip(
        {
            "tasks.jsonl": encode_tasks([task]),
            "images/front.png": PNG,
            entry: PNG,
        }
    )
    expect_error("zip_unsafe_path", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)
    assert not (tmp_path / "evil.png").exists()


def test_zip_entry_path_guard_rejects_nul_and_odd_prefixes():
    # zipfile truncates NUL names while reading, so exercise the guard directly.
    for name in ("images/\x00evil.png", "a\\b.png", "C:/x.png", "a\x00"):
        assert not _zip_entry_is_safe(name)
    assert _zip_entry_is_safe("images/front.png")


def test_zip_blocks_symlink_entries(tmp_path):
    intake = make_intake(tmp_path)
    archive = build_zip(
        {"tasks.jsonl": encode_tasks([safe_task([material("images/front.png", "image/png")])])},
        symlinks=("images/front.png",),
    )
    expect_error("zip_symlink", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_blocks_bombs_by_uncompressed_size(tmp_path):
    intake = make_intake(tmp_path, max_uncompressed_bytes=1024)
    task = safe_task([material("big.png", "image/png")])
    archive = build_zip(
        {"tasks.jsonl": encode_tasks([task]), "big.png": PNG + b"\x00" * 2048}
    )
    expect_error(
        "zip_uncompressed_too_large", lambda: intake.create_from_zip(archive)
    )
    no_leftovers(intake)


def test_zip_blocks_bombs_by_per_file_size(tmp_path):
    intake = make_intake(tmp_path, max_material_bytes=32)
    task = safe_task([material("big.png", "image/png")])
    archive = build_zip(
        {"tasks.jsonl": encode_tasks([task]), "big.png": PNG + b"\x00" * 64}
    )
    expect_error("material_too_large", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


class _OverflowingStream:
    """Reader that keeps yielding bytes beyond the size its header claims."""

    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    def read(self, size: int) -> bytes:
        return self._chunks.pop(0) if self._chunks else b""


def test_copy_member_enforces_actual_per_file_bytes():
    sink = io.BytesIO()
    stream = _OverflowingStream([b"x" * 16, b"y" * 16])
    with pytest.raises(IntakeError) as caught:
        _copy_member(
            stream,
            sink,
            entry="a.png",
            max_file_bytes=24,
            max_total_bytes=1024,
            total_so_far=0,
        )
    assert caught.value.code == "material_too_large"
    assert caught.value.detail["entry"] == "a.png"


def test_copy_member_enforces_actual_total_bytes():
    sink = io.BytesIO()
    stream = _OverflowingStream([b"x" * 16, b"y" * 16])
    with pytest.raises(IntakeError) as caught:
        _copy_member(
            stream,
            sink,
            entry="a.png",
            max_file_bytes=1024,
            max_total_bytes=24,
            total_so_far=8,
        )
    assert caught.value.code == "zip_uncompressed_too_large"


def test_copy_member_returns_bytes_actually_read():
    sink = io.BytesIO()
    stream = _OverflowingStream([b"abc", b"de"])
    total = _copy_member(
        stream,
        sink,
        entry="a.png",
        max_file_bytes=1024,
        max_total_bytes=1024,
        total_so_far=7,
    )
    assert total == 12
    assert sink.getvalue() == b"abcde"


def test_zip_blocks_aggregate_declared_size(tmp_path):
    intake = make_intake(tmp_path, max_uncompressed_bytes=1024)
    task = safe_task(
        [
            material("a.png", "image/png"),
            material("b.png", "image/png", material_id="m2"),
        ]
    )
    archive = build_zip(
        {
            "tasks.jsonl": encode_tasks([task]),
            "a.png": PNG + b"\x00" * 600,
            "b.png": PNG + b"\x00" * 600,
        }
    )
    expect_error(
        "zip_uncompressed_too_large", lambda: intake.create_from_zip(archive)
    )
    no_leftovers(intake)


def test_zip_blocks_too_many_files(tmp_path):
    intake = make_intake(tmp_path, max_files=2)
    task = safe_task([material("a.png", "image/png")])
    archive = build_zip(
        {
            "tasks.jsonl": encode_tasks([task]),
            "a.png": PNG,
            "b.png": PNG,
            "c.png": PNG,
        }
    )
    expect_error("zip_too_many_files", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_blocks_duplicate_entries(tmp_path):
    intake = make_intake(tmp_path)
    task = safe_task([material("a.png", "image/png")])
    archive = build_zip(
        [("tasks.jsonl", encode_tasks([task])), ("a.png", PNG), ("a.png", PNG)]
    )
    expect_error("zip_duplicate_entry", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_blocks_forged_material_type(tmp_path):
    intake = make_intake(tmp_path)
    task = safe_task([material("a.png", "image/png")])
    archive = build_zip(
        {"tasks.jsonl": encode_tasks([task]), "a.png": b"<html>not a png</html>"}
    )
    expect_error("material_type_mismatch", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_requires_tasks_jsonl(tmp_path):
    intake = make_intake(tmp_path)
    expect_error(
        "missing_tasks_jsonl",
        lambda: intake.create_from_zip(build_zip({"a.png": PNG})),
    )
    no_leftovers(intake)


def test_zip_rejects_malformed_tasks_jsonl(tmp_path):
    intake = make_intake(tmp_path)
    expect_error(
        "invalid_tasks_jsonl",
        lambda: intake.create_from_zip(build_zip({"tasks.jsonl": b"{broken\n"})),
    )
    no_leftovers(intake)


def test_zip_rejects_invalid_task_fields(tmp_path):
    intake = make_intake(tmp_path)
    task = safe_task([material("a.png", "image/png")])
    del task["review_date"]
    archive = build_zip(
        {"tasks.jsonl": encode_tasks([task]), "a.png": PNG}
    )
    expect_error("invalid_task", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_rejects_duplicate_audit_unit_ids(tmp_path):
    intake = make_intake(tmp_path)
    first = safe_task([material("a.png", "image/png")], audit_unit_id="same-unit")
    second = safe_task([material("b.png", "image/png")], audit_unit_id="same-unit")
    archive = build_zip(
        {
            "tasks.jsonl": encode_tasks([first, second]),
            "a.png": PNG,
            "b.png": PNG,
        }
    )
    expect_error("duplicate_task_id", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_rejects_missing_or_unsafe_material_references(tmp_path):
    intake = make_intake(tmp_path)
    missing = safe_task([material("images/missing.png", "image/png")])
    expect_error(
        "material_missing",
        lambda: intake.create_from_zip(
            build_zip({"tasks.jsonl": encode_tasks([missing]), "other.png": PNG})
        ),
    )
    no_leftovers(intake)


def test_zip_rejects_too_many_tasks(tmp_path):
    intake = make_intake(tmp_path, max_tasks=1)
    tasks = [
        safe_task([material("a.png", "image/png")], audit_unit_id="unit-1"),
        safe_task([material("b.png", "image/png")], audit_unit_id="unit-2"),
    ]
    archive = build_zip(
        {
            "tasks.jsonl": encode_tasks(tasks),
            "a.png": PNG,
            "b.png": PNG,
        }
    )
    expect_error("too_many_tasks", lambda: intake.create_from_zip(archive))
    no_leftovers(intake)


def test_zip_rejects_oversize_upload(tmp_path):
    intake = make_intake(tmp_path, max_upload_bytes=10)
    expect_error(
        "upload_too_large", lambda: intake.create_from_zip(valid_zip_bundle())
    )
    no_leftovers(intake)


def test_non_zip_payload_is_rejected_cleanly(tmp_path):
    intake = make_intake(tmp_path)
    expect_error("invalid_zip", lambda: intake.create_from_zip(b"not a zip"))
    no_leftovers(intake)


def test_discard_never_escapes_the_intake_root(tmp_path):
    intake = make_intake(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(IntakeError):
        intake.discard("../outside")
    assert outside.is_dir()


def test_default_uncompressed_limit_is_100_mib():
    assert DEFAULT_MAX_UNCOMPRESSED_BYTES == 100 * 1024 * 1024
