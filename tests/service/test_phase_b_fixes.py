"""Focused regression tests for Phase B review fixes B-05/B-07/B-11/B-17."""

from __future__ import annotations

import hashlib
import io
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from service.db import Database
from service.worker_main import DistributedWorker
from service.backends.material_cache import MaterialCache
from service.backends.storage import LocalMaterialStore
from service.release_guard import DistributedReleaseGuard, ReleaseInProgress


def test_distributed_release_guard_requires_lock(tmp_path):
    guard = DistributedReleaseGuard(SimpleNamespace(), release_lock=None, owner="gov")
    with pytest.raises(ReleaseInProgress):
        guard.begin()


def test_artifact_zip_rejects_traversal_and_missing_bytes(tmp_path):
    from service.backends.artifacts import (
        ArtifactIntegrityError,
        materialize_artifact,
    )

    store = LocalMaterialStore(tmp_path / "objects")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("../escape.txt", b"bad")
    store.put_bytes("gov/bad.zip", buffer.getvalue(), media_type="application/zip")
    digest = hashlib.sha256(b"bad").hexdigest()
    with pytest.raises(ArtifactIntegrityError):
        materialize_artifact(
            store,
            object_key="gov/bad.zip",
            expected_sha256="sha256:" + digest,
            target_root=tmp_path / "materialized",
        )
    with pytest.raises(Exception):
        materialize_artifact(
            store,
            object_key="gov/missing.zip",
            expected_sha256="sha256:" + digest,
            target_root=tmp_path / "materialized",
        )


def _distributed_input_fixture(tmp_path, *, cache_max_bytes=1024, sha=None):
    root = tmp_path / "worker"
    root.mkdir(parents=True, exist_ok=True)
    db = Database(root / "db.sqlite3")
    db.connect()
    artifact = "sha256:" + "a" * 64
    db.initialize_release_pointer(
        artifact,
        active_object_key="governance/baselines/fixture.zip",
        baseline_sha256=artifact,
        baseline_object_key="governance/baselines/fixture.zip",
    )
    store = LocalMaterialStore(root / "objects")
    content = b"image-bytes"
    key = "intakes/batch-remote/images/m.png"
    store.put_bytes(key, content, media_type="image/png")
    digest = sha or hashlib.sha256(content).hexdigest()
    task = {
        "audit_unit_id": "unit-1",
        "sample_id": "sample-1",
        "rule_id": "RULE-1",
        "rule_version": "1.0",
        "review_date": "2026-01-01",
        "metadata": {},
        "materials": [{"material_id": "m1", "relative_path": "images/m.png"}],
    }
    manifest = (json.dumps(task, ensure_ascii=False) + "\n").encode("utf-8")
    manifest_key = "intakes/batch-remote/tasks.jsonl"
    store.put_bytes(manifest_key, manifest, media_type="application/json")
    db.create_batch(
        batch_id="batch-remote",
        name="remote",
        source_type="upload",
        mode="mock",
        artifact_sha256=artifact,
        total_jobs=1,
        input_root="/api-private/intake/batch-remote",
        manifest_key=manifest_key,
        manifest_sha256=hashlib.sha256(manifest).hexdigest(),
    )
    job = db.create_job(
        job_id="job-remote",
        batch_id="batch-remote",
        audit_unit_id="unit-1",
        rule_id="RULE-1",
        rule_version="1.0",
        idempotency_key="idem-remote",
        status="queued",
        artifact_sha256=artifact,
        task_json=task,
        materials_json=[
            {
                "material_id": "m1",
                "relative_path": "images/m.png",
                "object_key": key,
                "sha256": digest,
                "size": len(content),
            }
        ],
    )
    settings = SimpleNamespace(
        is_distributed=True,
        audit_max_upload_mb=1,
        audit_job_lease_seconds=50,
        audit_mq_max_retries=3,
    )
    cache = MaterialCache(
        root / "cache",
        max_bytes=cache_max_bytes,
        store=store,
    )
    worker = DistributedWorker(
        db,
        None,
        settings=settings,
        material_store=store,
        material_cache=cache,
    )
    return db, job, db.get_batch("batch-remote"), worker, content


def test_prepare_input_rebuilds_from_store_ignoring_api_private_path(tmp_path):
    db, job, batch, worker, content = _distributed_input_fixture(tmp_path)
    task, root, cleanup = worker._prepare_input(job, batch)
    try:
        assert task["audit_unit_id"] == "unit-1"
        assert root is not None and root != Path("/api-private/intake/batch-remote")
        assert (root / "images" / "m.png").read_bytes() == content
    finally:
        cleanup()
    assert not root.exists()

    # Zero-capacity cache takes the controlled temporary download path.
    db2, job2, batch2, worker2, content2 = _distributed_input_fixture(
        tmp_path / "zero", cache_max_bytes=0
    )
    calls = []
    original = worker2.material_store.download_to

    def spy(*args, **kwargs):
        calls.append((args, kwargs))
        return original(*args, **kwargs)

    worker2.material_store.download_to = spy
    _task, root2, cleanup2 = worker2._prepare_input(job2, batch2)
    try:
        assert calls and (root2 / "images" / "m.png").read_bytes() == content2
    finally:
        cleanup2()

    # Checksum mismatch is rejected and temporary input is cleaned.
    db3, job3, batch3, worker3, _ = _distributed_input_fixture(
        tmp_path / "bad", sha="0" * 64
    )
    with pytest.raises(Exception):
        worker3._prepare_input(job3, batch3)


def test_provider_shared_limiter_breaker_and_ocr_cache_wiring(tmp_path):
    from service import standalone_kernel as sk

    dataset = sk.ensure_standalone_demo_dataset(tmp_path / "dataset")
    rows = [
        json.loads(line)
        for line in (dataset / "tasks.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    task = rows[0]

    class SpyLimiter:
        def __init__(self, scope):
            self.scope = scope
            self.calls = 0

        def allow(self):
            self.calls += 1
            return True

    class SpyBreaker:
        def __init__(self):
            self.allow_calls = 0
            self.failures = 0
            self.successes = 0

        def allow(self):
            self.allow_calls += 1
            return True

        def record_failure(self):
            self.failures += 1

        def record_success(self):
            self.successes += 1

        def snapshot(self):
            return {"state": "closed"}

    class SpyCache:
        def get(self, *args):
            return None

        def set(self, *args):
            return True

    class Coord:
        def __init__(self):
            self.scopes = []
            self.limiter = SpyLimiter("provider/model-x")
            self.breaker = SpyBreaker()
            self.cache = SpyCache()

        def circuit_breaker(self, scope, *, failure_threshold, cooldown_seconds):
            self.scopes.append(("breaker", scope, failure_threshold, cooldown_seconds))
            return self.breaker

        def rate_limiter(self, scope, *, rpm):
            self.scopes.append(("limiter", scope, rpm))
            return self.limiter

        def ocr_cache(self):
            self.scopes.append(("cache",))
            return self.cache

    coord = Coord()
    attempts = []

    def flaky(task_arg, root):
        attempts.append(1)
        if len(attempts) == 1:
            raise sk.StandaloneTransientError("transient")
        return sk._local_facts_extractor(task_arg, root)

    settings = SimpleNamespace(
        audit_live_model="model-x",
        audit_rate_limit_rpm=5,
        audit_circuit_failure_threshold=5,
        audit_circuit_cooldown_seconds=10.0,
        audit_live_max_retries=1,
        audit_backoff_base_seconds=0.0,
        audit_backoff_max_seconds=0.0,
        audit_ocr_grounding=False,
        audit_ocr_fast_path=False,
        audit_ocr_min_confidence=0.85,
        audit_ocr_fast_min_confidence=0.90,
    )
    adapter = sk.StandaloneAdapter(
        tmp_path / "artifacts",
        settings=settings,
        shared_coordination=coord,
        model_extractor=flaky,
        sleep=lambda _delay: None,
    )
    prediction, _trace, _metrics = adapter.execute_unit(task, dataset)
    assert prediction["execution_status"] == "completed"
    assert len(attempts) == 2
    assert coord.limiter.calls == 2
    assert coord.breaker.allow_calls >= 1
    assert coord.breaker.failures == 1 and coord.breaker.successes == 1
    assert ("breaker", "provider/model-x", 5, 10.0) in coord.scopes
    assert ("limiter", "provider/model-x", 5) in coord.scopes
    assert adapter._ocr_engine().shared_cache is coord.cache


def test_preset_priority_is_strict_integer_and_multipart_parser_rejects_bool():
    from pydantic import ValidationError

    from service.api.batches import PresetRequest, _parse_priority
    from service.intake import IntakeError

    for value in (True, False, 1.0, "5", -1, 11):
        with pytest.raises(ValidationError):
            PresetRequest(priority=value)
    for value in ("true", "false", "-1", "11", "1.0", ""):
        with pytest.raises(IntakeError):
            _parse_priority(value)
    assert _parse_priority("0") == 0 and _parse_priority("10") == 10
