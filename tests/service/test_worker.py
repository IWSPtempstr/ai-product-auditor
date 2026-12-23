import asyncio
import hashlib
import json
import re
import sqlite3
import threading
import time
from pathlib import Path

import pytest

from service.db import Database
from service.events import EventBus
from service.worker import (
    WorkerError,
    WorkerManager,
    canonical_task_json,
    idempotency_key,
    material_file_hashes,
)

PNG = b"\x89PNG\r\n\x1a\n" + b"png-body"
ARTIFACT = "sha256:" + "a" * 64


# -- helpers ---------------------------------------------------------------


def make_db(tmp_path: Path) -> Database:
    return Database(tmp_path / "platform.sqlite3")


def make_task(audit_unit_id: str) -> dict:
    return {
        "audit_unit_id": audit_unit_id,
        "sample_id": f"sample-{audit_unit_id}",
        "rule_id": "COMM-CERT-VALIDITY",
        "rule_version": "3.0",
        "review_date": "2026-01-01",
        "metadata": {},
        "materials": [
            {
                "material_id": "m1",
                "role": "certificate_pages",
                "relative_path": f"materials/{audit_unit_id}.png",
                "media_type": "image/png",
                "page_index": 1,
            }
        ],
    }


def write_task_directory(root: Path, audit_unit_ids) -> list[dict]:
    (root / "materials").mkdir(parents=True, exist_ok=True)
    tasks = []
    for audit_unit_id in audit_unit_ids:
        (root / "materials" / f"{audit_unit_id}.png").write_bytes(PNG + audit_unit_id.encode())
        tasks.append(make_task(audit_unit_id))
    (root / "tasks.jsonl").write_text(
        "".join(json.dumps(task) + "\n" for task in tasks)
    )
    return tasks


def seed_batch(
    db: Database,
    tmp_path: Path,
    *,
    batch_id: str = "batch-1",
    audit_unit_ids=("unit-1",),
    job_ids=None,
    idempotency_keys=None,
    with_input_root: bool = True,
    job_status: str = "queued",
    use_idempotency: bool = True,
):
    root = tmp_path / f"input-{batch_id}"
    tasks = write_task_directory(root, audit_unit_ids)
    db.create_batch(
        batch_id=batch_id,
        name="test batch",
        source_type="batch",
        mode="mock",
        artifact_sha256=ARTIFACT,
        total_jobs=len(tasks),
        input_root=str(root) if with_input_root else None,
        use_idempotency=use_idempotency,
    )
    jobs = []
    for index, task in enumerate(tasks):
        job_id = job_ids[index] if job_ids else f"{batch_id}-job-{index + 1}"
        key = (
            idempotency_keys[index]
            if idempotency_keys
            else f"idem-{job_id}"
        )
        jobs.append(
            db.create_job(
                job_id=job_id,
                batch_id=batch_id,
                audit_unit_id=task["audit_unit_id"],
                rule_id=task["rule_id"],
                rule_version=task["rule_version"],
                idempotency_key=key,
                status=job_status,
            )
        )
    return tasks, jobs, root


def make_prediction(task: dict) -> dict:
    material = task["materials"][0]
    return {
        "audit_unit_id": task["audit_unit_id"],
        "rule_id": task["rule_id"],
        "rule_version": task["rule_version"],
        "execution_status": "completed",
        "label": "pass",
        "applicability": "applicable",
        "reason_code": "component_match",
        "reason": "fake adapter completed",
        "evidence": [
            {
                "material_id": material["material_id"],
                "page_index": material["page_index"],
                "fact": "CN",
                "bbox": [0.0, 0.0, 1.0, 1.0],
            }
        ],
        "artifact_version": ARTIFACT,
        "trace_id": f"trace-{task['audit_unit_id']}",
        "latency_ms": 12.5,
        "cost_units": 0.0,
    }


def make_metrics() -> dict:
    return {
        "steps": [
            {"step": "applicability", "status": "completed"},
            {"step": "fact_extraction", "status": "completed"},
            {"step": "rule_decision", "status": "completed"},
            {"step": "evidence_check", "status": "completed"},
        ],
        "latency_ms": 12.5,
        "prompt_tokens": 10,
        "completion_tokens": 5,
        "call_count": 1,
        "cache_hit": False,
        "model": "fake-vlm",
        "artifact_version": ARTIFACT,
        "mode": "mock",
    }


class FakeAdapter:
    """Thread-safe stand-in for ``AuditorAdapter``."""

    def __init__(self, *, delay: float = 0.0, fail_times: int = 0, gate=None):
        self.mode = "mock"
        self.model = "fake-vlm"
        self.version = ARTIFACT
        self.delay = delay
        self.fail_times = fail_times
        self.gate = gate
        self.calls = 0
        self.active = 0
        self.max_active = 0
        self._lock = threading.Lock()

    def execute_unit(self, task, input_root=None):
        with self._lock:
            self.calls += 1
            call_number = self.calls
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if self.gate is not None and not self.gate.wait(10):
                raise RuntimeError("fake adapter gate timed out")
            if self.delay:
                time.sleep(self.delay)
            if call_number <= self.fail_times:
                raise RuntimeError("simulated infrastructure failure")
            return make_prediction(task), {"mode": "mock"}, make_metrics()
        finally:
            with self._lock:
                self.active -= 1


class ErrorAdapter(FakeAdapter):
    """Reports a protocol-level model error, which is still ``completed``."""

    def execute_unit(self, task, input_root=None):
        prediction, trace, metrics = super().execute_unit(task, input_root)
        prediction.update(
            execution_status="error",
            label=None,
            applicability=None,
            error_code="model_timeout",
            reason="model timed out",
        )
        return prediction, trace, metrics


class BadResultAdapter(FakeAdapter):
    def execute_unit(self, task, input_root=None):
        with self._lock:
            self.calls += 1
        return "not-a-mapping", {}, {}


async def wait_until(predicate, *, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition not reached before timeout")
        await asyncio.sleep(0.01)


async def drain(subscription, *, timeout: float = 0.1) -> list[dict]:
    events = []
    while True:
        try:
            events.append(await asyncio.wait_for(subscription.__anext__(), timeout))
        except (asyncio.TimeoutError, StopAsyncIteration):
            return events


async def expect_worker_error(code: str, awaitable) -> WorkerError:
    with pytest.raises(WorkerError) as caught:
        await awaitable
    assert caught.value.code == code
    return caught.value


def event_types(events: list[dict]) -> list[str]:
    return [event["type"] for event in events]


# -- idempotency key content addressing ------------------------------------


def test_canonical_task_json_is_key_order_independent():
    left = canonical_task_json({"b": 1, "a": {"d": 4, "c": 3}})
    right = canonical_task_json({"a": {"c": 3, "d": 4}, "b": 1})
    assert left == right


def test_canonical_task_json_rejects_non_mappings_and_non_finite():
    for broken in (["not", "a", "task"], {"value": float("nan")}):
        with pytest.raises(WorkerError) as caught:
            canonical_task_json(broken)
        assert caught.value.code == "invalid_task"


def test_material_file_hashes_are_content_addressed_and_sorted(tmp_path):
    (tmp_path / "a.bin").write_bytes(b"one")
    (tmp_path / "b.bin").write_bytes(b"two")
    task = {
        "materials": [
            {"material_id": "m2", "relative_path": "b.bin"},
            {"material_id": "m1", "relative_path": "a.bin"},
        ]
    }

    rows = material_file_hashes(task, tmp_path)

    assert [row["material_id"] for row in rows] == ["m1", "m2"]
    assert rows[0]["sha256"] == hashlib.sha256(b"one").hexdigest()
    assert rows[1]["sha256"] == hashlib.sha256(b"two").hexdigest()
    assert rows[0]["relative_path"] == "a.bin"


def test_material_file_hashes_return_none_for_missing_absolute_or_escaping(tmp_path):
    root = tmp_path / "input"
    root.mkdir()
    (tmp_path / "outside.bin").write_bytes(b"outside")
    task = {
        "materials": [
            {"material_id": "m1", "relative_path": "missing.png"},
            {"material_id": "m2", "relative_path": "../outside.bin"},
            {"material_id": "m3", "relative_path": str(tmp_path / "outside.bin")},
        ]
    }

    rows = material_file_hashes(task, root)

    assert [row["sha256"] for row in rows] == [None, None, None]


def test_material_file_hashes_reject_invalid_task_shapes(tmp_path):
    with pytest.raises(WorkerError) as caught:
        material_file_hashes({"materials": "not-a-list"}, tmp_path)
    assert caught.value.code == "invalid_task"

    with pytest.raises(WorkerError) as caught:
        material_file_hashes({"materials": ["not-a-mapping"]}, tmp_path)
    assert caught.value.code == "invalid_task"


def test_idempotency_key_is_stable_and_content_addressed(tmp_path):
    material = tmp_path / "m.png"
    material.write_bytes(PNG)
    task = {"audit_unit_id": "unit-1", "materials": [{"material_id": "m1", "relative_path": "m.png"}]}

    base = idempotency_key(
        task, input_root=tmp_path, artifact_sha256=ARTIFACT, mode="mock"
    )

    assert re.fullmatch(r"[0-9a-f]{64}", base)
    reordered = dict(reversed(list(task.items())))
    assert (
        idempotency_key(
            reordered, input_root=tmp_path, artifact_sha256=ARTIFACT, mode="mock"
        )
        == base
    )
    assert (
        idempotency_key(
            task, input_root=tmp_path, artifact_sha256=ARTIFACT, mode="live"
        )
        != base
    )
    assert (
        idempotency_key(
            task,
            input_root=tmp_path,
            artifact_sha256="sha256:" + "b" * 64,
            mode="mock",
        )
        != base
    )
    material.write_bytes(PNG + b"changed")
    assert (
        idempotency_key(
            task, input_root=tmp_path, artifact_sha256=ARTIFACT, mode="mock"
        )
        != base
    )


def test_idempotency_key_requires_artifact_and_mode(tmp_path):
    task = {"audit_unit_id": "unit-1", "materials": []}
    with pytest.raises(WorkerError) as caught:
        idempotency_key(task, input_root=tmp_path, artifact_sha256="", mode="mock")
    assert caught.value.code == "invalid_artifact"
    with pytest.raises(WorkerError) as caught:
        idempotency_key(task, input_root=tmp_path, artifact_sha256=ARTIFACT, mode="")
    assert caught.value.code == "invalid_mode"


# -- event bus -------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_bus_delivers_only_to_the_matching_batch():
    bus = EventBus()
    bus.bind_loop()
    subscribed = bus.subscribe("batch-a")
    other = bus.subscribe("batch-b")
    try:
        bus.publish("batch-a", {"type": "job_started"})

        event = await asyncio.wait_for(subscribed.__anext__(), 1)
        assert event["type"] == "job_started"
        assert event["batch_id"] == "batch-a"
        assert "at" in event
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(other.__anext__(), 0.05)
    finally:
        await subscribed.aclose()
        await other.aclose()


@pytest.mark.asyncio
async def test_event_bus_accepts_publishes_from_worker_threads():
    bus = EventBus()
    bus.bind_loop()
    subscribed = bus.subscribe("batch-a")
    thread = threading.Thread(
        target=bus.publish, args=("batch-a", {"type": "threaded"})
    )
    try:
        thread.start()
        event = await asyncio.wait_for(subscribed.__anext__(), 2)
        assert event["type"] == "threaded"
    finally:
        thread.join()
        await subscribed.aclose()


@pytest.mark.asyncio
async def test_event_bus_close_ends_streams_and_drops_late_events():
    bus = EventBus()
    bus.bind_loop()
    subscribed = bus.subscribe("batch-a")
    assert bus.subscriber_count("batch-a") == 1

    bus.close("batch-a")
    assert bus.subscriber_count("batch-a") == 0
    with pytest.raises(StopAsyncIteration):
        await subscribed.__anext__()

    late = bus.subscribe("batch-a")
    with pytest.raises(StopAsyncIteration):
        await late.__anext__()

    # Publishing into a closed batch must be a no-op rather than an error.
    bus.publish("batch-a", {"type": "ignored"})


@pytest.mark.asyncio
async def test_event_bus_aclose_unsubscribes():
    bus = EventBus()
    bus.bind_loop()
    first = bus.subscribe("batch-a")
    second = bus.subscribe("batch-a")
    assert bus.subscriber_count("batch-a") == 2

    await first.aclose()
    assert bus.subscriber_count("batch-a") == 1
    await second.aclose()
    assert bus.subscriber_count("batch-a") == 0


@pytest.mark.asyncio
async def test_event_bus_bounds_a_slow_consumer_queue():
    bus = EventBus(queue_size=3)
    bus.bind_loop()
    subscription = bus.subscribe("batch-a")
    try:
        for index in range(10):
            bus.publish("batch-a", {"type": "stage_update", "index": index})
            assert subscription._queue.qsize() <= 3

        bus.publish("batch-a", {"type": "batch_done", "batch_id": "batch-a"})
        assert subscription._queue.qsize() <= 3

        events = await drain(subscription)
    finally:
        await subscription.aclose()

    # The oldest updates were evicted; the terminal event survived.
    assert [event["type"] for event in events] == [
        "stage_update",
        "stage_update",
        "batch_done",
    ]
    assert [event.get("index") for event in events[:2]] == [8, 9]


# -- queue execution -------------------------------------------------------


@pytest.mark.asyncio
async def test_worker_completes_a_job_and_publishes_lifecycle_events(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        adapter = FakeAdapter()
        bus = EventBus()
        subscription = bus.subscribe("batch-1")
        worker = WorkerManager(db, adapter, max_concurrency=1, events=bus)
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)
        events = await drain(subscription)
        await subscription.aclose()

        stored = db.get_job(jobs[0].job_id)
        assert stored.status == "completed"
        assert stored.execution_status == "completed"
        assert stored.label == "pass"
        assert stored.applicability == "applicable"
        assert stored.reason == "fake adapter completed"
        assert stored.cache_hit is False
        assert stored.attempt_count == 1
        assert stored.latency_ms == 12.5
        assert stored.prompt_tokens == 10
        assert stored.completion_tokens == 5
        assert stored.prediction["audit_unit_id"] == "unit-1"

        trace = db.get_trace_for_job(jobs[0].job_id)
        assert trace is not None
        assert trace.trace_id == stored.prediction["trace_id"]
        assert trace.artifact_version == ARTIFACT
        assert trace.model == "fake-vlm"
        assert trace.call_count == 1
        assert [step["step"] for step in trace.steps][0] == "applicability"

        assert event_types(events) == [
            "job_started",
            "stage_update",
            "job_finished",
            "batch_done",
        ]
        started, stage, finished, batch_done = events
        assert started["job_id"] == jobs[0].job_id
        assert started["attempt"] == 1
        assert len(stage["steps"]) == 4
        assert finished["status"] == "completed"
        assert finished["execution_status"] == "completed"
        assert finished["cache_hit"] is False
        assert batch_done["batch_id"] == "batch-1"


@pytest.mark.asyncio
async def test_worker_reuses_a_completed_result_for_a_duplicate_key(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-1"),
            job_ids=("job-a", "job-b"),
            idempotency_keys=("same-key", "same-key"),
        )
        adapter = FakeAdapter(delay=0.01)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        first = db.get_job("job-a")
        second = db.get_job("job-b")
        assert adapter.calls == 1
        assert first.status == "completed"
        assert first.cache_hit is False
        assert second.status == "completed"
        assert second.cache_hit is True
        assert second.execution_status == "completed"
        assert second.label == first.label
        assert second.attempt_count == 0

        first_trace = db.get_trace_for_job("job-a")
        replay_trace = db.get_trace_for_job("job-b")
        assert first_trace is not None
        assert replay_trace is not None
        # Reuse forks its own trace id and never calls the model again.
        assert replay_trace.trace_id != first_trace.trace_id
        assert second.prediction["trace_id"] == replay_trace.trace_id
        assert replay_trace.call_count == 0
        assert replay_trace.artifact_version == first_trace.artifact_version
        assert replay_trace.model == first_trace.model
        assert replay_trace.steps == first_trace.steps
        assert replay_trace.trace["cache_hit"] is True
        assert replay_trace.trace["reused_from_job_id"] == "job-a"
        assert replay_trace.trace["reused_from_trace_id"] == first_trace.trace_id
        assert replay_trace.trace["mode"] == first_trace.trace["mode"]


@pytest.mark.asyncio
async def test_worker_never_reuses_a_protocol_error_row(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-1"),
            job_ids=("job-a", "job-b"),
            idempotency_keys=("same-key", "same-key"),
        )
        adapter = ErrorAdapter(delay=0.01)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        assert adapter.calls == 2
        for job_id in ("job-a", "job-b"):
            stored = db.get_job(job_id)
            assert stored.status == "completed"
            assert stored.execution_status == "error"
            assert stored.label is None
            assert stored.cache_hit is False


@pytest.mark.asyncio
async def test_worker_records_protocol_errors_as_completed_jobs(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        adapter = ErrorAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(jobs[0].job_id)
        assert stored.status == "completed"
        assert stored.execution_status == "error"
        assert stored.label is None
        assert stored.applicability is None
        assert stored.error_code == "model_timeout"
        assert stored.prediction["execution_status"] == "error"


@pytest.mark.asyncio
async def test_worker_respects_the_concurrency_limit(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=tuple(f"unit-{index}" for index in range(1, 7)),
        )
        adapter = FakeAdapter(delay=0.1)
        worker = WorkerManager(db, adapter, max_concurrency=2, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=15)
        finally:
            await worker.stop(timeout=5)

        assert adapter.calls == 6
        assert adapter.max_active == 2
        assert all(db.get_job(job.job_id).status == "completed" for job in jobs)


@pytest.mark.asyncio
async def test_worker_queue_depth_counts_jobs_waiting_for_a_slot(tmp_path):
    with make_db(tmp_path) as db:
        _, _, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-2", "unit-3"),
        )
        gate = threading.Event()
        adapter = FakeAdapter(gate=gate)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await wait_until(lambda: adapter.active == 1)
            assert worker.queue_depth == 2
            gate.set()
            await worker.wait_idle(timeout=10)
            assert worker.queue_depth == 0
        finally:
            gate.set()
            await worker.stop(timeout=5)


# -- cancellation ----------------------------------------------------------


@pytest.mark.asyncio
async def test_worker_cancels_a_queued_job_but_not_the_running_one(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-2"),
            job_ids=("job-a", "job-b"),
        )
        gate = threading.Event()
        adapter = FakeAdapter(gate=gate)
        bus = EventBus()
        subscription = bus.subscribe("batch-1")
        worker = WorkerManager(db, adapter, max_concurrency=1, events=bus)
        await worker.start()
        try:
            await wait_until(lambda: adapter.active == 1)

            cancelled = worker.cancel("job-b")
            assert cancelled.status == "cancelled"
            with pytest.raises(WorkerError) as caught:
                worker.cancel("job-a")
            assert caught.value.code == "job_not_cancellable"

            gate.set()
            await worker.wait_idle(timeout=10)
        finally:
            gate.set()
            await worker.stop(timeout=5)
        events = await drain(subscription)
        await subscription.aclose()

        assert db.get_job("job-a").status == "completed"
        assert db.get_job("job-b").status == "cancelled"
        assert adapter.calls == 1
        types = event_types(events)
        assert types[0] == "job_started"
        assert "job_cancelled" in types
        assert types[-1] == "batch_done"


# -- atomic claim races ----------------------------------------------------


@pytest.mark.asyncio
async def test_claim_loses_to_a_concurrent_cancel_without_calling_the_model(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        job_id = jobs[0].job_id
        adapter = FakeAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        resolve = worker._resolve_task

        def resolve_then_cancel(job):
            resolved = resolve(job)
            # Simulate a cancel landing after the task lookup but before the
            # worker's queued -> running conditional update.
            db.transition_job(job.job_id, expected_status="queued", status="cancelled")
            return resolved

        worker._resolve_task = resolve_then_cancel
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(job_id)
        assert stored.status == "cancelled"
        assert adapter.calls == 0
        assert db.list_traces_for_job(job_id) == []


@pytest.mark.asyncio
async def test_reuse_loses_to_a_concurrent_cancel_and_leaves_no_replay_trace(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path, job_ids=("job-a",))
        adapter = FakeAdapter()
        first_worker = WorkerManager(
            db, adapter, max_concurrency=1, events=EventBus()
        )
        await first_worker.start()
        try:
            await first_worker.wait_idle(timeout=5)
        finally:
            await first_worker.stop(timeout=5)
        assert db.get_job("job-a").status == "completed"
        source_trace = db.get_trace_for_job("job-a")
        assert source_trace is not None

        db.create_job(
            job_id="job-b",
            batch_id="batch-1",
            audit_unit_id="unit-1",
            rule_id="COMM-CERT-VALIDITY",
            rule_version="3.0",
            idempotency_key=jobs[0].idempotency_key,
        )
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        resolve = worker._resolve_task

        def resolve_then_cancel(job):
            resolved = resolve(job)
            # The cancel wins between dedup lookup and the reuse claim.
            db.transition_job(job.job_id, expected_status="queued", status="cancelled")
            return resolved

        worker._resolve_task = resolve_then_cancel
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job("job-b")
        assert stored.status == "cancelled"
        assert stored.prediction is None
        assert stored.cache_hit is False
        assert adapter.calls == 1
        assert db.list_traces_for_job("job-b") == []
        assert db.get_trace_for_job("job-a").trace_id == source_trace.trace_id


# -- failure and retry -----------------------------------------------------


@pytest.mark.asyncio
async def test_worker_failed_job_can_be_retried(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        adapter = FakeAdapter(fail_times=1)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
            failed = db.get_job(jobs[0].job_id)
            assert failed.status == "failed"
            assert failed.execution_status is None
            assert failed.label is None
            assert failed.error_code == "worker_execution_exception"
            assert failed.prediction is None
            assert failed.attempt_count == 1

            requeued = await worker.retry(jobs[0].job_id)
            assert requeued.status == "queued"
            assert requeued.attempt_count == 1

            await worker.wait_idle(timeout=5)
            completed = db.get_job(jobs[0].job_id)
            assert completed.status == "completed"
            assert completed.execution_status == "completed"
            assert completed.label == "pass"
            assert completed.attempt_count == 2
            assert adapter.calls == 2

            await expect_worker_error(
                "job_not_retryable", worker.retry(jobs[0].job_id)
            )
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_worker_rejects_a_non_mapping_adapter_result(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        worker = WorkerManager(
            db, BadResultAdapter(), max_concurrency=1, events=EventBus()
        )
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(jobs[0].job_id)
        assert stored.status == "failed"
        assert stored.error_code == "invalid_adapter_result"
        assert stored.prediction is None


@pytest.mark.asyncio
async def test_worker_fails_jobs_without_a_readable_task_file(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, root = seed_batch(db, tmp_path)
        (root / "tasks.jsonl").unlink()
        worker = WorkerManager(db, FakeAdapter(), max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(jobs[0].job_id)
        assert stored.status == "failed"
        assert stored.execution_status is None
        assert stored.error_code == "task_unavailable"
        assert stored.prediction is None


@pytest.mark.asyncio
async def test_worker_fails_jobs_for_an_unknown_audit_unit(tmp_path):
    with make_db(tmp_path) as db:
        _, _, root = seed_batch(db, tmp_path)
        db.create_job(
            job_id="job-missing-unit",
            batch_id="batch-1",
            audit_unit_id="unit-missing",
            rule_id="COMM-CERT-VALIDITY",
            rule_version="3.0",
            idempotency_key="idem-missing-unit",
        )
        worker = WorkerManager(db, FakeAdapter(), max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job("job-missing-unit")
        assert stored.status == "failed"
        assert stored.error_code == "task_unavailable"


# -- restart recovery ------------------------------------------------------


@pytest.mark.asyncio
async def test_worker_recovers_zombie_running_jobs_on_startup(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        db.update_job(jobs[0].job_id, status="running", attempt_count=1)
        bus = EventBus()
        subscription = bus.subscribe("batch-1")
        worker = WorkerManager(
            db, FakeAdapter(delay=0.01), max_concurrency=1, events=bus
        )
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)
        events = await drain(subscription)
        await subscription.aclose()

        recovered = events[0]
        assert recovered["type"] == "interrupted_recovered"
        assert recovered["job_id"] == jobs[0].job_id
        assert recovered["previous_status"] == "running"

        stored = db.get_job(jobs[0].job_id)
        assert stored.status == "completed"
        assert stored.attempt_count == 2


@pytest.mark.asyncio
async def test_recovery_marker_is_persisted_without_any_subscriber(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        job_id = jobs[0].job_id
        db.update_job(job_id, status="running", attempt_count=1)
        # No EventBus subscription at all: a real process restart cannot rely
        # on SSE listeners, so the marker must be durable in SQLite.
        worker = WorkerManager(
            db, FakeAdapter(), max_concurrency=1, events=EventBus()
        )
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(job_id)
        assert stored.status == "completed"
        traces = db.list_traces_for_job(job_id)
        assert len(traces) == 2
        recovery, execution = traces
        assert recovery.trace["event"] == "interrupted_recovered"
        assert recovery.trace["previous_status"] == "running"
        assert recovery.trace["job_id"] == job_id
        assert recovery.call_count == 0
        assert recovery.trace_id != execution.trace_id
        assert execution.trace_id == stored.prediction["trace_id"]
        assert execution.call_count == 1
        # The recovery record survives the rerun and is still the oldest trace.
        assert db.get_trace_for_job(job_id).trace_id == execution.trace_id
        assert db.list_traces_for_job(job_id)[0].trace["event"] == (
            "interrupted_recovered"
        )


@pytest.mark.asyncio
async def test_worker_keeps_the_first_trace_on_duplicate_trace_ids(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-1"),
            job_ids=("job-a", "job-b"),
        )
        worker = WorkerManager(
            db, FakeAdapter(delay=0.01), max_concurrency=1, events=EventBus()
        )
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        assert db.get_job("job-a").status == "completed"
        assert db.get_job("job-b").status == "completed"
        assert db.get_trace_for_job("job-a") is not None
        assert db.get_trace_for_job("job-b") is None


# -- atomic completion -----------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        sqlite3.IntegrityError("UNIQUE constraint failed: audit_traces.trace_id"),
        sqlite3.OperationalError("disk I/O error"),
    ],
)
async def test_a_failed_trace_insert_rolls_back_the_completion(tmp_path, error):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path, job_ids=("job-1",))
        job_id = jobs[0].job_id

        def explode(connection, record):
            raise error

        db._insert_trace = explode
        adapter = FakeAdapter(delay=0.01)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        stored = db.get_job(job_id)
        # The status CAS rolled back with the Trace, then the job was failed;
        # it never appears as completed without a Trace.
        assert stored.status == "failed"
        assert stored.error_code == "trace_persist_failed"
        assert stored.execution_status is None
        assert stored.label is None
        assert db.list_traces_for_job(job_id) == []
        assert db.find_reusable_job(jobs[0].idempotency_key) is None
        assert adapter.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        sqlite3.IntegrityError("UNIQUE constraint failed: audit_traces.trace_id"),
        sqlite3.OperationalError("disk I/O error"),
    ],
)
async def test_a_failed_replay_trace_insert_rolls_back_the_reuse(tmp_path, error):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(
            db,
            tmp_path,
            audit_unit_ids=("unit-1", "unit-1"),
            job_ids=("job-a", "job-b"),
            idempotency_keys=("same-key", "same-key"),
        )

        original_insert = db._insert_trace

        def explode_for_the_replay(connection, record):
            if record.job_id == "job-b":
                raise error
            return original_insert(connection, record)

        db._insert_trace = explode_for_the_replay
        adapter = FakeAdapter(delay=0.01)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            await worker.wait_idle(timeout=5)
        finally:
            await worker.stop(timeout=5)

        first = db.get_job("job-a")
        second = db.get_job("job-b")
        # The VLM ran once; the replay's completion and Trace rolled back
        # together and the job was failed instead of reused.
        assert adapter.calls == 1
        assert first.status == "completed"
        assert first.cache_hit is False
        assert db.get_trace_for_job("job-a") is not None
        assert second.status == "failed"
        assert second.error_code == "trace_persist_failed"
        assert second.cache_hit is False
        assert second.execution_status is None
        assert second.label is None
        assert db.list_traces_for_job("job-b") == []
        # The failed job is not a reuse source; the genuine source still is.
        reusable = db.find_reusable_job("same-key")
        assert reusable is not None
        assert reusable.job_id == "job-a"


# -- lifecycle and validation ---------------------------------------------


@pytest.mark.asyncio
async def test_worker_stop_waits_for_a_running_job(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        adapter = FakeAdapter(delay=0.2)
        worker = WorkerManager(db, adapter, max_concurrency=1, events=EventBus())
        await worker.start()
        await wait_until(lambda: adapter.active == 1)
        await worker.stop(timeout=5)

        assert db.get_job(jobs[0].job_id).status == "completed"
        assert worker.queue_depth == 0


@pytest.mark.asyncio
async def test_worker_requires_start_for_queue_operations(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        worker = WorkerManager(db, FakeAdapter(), events=EventBus())

        await expect_worker_error("worker_not_started", worker.enqueue([jobs[0].job_id]))
        with pytest.raises(WorkerError) as caught:
            worker.cancel(jobs[0].job_id)
        assert caught.value.code == "worker_not_started"
        await expect_worker_error("worker_not_started", worker.retry(jobs[0].job_id))


@pytest.mark.asyncio
async def test_worker_rejects_unknown_and_non_queued_jobs(tmp_path):
    with make_db(tmp_path) as db:
        _, jobs, _ = seed_batch(db, tmp_path)
        db.update_job(
            jobs[0].job_id,
            status="completed",
            execution_status="completed",
            label="pass",
            applicability="applicable",
            reason="finished earlier",
        )
        worker = WorkerManager(db, FakeAdapter(), events=EventBus())
        await worker.start()
        try:
            await expect_worker_error(
                "job_not_queued", worker.enqueue([jobs[0].job_id])
            )
            await expect_worker_error(
                "job_not_found", worker.enqueue(["missing-job"])
            )
            await expect_worker_error("job_not_found", worker.retry("missing-job"))
            with pytest.raises(WorkerError) as caught:
                worker.cancel("missing-job")
            assert caught.value.code == "job_not_found"
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_worker_enqueue_batch_adopts_jobs_created_after_start(tmp_path):
    with make_db(tmp_path) as db:
        worker = WorkerManager(db, FakeAdapter(), max_concurrency=1, events=EventBus())
        await worker.start()
        try:
            _, jobs, _ = seed_batch(db, tmp_path)
            offered = await worker.enqueue_batch("batch-1")
            assert offered == [jobs[0].job_id]
            await worker.wait_idle(timeout=5)
            assert db.get_job(jobs[0].job_id).status == "completed"
        finally:
            await worker.stop(timeout=5)


def seed_completed_result(db: Database, tmp_path: Path, key: str) -> str:
    """Seed a completed prior job whose successful result can be reused."""
    _, jobs, _ = seed_batch(
        db,
        tmp_path,
        batch_id="prior-batch",
        audit_unit_ids=("unit-prior",),
        job_ids=("prior-job",),
        idempotency_keys=(key,),
    )
    db.update_job(
        jobs[0].job_id,
        status="completed",
        execution_status="completed",
        label="pass",
        applicability="applicable",
        reason="prior result",
    )
    return jobs[0].job_id


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["startup", "enqueue", "rescan"])
async def test_persisted_idempotency_false_executes_with_existing_success(
    tmp_path, mode
):
    case_dir = tmp_path / f"case-{mode}"
    with make_db(case_dir) as db:
        prior_id = seed_completed_result(db, case_dir, "same-key")
        adapter = FakeAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=2, events=EventBus())
        target_job_id = None
        if mode == "startup":
            _, target_jobs, _ = seed_batch(
                db,
                case_dir,
                batch_id="target-batch",
                audit_unit_ids=("unit-target",),
                job_ids=("target-job",),
                idempotency_keys=("same-key",),
                use_idempotency=False,
            )
            target_job_id = target_jobs[0].job_id
        await worker.start()
        try:
            if mode != "startup":
                _, target_jobs, _ = seed_batch(
                    db,
                    case_dir,
                    batch_id="target-batch",
                    audit_unit_ids=("unit-target",),
                    job_ids=("target-job",),
                    idempotency_keys=("same-key",),
                    use_idempotency=False,
                )
                target_job_id = target_jobs[0].job_id
                if mode == "enqueue":
                    await worker.enqueue_batch("target-batch")
                else:
                    assert await worker.rescan_queued() == [target_job_id]
            await worker.wait_idle(timeout=5)
            assert db.get_batch("target-batch").use_idempotency is False
            job = db.get_job(target_job_id)
            assert job.status == "completed"
            assert job.execution_status == "completed"
            assert job.cache_hit is False
            trace = db.get_trace_for_job(target_job_id).trace
            assert "reused_from_job_id" not in trace
            assert trace.get("reused_from_trace_id") is None
            assert adapter.calls == 1
            # The prior successful row is untouched and remains the reuse source.
            assert db.get_job(prior_id).status == "completed"
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["startup", "enqueue", "rescan"])
async def test_persisted_idempotency_true_reuses_existing_success(tmp_path, mode):
    case_dir = tmp_path / f"case-true-{mode}"
    with make_db(case_dir) as db:
        prior_id = seed_completed_result(db, case_dir, "same-key")
        adapter = FakeAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=2, events=EventBus())
        if mode == "startup":
            _, target_jobs, _ = seed_batch(
                db,
                case_dir,
                batch_id="target-batch",
                audit_unit_ids=("unit-target",),
                job_ids=("target-job",),
                idempotency_keys=("same-key",),
                use_idempotency=True,
            )
            target_job_id = target_jobs[0].job_id
        await worker.start()
        try:
            if mode != "startup":
                _, target_jobs, _ = seed_batch(
                    db,
                    case_dir,
                    batch_id="target-batch",
                    audit_unit_ids=("unit-target",),
                    job_ids=("target-job",),
                    idempotency_keys=("same-key",),
                    use_idempotency=True,
                )
                target_job_id = target_jobs[0].job_id
                if mode == "enqueue":
                    await worker.enqueue_batch("target-batch")
                else:
                    assert await worker.rescan_queued() == [target_job_id]
            await worker.wait_idle(timeout=5)
            job = db.get_job(target_job_id)
            assert job.status == "completed"
            assert job.cache_hit is True
            trace = db.get_trace_for_job(target_job_id).trace
            assert trace["cache_hit"] is True
            assert trace["reused_from_job_id"] == prior_id
            assert adapter.calls == 0
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_first_enqueue_failure_then_rescan_keeps_persisted_option(
    tmp_path, monkeypatch
):
    with make_db(tmp_path) as db:
        prior_id = seed_completed_result(db, tmp_path, "same-key")
        adapter = FakeAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=2, events=EventBus())
        await worker.start()
        try:
            _, target_jobs, _ = seed_batch(
                db,
                tmp_path,
                batch_id="target-batch",
                audit_unit_ids=("unit-target",),
                job_ids=("target-job",),
                idempotency_keys=("same-key",),
                use_idempotency=False,
            )
            target_job_id = target_jobs[0].job_id
            original_offer = worker._offer
            attempts = {"count": 0}

            async def fail_first(job, *, use_idempotency):
                attempts["count"] += 1
                if attempts["count"] == 1:
                    raise RuntimeError("local enqueue failed")
                return await original_offer(
                    job, use_idempotency=use_idempotency
                )

            monkeypatch.setattr(worker, "_offer", fail_first)
            with pytest.raises(RuntimeError, match="local enqueue failed"):
                await worker.enqueue_batch("target-batch")
            assert db.get_job(target_job_id).status == "queued"
            monkeypatch.setattr(worker, "_offer", original_offer)
            assert await worker.rescan_queued() == [target_job_id]
            await worker.wait_idle(timeout=5)
            job = db.get_job(target_job_id)
            assert job.status == "completed"
            assert job.cache_hit is False
            assert "reused_from_job_id" not in db.get_trace_for_job(
                target_job_id
            ).trace
            assert adapter.calls == 1
            assert db.get_job(prior_id).status == "completed"
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_repeated_rescans_during_slow_leader_add_no_duplicate_follower_slot(
    tmp_path,
):
    gate = threading.Event()
    with make_db(tmp_path) as db:
        adapter = FakeAdapter(gate=gate)
        worker = WorkerManager(db, adapter, max_concurrency=4, events=EventBus())
        await worker.start()
        try:
            _, jobs, _ = seed_batch(
                db,
                tmp_path,
                audit_unit_ids=("unit-1", "unit-2"),
                idempotency_keys=("same-key", "same-key"),
            )
            leader_id = jobs[0].job_id
            follower_id = jobs[1].job_id
            await worker.enqueue([leader_id])
            await wait_until(
                lambda: leader_id in worker._running
                and len(worker._inflight_keys) == 1
            )
            baseline_slots = len(worker._inflight)
            assert await worker.rescan_queued() == [follower_id]
            await wait_until(
                lambda: len(worker._inflight) > baseline_slots
                and follower_id not in worker._pending
                and follower_id not in worker._running
            )
            follower_slots = len(worker._inflight)
            for _ in range(4):
                assert await worker.rescan_queued() == []
            assert len(worker._inflight) == follower_slots
            assert follower_slots == baseline_slots + 1
            assert db.get_job(follower_id).status == "queued"
            assert adapter.calls == 1
            gate.set()
            await worker.wait_idle(timeout=5)
            follower = db.get_job(follower_id)
            assert follower.status == "completed"
            assert follower.cache_hit is True
            assert db.get_trace_for_job(follower_id).trace[
                "reused_from_job_id"
            ] == leader_id
            assert adapter.calls == 1
        finally:
            gate.set()
            await worker.stop(timeout=5)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["startup", "rescan"])
@pytest.mark.parametrize("use_idempotency", [False, True])
async def test_transient_batch_option_read_failure_skips_without_caching(
    tmp_path, monkeypatch, mode, use_idempotency
):
    case_dir = tmp_path / f"read-failure-{mode}-{use_idempotency}"
    with make_db(case_dir) as db:
        prior_id = seed_completed_result(db, case_dir, "same-key")
        adapter = FakeAdapter()
        worker = WorkerManager(db, adapter, max_concurrency=2, events=EventBus())
        if mode == "startup":
            _, target_jobs, _ = seed_batch(
                db,
                case_dir,
                batch_id="target-batch",
                audit_unit_ids=("unit-target",),
                job_ids=("target-job",),
                idempotency_keys=("same-key",),
                use_idempotency=use_idempotency,
            )
            target_job_id = target_jobs[0].job_id
        original_get_batch = db.get_batch
        failures = {"count": 0}

        def flaky_get_batch(batch_id):  # noqa: ANN001
            if failures["count"] == 0:
                failures["count"] += 1
                raise sqlite3.OperationalError("transient batch option read")
            return original_get_batch(batch_id)

        monkeypatch.setattr(db, "get_batch", flaky_get_batch)
        await worker.start()
        try:
            if mode == "rescan":
                _, target_jobs, _ = seed_batch(
                    db,
                    case_dir,
                    batch_id="target-batch",
                    audit_unit_ids=("unit-target",),
                    job_ids=("target-job",),
                    idempotency_keys=("same-key",),
                    use_idempotency=use_idempotency,
                )
                target_job_id = target_jobs[0].job_id
                assert await worker.rescan_queued() == []
            else:
                assert worker._pending == set()
            assert failures["count"] == 1
            assert "target-batch" not in worker._batch_use_idempotency
            assert db.get_job(target_job_id).status == "queued"
            assert adapter.calls == 0

            assert await worker.rescan_queued() == [target_job_id]
            assert (
                worker._batch_use_idempotency["target-batch"]
                is use_idempotency
            )
            await worker.wait_idle(timeout=5)
            job = db.get_job(target_job_id)
            assert job.status == "completed"
            if use_idempotency:
                assert job.cache_hit is True
                trace = db.get_trace_for_job(target_job_id).trace
                assert trace["cache_hit"] is True
                assert trace["reused_from_job_id"] == prior_id
                assert adapter.calls == 0
            else:
                assert job.cache_hit is False
                trace = db.get_trace_for_job(target_job_id).trace
                assert "reused_from_job_id" not in trace
                assert adapter.calls == 1
            assert db.get_job(prior_id).status == "completed"
        finally:
            await worker.stop(timeout=5)


def test_worker_rejects_invalid_concurrency(tmp_path):
    with make_db(tmp_path) as db:
        for invalid in (0, -1, "4"):
            with pytest.raises(ValueError):
                WorkerManager(db, FakeAdapter(), max_concurrency=invalid)


# -- single-flight for duplicate idempotency keys ---------------------------


@pytest.mark.asyncio
async def test_same_idempotency_key_runs_the_model_once(tmp_path):
    with make_db(tmp_path) as db:
        adapter = FakeAdapter(delay=0.1)
        worker = WorkerManager(
            db, adapter, max_concurrency=4, events=EventBus()
        )
        await worker.start()
        try:
            _, jobs, _ = seed_batch(
                db,
                tmp_path,
                audit_unit_ids=("unit-1", "unit-2", "unit-3", "unit-4"),
                idempotency_keys=("same-key",) * 4,
            )
            await worker.enqueue_batch("batch-1")
            await worker.wait_idle(timeout=10)
            assert adapter.calls == 1
            assert adapter.max_active == 1
            completed = [db.get_job(job.job_id) for job in jobs]
            assert all(record.status == "completed" for record in completed)
            traces = {
                record.job_id: db.get_trace_for_job(record.job_id).trace
                for record in completed
            }
            leaders = [
                job_id for job_id, trace in traces.items()
                if "reused_from_job_id" not in trace
            ]
            assert len(leaders) == 1
            leader_id = leaders[0]
            for job_id, trace in traces.items():
                if job_id == leader_id:
                    continue
                assert trace["reused_from_job_id"] in traces
                assert trace["cache_hit"] is True
            assert len({
                record.prediction["trace_id"] for record in completed
            }) == len(completed)
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_single_flight_survives_a_failed_leader(tmp_path):
    with make_db(tmp_path) as db:
        adapter = FakeAdapter(delay=0.05, fail_times=1)
        worker = WorkerManager(
            db, adapter, max_concurrency=4, events=EventBus()
        )
        await worker.start()
        try:
            _, jobs, _ = seed_batch(
                db,
                tmp_path,
                audit_unit_ids=("unit-1", "unit-2", "unit-3", "unit-4"),
                idempotency_keys=("same-key",) * 4,
            )
            await worker.enqueue_batch("batch-1")
            await worker.wait_idle(timeout=10)
            statuses = [db.get_job(job.job_id).status for job in jobs]
            assert statuses.count("failed") == 1
            assert statuses.count("completed") == 3
            # One failed attempt plus one successful retry by the next leader.
            assert adapter.calls == 2
        finally:
            await worker.stop(timeout=5)


@pytest.mark.asyncio
async def test_cancelled_single_flight_follower_keeps_job_queued_for_reuse(tmp_path):
    gate = threading.Event()
    with make_db(tmp_path) as db:
        adapter = FakeAdapter(gate=gate)
        worker = WorkerManager(
            db, adapter, max_concurrency=4, events=EventBus()
        )
        await worker.start()
        try:
            _, jobs, _ = seed_batch(
                db,
                tmp_path,
                audit_unit_ids=("unit-1", "unit-2"),
                idempotency_keys=("same-key", "same-key"),
            )
            leader_id = jobs[0].job_id
            follower_id = jobs[1].job_id

            await worker.enqueue([leader_id])
            await wait_until(
                lambda: leader_id in worker._running
                and len(worker._inflight_keys) == 1
            )
            baseline = set(worker._inflight)

            await worker.enqueue([follower_id])
            await wait_until(lambda: len(worker._inflight) > len(baseline))
            follower_tasks = worker._inflight - baseline
            assert len(follower_tasks) == 1
            follower_task = next(iter(follower_tasks))

            # The follower parks on the leader's stop event without claiming
            # the job, so cancelling it must leave the row queued.
            await wait_until(
                lambda: db.get_job(follower_id).status == "queued"
                and follower_id not in worker._running
            )
            assert adapter.calls == 1

            follower_task.cancel()
            await asyncio.gather(follower_task, return_exceptions=True)

            assert follower_task.cancelled()
            assert db.get_job(follower_id).status == "queued"
            assert adapter.calls == 1

            gate.set()
            await worker.wait_idle(timeout=5)
            assert db.get_job(leader_id).status == "completed"
            assert adapter.calls == 1
            assert worker._inflight_keys == {}

            # Re-enqueueing the cancelled follower reuses the leader's result
            # instead of duplicating the model call.
            await worker.enqueue([follower_id])
            await worker.wait_idle(timeout=5)
            follower = db.get_job(follower_id)
            assert follower.status == "completed"
            assert adapter.calls == 1
            trace = db.get_trace_for_job(follower_id).trace
            assert trace["cache_hit"] is True
            assert trace["reused_from_job_id"] == leader_id
        finally:
            gate.set()
            await worker.stop(timeout=5)
