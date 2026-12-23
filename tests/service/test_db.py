import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from pydantic import ValidationError

from service.db import SCHEMA_VERSION, Database, TraceWriteError


def make_db(path) -> Database:
    return Database(path / "platform.sqlite3")


def create_queued_job(db: Database, job_id: str, **overrides) -> None:
    values = {
        "job_id": job_id,
        "batch_id": "batch-1",
        "audit_unit_id": "unit-1",
        "rule_id": "rule-1",
        "rule_version": "1.0",
        "idempotency_key": f"idem-{job_id}",
    }
    values.update(overrides)
    db.create_job(**values)


def test_migrations_create_all_tables_and_enable_wal(tmp_path):
    with make_db(tmp_path) as db:
        connection = db.connect()
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1

        assert db.applied_versions() == [SCHEMA_VERSION]
        assert db.table_names() == {
            "schema_migrations",
            "audit_batches",
            "audit_jobs",
            "audit_traces",
            "eval_reports",
            "artifact_releases",
        }


def test_reopening_the_database_is_idempotent(tmp_path):
    path = tmp_path
    with make_db(path) as db:
        db.create_batch(
            batch_id="batch-1", name="demo", source_type="single", mode="recorded"
        )

    with make_db(path) as db:
        db._migrate(db.connect())
        assert db.applied_versions() == [SCHEMA_VERSION]
        assert db.get_batch("batch-1").name == "demo"


def test_batch_roundtrip(tmp_path):
    with make_db(tmp_path) as db:
        created = db.create_batch(
            batch_id="batch-1",
            name="公开演示集",
            source_type="zip",
            mode="mock",
            artifact_sha256="a" * 64,
            total_jobs=3,
            input_root="/data/intake/batch-1",
        )
        loaded = db.get_batch("batch-1")

        assert loaded == created
        assert loaded.total_jobs == 3
        assert [batch.batch_id for batch in db.list_batches()] == ["batch-1"]

        with pytest.raises(KeyError):
            db.get_batch("missing")


def test_job_lifecycle_roundtrips_json_and_metrics(tmp_path):
    prediction = {
        "task_id": "unit-1",
        "label": "reject",
        "applicability": "applicable",
        "execution_status": "completed",
        "evidence": [{"image": "a.png", "bbox": [1, 2, 3, 4]}],
    }
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        assert db.get_job("job-1").status == "queued"

        db.update_job("job-1", status="running")
        assert db.get_job("job-1").status == "running"

        finished = db.update_job(
            "job-1",
            status="completed",
            execution_status="completed",
            label="reject",
            applicability="applicable",
            reason="包装缺少合规标识",
            latency_ms=812.5,
            prompt_tokens=120,
            completion_tokens=48,
            cache_hit=False,
            prediction=prediction,
        )

        loaded = db.get_job("job-1")
        assert loaded == finished
        assert loaded.prediction == prediction
        assert loaded.prompt_tokens == 120
        assert loaded.completion_tokens == 48
        assert loaded.latency_ms == pytest.approx(812.5)
        assert loaded.label == "reject"
        assert loaded.created_at <= loaded.updated_at


def test_protocol_error_is_never_recorded_as_a_business_label(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")

        with pytest.raises(ValidationError):
            db.update_job(
                "job-1",
                status="completed",
                execution_status="error",
                label="reject",
                error_code="model_timeout",
            )

        untouched = db.get_job("job-1")
        assert untouched.status == "queued"
        assert untouched.label is None
        assert untouched.execution_status is None

        errored = db.update_job(
            "job-1",
            status="completed",
            execution_status="error",
            error_code="model_timeout",
        )
        assert errored.execution_status == "error"
        assert errored.label is None
        assert errored.prediction is None

        with pytest.raises(ValidationError):
            create_queued_job(
                db, "job-2", status="completed", execution_status=None
            )
        with pytest.raises(KeyError):
            db.get_job("job-2")


def test_update_job_rejects_unknown_fields(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        with pytest.raises(ValueError, match="unsupported job fields"):
            db.update_job("job-1", artifact_sha256="x")


def test_idempotency_lookup_only_reuses_successful_completions(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1", idempotency_key="shared-key")
        assert db.find_reusable_job("shared-key") is None

        db.update_job("job-1", status="running")
        assert db.find_reusable_job("shared-key") is None

        db.update_job(
            "job-1",
            status="completed",
            execution_status="error",
            error_code="invalid_json",
        )
        assert db.find_reusable_job("shared-key") is None

        db.update_job(
            "job-1",
            status="completed",
            execution_status="completed",
            label="pass",
            applicability="applicable",
            error_code=None,
            prediction={"task_id": "unit-1", "label": "pass"},
        )
        reusable = db.find_reusable_job("shared-key")
        assert reusable is not None
        assert reusable.job_id == "job-1"
        assert reusable.prediction == {"task_id": "unit-1", "label": "pass"}
        assert db.find_reusable_job("unknown-key") is None


def test_retry_increments_attempt_count(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        db.update_job("job-1", status="running", attempt_count=1)
        db.update_job("job-1", status="failed", error_code="infra_crash")

        retried = db.update_job(
            "job-1",
            status="queued",
            attempt_count=2,
            execution_status=None,
            error_code=None,
        )
        assert retried.status == "queued"
        assert retried.attempt_count == 2
        assert retried.error_code is None
        assert db.get_job("job-1").attempt_count == 2


# -- atomic transitions ----------------------------------------------------


def test_transition_job_applies_only_from_the_expected_status(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")

        claimed = db.transition_job(
            "job-1", expected_status="queued", status="running", attempt_count=1
        )
        assert claimed is not None
        assert claimed.status == "running"
        assert claimed.attempt_count == 1

        assert (
            db.transition_job("job-1", expected_status="queued", status="cancelled")
            is None
        )
        assert db.get_job("job-1").status == "running"
        assert (
            db.transition_job("missing", expected_status="queued", status="running")
            is None
        )


def test_transition_job_accepts_several_expected_statuses(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        db.transition_job("job-1", expected_status="queued", status="running")

        failed = db.transition_job(
            "job-1",
            expected_status=("queued", "running"),
            status="failed",
            error_code="infra_crash",
        )
        assert failed is not None
        assert failed.status == "failed"
        assert failed.error_code == "infra_crash"


def test_transition_job_validates_its_arguments(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        with pytest.raises(ValueError, match="at least one change"):
            db.transition_job("job-1", expected_status="queued")
        with pytest.raises(ValueError, match="unsupported job fields"):
            db.transition_job(
                "job-1",
                expected_status="queued",
                status="running",
                artifact_sha256="x",
            )
        with pytest.raises(ValueError, match="expected status"):
            db.transition_job("job-1", expected_status=(), status="running")


def test_transition_job_has_exactly_one_winner_under_contention(tmp_path):
    path = tmp_path
    with make_db(path) as db:
        create_queued_job(db, "job-race")

    barrier = threading.Barrier(2)
    results: dict[str, object] = {}

    def attempt(name: str, changes: dict) -> None:
        with make_db(path) as db:
            barrier.wait(timeout=30)
            results[name] = db.transition_job(
                "job-race", expected_status="queued", **changes
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(attempt, "claim", {"status": "running"}),
            pool.submit(attempt, "cancel", {"status": "cancelled"}),
        ]
        for future in futures:
            future.result(timeout=60)

    winners = [name for name, record in results.items() if record is not None]
    assert len(winners) == 1
    expected = "running" if winners[0] == "claim" else "cancelled"
    with make_db(path) as db:
        assert db.get_job("job-race").status == expected


def test_list_traces_for_job_keeps_every_trace_in_order(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        db.add_trace(
            trace_id="trace-recovery",
            job_id="job-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            trace={"event": "interrupted_recovered"},
        )
        db.add_trace(
            trace_id="trace-result",
            job_id="job-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            call_count=1,
            trace={"calls": []},
        )

        traces = db.list_traces_for_job("job-1")
        assert [trace.trace_id for trace in traces] == [
            "trace-recovery",
            "trace-result",
        ]
        assert traces[0].trace["event"] == "interrupted_recovered"
        assert db.list_traces_for_job("missing") == []
        # get_trace_for_job keeps returning the newest trace.
        assert db.get_trace_for_job("job-1").trace_id == "trace-result"


def test_transition_job_with_trace_commits_job_and_trace_together(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1", idempotency_key="same-key")
        db.transition_job("job-1", expected_status="queued", status="running")

        finished = db.transition_job_with_trace(
            "job-1",
            expected_status="running",
            trace_id="trace-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            call_count=1,
            steps=[{"step": "applicability", "status": "completed"}],
            trace={"calls": [{"label": "pass"}]},
            status="completed",
            execution_status="completed",
            label="pass",
        )

        assert finished is not None
        assert finished.status == "completed"
        stored = db.get_job("job-1")
        assert stored.status == "completed"
        assert stored.label == "pass"
        trace = db.get_trace_for_job("job-1")
        assert trace is not None
        assert trace.trace_id == "trace-1"
        assert trace.call_count == 1
        assert trace.trace == {"calls": [{"label": "pass"}]}
        assert db.find_reusable_job("same-key").job_id == "job-1"


def test_transition_job_with_trace_writes_nothing_when_cas_loses(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")

        # The job is queued, not running: the CAS must lose and stay silent.
        result = db.transition_job_with_trace(
            "job-1",
            expected_status="running",
            trace_id="trace-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            status="completed",
            execution_status="completed",
            label="pass",
        )

        assert result is None
        assert db.get_job("job-1").status == "queued"
        assert db.list_traces_for_job("job-1") == []


@pytest.mark.parametrize(
    "error",
    [
        sqlite3.IntegrityError("UNIQUE constraint failed: audit_traces.trace_id"),
        sqlite3.OperationalError("disk I/O error"),
    ],
)
def test_transition_job_with_trace_rolls_back_when_the_trace_insert_fails(
    tmp_path, monkeypatch, error
):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1", idempotency_key="same-key")
        db.transition_job("job-1", expected_status="queued", status="running")

        def explode(connection, record):
            raise error

        monkeypatch.setattr(db, "_insert_trace", explode)

        with pytest.raises(TraceWriteError):
            db.transition_job_with_trace(
                "job-1",
                expected_status="running",
                trace_id="trace-1",
                artifact_version="sha256:" + "a" * 64,
                model="mock-vlm",
                status="completed",
                execution_status="completed",
                label="pass",
            )

        # The status CAS rolled back with the Trace: no completed-without-trace
        # row can survive and be reused as an idempotent source.
        stored = db.get_job("job-1")
        assert stored.status == "running"
        assert stored.label is None
        assert db.list_traces_for_job("job-1") == []
        assert db.find_reusable_job("same-key") is None


def test_transition_job_with_trace_absorbs_a_duplicate_trace_id_when_asked(
    tmp_path,
):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        create_queued_job(db, "job-2")
        db.add_trace(
            trace_id="trace-shared",
            job_id="job-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            trace={"source": "recorded"},
        )

        finished = db.transition_job_with_trace(
            "job-2",
            expected_status="queued",
            trace_id="trace-shared",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            absorb_duplicate_trace_id=True,
            status="completed",
            execution_status="completed",
            label="pass",
        )

        assert finished is not None
        assert db.get_job("job-2").status == "completed"
        # The first stored Trace stays authoritative; the duplicate is absorbed.
        assert db.list_traces_for_job("job-2") == []
        assert db.get_trace_for_job("job-1").trace_id == "trace-shared"


def test_transition_job_with_trace_rejects_a_duplicate_trace_id_without_absorbing(
    tmp_path,
):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        create_queued_job(db, "job-2")
        db.add_trace(
            trace_id="trace-shared",
            job_id="job-1",
            artifact_version="sha256:" + "a" * 64,
            model="mock-vlm",
            trace={"source": "recorded"},
        )

        with pytest.raises(TraceWriteError):
            db.transition_job_with_trace(
                "job-2",
                expected_status="queued",
                trace_id="trace-shared",
                artifact_version="sha256:" + "a" * 64,
                model="mock-vlm",
                status="completed",
                execution_status="completed",
                label="pass",
            )

        assert db.get_job("job-2").status == "queued"
        assert db.list_traces_for_job("job-2") == []


def test_list_jobs_filters_by_batch_and_status(tmp_path):
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1", batch_id="batch-1")
        create_queued_job(db, "job-2", batch_id="batch-1")
        create_queued_job(db, "job-3", batch_id="batch-2")
        db.update_job("job-1", status="running")

        assert [job.job_id for job in db.list_jobs(batch_id="batch-1")] == [
            "job-1",
            "job-2",
        ]
        assert [job.job_id for job in db.list_jobs(batch_id="batch-2")] == ["job-3"]
        assert [job.job_id for job in db.list_jobs(status="running")] == ["job-1"]
        assert [
            job.job_id for job in db.list_jobs(batch_id="batch-1", status="queued")
        ] == ["job-2"]
        assert [job.job_id for job in db.list_jobs(limit=1, offset=1)] == ["job-2"]


def test_trace_roundtrip(tmp_path):
    steps = [
        {"step": "applicability", "status": "ok"},
        {"step": "facts", "status": "ok", "findings": 2},
    ]
    with make_db(tmp_path) as db:
        create_queued_job(db, "job-1")
        trace = db.add_trace(
            trace_id="trace-1",
            job_id="job-1",
            artifact_version="sha256:" + "b" * 64,
            model="mock-vlm",
            call_count=3,
            steps=steps,
            trace={"calls": [{"index": 0, "latency_ms": 12.5}]},
        )

        loaded = db.get_trace_for_job("job-1")
        assert loaded == trace
        assert loaded.steps == steps
        assert loaded.trace == {"calls": [{"index": 0, "latency_ms": 12.5}]}
        assert db.get_trace_for_job("missing") is None


def test_eval_report_roundtrip(tmp_path):
    metrics = {"accuracy": 0.9375, "false_reject_rate": 0.05}
    with make_db(tmp_path) as db:
        db.create_batch(
            batch_id="batch-1", name="demo", source_type="zip", mode="recorded"
        )
        report = db.add_eval_report(
            eval_id="eval-1",
            batch_id="batch-1",
            plugin_id="evidence",
            status="passed",
            metrics=metrics,
            diagnostics_count=2,
            report_path="/data/reports/eval-1.json",
        )

        assert db.get_eval_report("eval-1") == report
        assert db.get_eval_report("eval-1").metrics == metrics
        assert db.list_eval_reports("batch-1") == [report]
        assert db.list_eval_reports("batch-2") == []
        with pytest.raises(KeyError):
            db.get_eval_report("missing")


def test_release_events_preserve_eligibility_and_detail(tmp_path):
    with make_db(tmp_path) as db:
        blocked = db.add_release_event(
            event_id="release-1",
            action="activate",
            baseline_sha256="a" * 64,
            candidate_sha256="b" * 64,
            active_sha256="a" * 64,
            loaded_engine="sha256:" + "a" * 64,
            promotion_eligible=False,
            gate_report_path="/data/gate.json",
            detail={"reasons": ["protected-set regression"]},
        )
        unknown = db.add_release_event(event_id="release-2", action="register")

        loaded = {event.event_id: event for event in db.list_release_events()}
        assert loaded["release-2"] == unknown
        assert loaded["release-1"] == blocked
        assert loaded["release-1"].promotion_eligible is False
        assert loaded["release-1"].detail == {"reasons": ["protected-set regression"]}
        assert loaded["release-2"].promotion_eligible is None
        assert loaded["release-2"].detail == {}


def test_concurrent_writers_do_not_lock_up(tmp_path):
    path = tmp_path
    with make_db(path) as db:
        db.create_batch(
            batch_id="batch-1", name="demo", source_type="zip", mode="recorded"
        )

    threads = 6
    per_thread = 20
    barrier = threading.Barrier(threads)

    def worker(index: int) -> None:
        with make_db(path) as db:
            barrier.wait(timeout=30)
            for n in range(per_thread):
                create_queued_job(
                    db,
                    f"job-{index}-{n}",
                    audit_unit_id=f"unit-{index}-{n}",
                )

    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = [pool.submit(worker, index) for index in range(threads)]
        for future in futures:
            future.result(timeout=120)

    with make_db(path) as db:
        jobs = db.list_jobs(batch_id="batch-1", limit=threads * per_thread + 1)
        assert len(jobs) == threads * per_thread
        assert len({job.job_id for job in jobs}) == threads * per_thread


def test_readers_see_consistent_snapshots_while_writing(tmp_path):
    path = tmp_path
    with make_db(path) as db:
        db.create_batch(
            batch_id="batch-1", name="demo", source_type="zip", mode="recorded"
        )

    stop = threading.Event()
    reader_errors: list[BaseException] = []
    observed_counts: list[int] = []

    def writer() -> None:
        with make_db(path) as db:
            for n in range(40):
                create_queued_job(db, f"job-{n}")
        stop.set()

    def reader() -> None:
        try:
            with make_db(path) as db:
                while True:
                    rows = db.list_jobs(batch_id="batch-1", limit=1000)
                    observed_counts.append(len(rows))
                    if stop.is_set():
                        break
                    time.sleep(0.001)
        except BaseException as exc:  # pragma: no cover - surfaced below
            reader_errors.append(exc)
            stop.set()

    reader_thread = threading.Thread(target=reader)
    writer_thread = threading.Thread(target=writer)
    reader_thread.start()
    writer_thread.start()
    writer_thread.join(timeout=60)
    reader_thread.join(timeout=60)

    assert not reader_errors
    assert observed_counts
    assert observed_counts == sorted(observed_counts)

    with make_db(path) as db:
        assert len(db.list_jobs(batch_id="batch-1", limit=1000)) == 40


# -- transaction commit failure and write-lock timing ----------------------


class _FailingCommitConnection(sqlite3.Connection):
    fail_next_commit = False

    def commit(self) -> None:
        if self.__class__.fail_next_commit:
            self.__class__.fail_next_commit = False
            raise sqlite3.OperationalError("simulated commit failure")
        super().commit()


def _install_failing_commit_connection(db: Database, path) -> None:
    connection = sqlite3.connect(
        path,
        factory=_FailingCommitConnection,
        check_same_thread=False,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(f"PRAGMA busy_timeout={int(db.busy_timeout_ms)}")
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA synchronous=NORMAL")
    old = db._connection
    if old is not None and old is not connection:
        old.close()
    db._connection = connection
    db._migrate(connection)


def test_sqlite_commit_failure_rolls_back_database_and_memory_coordination(
    tmp_path,
):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    _install_failing_commit_connection(db, path)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        batch = {
            "batch_id": "batch-commit-fail",
            "name": "fail",
            "source_type": "single",
            "mode": "mock",
            "artifact_sha256": artifact,
            "total_jobs": 1,
            "created_at": "2026-01-01T00:00:00.000000Z",
        }
        job = {
            "job_id": "job-commit-fail",
            "batch_id": "batch-commit-fail",
            "audit_unit_id": "unit-1",
            "rule_id": "RULE-TEST",
            "rule_version": "3.0",
            "idempotency_key": "idem-1",
            "artifact_sha256": "sha256:" + "a" * 64,
            "status": "queued",
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        _FailingCommitConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="simulated commit"):
            db.create_batch_with_outbox(batch, [job])
        connection = db._connection
        assert connection is not None
        assert connection.in_transaction is False
        with pytest.raises(KeyError):
            db.get_batch("batch-commit-fail")
        assert db._outbox_events == {}
        assert db._batch_events == []
        assert db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30) == []

        db.create_batch_with_outbox(batch, [job])
        assert db.get_batch("batch-commit-fail").total_jobs == 1
        claimed = db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30)
        assert len(claimed) == 1
    finally:
        db.close()


class _LostCommitAckConnection(sqlite3.Connection):
    fail_next_commit = False

    def commit(self) -> None:
        super().commit()
        if self.__class__.fail_next_commit:
            self.__class__.fail_next_commit = False
            raise sqlite3.OperationalError("simulated lost commit acknowledgement")


class _RolledBackCommitConnection(sqlite3.Connection):
    fail_next_commit = False

    def commit(self) -> None:
        if self.__class__.fail_next_commit:
            self.__class__.fail_next_commit = False
            self.rollback()
            raise sqlite3.OperationalError("simulated rollback at commit")
        super().commit()


def _install_commit_connection(
    db: Database, path, factory: type[sqlite3.Connection]
) -> None:
    connection = sqlite3.connect(
        path,
        factory=factory,
        check_same_thread=False,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(f"PRAGMA busy_timeout={int(db.busy_timeout_ms)}")
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA synchronous=NORMAL")
    old = db._connection
    if old is not None and old is not connection:
        old.close()
    db._connection = connection
    db._migrate(connection)


def test_sqlite_post_commit_exception_keeps_db_and_memory_coordination(tmp_path):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    connection = sqlite3.connect(
        path,
        factory=_LostCommitAckConnection,
        check_same_thread=False,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(f"PRAGMA busy_timeout={int(db.busy_timeout_ms)}")
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA synchronous=NORMAL")
    old = db._connection
    if old is not None and old is not connection:
        old.close()
    db._connection = connection
    db._migrate(connection)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        batch = {
            "batch_id": "batch-lost-ack",
            "name": "lost-ack",
            "source_type": "single",
            "mode": "mock",
            "artifact_sha256": artifact,
            "total_jobs": 1,
            "created_at": "2026-01-01T00:00:00.000000Z",
        }
        job = {
            "job_id": "job-lost-ack",
            "batch_id": "batch-lost-ack",
            "audit_unit_id": "unit-1",
            "rule_id": "RULE-TEST",
            "rule_version": "3.0",
            "idempotency_key": "idem-lost-ack",
            "artifact_sha256": artifact,
            "status": "queued",
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        _LostCommitAckConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="lost commit"):
            db.create_batch_with_outbox(batch, [job])

        # The commit actually succeeded before the lost acknowledgement. The
        # in-memory mirror must not be rolled back to an empty snapshot.
        assert db._coordination_needs_rebuild is True
        assert db.verify_batch_registration("batch-lost-ack") is True
        assert db.get_batch("batch-lost-ack").total_jobs == 1
        assert db.get_job("job-lost-ack").status == "queued"
        assert len(db._outbox_events) == 1
        claimed = db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30)
        assert len(claimed) == 1
        assert db._coordination_needs_rebuild is False
        assert db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30) == []

        # Subsequent normal transactions remain usable on the same connection.
        second_batch = dict(batch, batch_id="batch-after-lost-ack", total_jobs=0)
        db.create_batch_with_outbox(second_batch, [], enqueue_outbox=False)
        assert db.get_batch("batch-after-lost-ack").batch_id == "batch-after-lost-ack"
        assert db._transaction_outcome == "committed"
    finally:
        db.close()


def test_sqlite_rollback_at_commit_discards_untrusted_events(tmp_path):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    _install_commit_connection(db, path, _RolledBackCommitConnection)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        batch = {
            "batch_id": "batch-rolled-back-at-commit",
            "name": "rolled-back-at-commit",
            "source_type": "single",
            "mode": "mock",
            "artifact_sha256": artifact,
            "total_jobs": 1,
            "created_at": "2026-01-01T00:00:00.000000Z",
        }
        job = {
            "job_id": "job-rolled-back-at-commit",
            "batch_id": "batch-rolled-back-at-commit",
            "audit_unit_id": "unit-1",
            "rule_id": "RULE-TEST",
            "rule_version": "3.0",
            "idempotency_key": "idem-rolled-back",
            "artifact_sha256": artifact,
            "status": "queued",
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        _RolledBackCommitConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="rollback at commit"):
            db.create_batch_with_outbox(batch, [job])

        # The transaction ended by rolling back even though the failure surfaced
        # through COMMIT; the memory mirror must not expose its events.
        assert db._coordination_needs_rebuild is True
        connection = db._connection
        assert connection is not None
        assert connection.in_transaction is False
        assert db.verify_batch_registration("batch-rolled-back-at-commit") is False
        with pytest.raises(KeyError):
            db.get_batch("batch-rolled-back-at-commit")
        with pytest.raises(KeyError):
            db.get_job("job-rolled-back-at-commit")
        claimed = db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30)
        assert claimed == []
        assert db._coordination_needs_rebuild is False
        assert db._outbox_events == {}

        # A later committed batch stays claimable exactly once.
        committed_batch = dict(
            batch, batch_id="batch-after-rollback", total_jobs=1
        )
        committed_job = dict(
            job,
            job_id="job-after-rollback",
            batch_id="batch-after-rollback",
            idempotency_key="idem-after-rollback",
        )
        db.create_batch_with_outbox(committed_batch, [committed_job])
        claimed = db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30)
        assert [event.aggregate_id for event in claimed] == ["job-after-rollback"]
        assert db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30) == []
    finally:
        db.close()


def test_sqlite_pending_rollback_settles_before_same_id_retry_and_claim(tmp_path):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    _install_commit_connection(db, path, _RolledBackCommitConnection)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        batch = {
            "batch_id": "batch-retry-same-id",
            "name": "retry-same-id",
            "source_type": "single",
            "mode": "mock",
            "artifact_sha256": artifact,
            "total_jobs": 1,
            "created_at": "2026-01-01T00:00:00.000000Z",
        }
        job = {
            "job_id": "job-retry-same-id",
            "batch_id": "batch-retry-same-id",
            "audit_unit_id": "unit-1",
            "rule_id": "RULE-TEST",
            "rule_version": "3.0",
            "idempotency_key": "idem-retry-same-id",
            "artifact_sha256": artifact,
            "status": "queued",
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        _RolledBackCommitConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="rollback at commit"):
            db.create_batch_with_outbox(batch, [job])
        assert db._coordination_needs_rebuild is True

        # Retry the same batch/job identifiers before any claim; the pending
        # rolled-back delta must be settled/discarded first.
        db.create_batch_with_outbox(batch, [job])
        assert db._coordination_needs_rebuild is False
        assert db.get_batch("batch-retry-same-id").total_jobs == 1
        claimed = db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30)
        assert len(claimed) == 1
        assert claimed[0].event_type == "job.enqueued"
        assert claimed[0].aggregate_id == "job-retry-same-id"
        assert claimed[0].job_generation == 1
        assert db.claim_outbox_events(10, lock_owner="relay", lease_seconds=30) == []
        assert len(db._outbox_events) == 1
    finally:
        db.close()


def test_sqlite_rollback_cancel_events_hidden_until_single_retry(tmp_path):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    _install_commit_connection(db, path, _RolledBackCommitConnection)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        db.create_batch(
            batch_id="batch-cancel-pending",
            name="cancel-pending",
            source_type="single",
            mode="mock",
            artifact_sha256=artifact,
            total_jobs=1,
        )
        db.create_job(
            job_id="job-cancel-pending",
            batch_id="batch-cancel-pending",
            audit_unit_id="unit-cancel",
            rule_id="RULE-TEST",
            rule_version="3.0",
            idempotency_key="idem-cancel-pending",
            artifact_sha256=artifact,
        )
        _RolledBackCommitConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="rollback at commit"):
            db.cancel_job("job-cancel-pending")
        assert db.get_job("job-cancel-pending").status == "queued"
        # Querying events settles the pending rolled-back delta first.
        assert db.list_batch_events_after("batch-cancel-pending", 0) == []
        assert db._coordination_needs_rebuild is False

        cancelled = db.cancel_job("job-cancel-pending")
        assert cancelled is not None and cancelled.status == "cancelled"
        events = db.list_batch_events_after("batch-cancel-pending", 0)
        assert [event.seq for event in events] == [1, 2]
        assert [event.event_type for event in events] == [
            "job_cancelled",
            "batch_done",
        ]
        assert sum(1 for event in events if event.event_type == "batch_done") == 1
    finally:
        db.close()


def test_sqlite_unrelated_pending_rollback_preserves_cross_generation_history(
    tmp_path,
):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    _install_commit_connection(db, path, _RolledBackCommitConnection)
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        db.create_batch(
            batch_id="batch-history",
            name="history",
            source_type="single",
            mode="mock",
            artifact_sha256=artifact,
            total_jobs=1,
        )
        db.create_job(
            job_id="job-history",
            batch_id="batch-history",
            audit_unit_id="unit-history",
            rule_id="RULE-TEST",
            rule_version="3.0",
            idempotency_key="idem-history",
            artifact_sha256=artifact,
        )
        lease = db.acquire_job_lease(
            "job-history", worker_id="w1", lease_seconds=30
        )
        assert lease is not None
        dead = db.dead_letter_job_with_outbox(
            "job-history",
            worker_id="w1",
            lease_token=lease.lease_token,
            generation=lease.generation,
            error="exhausted",
        )
        assert dead is not None and dead.status == "failed" and dead.dead_lettered
        assert [
            event.seq
            for event in db.list_batch_events_after("batch-history", 0)
        ] == [1, 2]
        replayed = db.replay_dlq_job("job-history")
        assert replayed.generation == 2
        lease2 = db.acquire_job_lease(
            "job-history",
            worker_id="w2",
            lease_seconds=30,
            expected_generation=2,
        )
        assert lease2 is not None
        done = db.complete_job_with_lease(
            "job-history",
            worker_id="w2",
            lease_token=lease2.lease_token,
            generation=lease2.generation,
            trace_id="trace-history",
            artifact_version="v1",
            model="m",
            execution_status="completed",
            label="pass",
            applicability="applicable",
            reason="ok",
        )
        assert done is not None and done.status == "completed"
        history = db.list_batch_events_after("batch-history", 0)
        assert [event.seq for event in history] == [1, 2, 3, 4]
        assert [event.batch_generation for event in history] == [1, 1, 2, 2]

        batch_b = {
            "batch_id": "batch-unrelated",
            "name": "unrelated",
            "source_type": "single",
            "mode": "mock",
            "artifact_sha256": artifact,
            "total_jobs": 1,
            "created_at": "2026-01-01T00:00:00.000000Z",
        }
        job_b = {
            "job_id": "job-unrelated",
            "batch_id": "batch-unrelated",
            "audit_unit_id": "unit-other",
            "rule_id": "RULE-TEST",
            "rule_version": "3.0",
            "idempotency_key": "idem-other",
            "artifact_sha256": artifact,
            "status": "queued",
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        _RolledBackCommitConnection.fail_next_commit = True
        with pytest.raises(sqlite3.OperationalError, match="rollback at commit"):
            db.create_batch_with_outbox(batch_b, [job_b])
        assert db._coordination_needs_rebuild is True

        preserved = db.list_batch_events_after("batch-history", 0)
        assert [event.seq for event in preserved] == [1, 2, 3, 4]
        assert [event.batch_generation for event in preserved] == [1, 1, 2, 2]
        assert db._coordination_needs_rebuild is False
        with pytest.raises(KeyError):
            db.get_batch("batch-unrelated")
        assert db.list_batch_events_after("batch-unrelated", 0) == []
    finally:
        db.close()


def test_sqlite_reconnect_resets_legacy_null_token_switch(tmp_path):
    path = tmp_path / "platform.sqlite3"
    db = Database(path)
    db.connect()
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        db._release_pointer = db.get_release_pointer().model_copy(
            update={
                "state": "switching",
                "switch_owner": "legacy-owner",
                "switch_token": None,
                "switch_locked_until": "2099-01-01T00:00:00.000000Z",
            }
        )
        db.close()
        db.connect()
        pointer = db.get_release_pointer()
        assert pointer.state == "idle"
        assert pointer.switch_owner is None
        assert pointer.switch_token is None
        assert pointer.switch_locked_until is None
    finally:
        db.close()


def test_sqlite_renew_job_lease_samples_time_after_write_lock(tmp_path):
    db = Database(tmp_path / "platform.sqlite3")
    db.connect()
    try:
        artifact = "sha256:" + "a" * 64
        db.initialize_release_pointer(artifact)
        db.create_job(
            job_id="job-renew",
            batch_id="batch-renew",
            audit_unit_id="unit-1",
            rule_id="RULE-TEST",
            rule_version="1.0",
            idempotency_key="idem-renew",
            artifact_sha256=artifact,
        )
        lease = db.acquire_job_lease(
            "job-renew", worker_id="worker-a", lease_seconds=0.12
        )
        assert lease is not None
        locked = threading.Event()
        release = threading.Event()

        def hold_write_lock() -> None:
            with db.transaction():
                locked.set()
                assert release.wait(5)

        holder = threading.Thread(target=hold_write_lock)
        holder.start()
        assert locked.wait(2)
        result: dict[str, bool] = {}

        def renew() -> None:
            result["ok"] = db.renew_job_lease(
                "job-renew",
                worker_id="worker-a",
                lease_token=lease.lease_token,
                generation=lease.generation,
                lease_seconds=30,
            )

        renewer = threading.Thread(target=renew)
        renewer.start()
        time.sleep(0.22)
        release.set()
        holder.join(5)
        renewer.join(5)
        assert result["ok"] is False
        assert db.get_job("job-renew").lease_expires_at == lease.lease_expires_at
    finally:
        db.close()
