"""D-005: Redis event bus, coordination primitives and shared OCR cache."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import time

import pytest

from service.backends.redis_bus import (
    RedisEventBus,
    batch_channel,
    control_channel,
)
from service.backends.redis_coord import (
    RedisCircuitBreaker,
    RedisCoordination,
    RedisOCRCache,
    RedisRateLimiter,
    RedisReleaseLock,
    RedisSingleFlight,
)
from service.ocr_engine import LocalOCREngine
from service.release_guard import ReleaseInProgress


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _require_redis_dependency() -> bool:
    for name in ("TEST_REDIS_REQUIRED", "AUDIT_REQUIRE_REDIS", "REQUIRE_REDIS"):
        value = os.environ.get(name, "").strip().lower()
        if value in {"1", "true", "yes", "on"}:
            return True
    return False


def _redis_driver_available() -> bool:
    try:
        import redis  # noqa: F401
    except ImportError:
        return False
    return True


@pytest.fixture(scope="module")
def redis_url(tmp_path_factory):
    strict = _require_redis_dependency()
    if not _redis_driver_available():
        message = "redis Python driver is not installed (real Redis tests skipped)"
        if strict:
            pytest.fail(message)
        pytest.skip(message)
    import redis

    binary = shutil.which("redis-server")
    if binary is None:
        message = "redis-server binary is not installed (real Redis tests skipped)"
        if strict:
            pytest.fail(message)
        pytest.skip(message)

    port = _free_port()
    directory = tmp_path_factory.mktemp("redis-server")
    process = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            str(directory),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"redis://127.0.0.1:{port}/0"
    try:
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                if redis.Redis.from_url(url).ping():
                    break
            except Exception:
                time.sleep(0.05)
        else:
            pytest.skip("redis-server did not become ready")
        yield url
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:  # pragma: no cover
            process.kill()


@pytest.fixture
def redis_client(redis_url):
    import redis

    client = redis.Redis.from_url(redis_url, decode_responses=True)
    client.flushdb()
    yield client
    client.flushdb()
    client.close()


class BrokenClient:
    """Every Redis command fails; used for degradation checks."""

    def __getattr__(self, name):
        def fail(*args, **kwargs):
            raise ConnectionError("redis unavailable")

        return fail


@pytest.mark.asyncio
async def test_redis_event_bus_subscribes_publishes_and_unsubscribes(redis_url):
    import redis

    client = redis.Redis.from_url(redis_url, decode_responses=True)
    client.flushdb()
    bus = RedisEventBus(client, prefix="test", queue_size=4)
    subscription = bus.subscribe("batch-1")
    assert await subscription.wait_ready(timeout=2.0) is True
    assert batch_channel("test", "batch-1") == "test:events:batch:batch-1"
    assert control_channel("test") == "test:events:control"

    async def next_event():
        event = await asyncio.wait_for(subscription.__anext__(), timeout=3)
        return event

    pending = asyncio.create_task(next_event())
    await asyncio.sleep(0.05)
    bus.publish("batch-1", {"type": "job_started", "job_id": "job-1"})
    event = await pending
    assert event["type"] == "job_started"
    assert event["batch_id"] == "batch-1"
    bus.publish("batch-1", {"type": "batch_done", "batch_id": "batch-1"})
    done = await next_event()
    assert done["type"] == "batch_done"

    # Buffer is bounded: overflow drops older non-terminal events.
    for index in range(6):
        bus.publish("batch-1", {"type": "job_started", "job_id": f"j{index}"})
    await asyncio.sleep(0.1)
    await subscription.aclose()
    assert bus.subscriber_count("batch-1") == 0
    bus.close()
    client.close()


@pytest.mark.asyncio
async def test_redis_event_bus_tolerates_unavailable_redis():
    bus = RedisEventBus(BrokenClient(), prefix="test")
    bus.publish("batch-1", {"type": "job_started"})
    assert bus.last_error is not None
    assert bus.ping() is False
    subscription = bus.subscribe("batch-1")
    with pytest.raises((StopAsyncIteration, asyncio.TimeoutError)):
        await asyncio.wait_for(subscription.__anext__(), timeout=0.5)
    await subscription.aclose()
    bus.close()


def test_redis_circuit_breaker_single_half_open_probe_and_fallback(redis_client):
    now = [100.0]
    breaker = RedisCircuitBreaker(
        redis_client,
        "t",
        "vlm",
        failure_threshold=2,
        cooldown_seconds=10.0,
        clock=lambda: now[0],
    )
    assert breaker.allow() is True
    breaker.record_failure()
    assert breaker.state == "closed"
    assert breaker.allow() is True
    breaker.record_failure()
    assert breaker.state == "open"
    assert breaker.allow() is False
    assert breaker.snapshot()["degraded"] is False

    now[0] += 10.0
    assert breaker.state == "half_open"
    assert breaker.allow() is True  # the single TTL probe token
    assert breaker.allow() is False
    assert breaker.snapshot()["half_open_probe_in_flight"] is True
    breaker.record_success()
    assert breaker.state == "closed"
    assert breaker.failures == 0

    # Half-open failure reopens immediately.
    breaker.record_failure()
    breaker.record_failure()
    now[0] += 10.0
    assert breaker.allow() is True
    breaker.record_failure()
    assert breaker.state == "open"
    assert breaker.failures == 3
    breaker.reset()
    assert breaker.state == "closed"

    degraded = RedisCircuitBreaker(
        BrokenClient(),
        "t",
        "vlm",
        failure_threshold=1,
        cooldown_seconds=5.0,
    )
    assert degraded.allow() is True
    degraded.record_failure()
    assert degraded.state == "open"
    snapshot = degraded.snapshot()
    assert snapshot["degraded"] is True
    assert snapshot["state"] == "open"


def test_redis_rate_limiter_sliding_window_and_local_fallback(redis_client):
    now = [1000.0]
    limiter = RedisRateLimiter(
        redis_client, "t", "openai/vlm", rpm=2, clock=lambda: now[0]
    )
    assert limiter.allow() is True
    assert limiter.allow() is True
    assert limiter.allow() is False
    assert limiter.degraded is False
    other = RedisRateLimiter(
        redis_client, "t", "other/model", rpm=1, clock=lambda: now[0]
    )
    assert other.allow() is True
    assert other.allow() is False
    now[0] += 61.0
    assert limiter.allow() is True

    unlimited = RedisRateLimiter(redis_client, "t", "free", rpm=0)
    assert unlimited.allow(cost=50) is True

    degraded = RedisRateLimiter(
        BrokenClient(), "t", "scope", rpm=1, clock=lambda: now[0]
    )
    assert degraded.allow() is True
    assert degraded.allow() is False
    assert degraded.degraded is True


@pytest.mark.asyncio
async def test_redis_single_flight_owner_token_renew_release_and_wakeup(redis_url, redis_client):
    sf = RedisSingleFlight(redis_client, "t", url=redis_url)
    token = sf.acquire("idem-1", ttl_seconds=2.0, owner_token="owner-a")
    assert token == "owner-a"
    assert sf.acquire("idem-1") is None
    assert sf.renew("idem-1", "wrong", 2.0) is False
    assert sf.renew("idem-1", token, 2.0) is True
    assert sf.pttl("idem-1") > 0
    assert sf.release("idem-1", "wrong") is False

    waiter = asyncio.create_task(
        sf.wait_for_done("idem-1", timeout_seconds=0.2)
    )
    await asyncio.sleep(0.05)
    assert sf.release("idem-1", token) is True
    assert await asyncio.wait_for(waiter, timeout=1) is True
    assert sf.release("idem-1", token) is False

    new_token = sf.acquire("idem-1", ttl_seconds=2.0)
    assert new_token is not None
    assert await sf.wait_for_done("idem-2", timeout_seconds=0.05) is False

    # Short window is bounded to <= 200 ms even if caller asks for more.
    began = time.monotonic()
    assert await sf.wait_for_done("idem-2", timeout_seconds=5.0) is False
    assert time.monotonic() - began < 0.4


def test_redis_release_lock_fail_closed_renew_release_and_broadcast(redis_client):
    lock = RedisReleaseLock(redis_client, "t")
    pubsub = redis_client.pubsub()
    pubsub.subscribe("t:events:control")
    try:
        token = lock.acquire("owner-1", lease_seconds=5.0)
        assert token.startswith("owner-1:")
        with pytest.raises(ReleaseInProgress):
            lock.acquire("owner-2", lease_seconds=5.0)
        assert lock.renew("owner-1", "bad", 5.0) is False
        assert lock.renew("owner-1", token, 10.0) is True
        receivers = lock.broadcast_release_reloaded("sha-v2", 3)
        assert receivers >= 1
        message = None
        for _ in range(10):
            message = pubsub.get_message(timeout=0.2)
            if message and message.get("type") == "message":
                break
        assert message is not None
        payload = json.loads(message["data"])
        assert payload["type"] == "release_reloaded"
        assert payload["active_sha256"] == "sha-v2"
        assert payload["release_epoch"] == 3
        assert lock.release("owner-1", "bad") is False
        assert lock.release("owner-1", token) is True
    finally:
        pubsub.unsubscribe("t:events:control")
        pubsub.close()

    broken = RedisReleaseLock(BrokenClient(), "t")
    with pytest.raises(ReleaseInProgress):
        broken.acquire("owner-1", 5.0)
    with pytest.raises(ReleaseInProgress):
        broken.renew("owner-1", "token", 5.0)
    with pytest.raises(ReleaseInProgress):
        broken.release("owner-1", "token")
    with pytest.raises(ReleaseInProgress):
        broken.broadcast_release_reloaded("sha", 1)


def test_redis_ocr_cache_roundtrip_limits_and_fail_open(redis_client):
    cache = RedisOCRCache(
        redis_client, "t", max_bytes=4096, max_lines=3, ttl_seconds=60
    )
    lines = [
        {"raw_text": "合规标识", "text_nfkc": "合规标识", "bbox": [0, 0, 1, 1], "score": 0.9},
        {"raw_text": "CN", "text_nfkc": "CN", "bbox": [0, 0, 0.5, 0.5], "score": 0.8},
    ]
    assert cache.key(2, "engine-a", "img-sha") == "t:ocr:2:engine-a:img-sha"
    assert cache.set(2, "engine-a", "img-sha", lines) is True
    raw = redis_client.get("t:ocr:2:engine-a:img-sha")
    assert raw is not None and "合规标识" not in raw
    assert cache.get(2, "engine-a", "img-sha") == lines
    assert cache.get(3, "engine-a", "img-sha") is None
    assert cache.get(2, "engine-b", "img-sha") is None

    assert cache.set(2, "engine-a", "too-many", lines + lines[:2]) is False
    assert cache.set(2, "engine-a", "too-large", [{"text": "x" * 5000}]) is False
    redis_client.set("t:ocr:2:engine-a:corrupt", "not-base64!!!")
    assert cache.get(2, "engine-a", "corrupt") is None
    redis_client.set("t:ocr:2:engine-a:bad-json", "eJxLqFNQtFM1AAEOFQFq")
    assert cache.get(2, "engine-a", "bad-json") is None

    broken = RedisOCRCache(BrokenClient(), "t")
    assert broken.get(2, "e", "i") is None
    assert broken.set(2, "e", "i", lines) is False


def test_ocr_engine_uses_shared_cache_fail_open():
    calls = {"count": 0}

    class FakeImage:
        size = (4, 4)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class FakeEngine:
        def __call__(self, image_bytes):
            calls["count"] += 1
            return ([[[[0, 0], [1, 0], [1, 1], [0, 1]], "CN", 0.95]], 0.02)

    class SharedCache:
        def __init__(self):
            self.data = {}

        def get(self, version, fingerprint, sha):
            return self.data.get((version, fingerprint, sha))

        def set(self, version, fingerprint, sha, lines):
            self.data[(version, fingerprint, sha)] = list(lines)
            return True

    shared = SharedCache()
    engine = LocalOCREngine(
        cache_dir=None,
        engine_factory=FakeEngine,
        shared_cache=shared,
        cache_version=2,
        engine_fingerprint="fp-1",
    )
    import service.ocr_engine as ocr_module

    original = ocr_module._image_size
    ocr_module._image_size = lambda raw: (4, 4)
    try:
        first = engine.recognize(b"image-bytes")
        assert first.cache_hit is False
        assert calls["count"] == 1
        second_engine = LocalOCREngine(
            cache_dir=None,
            engine_factory=FakeEngine,
            shared_cache=shared,
            cache_version=2,
            engine_fingerprint="fp-1",
        )
        second = second_engine.recognize(b"image-bytes")
        assert second.cache_hit is True
        assert calls["count"] == 1
        assert second.lines[0].raw_text == "CN"

        class BrokenShared:
            def get(self, *args):
                raise RuntimeError("redis down")

            def set(self, *args):
                raise RuntimeError("redis down")

        third_engine = LocalOCREngine(
            cache_dir=None, engine_factory=FakeEngine, shared_cache=BrokenShared()
        )
        third = third_engine.recognize(b"fresh-image")
        assert third.cache_hit is False
        assert calls["count"] == 2
    finally:
        ocr_module._image_size = original


def test_redis_coordination_factory_injected_heartbeat(redis_client):
    coord = RedisCoordination(redis_client, prefix="t")
    assert coord.ping() is True
    assert coord.heartbeat("worker-1", ttl_seconds=30) is True
    age = coord.worker_heartbeat_age("worker-1")
    assert age is not None and age >= 0
    assert "worker-1" in coord.list_worker_heartbeats()
    breaker = coord.circuit_breaker("scope", failure_threshold=2, cooldown_seconds=5)
    assert breaker.allow() is True
    limiter = coord.rate_limiter("scope", rpm=5)
    assert limiter.allow() is True
    assert isinstance(coord.single_flight(), RedisSingleFlight)
    assert isinstance(coord.release_lock(), RedisReleaseLock)
    assert isinstance(coord.ocr_cache(), RedisOCRCache)


@pytest.mark.asyncio
async def test_fake_redis_degraded_fallbacks_without_server_or_driver():
    """Fake-only coverage remains active even when no Redis driver is installed."""
    now = [1000.0]
    breaker = RedisCircuitBreaker(
        BrokenClient(),
        "t",
        "vlm",
        failure_threshold=2,
        cooldown_seconds=10.0,
        clock=lambda: now[0],
    )
    assert breaker.allow() is True
    breaker.record_failure()
    assert breaker.state == "closed"
    breaker.record_failure()
    assert breaker.state == "open"
    assert breaker.allow() is False
    # Conservative degraded state: failures without generation CAS are not
    # fabricated as healthy closed fallback.
    snap = breaker.snapshot()
    assert snap["state"] == "open"
    assert snap["degraded"] is True

    limiter = RedisRateLimiter(BrokenClient(), "t", "vlm", rpm=2, clock=lambda: now[0])
    allowed = [limiter.allow() for _ in range(3)]
    assert allowed == [True, True, False]
    snapshot = limiter.snapshot()
    assert snapshot["degraded"] is True
    now[0] = 1061.0
    assert limiter.allow() is True

    flight = RedisSingleFlight(
        BrokenClient(), "t", default_ttl_seconds=5, clock=lambda: now[0]
    )
    status, token = flight.acquire_with_status("idem")
    assert status == "unavailable" and token is None
    assert flight.acquire("idem") is None
    assert flight.release("idem", "token") is False

    lock = RedisReleaseLock(BrokenClient(), "t", clock=lambda: now[0])
    # Fail closed when Redis is unavailable: never hand out an unfenced lock.
    with pytest.raises(ReleaseInProgress):
        lock.acquire("owner", lease_seconds=5)
    with pytest.raises(ReleaseInProgress):
        lock.release("owner", "token")

    cache = RedisOCRCache(BrokenClient(), "t")
    assert cache.get(1, "fp", "sha") is None
    assert cache.set(1, "fp", "sha", []) is False

    coord = RedisCoordination(BrokenClient(), prefix="t", clock=lambda: now[0])
    assert coord.circuit_breaker(
        "vlm", failure_threshold=2, cooldown_seconds=10.0
    ).degraded is False


def test_redis_ocr_cache_rejects_truncated_trailing_wrong_version_and_bad_lines(redis_client):
    import base64
    import zlib

    cache = RedisOCRCache(redis_client, "t", max_bytes=4096, max_lines=10)
    lines = [
        {
            "raw_text": "CN",
            "text_nfkc": "CN",
            "bbox": [0, 0, 1, 1],
            "score": 0.9,
        }
    ]
    assert cache.set(4, "eng", "sha", lines) is True
    key = cache.key(4, "eng", "sha")
    raw = redis_client.get(key)
    compressed = base64.b64decode(raw)
    # Truncated zlib tail.
    redis_client.set(key, base64.b64encode(compressed[:-3]).decode())
    assert cache.get(4, "eng", "sha") is None
    # Trailing bytes after the complete stream.
    redis_client.set(key, base64.b64encode(compressed + b"trailing").decode())
    assert cache.get(4, "eng", "sha") is None
    # Complete stream carrying a different payload version.
    wrong = json.dumps(
        {"version": 99, "engine_fingerprint": "eng", "lines": lines}
    ).encode()
    redis_client.set(key, base64.b64encode(zlib.compress(wrong)).decode())
    assert cache.get(4, "eng", "sha") is None
    # Missing required line score.
    bad_line = json.dumps(
        {
            "version": 4,
            "engine_fingerprint": "eng",
            "lines": [{"raw_text": "x", "text_nfkc": "x", "bbox": [0, 0, 1, 1]}],
        }
    ).encode()
    redis_client.set(key, base64.b64encode(zlib.compress(bad_line)).decode())
    assert cache.get(4, "eng", "sha") is None


@pytest.mark.asyncio
async def test_singleflight_follower_deadline_is_single_monotonic_bound():
    class SlowExists:
        def exists(self, key):
            time.sleep(0.5)
            return True

    flight = RedisSingleFlight(SlowExists(), "t")
    started = time.monotonic()
    result = await flight.wait_for_done("key", timeout_seconds=0.2)
    elapsed = time.monotonic() - started
    assert result is False
    assert elapsed <= 0.35
