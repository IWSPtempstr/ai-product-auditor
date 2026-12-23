"""Redis coordination components: breaker, rate limiter, single-flight, locks, OCR cache (D-005).

All Redis access uses injected clients or lazily imported ``redis``; importing
this module never requires the optional driver. Redis failures degrade according
to the documented matrix: breakers fall back to a conservative local breaker,
rate limits fall back to a local conservative limiter, OCR cache fails open,
single-flight degrades to direct execution, and release locks fail closed.
"""

from __future__ import annotations

import asyncio
import base64
import json
import threading
import time
import zlib
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from typing import Any
from uuid import uuid4

from service.observability import CIRCUIT_STATE_VALUES, CircuitBreaker, get_logger
from service.release_guard import ReleaseInProgress

logger = get_logger("service.redis_coord")

DEFAULT_LOCK_TTL_SECONDS = 60.0
MAX_SINGLEFLIGHT_POLL_SECONDS = 0.2

_CB_ALLOW = """
local data = redis.call('HMGET', KEYS[1], 'state', 'failures', 'opened_at', 'generation')
local state = data[1] or 'closed'
local gen = tonumber(data[4] or '0')
local now = tonumber(ARGV[1])
local cooldown = tonumber(ARGV[2])
local token = ARGV[3]
local ttl = ARGV[4]
if state == 'closed' then
  redis.call('HSET', KEYS[1], 'state', 'closed', 'failures', data[2] or '0', 'opened_at', '0', 'generation', tostring(gen))
  return 'closed|' .. tostring(gen) .. '|'
end
if state == 'open' then
  local opened = tonumber(data[3] or '0')
  if now - opened >= cooldown and redis.call('SET', KEYS[2], token, 'NX', 'PX', ttl) then
    gen = gen + 1
    redis.call('HSET', KEYS[1], 'state', 'half_open', 'generation', tostring(gen))
    return 'half_open|' .. tostring(gen) .. '|' .. token
  end
  return 'open|' .. tostring(gen) .. '|'
end
if redis.call('SET', KEYS[2], token, 'NX', 'PX', ttl) then
  return 'half_open|' .. tostring(gen) .. '|' .. token
end
return 'open|' .. tostring(gen) .. '|'
"""

_CB_SUCCESS = """
local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
local gen = tonumber(redis.call('HGET', KEYS[1], 'generation') or '0')
local expected_gen = tonumber(ARGV[1])
local token = ARGV[2]
if gen ~= expected_gen then
  return state .. '|stale'
end
if state == 'half_open' then
  local probe = redis.call('GET', KEYS[2])
  if probe ~= token then
    return state .. '|probe_mismatch'
  end
end
redis.call('DEL', KEYS[2])
gen = gen + 1
redis.call('HSET', KEYS[1], 'state', 'closed', 'failures', '0', 'opened_at', '0', 'generation', tostring(gen))
return 'closed|ok'
"""

_CB_FAILURE = """
local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
local failures = tonumber(redis.call('HGET', KEYS[1], 'failures') or '0')
local gen = tonumber(redis.call('HGET', KEYS[1], 'generation') or '0')
local expected_gen = tonumber(ARGV[3])
local token = ARGV[2]
if gen ~= expected_gen then
  return state .. '|stale|' .. tostring(failures) .. '|' .. tostring(gen)
end
if state == 'half_open' then
  local probe = redis.call('GET', KEYS[2])
  if probe ~= token then
    return state .. '|probe_mismatch|' .. tostring(failures) .. '|' .. tostring(gen)
  end
end
local now = tonumber(ARGV[1])
local threshold = tonumber(ARGV[4])
redis.call('DEL', KEYS[2])
failures = failures + 1
if state == 'half_open' or (state == 'closed' and failures >= threshold) then
  gen = gen + 1
  redis.call('HSET', KEYS[1], 'state', 'open', 'failures', failures, 'opened_at', now, 'generation', tostring(gen))
  return 'open|ok|' .. tostring(failures) .. '|' .. tostring(gen)
end
redis.call('HSET', KEYS[1], 'state', state, 'failures', failures, 'opened_at', '0', 'generation', tostring(gen))
return state .. '|ok|' .. tostring(failures) .. '|' .. tostring(gen)
"""

_RATE_ALLOW = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local window_start = now - window * 1000
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', window_start)
local count = redis.call('ZCARD', KEYS[1])
if count + cost > limit then
  return 0
end
for i = 1, cost do
  redis.call('ZADD', KEYS[1], now, ARGV[5] .. ':' .. i)
end
redis.call('PEXPIRE', KEYS[1], math.floor(window * 1000) + 1000)
return 1
"""

_COMPARE_AND_PEXPIRE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
"""

_COMPARE_AND_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1])
  if #KEYS > 1 then
    redis.call('PUBLISH', KEYS[2], ARGV[2])
  end
  return 1
end
return 0
"""


def _prefix(prefix: str, suffix: str) -> str:
    return f"{prefix}:{suffix}"


class RedisCircuitBreaker:
    """Atomic Redis breaker with one TTL-scoped half-open probe token."""

    def __init__(
        self,
        client: Any,
        prefix: str,
        scope: str,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if int(failure_threshold) < 1:
            raise ValueError("failure_threshold must be >= 1")
        if float(cooldown_seconds) <= 0:
            raise ValueError("cooldown_seconds must be > 0")
        self.client = client
        self.prefix = prefix
        self.scope = scope
        self.failure_threshold = int(failure_threshold)
        self.cooldown_seconds = float(cooldown_seconds)
        self._clock = clock
        self._hash_key = _prefix(prefix, f"cb:{scope}")
        self._probe_key = _prefix(prefix, f"cb:probe:{scope}")
        self._fallback = CircuitBreaker(
            failure_threshold=self.failure_threshold,
            cooldown_seconds=self.cooldown_seconds,
            clock=clock,
        )
        self._probe_ttl_ms = max(100, int(self.cooldown_seconds * 1000))
        self.degraded = False
        self._last_generation: int | None = None
        self._last_token = ""
        self._cached_state = "closed"
        self._cached_failures = 0
        self._cached_opened_at: float | None = None
        self._cached_probe_free = True

    def _degrade(self, exc: BaseException, operation: str) -> None:
        was_degraded = self.degraded
        if not was_degraded:
            logger.warning(
                "redis_coord.circuit_degraded",
                extra={
                    "scope": self.scope,
                    "operation": operation,
                    "error_type": type(exc).__name__,
                },
            )
        self.degraded = True
        if not was_degraded:
            # Inherit the last known remote state once when entering degraded
            # mode; keep accumulating local fallback decisions while offline.
            self._sync_fallback_from_cache()

    def _sync_fallback_from_cache(self) -> None:
        """Conservatively inherit the last known Redis state when degraded."""
        state = self._cached_state or "closed"
        failures = self._cached_failures
        opened = self._cached_opened_at
        with self._fallback._lock:
            self._fallback._state = state
            self._fallback._failures = failures
            self._fallback._opened_at = opened
            self._fallback._half_open_probe_in_flight = (
                state == "half_open" and not self._cached_probe_free
            )

    def _remember_snapshot(self, snapshot: dict[str, Any]) -> None:
        self._cached_state = str(snapshot.get("state", "closed"))
        self._cached_failures = int(snapshot.get("failures", 0) or 0)
        self._cached_probe_free = not bool(
            snapshot.get("half_open_probe_in_flight", False)
        )
        if self._cached_state == "open":
            self._cached_opened_at = self._clock() - float(
                snapshot.get("opened_for_seconds", 0.0) or 0.0
            )
        else:
            self._cached_opened_at = None

    def _request_context(self) -> tuple[int, str]:
        return (
            self._last_generation if self._last_generation is not None else 0,
            self._last_token,
        )

    def allow(self) -> bool:
        token = uuid4().hex
        try:
            result = self.client.eval(
                _CB_ALLOW,
                2,
                self._hash_key,
                self._probe_key,
                repr(self._clock()),
                repr(self.cooldown_seconds),
                token,
                str(self._probe_ttl_ms),
            )
            if isinstance(result, (bytes, bytearray)):
                result = result.decode()
            parts = str(result).split("|")
            state = parts[0]
            generation = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
            self._last_generation = generation
            returned_token = parts[2] if len(parts) > 2 else ""
            if returned_token:
                self._last_token = returned_token
            elif state == "closed":
                self._last_token = ""
            self.degraded = False
            try:
                self._remember_snapshot(self._remote_snapshot())
            except Exception:  # noqa: BLE001
                pass
            return state in {"closed", "half_open"}
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "allow")
            return self._fallback.allow()

    def record_success(self) -> None:
        generation, token = self._request_context()
        try:
            result = self.client.eval(
                _CB_SUCCESS,
                2,
                self._hash_key,
                self._probe_key,
                str(generation),
                token,
            )
            if isinstance(result, (bytes, bytearray)):
                result = result.decode()
            parts = str(result).split("|")
            if len(parts) > 1 and parts[1] == "ok":
                # A successful CAS increments the generation atomically.
                self._last_generation = generation + 1
            self.degraded = False
            self._last_token = ""
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "record_success")
            self._fallback.record_success()

    def record_failure(self) -> None:
        generation, token = self._request_context()
        try:
            result = self.client.eval(
                _CB_FAILURE,
                2,
                self._hash_key,
                self._probe_key,
                repr(self._clock()),
                token,
                str(generation),
                str(self.failure_threshold),
            )
            if isinstance(result, (bytes, bytearray)):
                result = result.decode()
            parts = str(result).split("|")
            if len(parts) > 1 and parts[1] == "ok":
                if len(parts) > 3 and parts[3].isdigit():
                    self._last_generation = int(parts[3])
                else:
                    self._last_generation = generation + 1
            self.degraded = False
            self._last_token = ""
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "record_failure")
            self._fallback.record_failure()

    def reset(self) -> None:
        try:
            self.client.delete(self._hash_key, self._probe_key)
            self.degraded = False
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "reset")
        self._last_generation = 0
        self._last_token = ""
        self._fallback.reset()

    def _remote_snapshot(self) -> dict[str, Any]:
        values = self.client.hmget(
            self._hash_key, "state", "failures", "opened_at", "generation"
        )
        if isinstance(values, (list, tuple)):
            raw_state = values[0]
            raw_failures = values[1]
            raw_opened = values[2] if len(values) > 2 else None
        else:  # pragma: no cover - fake client mapping
            raw_state = values.get("state")
            raw_failures = values.get("failures")
            raw_opened = values.get("opened_at")
        if isinstance(raw_state, (bytes, bytearray)):
            raw_state = raw_state.decode()
        state = str(raw_state or "closed")
        failures = int(raw_failures or 0)
        opened = float(raw_opened or 0.0)
        now = float(self._clock())
        probe_token = self.client.get(self._probe_key)
        if isinstance(probe_token, (bytes, bytearray)):
            probe_token = probe_token.decode()
        probe_in_flight = bool(probe_token)
        opened_for = 0.0
        if state == "open":
            if now - opened >= self.cooldown_seconds:
                state = "half_open"
            opened_for = round(max(0.0, now - opened), 3)
        elif state == "half_open":
            opened_for = round(max(0.0, now - opened), 3) if opened else 0.0
        return {
            "state": state,
            "state_value": CIRCUIT_STATE_VALUES.get(state, 0),
            "failures": failures,
            "failure_threshold": self.failure_threshold,
            "cooldown_seconds": self.cooldown_seconds,
            "opened_for_seconds": opened_for,
            "half_open_probe_in_flight": probe_in_flight,
            "degraded": False,
        }

    @property
    def state(self) -> str:
        try:
            snapshot = self._remote_snapshot()
            self.degraded = False
            self._remember_snapshot(snapshot)
            return str(snapshot["state"])
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "state")
            return self._fallback.state

    @property
    def failures(self) -> int:
        try:
            snap = self._remote_snapshot()
            self.degraded = False
            self._remember_snapshot(snap)
            return int(snap["failures"])
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "failures")
            return self._fallback.failures

    def snapshot(self) -> dict[str, Any]:
        try:
            snapshot = self._remote_snapshot()
            self.degraded = False
            self._remember_snapshot(snapshot)
            return snapshot
        except Exception as exc:  # noqa: BLE001
            self._degrade(exc, "snapshot")
            snap = dict(self._fallback.snapshot())
            snap["degraded"] = True
            return snap


class RedisRateLimiter:
    """Sliding-window limiter with conservative in-process fallback."""

    def __init__(
        self,
        client: Any,
        prefix: str,
        scope: str,
        *,
        rpm: int,
        window_seconds: float = 60.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.scope = scope
        self.rpm = int(rpm)
        self.window_seconds = float(window_seconds)
        self._clock = clock
        self._key = _prefix(prefix, f"rl:{scope}")
        self._local_lock = threading.Lock()
        self._local_events: deque[float] = deque()
        self.degraded = False

    def allow(self, cost: int = 1) -> bool:
        cost = max(1, int(cost))
        if self.rpm <= 0:
            return True
        now = float(self._clock())
        try:
            result = self.client.eval(
                _RATE_ALLOW,
                1,
                self._key,
                repr(now * 1000.0),
                repr(self.window_seconds),
                str(self.rpm),
                str(cost),
                uuid4().hex,
            )
            self.degraded = False
            allowed = bool(int(result))
            if allowed:
                with self._local_lock:
                    cutoff = now - self.window_seconds
                    while self._local_events and self._local_events[0] <= cutoff:
                        self._local_events.popleft()
                    for _ in range(cost):
                        self._local_events.append(now)
            return allowed
        except Exception as exc:  # noqa: BLE001
            if not self.degraded:
                logger.warning(
                    "redis_coord.rate_limiter_degraded",
                    extra={"scope": self.scope, "error_type": type(exc).__name__},
                )
            self.degraded = True
            with self._local_lock:
                cutoff = now - self.window_seconds
                while self._local_events and self._local_events[0] <= cutoff:
                    self._local_events.popleft()
                if len(self._local_events) + cost > self.rpm:
                    return False
                for _ in range(cost):
                    self._local_events.append(now)
                return True

    def reset(self) -> None:
        try:
            self.client.delete(self._key)
        except Exception:  # noqa: BLE001
            pass
        with self._local_lock:
            self._local_events.clear()

    def snapshot(self) -> dict[str, Any]:
        now = float(self._clock())
        with self._local_lock:
            cutoff = now - self.window_seconds
            while self._local_events and self._local_events[0] <= cutoff:
                self._local_events.popleft()
            local_used = len(self._local_events)
        return {
            "scope": self.scope,
            "rpm": self.rpm,
            "window_seconds": self.window_seconds,
            "degraded": self.degraded,
            "local_used": local_used,
        }


class RedisSingleFlight:
    """Owner-token distributed Single-Flight with bounded follower waiting."""

    def __init__(
        self,
        client: Any,
        prefix: str,
        *,
        url: str | None = None,
        default_ttl_seconds: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.url = url
        self.default_ttl_seconds = float(default_ttl_seconds)
        self._clock = clock

    def lock_key(self, idempotency_key: str) -> str:
        return _prefix(self.prefix, f"sf:lock:{idempotency_key}")

    def done_channel(self, idempotency_key: str) -> str:
        return _prefix(self.prefix, f"sf:done:{idempotency_key}")

    def acquire_with_status(
        self,
        idempotency_key: str,
        *,
        ttl_seconds: float | None = None,
        owner_token: str | None = None,
    ) -> tuple[str, str | None]:
        """Return (status, token): acquired | busy | unavailable."""
        ttl = self.default_ttl_seconds if ttl_seconds is None else float(ttl_seconds)
        if ttl <= 0:
            raise ValueError("ttl_seconds must be > 0")
        token = owner_token or uuid4().hex
        key = self.lock_key(idempotency_key)
        try:
            ok = self.client.set(key, token, nx=True, px=max(1, int(ttl * 1000)))
        except Exception as exc:  # noqa: BLE001 - degrade to direct execution
            logger.warning(
                "redis_coord.singleflight_acquire_failed",
                extra={"error_type": type(exc).__name__},
            )
            return "unavailable", None
        if not ok:
            return "busy", None
        return "acquired", token

    def acquire(
        self,
        idempotency_key: str,
        *,
        ttl_seconds: float | None = None,
        owner_token: str | None = None,
    ) -> str | None:
        status, token = self.acquire_with_status(
            idempotency_key, ttl_seconds=ttl_seconds, owner_token=owner_token
        )
        return token if status == "acquired" else None

    def renew(
        self, idempotency_key: str, owner_token: str, ttl_seconds: float | None = None
    ) -> bool:
        ttl = self.default_ttl_seconds if ttl_seconds is None else float(ttl_seconds)
        try:
            result = self.client.eval(
                _COMPARE_AND_PEXPIRE,
                1,
                self.lock_key(idempotency_key),
                owner_token,
                str(max(1, int(ttl * 1000))),
            )
            return bool(int(result))
        except Exception:  # noqa: BLE001
            return False

    def release(self, idempotency_key: str, owner_token: str) -> bool:
        try:
            result = self.client.eval(
                _COMPARE_AND_RELEASE,
                2,
                self.lock_key(idempotency_key),
                self.done_channel(idempotency_key),
                owner_token,
                json.dumps(
                    {
                        "idempotency_key": idempotency_key,
                        "owner_token": owner_token,
                        "at": self._clock(),
                    },
                    separators=(",", ":"),
                ),
            )
            return bool(int(result))
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "redis_coord.singleflight_release_failed",
                extra={"error_type": type(exc).__name__},
            )
            return False

    def pttl(self, idempotency_key: str) -> int | None:
        try:
            return int(self.client.pttl(self.lock_key(idempotency_key)))
        except Exception:  # noqa: BLE001
            return None

    async def wait_for_done(
        self,
        idempotency_key: str,
        *,
        timeout_seconds: float = MAX_SINGLEFLIGHT_POLL_SECONDS,
        poll_interval_seconds: float = 0.02,
    ) -> bool:
        """Briefly wait for the leader's wake channel (bounded <= 200 ms)."""
        timeout = max(0.0, min(float(timeout_seconds), MAX_SINGLEFLIGHT_POLL_SECONDS))
        if timeout == 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        channel = self.done_channel(idempotency_key)
        if self.url:
            remaining = max(0.0, deadline - loop.time())
            if remaining > 0:
                try:
                    return await asyncio.wait_for(
                        self._wait_with_async_pubsub(channel, remaining),
                        timeout=remaining,
                    )
                except Exception:  # noqa: BLE001 - fall through to bounded polling
                    pass
            if deadline - loop.time() <= 0:
                return False
        key = self.lock_key(idempotency_key)
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            try:
                exists = await asyncio.wait_for(
                    asyncio.to_thread(self.client.exists, key),
                    timeout=remaining,
                )
                if not exists:
                    return True
            except asyncio.TimeoutError:
                return False
            except Exception:  # noqa: BLE001
                return False
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            await asyncio.sleep(
                max(0.0, min(poll_interval_seconds, 0.05, remaining))
            )

    async def _wait_with_async_pubsub(self, channel: str, timeout: float) -> bool:
        import redis.asyncio as aioredis

        client = aioredis.from_url(self.url, decode_responses=True)
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(channel)
            wait_timeout = timeout
            while wait_timeout > 0:
                began = asyncio.get_running_loop().time()
                message = await asyncio.wait_for(
                    pubsub.get_message(ignore_subscribe_messages=True, timeout=wait_timeout),
                    timeout=wait_timeout + 0.05,
                )
                if message and message.get("type") == "message":
                    return True
                wait_timeout -= asyncio.get_running_loop().time() - began
                if wait_timeout <= 0:
                    return False
            return False
        finally:
            try:
                await pubsub.unsubscribe(channel)
            finally:
                try:
                    await pubsub.aclose()
                finally:
                    await client.aclose()


class RedisReleaseLock:
    """Fail-closed release switch lock with renewal and control broadcast."""

    def __init__(
        self,
        client: Any,
        prefix: str,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self._clock = clock
        self.key = _prefix(prefix, "lock:release_switch")
        self.control_channel = _prefix(prefix, "events:control")

    def acquire(self, owner: str, lease_seconds: float = DEFAULT_LOCK_TTL_SECONDS) -> str:
        if not owner:
            raise ValueError("owner is required")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        token = f"{owner}:{uuid4().hex}"
        try:
            ok = self.client.set(
                self.key, token, nx=True, px=max(1, int(float(lease_seconds) * 1000))
            )
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise ReleaseInProgress(
                f"release lock unavailable: {type(exc).__name__}"
            ) from exc
        if not ok:
            raise ReleaseInProgress("release switch lock is already held")
        return token

    def renew(self, owner: str, token: str, lease_seconds: float) -> bool:
        if not owner or not token or lease_seconds <= 0:
            return False
        try:
            result = self.client.eval(
                _COMPARE_AND_PEXPIRE,
                1,
                self.key,
                token,
                str(max(1, int(float(lease_seconds) * 1000))),
            )
            return bool(int(result))
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise ReleaseInProgress(
                f"release lock renewal unavailable: {type(exc).__name__}"
            ) from exc

    def release(self, owner: str, token: str) -> bool:
        if not owner or not token:
            return False
        try:
            result = self.client.eval(
                _COMPARE_AND_RELEASE, 1, self.key, token, ""
            )
            return bool(int(result))
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise ReleaseInProgress(
                f"release lock release unavailable: {type(exc).__name__}"
            ) from exc

    def broadcast_release_reloaded(
        self,
        active_sha256: str,
        release_epoch: int,
        *,
        action: str = "release_reloaded",
    ) -> int:
        payload = json.dumps(
            {
                "type": action,
                "active_sha256": active_sha256,
                "release_epoch": int(release_epoch),
                "at": self._clock(),
            },
            separators=(",", ":"),
        )
        try:
            return int(self.client.publish(self.control_channel, payload) or 0)
        except Exception as exc:  # noqa: BLE001
            raise ReleaseInProgress(
                f"release broadcast unavailable: {type(exc).__name__}"
            ) from exc


class RedisOCRCache:
    """Compressed, bounded OCR result cache with fail-open semantics."""

    def __init__(
        self,
        client: Any,
        prefix: str,
        *,
        max_bytes: int = 256 * 1024,
        max_lines: int = 1000,
        ttl_seconds: int | None = 3600,
    ) -> None:
        if max_bytes < 1:
            raise ValueError("max_bytes must be >= 1")
        if max_lines < 1:
            raise ValueError("max_lines must be >= 1")
        self.client = client
        self.prefix = prefix
        self.max_bytes = int(max_bytes)
        self.max_lines = int(max_lines)
        self.ttl_seconds = ttl_seconds

    def key(self, cache_version: Any, engine_fingerprint: str, image_sha256: str) -> str:
        return (
            f"{self.prefix}:ocr:{cache_version}:"
            f"{engine_fingerprint}:{image_sha256}"
        )

    def get(
        self,
        cache_version: Any,
        engine_fingerprint: str,
        image_sha256: str,
    ) -> list[dict[str, Any]] | None:
        try:
            max_encoded = ((self.max_bytes + 2) // 3) * 4 + 256
            raw = self.client.get(self.key(cache_version, engine_fingerprint, image_sha256))
            if raw is None:
                return None
            if isinstance(raw, (bytes, bytearray)):
                raw = raw.decode("ascii")
            if not isinstance(raw, str) or len(raw) > max_encoded:
                return None
            compressed = base64.b64decode(raw.encode("ascii"), validate=True)
            decompressor = zlib.decompressobj()
            data = decompressor.decompress(compressed, self.max_bytes + 1)
            if (
                len(data) > self.max_bytes
                or decompressor.unconsumed_tail
                or not decompressor.eof
                or decompressor.unused_data
            ):
                return None
            payload = json.loads(data.decode("utf-8"))
            if not isinstance(payload, dict):
                return None
            if payload.get("version") != cache_version:
                return None
            if payload.get("engine_fingerprint") != engine_fingerprint:
                return None
            lines = payload.get("lines")
            if not isinstance(lines, list) or len(lines) > self.max_lines:
                return None
            for line in lines:
                if not isinstance(line, dict):
                    return None
                if not isinstance(line.get("raw_text"), str) or not isinstance(
                    line.get("text_nfkc"), str
                ):
                    return None
                bbox = line.get("bbox")
                if not isinstance(bbox, list) or len(bbox) != 4:
                    return None
                if not all(
                    isinstance(value, (int, float)) and not isinstance(value, bool)
                    for value in bbox
                ):
                    return None
                score = line.get("score")
                if (
                    isinstance(score, bool)
                    or not isinstance(score, (int, float))
                    or not 0.0 <= float(score) <= 1.0
                ):
                    return None
            return lines
        except Exception:  # noqa: BLE001 - fail open
            return None

    def set(
        self,
        cache_version: Any,
        engine_fingerprint: str,
        image_sha256: str,
        lines: Iterable[Mapping[str, Any]],
    ) -> bool:
        try:
            rows = [dict(line) for line in lines]
            if len(rows) > self.max_lines:
                return False
            payload = json.dumps(
                {
                    "version": cache_version,
                    "engine_fingerprint": engine_fingerprint,
                    "lines": rows,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            if len(payload) > self.max_bytes:
                return False
            encoded = base64.b64encode(zlib.compress(payload, 6)).decode("ascii")
            key = self.key(cache_version, engine_fingerprint, image_sha256)
            if self.ttl_seconds is None:
                self.client.set(key, encoded)
            else:
                self.client.set(key, encoded, ex=int(self.ttl_seconds))
            return True
        except Exception:  # noqa: BLE001 - fail open
            return False


class RedisCoordination:
    """SharedCoordination implementation bundling Redis-backed components."""

    def __init__(
        self,
        client: Any,
        *,
        prefix: str = "auditor",
        url: str | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.client = client
        self.prefix = prefix
        self.url = url
        self._clock = clock

    @classmethod
    def from_settings(cls, settings: Any) -> "RedisCoordination":
        import redis  # lazy optional driver

        raw = getattr(settings, "audit_redis_url", None)
        url = raw.get_secret_value() if hasattr(raw, "get_secret_value") else str(raw or "")
        client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )
        return cls(
            client,
            prefix=str(getattr(settings, "audit_redis_prefix", "auditor")),
            url=url,
        )

    def circuit_breaker(
        self, scope: str, *, failure_threshold: int, cooldown_seconds: float
    ) -> RedisCircuitBreaker:
        return RedisCircuitBreaker(
            self.client,
            self.prefix,
            scope,
            failure_threshold=failure_threshold,
            cooldown_seconds=cooldown_seconds,
            clock=self._clock,
        )

    def rate_limiter(self, scope: str, *, rpm: int) -> RedisRateLimiter:
        return RedisRateLimiter(
            self.client, self.prefix, scope, rpm=rpm, clock=self._clock
        )

    def single_flight(self) -> RedisSingleFlight:
        return RedisSingleFlight(
            self.client, self.prefix, url=self.url, clock=self._clock
        )

    def release_lock(self) -> RedisReleaseLock:
        return RedisReleaseLock(self.client, self.prefix, clock=self._clock)

    def ocr_cache(self) -> RedisOCRCache:
        return RedisOCRCache(self.client, self.prefix)

    def heartbeat(
        self,
        worker_id: str,
        *,
        ttl_seconds: int = 30,
        ready: bool = True,
        reason: str | None = None,
        metrics: Mapping[str, Any] | None = None,
        release_epoch: int | None = None,
        active_sha256: str | None = None,
    ) -> bool:
        key = _prefix(self.prefix, f"worker:hb:{worker_id}")
        ttl = max(1, int(ttl_seconds))
        payload = {
            "worker_id": worker_id,
            "at": self._clock(),
            "expires_at": self._clock() + ttl,
            "ttl_seconds": ttl,
            "ready": bool(ready),
            "reason": reason,
            "release_epoch": release_epoch,
            "active_sha256": active_sha256,
        }
        if isinstance(metrics, Mapping):
            payload["metrics"] = {
                str(name): float(value)
                for name, value in metrics.items()
                if isinstance(value, (int, float)) and not isinstance(value, bool)
            }
        value = json.dumps(payload, separators=(",", ":"))
        try:
            self.client.set(key, value, ex=ttl)
            return True
        except Exception:  # noqa: BLE001
            return False

    def worker_heartbeat_info(self, worker_id: str) -> dict[str, Any] | None:
        key = _prefix(self.prefix, f"worker:hb:{worker_id}")
        try:
            raw = self.client.get(key)
            if raw is None:
                return None
            if isinstance(raw, (bytes, bytearray)):
                raw = raw.decode()
            payload = json.loads(raw)
            age = max(0.0, float(self._clock()) - float(payload["at"]))
            metrics = payload.get("metrics")
            return {
                "age": age,
                "ready": bool(payload.get("ready", True)),
                "reason": payload.get("reason"),
                "release_epoch": payload.get("release_epoch"),
                "active_sha256": payload.get("active_sha256"),
                "expires_at": payload.get("expires_at"),
                "ttl_seconds": payload.get("ttl_seconds"),
                "metrics": dict(metrics) if isinstance(metrics, dict) else {},
            }
        except Exception:  # noqa: BLE001
            return None

    def worker_heartbeat_age(self, worker_id: str) -> float | None:
        key = _prefix(self.prefix, f"worker:hb:{worker_id}")
        try:
            raw = self.client.get(key)
            if raw is None:
                return None
            if isinstance(raw, (bytes, bytearray)):
                raw = raw.decode()
            payload = json.loads(raw)
            return max(0.0, float(self._clock()) - float(payload["at"]))
        except Exception:  # noqa: BLE001
            return None

    def list_worker_heartbeat_info(self) -> dict[str, dict[str, Any]]:
        """Return per-worker heartbeat info without an unbounded KEYS scan."""
        pattern = _prefix(self.prefix, "worker:hb:*")
        result: dict[str, dict[str, Any]] = {}
        try:
            scan_iter = getattr(self.client, "scan_iter", None)
            if callable(scan_iter):
                keys = list(scan_iter(match=pattern, count=100))
            else:
                # Test/fake clients without SCAN support should expose an
                # explicit bounded index; refuse an unbounded KEYS sweep.
                getter = getattr(self.client, "heartbeat_keys", None)
                keys = list(getter()) if callable(getter) else []
        except Exception:  # noqa: BLE001
            return result
        for raw_key in keys:
            key = raw_key.decode() if isinstance(raw_key, (bytes, bytearray)) else str(raw_key)
            worker_id = key.rsplit(":", 1)[-1]
            info = self.worker_heartbeat_info(worker_id)
            if info is not None:
                result[worker_id] = info
        return result

    def list_worker_heartbeats(self) -> dict[str, float]:
        return {
            worker_id: float(info["age"])
            for worker_id, info in self.list_worker_heartbeat_info().items()
        }

    async def listen_control(
        self, handler: Any, stop_event: Any = None
    ) -> None:
        """Subscribe to the control channel and invoke handler(payload)."""
        if not self.url:
            return
        import asyncio

        import redis.asyncio as aioredis

        client = aioredis.from_url(self.url, decode_responses=True)
        channel = _prefix(self.prefix, "events:control")
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(channel)
            while stop_event is None or not stop_event.is_set():
                timeout = 0.5
                try:
                    message = await asyncio.wait_for(
                        pubsub.get_message(
                            ignore_subscribe_messages=True, timeout=timeout
                        ),
                        timeout=timeout + 0.05,
                    )
                except asyncio.TimeoutError:
                    continue
                if not message or message.get("type") != "message":
                    if stop_event is not None and stop_event.is_set():
                        break
                    continue
                data = message.get("data")
                if isinstance(data, (bytes, bytearray)):
                    data = data.decode("utf-8", "replace")
                try:
                    payload = json.loads(data)
                except (TypeError, ValueError):
                    continue
                if isinstance(payload, dict):
                    result = handler(payload)
                    if hasattr(result, "__await__"):
                        await result
        finally:
            try:
                await pubsub.unsubscribe(channel)
            finally:
                try:
                    await pubsub.aclose()
                finally:
                    await client.aclose()

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except Exception:  # noqa: BLE001
            return False


__all__ = [
    "RedisCircuitBreaker",
    "RedisCoordination",
    "RedisOCRCache",
    "RedisRateLimiter",
    "RedisReleaseLock",
    "RedisSingleFlight",
]
