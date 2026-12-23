"""Circuit-breaker, bounded retry and usage accounting for one model tool.

The invoker stays dependency-free like the rest of :mod:`service.runtime`.
Callers inject the model attempt plus small policy callbacks, so the runtime
never imports the service HTTP, database or worker layers.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from service.runtime.policy import ExecutionPolicy, RunContext, RuntimeAbort

Attempt = Callable[[], tuple[Any, Mapping[str, Any]]]
OutcomeClassifier = Callable[[Any, Mapping[str, Any]], bool | None]


class GuardedModelInvoker:
    """Run a model attempt with breaker, retry, VLM-count and token accounting.

    Each attempt reserves one VLM call before running, records success/failure
    back on the circuit breaker, and accumulates the extracted token count.
    Retryable failures are re-reserved, cleaned from any stale cache and
    retried with bounded exponential backoff, up to ``max_retries``.
    """

    def __init__(
        self,
        *,
        policy: ExecutionPolicy,
        circuit_breaker: Any,
        max_retries: int,
        backoff_base_seconds: float,
        backoff_max_seconds: float,
        sleep_fn: Callable[[float], Any],
        should_retry: Callable[[Any, Mapping[str, Any]], bool],
        is_transient: Callable[[Any, Mapping[str, Any]], bool],
        extract_tokens: Callable[[Mapping[str, Any]], int],
        discard_failed_cache: Callable[[Mapping[str, Any]], Any],
        classify_outcome: OutcomeClassifier | None = None,
        rate_limiter: Any | None = None,
    ) -> None:
        if not isinstance(policy, ExecutionPolicy):
            raise TypeError("policy must be an ExecutionPolicy")
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        for name, value in (
            ("backoff_base_seconds", backoff_base_seconds),
            ("backoff_max_seconds", backoff_max_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
                raise ValueError(f"{name} must be >= 0")
        if backoff_max_seconds < backoff_base_seconds:
            raise ValueError("backoff_max_seconds must be >= backoff_base_seconds")
        if not callable(sleep_fn):
            raise TypeError("sleep_fn must be callable")
        self.policy = policy
        self.circuit_breaker = circuit_breaker
        self.max_retries = max_retries
        self.backoff_base_seconds = float(backoff_base_seconds)
        self.backoff_max_seconds = float(backoff_max_seconds)
        self._sleep = sleep_fn
        self._should_retry = should_retry
        self._is_transient = is_transient
        self._extract_tokens = extract_tokens
        self._discard_failed_cache = discard_failed_cache
        self._classify_outcome = classify_outcome
        self.rate_limiter = rate_limiter

    def _check_rate_limit(self) -> None:
        if self.rate_limiter is not None:
            allow = getattr(self.rate_limiter, "allow", None)
            if callable(allow) and not allow():
                raise RuntimeAbort(
                    "model_rate_limited",
                    "model_rate_limited",
                    {"scope": getattr(self.rate_limiter, "scope", None)},
                )

    def _check_attempt_gates(self) -> None:
        self._check_rate_limit()
        if not self.circuit_breaker.allow():
            raise RuntimeAbort(
                "model_circuit_open",
                "model_circuit_open",
                {"circuit_breaker": self.circuit_breaker.snapshot()},
            )

    def invoke(
        self, context: RunContext, attempt: Attempt
    ) -> tuple[Any, Mapping[str, Any], int]:
        """Run *attempt* under the policy and return (outcome, trace, retries)."""

        self._check_attempt_gates()
        context.reserve_vlm_call(self.policy)
        retries = 0
        outcome, trace = self._run_attempt(context, attempt)
        while retries < self.max_retries and self._should_retry(outcome, trace):
            context.reserve_vlm_call(self.policy)
            # Rate limits apply before every real retry attempt; breaker
            # failures are settled on every attempt, while a mid-retry open
            # breaker follows the bounded retry policy of the original call.
            self._check_rate_limit()
            if self._is_transient(outcome, trace):
                delay = min(
                    self.backoff_max_seconds,
                    self.backoff_base_seconds * (2**retries),
                )
                if delay > 0:
                    self._sleep(delay)
            self._discard_failed_cache(trace)
            retries += 1
            outcome, trace = self._run_attempt(context, attempt)
        return outcome, trace, retries

    def _run_attempt(
        self, context: RunContext, attempt: Attempt
    ) -> tuple[Any, Mapping[str, Any]]:
        outcome, trace = attempt()
        verdict = self._classify(outcome, trace)
        if verdict is True:
            self.circuit_breaker.record_success()
        elif verdict is False:
            self.circuit_breaker.record_failure()
        tokens = self._extract_tokens(trace)
        if isinstance(tokens, int) and not isinstance(tokens, bool) and tokens > 0:
            context.add_tokens(tokens)
        return outcome, trace

    def _classify(self, outcome: Any, trace: Mapping[str, Any]) -> bool | None:
        if self._classify_outcome is not None:
            return self._classify_outcome(outcome, trace)
        if isinstance(outcome, Mapping):
            if outcome.get("execution_status") == "completed":
                return True
            if outcome.get("execution_status") == "error":
                return False
        return None
