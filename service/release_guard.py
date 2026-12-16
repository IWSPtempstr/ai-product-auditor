"""Shared in-process latch between batch intake and release switches.

A promotion (activate/rollback) must not race with a batch submission that
would register jobs against the outgoing adapter.  The guard lets release
switches wait for in-flight submissions to drain and rejects submissions that
arrive while the switch is underway with ``409 release_in_progress``.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Iterator


class ReleaseInProgress(RuntimeError):
    """Raised when batch intake collides with a release switch window."""

    code = "release_in_progress"
    status = 409

    def __init__(self, message: str = "a release switch is in progress") -> None:
        super().__init__(message)


class ReleaseGuard:
    """Condition-guarded counter of active batch submissions."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._switching = False
        self._active = 0

    @property
    def switching(self) -> bool:
        with self._condition:
            return self._switching

    @property
    def active(self) -> int:
        with self._condition:
            return self._active

    @contextmanager
    def enqueue(self) -> Iterator[None]:
        """Mark one batch submission; rejected outright during a switch."""
        with self._condition:
            if self._switching:
                raise ReleaseInProgress()
            self._active += 1
        try:
            yield
        finally:
            with self._condition:
                self._active -= 1
                self._condition.notify_all()

    @contextmanager
    def switch(self, timeout: float = 30.0) -> Iterator[None]:
        """Claim the switch window once all in-flight submissions drain."""
        with self._condition:
            if self._switching:
                raise ReleaseInProgress()
            self._switching = True
            drained = self._condition.wait_for(
                lambda: self._active == 0, timeout=timeout
            )
            if not drained:
                self._switching = False
                self._condition.notify_all()
                raise ReleaseInProgress(
                    "timed out waiting for in-flight batch submissions"
                )
        try:
            yield
        finally:
            with self._condition:
                self._switching = False
                self._condition.notify_all()
