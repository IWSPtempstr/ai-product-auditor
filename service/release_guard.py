"""Shared in-process latch between batch intake and release switches.

A promotion (activate/rollback) must not race with a batch submission that
would register jobs against the outgoing adapter.  The guard lets release
switches wait for in-flight submissions to drain and rejects submissions that
arrive while the switch is underway with ``409 release_in_progress``.
"""

from __future__ import annotations

import threading
import time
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


class DistributedReleaseGuard:
    """Repository + Redis backed release switch for distributed governance.

    The Redis lock is fail-closed; the PostgreSQL ``release_pointer`` row is
    still the final authority and must be idle with no queued/running jobs and
    no active outbox deliveries before a switch may enter.
    """

    def __init__(
        self,
        repository,
        *,
        release_lock=None,
        owner: str,
        lease_seconds: float = 60.0,
    ) -> None:
        if not owner:
            raise ValueError("owner is required")
        self.repository = repository
        self.release_lock = release_lock
        self.owner = owner
        self.lease_seconds = float(lease_seconds)
        self.lock_token: str | None = None
        self.pointer = None
        self.active = False
        self.pending_broadcast = None
        self.lost = False

    def begin(self):
        if self.active:
            raise ReleaseInProgress("release switch is already active in this guard")
        if self.release_lock is None:
            raise ReleaseInProgress(
                "distributed release lock is required; refusing unlocked switch"
            )
        self.lock_token = self.release_lock.acquire(
            self.owner, lease_seconds=self.lease_seconds
        )
        try:
            self.pointer = self.repository.enter_release_switch(
                self.owner, self.lease_seconds
            )
        except BaseException:
            self._release_lock()
            raise
        self.active = True
        return self.pointer

    def renew(self) -> bool:
        if not self.active or self.pointer is None:
            return False
        ok = self.repository.renew_release_switch(
            self.owner, self.pointer.switch_token, self.lease_seconds
        )
        if not ok:
            return False
        if self.release_lock is not None and self.lock_token is not None:
            return bool(
                self.release_lock.renew(
                    self.owner, self.lock_token, self.lease_seconds
                )
            )
        return True

    def commit(self, active_sha256: str, **fields):
        if not self.active or self.pointer is None:
            raise ReleaseInProgress("release switch was not entered")
        if self.lost:
            raise ReleaseInProgress("release switch lease was lost")
        if self.release_lock is not None and self.lock_token is not None:
            try:
                renewed = self.release_lock.renew(
                    self.owner, self.lock_token, self.lease_seconds
                )
            except ReleaseInProgress:
                self.lost = True
                raise
            except Exception as exc:  # noqa: BLE001 - fail closed
                self.lost = True
                raise ReleaseInProgress(
                    f"release lock renewal failed: {type(exc).__name__}"
                ) from exc
            if not renewed:
                self.lost = True
                raise ReleaseInProgress("distributed release lock was lost")
        pointer = self.repository.commit_release_pointer(
            self.pointer.release_epoch,
            active_sha256=active_sha256,
            owner=self.owner,
            switch_token=self.pointer.switch_token,
            **fields,
        )
        self.active = False
        if self.release_lock is not None:
            try:
                self._retry_broadcast(active_sha256, pointer.release_epoch)
            finally:
                self._release_lock()
        return pointer

    def _retry_broadcast(self, active_sha256: str, release_epoch: int) -> None:
        """Broadcast after commit; failures are retried, PG remains authority."""
        last_error = None
        for attempt in range(3):
            try:
                self.release_lock.broadcast_release_reloaded(
                    active_sha256, release_epoch
                )
                self.pending_broadcast = None
                return
            except Exception as exc:  # noqa: BLE001 - retry and keep PG authority
                last_error = exc
                if attempt < 2:
                    time.sleep(0.05 * (2**attempt))
        self.pending_broadcast = (active_sha256, release_epoch, str(last_error)[:200])

    def abort(self) -> bool:
        if not self.active:
            self._release_lock()
            return False
        aborted = False
        try:
            if self.pointer is not None:
                aborted = bool(
                    self.repository.abort_release_switch(
                        self.owner, self.pointer.switch_token
                    )
                )
        finally:
            self.active = False
            self._release_lock()
        return aborted

    def _release_lock(self) -> None:
        if self.release_lock is not None and self.lock_token is not None:
            try:
                self.release_lock.release(self.owner, self.lock_token)
            except Exception:  # noqa: BLE001 - best effort cleanup
                pass
            finally:
                self.lock_token = None


__all__ = [
    "DistributedReleaseGuard",
    "ReleaseGuard",
    "ReleaseInProgress",
]
