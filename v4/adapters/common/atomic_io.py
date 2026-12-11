"""Atomic File I/O & Cross-Platform Exclusive OS File Locking for Adapters."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, IO, Optional


class ProcessLockError(RuntimeError):
    """Raised when an exclusive OS process/resource lock cannot be acquired."""


def atomic_write_json(path: Path | str, payload: Any) -> None:
    """Writes JSON atomically using PID+ns temp suffix, flush, fsync, and os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f"{target.name}.tmp.{os.getpid()}_{time.time_ns()}")
    try:
        with open(tmp_path, "w", encoding="utf-8") as fp:
            json.dump(
                payload,
                fp,
                ensure_ascii=False,
                indent=2,
                default=lambda o: o.isoformat() if hasattr(o, "isoformat") else str(o),
            )
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def _lock_fd(fd: int) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_fd(fd: int) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_UN)


class OsFileLock:
    """Exclusive OS file lock supporting both fail-fast process locks and bounded-wait sidecars."""

    def __init__(self, lock_path: Path | str, *, wait_timeout: float = 0.0) -> None:
        self.lock_path = Path(lock_path)
        self.wait_timeout = max(0.0, float(wait_timeout))
        self._fp: Optional[IO[bytes]] = None

    def acquire(self) -> "OsFileLock":
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fp = open(self.lock_path, "a+b")
        try:
            deadline = time.monotonic() + self.wait_timeout
            while True:
                try:
                    _lock_fd(fp.fileno())
                    self._fp = fp
                    return self
                except OSError as exc:
                    if time.monotonic() >= deadline:
                        raise ProcessLockError(f"Lock held on {self.lock_path}: {exc}") from exc
                    time.sleep(0.01)
        except Exception:
            fp.close()
            raise

    def release(self) -> None:
        fp = self._fp
        if fp is None:
            return
        self._fp = None
        try:
            _unlock_fd(fp.fileno())
        finally:
            fp.close()

    def __enter__(self) -> "OsFileLock":
        return self.acquire()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()
