"""Best-effort spool files for live readers and Google Cloud log copies."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import secrets
from stat import S_ISREG
from threading import Event, Thread
import time
from typing import Iterator


RENEW_SECONDS = 5
LEASE_SECONDS = 15
IDLE_COPY_SECONDS = 300


# The leases have a directory of their own: an executor lists it at every poll, and ``logs`` can
# hold the logs of many thousand runs.
LEASES = "log-readers"


def _path(state_dir: Path | None, directory: str, run_id: str, suffix: str) -> Path | None:
    if state_dir is None or not re.fullmatch(r"[a-zA-Z0-9_-]+", run_id):
        return None
    return state_dir / directory / f"{run_id}.{suffix}"


def _leases(state_dir: Path | None, run_id: str) -> list[Path]:
    """Return the leases on a run's log. Each reader has its own."""
    path = _path(state_dir, LEASES, run_id, "")
    if path is None:
        return []
    try:
        names = os.listdir(path.parent)
    except OSError:
        return []
    return [path.with_name(name) for name in names if name.startswith(path.name)]


def has_log_subscriber(state_dir: Path | None, run_id: str) -> bool:
    for path in _leases(state_dir, run_id):
        try:
            info = path.stat()
        except OSError:
            continue
        if S_ISREG(info.st_mode) and 0 <= time.time() - info.st_mtime < LEASE_SECONDS:
            return True
    return False


@contextmanager
def subscribe(state_dir: Path | None, run_id: str) -> Iterator[None]:
    """Renew while a reader is open, including while it blocks in a broker wait."""
    path = _path(state_dir, LEASES, run_id, secrets.token_hex(8))
    if path is None:
        yield
        return

    def renew() -> None:
        try:
            path.parent.mkdir(exist_ok=True)
            path.touch()
        except OSError:
            pass

    stopped = Event()

    def maintain() -> None:
        while not stopped.wait(RENEW_SECONDS):
            renew()

    renew()
    worker: Thread | None = Thread(
        target=maintain, name="agcoord-log-subscription", daemon=True,
    )
    try:
        worker.start()
    except RuntimeError:
        worker = None
    try:
        yield
    finally:
        stopped.set()
        if worker is not None:
            worker.join()
        _remove(path)


def _remove(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


@dataclass(frozen=True)
class CloudCopy:
    pool: str
    poll_interval: float
    started: float
    last_copy: float | None

    def stale_notice(self) -> str | None:
        reference = self.started if self.last_copy is None else self.last_copy
        if time.time() - reference <= self.poll_interval:
            return None
        if self.last_copy is None:
            detail = "Cloud Logging output has not been copied yet"
        else:
            try:
                copied = datetime.fromtimestamp(self.last_copy, timezone.utc)
            except (OSError, OverflowError, ValueError):
                return None
            detail = f"Cloud Logging output was last copied at {copied.isoformat(timespec='seconds')}"
        return f"AGCoord: {detail}. Use --follow to see it live."


def record_cloud_copy(
    state_dir: Path | None,
    run_id: str,
    pool: str,
    poll_interval: float,
    started: float,
    last_copy: float | None,
) -> None:
    path = _path(state_dir, "logs", run_id, "cloud-copy")
    if path is not None:
        try:
            path.parent.mkdir(exist_ok=True)
            pending = path.with_suffix(".cloud-copy.tmp")
            pending.write_text(
                json.dumps([pool, poll_interval, started, last_copy]), encoding="utf-8",
            )
            pending.replace(path)
        except OSError:
            pass


def forget_cloud_copy(state_dir: Path | None, run_id: str) -> None:
    """Remove an executor's record once it ends, and the leases that killed readers left."""
    for suffix in ("cloud-copy", "cloud-copy.tmp"):
        path = _path(state_dir, "logs", run_id, suffix)
        if path is not None:
            _remove(path)
    for path in _leases(state_dir, run_id):
        _remove(path)


def read_cloud_copy(state_dir: Path | None, run_id: str) -> CloudCopy | None:
    path = _path(state_dir, "logs", run_id, "cloud-copy")
    if path is not None:
        try:
            pool, poll_interval, started, last_copy = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(pool, str):
                return CloudCopy(
                    pool, float(poll_interval), float(started),
                    None if last_copy is None else float(last_copy),
                )
        except (OSError, OverflowError, TypeError, ValueError):
            pass
    return None
