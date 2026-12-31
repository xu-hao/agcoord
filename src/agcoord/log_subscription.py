"""Best-effort spool files for live readers and Google Cloud log copies."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from stat import S_ISREG
from threading import Event, Thread
import time
from typing import Iterator


RENEW_SECONDS = 5
LEASE_SECONDS = 15
IDLE_COPY_SECONDS = 300


def _path(state_dir: Path | None, run_id: str, suffix: str) -> Path | None:
    if state_dir is None or not re.fullmatch(r"[a-zA-Z0-9_-]+", run_id):
        return None
    return state_dir / "logs" / f"{run_id}.{suffix}"


def has_log_subscriber(state_dir: Path | None, run_id: str) -> bool:
    path = _path(state_dir, run_id, "subscription")
    if path is not None:
        try:
            info = path.stat()
            return S_ISREG(info.st_mode) and 0 <= time.time() - info.st_mtime < LEASE_SECONDS
        except OSError:
            pass
    return False


@contextmanager
def subscribe(state_dir: Path | None, run_id: str) -> Iterator[None]:
    """Renew while a reader is open, including while it blocks in a broker wait."""
    path = _path(state_dir, run_id, "subscription")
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
        # While an executor copies this log, another reader may rely on the same lease, so it
        # is left to expire. The executor removes it when it ends.
        if read_cloud_copy(state_dir, run_id) is None:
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
    path = _path(state_dir, run_id, "cloud-copy")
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
    """Remove what an executor and the readers of its log kept, once the executor ends."""
    # The record goes first: a reader that closes after that removes the lease itself.
    for suffix in ("cloud-copy", "cloud-copy.tmp", "subscription"):
        path = _path(state_dir, run_id, suffix)
        if path is not None:
            _remove(path)


def read_cloud_copy(state_dir: Path | None, run_id: str) -> CloudCopy | None:
    path = _path(state_dir, run_id, "cloud-copy")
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
