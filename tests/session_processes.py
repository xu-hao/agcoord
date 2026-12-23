"""End a sandboxed session only once the processes its tests started have ended.

Some tests end while a process they started is still finishing by design: a stopped overflow
executor hands its cleanup to a process that outlives it, and a job whose broker was killed
notices at its next look. pytest-telescope refuses a module whose session leaves any process
behind, and allows such a process almost no time.
"""

from __future__ import annotations

import os
from pathlib import Path
import time

#: A process still running after this many seconds was left behind, and the module is refused.
SETTLE_SECONDS = 30.0


def _sandboxed() -> bool:
    """Whether this session is the sandbox's own, so that every other process there is its."""
    try:
        return os.getppid() == 1 and Path("/proc/1/comm").read_text().strip() == "bwrap"
    except OSError:
        return False


def _others() -> list[str]:
    own = {"1", str(os.getpid())}
    return [name for name in os.listdir("/proc") if name.isdecimal() and name not in own]


def pytest_sessionfinish() -> None:
    if not _sandboxed():
        return
    deadline = time.monotonic() + SETTLE_SECONDS
    while _others() and time.monotonic() < deadline:
        # An ended child that its test never waited for would otherwise stay listed.
        try:
            os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            pass
        time.sleep(0.02)
