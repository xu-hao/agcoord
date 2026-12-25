"""Listing a queue whose snapshot is far larger than one broker socket frame.

The rows are one real submission copied inside the test's own spool, so a thousand queued
runs cost seconds rather than a thousand submissions.
"""

from __future__ import annotations

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest
from textual.widgets import DataTable, Static

from agcoord.native_client import MAX_SOCKET_FRAME_BYTES
from agcoord.queue import CoordinatorClient, queue_paths
from agcoord.tui import build_app

from conftest import RunningCoordinator, caller_environment


QUEUED = 1000
# A long command is what a real gate submits, and it takes the listing well past one frame.
MARKER = "last-queued-run-marker"
COMMAND = ["sh", "-c", "true " + "x" * 2000, MARKER]


def _copy_queued_run(state_dir: Path, run_id: str, copies: int) -> list[str]:
    """Add ``copies`` queued rows like ``run_id``, with every record the broker keeps for one."""
    added = [f"check-{number:032x}" for number in range(1, copies + 1)]
    with closing(sqlite3.connect(queue_paths(state_dir=state_dir).database, timeout=30)) as spool:
        tables = [name for (name,) in spool.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        )]
        with spool:
            for table in tables:
                columns = [row[1] for row in spool.execute(f"PRAGMA table_info({table})")]
                if "run_id" not in columns:
                    continue
                copied = [name for name in columns if name != "sequence"]
                select = ", ".join("?" if name == "run_id" else name for name in copied)
                spool.executemany(
                    f"INSERT INTO {table} ({', '.join(copied)}) "
                    f"SELECT {select} FROM {table} WHERE run_id = ?",
                    [(new, run_id) for new in added],
                )
    return added


@pytest.fixture
def large_queue(tmp_path: Path):
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 1}, idle_timeout=None)
    client = running.start()
    try:
        def submit(command: list[str], label: str) -> str:
            return client.submit(
                command,
                checkout=str(checkout),
                label=label,
                agent="pytest",
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )

        holder = submit(["sleep", "600"], "holds the only slot")
        first = submit(COMMAND, "waits behind the holder")
        queued = [first, *_copy_queued_run(running.paths.state_dir, first, QUEUED - 1)]
        yield running.paths.state_dir, holder, queued
    finally:
        running.stop()


def _agc(state_dir: Path, *arguments: str) -> str:
    completed = subprocess.run(
        [sys.executable, "-m", "agcoord", *arguments, "--state-dir", str(state_dir)],
        env=caller_environment(),
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


def test_list_reports_every_one_of_a_thousand_queued_runs(large_queue):
    state_dir, holder, queued = large_queue

    printed = _agc(state_dir, "list", "--json")
    assert len(printed) > MAX_SOCKET_FRAME_BYTES
    snapshot = json.loads(printed)
    assert [row["run_id"] for row in snapshot["active"]] == [holder]
    assert [row["run_id"] for row in snapshot["queued"]] == queued
    assert snapshot["queued"][-1]["position"] == QUEUED
    assert snapshot["queued"][-1]["command"] == COMMAND

    table = _agc(state_dir, "list")
    assert [run_id for run_id in (holder, *queued) if run_id not in table] == []

    shown = json.loads(_agc(state_dir, "show", queued[-1], "--json"))
    assert shown["command"] == COMMAND


@pytest.mark.asyncio
async def test_tui_shows_a_thousand_queued_runs_and_the_last_ones_detail(large_queue):
    state_dir, holder, queued = large_queue
    app = build_app(
        lambda: CoordinatorClient(state_dir=state_dir, autostart=False),
        refresh_interval=600,
    )
    async with app.run_test(size=(100, 30)) as pilot:
        await pilot.pause()
        await app.workers.wait_for_complete()
        await pilot.pause()
        status = str(app.query_one("#gate-status", Static).content)
        assert "unavailable" not in status
        table = app.query_one("#gates", DataTable)
        assert [str(row.key.value) for row in table.ordered_rows] == [holder, *queued]

        table.move_cursor(row=table.row_count - 1)
        await pilot.press("enter")
        await pilot.pause()
        detail = str(app.screen.query_one("#show-body", Static).content)
        assert f"Run: {queued[-1]}" in detail
        assert MARKER in detail
