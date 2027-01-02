"""Real-Textual behavior for the standalone multi-repository queue view."""

from __future__ import annotations

import asyncio
import base64
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time

import pytest

from agcoord.queue import CoordinatorClient, CoordinatorError, NATIVE_PROTOCOL, queue_paths
from conftest import RunningCoordinator, caller_environment, wait_for


textual = pytest.importorskip("textual", reason="the TUI dependency is not installed")

from agcoord.tui import build_app  # noqa: E402
from textual.containers import VerticalScroll  # noqa: E402
from textual.widgets import Button, DataTable, Input, OptionList, Static  # noqa: E402


def _row(
    run_id: str,
    sequence: int,
    status: str,
    *,
    kind: str = "check",
    label: str = "unit tests",
    repository_id: str = "repo-alpha",
    repository: str | None = None,
    head_sha: str | None = None,
    gate_run_id: str | None = None,
    publication: dict[str, object] | None = None,
    failure_reason: str | None = None,
    phase: str | None = None,
    gate_exit_status: int | None = None,
    position: int | None = None,
    resource_receipt: dict[str, object] | None = None,
    pool: str | None = None,
) -> dict[str, object]:
    created = datetime(2026, 8, 30, 12, 0, tzinfo=timezone.utc)
    started = created + timedelta(seconds=5) if status != "queued" else None
    terminal = status in {"passed", "failed", "cancelled", "interrupted"}
    finished = created + timedelta(seconds=35) if terminal else None
    selected_phase = phase or (
        "queued" if status == "queued" else ("complete" if terminal else "running")
    )
    resources = (
        {"jobs": 1, "cpu": 1, "browser": 1}
        if sequence == 1
        else {"jobs": 1, "cpu": 1}
    )
    selected_receipt = resource_receipt or {
        "requested": resources,
        "applied": {},
        "peak": {},
        "events": [],
    }
    return {
        "run_id": run_id,
        "sequence": sequence,
        "status": status,
        "kind": kind,
        "label": label,
        "agent": "agent-7",
        "repository_id": repository_id,
        "repository": repository or f"/repos/{repository_id}.git",
        "worktree_id": f"worktree-{sequence}",
        "checkout": f"/worktrees/{repository_id}/{sequence}",
        "branch": f"feature/{sequence}",
        "head_sha": head_sha,
        "barrier": kind in {"merge", "land"},
        "resources": resources,
        "claim_identity": {"repository": repository_id, "kind": kind, "command": ["pytest"]},
        "submitted_resources": resources,
        "learned_resources": resources,
        "claim_basis": {},
        "claim_learning": True,
        "memory_retry": False,
        "memory_retry_receipt": None,
        "resource_contract": {
            name: {
                "backend": None,
                "kind": "generic",
                "mode": "admission-only",
                "unit": "admission-unit",
            }
            for name in resources
        },
        "resource_receipt": selected_receipt,
        "blocked_by": [],
        "allowed_runtimes": ["local"],
        "required_capabilities": [],
        "pool": pool,
        "overflow_stages": None,
        "gate_run_id": gate_run_id,
        "publication": publication,
        "batch": None,
        "failure_reason": failure_reason,
        "phase": selected_phase,
        "gate_exit_status": gate_exit_status,
        "caller_pid": 4100 + sequence,
        "command": ["python", "-m", "pytest", "-q", f"tests/{sequence}"],
        "created_at": created.isoformat(),
        "started_at": started.isoformat() if started else None,
        "finished_at": finished.isoformat() if finished else None,
        "exit_status": 0 if status == "passed" else (1 if status == "failed" else None),
        "worker_pid": 5100 + sequence if started and not terminal else None,
        "cancel_requested": False,
        "log_bytes": 24,
        "position": position,
    }


def _snapshot() -> dict[str, object]:
    return {
        "protocol": NATIVE_PROTOCOL,
        "broker_pid": 4001,
        "captured_at": "2026-08-30T12:00:45+00:00",
        "capacities": {"jobs": 2, "cpu": 4, "browser": 1},
        "allocations": {"jobs": 1, "cpu": 1, "browser": 1},
        "resource_bindings": {},
        "resource_capabilities": {},
        "overflow_pools": [],
        "maintenance": None,
        "active": [_row("check-active", 1, "running")],
        "queued": [
            _row(
                "full-waiting",
                2,
                "queued",
                kind="full",
                label="release gate",
                head_sha="a" * 40,
                position=1,
            )
        ],
        "recent": [
            _row(
                "merge-recent",
                3,
                "failed",
                kind="merge",
                label="publish change 123",
                head_sha="a" * 40,
                gate_run_id="full-waiting",
                publication={"adapter": "github", "request": 123},
                failure_reason="stale-main",
            )
        ],
    }


@pytest.mark.asyncio
async def test_durable_maintenance_state_is_visible_without_a_broker():
    snapshot = _snapshot()
    snapshot["broker_pid"] = None
    snapshot["active"] = []
    snapshot["queued"] = []
    snapshot["maintenance"] = {
        "state": "drained",
        "drain_id": "drain-0123456789ab",
        "reason": "native host upgrade",
        "started_at": "2026-08-30T12:00:40+00:00",
        "protocol": NATIVE_PROTOCOL,
        "live": 0,
        "broker_pid": None,
    }
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(100, 24)) as pilot:
        await _settled(pilot)
        screen = _screen_text(app)
        assert "drained drain-0123456789ab" in screen
        assert "native host upgrade" in screen
        assert "broker none" in screen


class FakeClient:
    def __init__(self, snapshot: dict[str, object] | None = None) -> None:
        self.result = deepcopy(snapshot or _snapshot())
        self.calls: Counter[str] = Counter()
        self.threads: dict[str, list[int]] = {}
        self.cancelled: list[str] = []
        # Runs that the snapshot no longer lists.
        self.unlisted: dict[str, dict[str, object]] = {}
        self.transcripts: dict[str, bytes] = {}

    def _called(self, name: str) -> None:
        self.calls[name] += 1
        self.threads.setdefault(name, []).append(threading.get_ident())

    def snapshot(
        self,
        *,
        repository: str | None = None,
        agent: str | None = None,
        kind: str | None = None,
        pool: str | None = None,
        limit: int | None = None,
    ) -> dict[str, object]:
        self._called("snapshot")
        self.snapshot_calls = getattr(self, "snapshot_calls", [])
        self.snapshot_calls.append(
            {
                "repository": repository,
                "agent": agent,
                "kind": kind,
                "pool": pool,
                "limit": limit,
            }
        )
        return deepcopy(self.result)

    def allocation_history(self) -> dict:
        self._called("allocation_history")
        return deepcopy(getattr(self, "history", {
            "captured_at": self.result["captured_at"], "window_seconds": 300,
            "interval_seconds": 1, "retention_seconds": 900, "state": "recorded", "incident": None, "samples": [],
        }))

    def read_log(self, run_id: str, **options: object) -> dict[str, object]:
        """Read as the real client does, from pages of ``transcripts``."""
        self._called("log")
        return CoordinatorClient.read_log(self, run_id, **options)

    def _ensure_readable_spool(self) -> None:
        pass

    def _invoke_log_page(self, run_id: str, *, offset: int, limit: int) -> dict[str, object]:
        log = self.transcripts.get(run_id, f"complete log for {run_id}\n".encode())
        page = log[offset:offset + limit]
        return {
            "run_id": run_id,
            "offset": offset,
            "next_offset": offset + len(page),
            "data": base64.b64encode(page).decode("ascii"),
            "eof": offset + len(page) >= len(log),
        }

    def status(self, run_id: str) -> dict[str, object]:
        self._called("status")
        return deepcopy(self.unlisted[run_id])

    def cancel(self, run_id: str) -> dict[str, object]:
        self._called("cancel")
        self.cancelled.append(run_id)
        for group in ("active", "queued"):
            rows = self.result[group]
            assert isinstance(rows, list)
            for index, row in enumerate(rows):
                if row["run_id"] != run_id:
                    continue
                cancelled = {
                    **row,
                    "status": "cancelled",
                    "finished_at": self.result["captured_at"],
                    "exit_status": 130,
                    "cancel_requested": True,
                    "position": None,
                }
                rows.pop(index)
                recent = self.result["recent"]
                assert isinstance(recent, list)
                recent.insert(0, cancelled)
                return deepcopy(cancelled)
        raise CoordinatorError(f"unknown job {run_id}")


async def _settled(pilot) -> None:
    for _ in range(10):
        await pilot.pause()
        if not list(pilot.app.workers):
            break
        await pilot.app.workers.wait_for_complete()
    await pilot.pause()


def _table(app) -> DataTable:
    return app.query_one(DataTable)


def _table_ids(app) -> list[str]:
    known = {
        "check-active",
        "full-waiting",
        "merge-recent",
        "land-active",
        "check-new",
    }
    result: list[str] = []
    table = _table(app)
    for index in range(table.row_count):
        cells = {str(value) for value in table.get_row_at(index)}
        matches = cells & known
        assert len(matches) == 1, cells
        result.append(matches.pop())
    return result


def _headers(table: DataTable) -> list[str]:
    return [str(column.label) for column in table.columns.values()]


def _screen_text(app) -> str:
    return "\n".join(_widget_text(widget) for widget in app.screen.query(Static))


def _widget_text(widget: Static) -> str:
    return str(widget.content)


@pytest.mark.asyncio
@pytest.mark.parametrize("surface", ["list", "show", "tui"])
async def test_a_preempted_check_is_visible_in_public_views(tmp_path: Path, surface: str):
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    subprocess.run(
        [
            "git", "-C", str(checkout), "-c", "user.name=AGCoord test",
            "-c", "user.email=agcoord@example.invalid", "commit", "-q",
            "--allow-empty", "-m", "initial",
        ],
        check=True,
    )
    state = tmp_path / "state"
    # The starving check may preempt at once rather than after the five-minute default.
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    (state / "config.json").write_text(json.dumps({"preempt_after": 0}), encoding="utf-8")
    running = RunningCoordinator(state, capacities={"jobs": 24, "cpu": 4})
    client = running.start()
    releases = {name: tmp_path / f"{name}-release" for name in ("holder", "starving", "later")}

    def submit(label: str, cpu: int) -> str:
        return client.submit(
            [
                sys.executable, "-c",
                "import pathlib,sys,time\npathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n    time.sleep(0.02)\n",
                str(tmp_path / label), str(releases[label]),
            ],
            checkout=str(checkout),
            label=label,
            resources={"cpu": cpu},
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )

    try:
        # The starving check lacks CPUs the holder keeps, and a later check takes the rest.
        submit("holder", 2)
        wait_for((tmp_path / "holder").exists, "the holder never started")
        starving_id = submit("starving", 4)
        later_id = submit("later", 2)
        wait_for((tmp_path / "later").exists, "the later check never started")
        # Once the holder leaves, the starving check preempts the later one.
        releases["holder"].touch()
        wait_for((tmp_path / "starving").exists, "the starving check never preempted")
        wait_for(
            lambda: client.status(later_id)["status"] == "queued",
            "the preempted check was not requeued",
        )
        if surface in {"list", "show"}:
            arguments = (
                ["list", "--json"]
                if surface == "list"
                else ["show", "--json", later_id]
            )
            result = subprocess.run(
                [sys.executable, "-m", "agcoord", *arguments, "--state-dir", str(state)],
                capture_output=True, text=True, env=caller_environment(), check=True,
            )
            record = json.loads(result.stdout)
            if surface == "list":
                record = next(
                    row for group in ("active", "queued", "recent")
                    for row in record[group] if row["run_id"] == later_id
                )
            assert record["status"] == "queued"
            assert record["attempts"] == 2
            assert record["preempted_by"] == starving_id
            assert record["blocked_by"] == ["resource:cpu"]
            if surface == "show":
                plain = subprocess.run(
                    [sys.executable, "-m", "agcoord", "show", later_id, "--state-dir", str(state)],
                    capture_output=True, text=True, env=caller_environment(), check=True,
                )
                assert f"Attempts: 2 · Preempted by: {starving_id}" in plain.stdout
        else:
            app = build_app(lambda: client, refresh_interval=60)
            async with app.run_test(size=(100, 30)) as pilot:
                await _settled(pilot)
                await pilot.press("down")
                await pilot.pause()
                selected = _widget_text(app.query_one("#gate-detail", Static))
                assert later_id in selected
                assert f"attempt 2 (preempted by {starving_id})" in selected
                await pilot.press("enter")
                await pilot.pause()
                screen = _screen_text(app)
                assert "Attempts: 2" in screen
                assert f"Preempted by: {starving_id}" in screen
    finally:
        for release in releases.values():
            release.touch()
        running.stop()


def _overflow_checkout(checkout: Path) -> None:
    """A committed checkout that has opted in to overflow."""
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    (checkout / ".agcoord").mkdir()
    (checkout / ".agcoord" / "overflow.json").write_text(
        json.dumps({"image": "example-toolchain:1"}), encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(checkout), "add", "."], check=True)
    subprocess.run(
        [
            "git", "-C", str(checkout), "-c", "user.name=AGCoord test",
            "-c", "user.email=agcoord@example.invalid", "commit", "-q", "-m", "initial",
        ],
        check=True,
    )


def _agc(state: Path, *arguments: str) -> str:
    result = subprocess.run(
        [sys.executable, "-m", "agcoord", *arguments, "--state-dir", str(state)],
        capture_output=True, text=True, env=caller_environment(), check=True,
    )
    return result.stdout


def _listed_line(listing: str, run_id: str) -> str:
    lines = [line for line in listing.splitlines() if run_id in line]
    assert len(lines) == 1, listing
    return lines[0]


async def _tui_state_and_detail(client, run_id: str) -> tuple[str, str]:
    app = build_app(lambda: client, refresh_interval=60)
    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        state = str(_table(app).get_row(run_id)[0])
        detail = _widget_text(app.query_one("#gate-detail", Static))
        return state, detail


@pytest.mark.asyncio
@pytest.mark.parametrize("reported", [None, "image-pushed"])
@pytest.mark.parametrize("surface", ["list", "show", "tui"])
async def test_a_placed_job_is_preparing_until_its_executor_reports_running(
    tmp_path: Path, surface: str, reported: str | None,
):
    checkout = tmp_path / "checkout"
    _overflow_checkout(checkout)
    entered = tmp_path / "entered"
    go_running = tmp_path / "go-running"
    reported_running = tmp_path / "reported-running"
    finish = tmp_path / "finish"
    # An executor that reports how far it has come, as the built-in executors do, and holds
    # the job at each point until the test has looked at it.
    executor = tmp_path / "staging-executor"
    executor.write_text(
        f"""#!{sys.executable}
import os, sys, time
from agcoord.overflow_image import report_stage

def say(message):
    print(message, file=sys.stderr, flush=True)

def hold(path):
    while not os.path.exists(path):
        time.sleep(0.01)

stage, entered, go_running, reported_running, finish = sys.argv[1:6]
if stage:
    report_stage(stage, say)
open(entered, "w", encoding="utf-8").close()
hold(go_running)
report_stage("running", say)
open(reported_running, "w", encoding="utf-8").close()
hold(finish)
command = sys.argv[sys.argv.index("--") + 1:]
os.execvp(command[0], command)
""",
        encoding="utf-8",
    )
    executor.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    (state / "config.json").write_text(
        json.dumps({
            "overflow_pools": [{
                "name": "elsewhere",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [
                    str(executor), reported or "", str(entered), str(go_running),
                    str(reported_running), str(finish),
                ],
                "max_runtime": 600,
            }]
        }),
        encoding="utf-8",
    )
    running = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 1})
    client = running.start()
    try:
        run_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="placed",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(entered.exists, "the placed executor never started")
        stage = reported or "placed"

        def rendered() -> str:
            if surface == "list":
                return _listed_line(_agc(state, "list"), run_id)
            if surface == "show":
                return next(
                    line for line in _agc(state, "show", run_id).splitlines()
                    if line.startswith("Status: ")
                )
            return ""

        if surface == "tui":
            cell, detail = await _tui_state_and_detail(client, run_id)
            assert cell == "preparing"
            assert f"stage: {stage}" in detail
        elif surface == "list":
            line = rendered()
            assert line.startswith(f"preparing ({stage}) "), line
        else:
            assert rendered() == f"Status: preparing ({stage})"

        # The list snapshot carries the same stage times `agc --json show` reports.
        listed = json.loads(_agc(state, "--json", "list"))
        row = next(row for row in listed["active"] if row["run_id"] == run_id)
        shown = json.loads(_agc(state, "--json", "show", run_id))
        assert row["status"] == shown["status"] == "running"
        assert row["pool"] == "elsewhere"
        assert row["overflow_stages"] == shown["overflow_stages"]
        assert row["overflow_stages"]["running"] is None
        assert (row["overflow_stages"]["image_pushed"] is None) == (reported is None)

        go_running.touch()
        wait_for(reported_running.exists, "the executor never reported running")
        wait_for(
            lambda: client.status(run_id)["overflow_stages"]["running"] is not None,
            "the broker never recorded running",
        )
        if surface == "tui":
            cell, detail = await _tui_state_and_detail(client, run_id)
            assert cell == "running"
            assert "stage:" not in detail
        elif surface == "list":
            line = rendered()
            assert line.split()[0] == "running", line
        else:
            assert rendered() == "Status: running"
        finish.touch()
        wait_for(lambda: client.status(run_id)["status"] == "passed", "the job never passed")
    finally:
        for release in (go_running, finish):
            release.touch()
        running.stop()


def _stages(**observed: str) -> dict[str, object]:
    stages: dict[str, object] = {
        "placed": "2026-08-30T12:00:05Z",
        "image_pushed": None,
        "submitted": None,
        "scheduled": None,
        "running": None,
        "finished": None,
    }
    stages.update(observed)
    return stages


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stages", "state", "stage"),
    [
        # A job that never used a pool.
        (None, "running", None),
        (_stages(), "preparing", "placed"),
        (
            _stages(
                image_pushed="2026-08-30T12:00:06Z",
                submitted="2026-08-30T12:00:07Z",
                scheduled="2026-08-30T12:00:08Z",
            ),
            "preparing",
            "scheduled",
        ),
        # A lost image-pushed report does not hide a later stage.
        (_stages(submitted="2026-08-30T12:00:07Z"), "preparing", "submitted"),
        (_stages(running="2026-08-30T12:00:09Z"), "running", None),
    ],
)
async def test_the_list_and_terminal_ui_show_the_stage_a_placed_job_has_reached(
    stages, state: str, stage: str | None,
):
    from agcoord import cli

    snapshot = _snapshot()
    placed = _row("check-active", 1, "running", pool=None if stages is None else "gcp-batch")
    placed["overflow_stages"] = stages
    snapshot["active"] = [placed]
    listed = cli._table([placed]).splitlines()[2]
    shown = cli._format_run_show(placed).splitlines()[1]
    expected = f"{state} ({stage})" if stage else state
    assert listed.startswith(f"{expected} "), listed
    assert shown == f"Status: {expected}"
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)
    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert str(table.get_row("check-active")[0]) == state
        assert table.max_scroll_x == 0
        detail = _widget_text(app.query_one("#gate-detail", Static))
        assert (f"stage: {stage}" in detail) if stage else ("stage:" not in detail)
        await pilot.press("enter")
        await pilot.pause()
        assert f"Status: {expected}" in _screen_text(app)


@pytest.mark.asyncio
async def test_queue_order_and_detail_keep_repository_resource_and_publication_identity():
    client = FakeClient()
    app = build_app(lambda: client, refresh_interval=60)
    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)

        table = _table(app)
        assert _headers(table) == [
            "STATE",
            "KIND",
            "REPO",
            "RUN",
            "POOL",
            "BRANCH",
            "LABEL",
            "AGE",
            "DUR",
        ]
        assert table.max_scroll_x == 0
        assert _table_ids(app) == ["check-active", "full-waiting", "merge-recent"]
        selected = _screen_text(app)
        for fact in (
            "check-active",
            "repo-alpha",
            "/repos/repo-alpha.git",
            "/worktrees/repo-alpha/1",
            "agent-7",
            "cpu",
            "browser",
            "admission-only",
            "2026-08-30T12:00:00+00:00",
            "2026-08-30T12:00:05+00:00",
        ):
            assert fact in selected

        await pilot.press("down", "down", "enter")
        await pilot.pause()
        merge_detail = _screen_text(app)
        for fact in (
            "merge-recent",
            "github",
            "123",
            "full-waiting",
            "a" * 40,
            "stale-main",
        ):
            assert fact in merge_detail


@pytest.mark.asyncio
async def test_queued_and_completed_tasks_are_visually_distinguished():
    snapshot = _snapshot()
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        table = _table(app)

        running_cells = table.get_row("check-active")
        queued_cells = table.get_row("full-waiting")
        completed_cells = table.get_row("merge-recent")

        # Status column styles
        assert str(running_cells[0]) == "running"
        assert running_cells[0].style == "bold cyan"

        assert str(queued_cells[0]) == "queued"
        assert queued_cells[0].style == "bold yellow"

        assert str(completed_cells[0]) == "failed"
        assert completed_cells[0].style == "bold red"

        # Queued/running/completed row cells are full brightness (not dim)
        assert queued_cells[1].style is None
        assert running_cells[1].style is None
        assert completed_cells[1].style is None
        assert completed_cells[3].style is None


@pytest.mark.asyncio
async def test_tui_cell_reconciliation_updates_status_style_on_transition():
    snapshot = _snapshot()
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert table.get_row("check-active")[0].style == "bold cyan"

        # Update snapshot: check-active completes as passed
        active_row = client.result["active"].pop(0)
        active_row["status"] = "passed"
        active_row["finished_at"] = active_row["created_at"]
        client.result["recent"].insert(0, active_row)

        app.action_refresh()
        await _settled(pilot)

        updated_row = table.get_row("check-active")
        assert str(updated_row[0]) == "passed"
        assert updated_row[0].style == "bold green"
        assert updated_row[1].style is None


@pytest.mark.asyncio
async def test_resource_enforcement_failure_is_inspectable_without_backend_paths():
    snapshot = _snapshot()
    row = _row("check-resource-failed", 1, "failed")
    row["resource_contract"]["cpu"] = {
        "backend": "cgroup-v2",
        "kind": "cpu",
        "mode": "required",
        "unit": "logical-cpu",
    }
    row["resource_receipt"] = {
        "requested": row["resources"],
        "applied": {},
        "peak": {},
        "events": [
            {
                "at": "2026-08-30T12:00:01+00:00",
                "backend": "cgroup-v2",
                "resource": "cpu",
                "stage": "probe",
                "status": "failed",
                "code": "backend-unavailable",
            }
        ],
    }
    snapshot["active"] = []
    snapshot["queued"] = []
    snapshot["recent"] = [row]
    snapshot["resource_bindings"] = {"cpu": row["resource_contract"]["cpu"]}
    snapshot["resource_capabilities"] = {
        "cgroup-v2": {
            "available": False,
            "kinds": [],
            "units": [],
            "operations": [],
            "reason": "backend-unavailable",
        }
    }
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        selected = _screen_text(app)
        assert "enforcement: failed" in selected
        await pilot.press("enter")
        await pilot.pause()
        detail = _screen_text(app)
        assert "backend-unavailable" in detail
        assert "/sys/fs/cgroup" not in detail


@pytest.mark.asyncio
async def test_rendered_table_separates_columns_and_marks_truncated_detail_value():
    full_label = "LONGLABEL-abcdefghijklmnopqrstuvwxyz"
    snapshot = _snapshot()
    snapshot["active"] = [
        _row(
            "check-0123456789",
            1,
            "running",
            kind="check",
            label=full_label,
            repository_id="repo-123456",
        )
    ]
    snapshot["queued"] = []
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)

        table = _table(app)
        rendered_row = table.render_line(table.header_height).text
        has_column_gutter = bool(
            re.search(
                r"\bcheck +repo-\S*… +check-\S*… +local +feature/1 +LONGLABEL-\S*…",
                rendered_row,
            )
        )
        has_label_ellipsis = bool(
            re.search(r"LONGLABEL-\S*… +45s\b", rendered_row)
        )
        assert full_label not in rendered_row

        await pilot.press("enter")
        await pilot.pause()
        assert full_label in _screen_text(app)
        assert (has_column_gutter, has_label_ellipsis) == (True, True), rendered_row


@pytest.mark.asyncio
async def test_default_width_long_queue_keeps_gutters_without_horizontal_scrollbar():
    snapshot = _snapshot()
    snapshot["active"] = []
    snapshot["queued"] = []
    snapshot["recent"] = [
        _row(
            f"check-scroll-{number:02d}",
            number,
            "passed",
            label=f"completed check {number}",
        )
        for number in range(30)
    ]
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)

        table = _table(app)
        rendered_row = table.render_line(table.header_height).text
        assert table.show_vertical_scrollbar
        assert re.search(r"\bpassed +check\b", rendered_row), rendered_row
        assert not table.show_horizontal_scrollbar, (
            f"size={table.size!r} virtual={table.virtual_size!r} "
            f"gutter={table.scrollbar_gutter!r} "
            f"scrollbar_space={table.scrollbars_space!r} "
            f"max_scroll_x={table.max_scroll_x}"
        )
        assert table.max_scroll_x == 0


@pytest.mark.asyncio
async def test_branch_and_label_use_wide_space_and_return_to_compact_ellipsis():
    full_branch = "feature/stable-work-context"
    full_label = "integration release validation"
    snapshot = _snapshot()
    row = _row("check-wide", 1, "running", label=full_label)
    row["branch"] = full_branch
    snapshot["active"] = [row]
    snapshot["queued"] = []
    snapshot["recent"] = []
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(120, 24)) as pilot:
        await _settled(pilot)

        table = _table(app)
        assert _headers(table) == [
            "STATE",
            "KIND",
            "REPO",
            "RUN",
            "POOL",
            "BRANCH",
            "LABEL",
            "AGE",
            "DUR",
        ]
        wide_row = table.render_line(table.header_height).text
        assert full_branch in wide_row
        assert full_label in wide_row
        assert table.max_scroll_x == 0

        await pilot.resize_terminal(80, 24)
        await _settled(pilot)

        compact_row = table.render_line(table.header_height).text
        assert full_branch not in compact_row
        assert full_label not in compact_row
        assert re.search(
            r"feature/\S*… +integr\S*… +45s\b", compact_row
        ), compact_row
        assert table.max_scroll_x == 0


@pytest.mark.asyncio
async def test_repository_table_and_filter_show_remote_and_local_names_not_internal_ids():
    snapshot = _snapshot()
    snapshot["active"] = [
        _row(
            "remote-active",
            4,
            "running",
            repository_id="repo-remote-identity",
            repository="github.com/example/widgets",
        ),
        _row(
            "local-active",
            5,
            "running",
            repository_id="repo-local-identity",
            repository="/srv/projects/widgets/.git",
        ),
    ]
    snapshot["queued"] = []
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert [str(table.get_row_at(index)[2]) for index in range(table.row_count)] == [
            "widgets",
            "widgets",
        ]

        await pilot.press("p")
        await pilot.pause()
        options = app.screen.query_one("#filter-options", OptionList)
        prompts = [
            str(options.get_option_at_index(index).prompt)
            for index in range(options.option_count)
        ]
        assert prompts == [
            "All repositories",
            "/srv/projects/widgets/.git",
            "github.com/example/widgets",
        ]
        assert "repo-local-identity" not in prompts
        assert "repo-remote-identity" not in prompts
        for key in "/srv":
            await pilot.press(key)
        await pilot.press("enter")
        await pilot.pause()
        assert table.row_count == 1
        assert str(table.get_row_at(0)[2]) == "widgets"
        subject = _widget_text(app.query_one("#gate-subject", Static))
        assert "/srv/projects/widgets/.git" in subject
        assert "repo-local-identity" not in subject

        await pilot.press("p")
        await pilot.pause()
        for key in "github":
            await pilot.press(key)
        await pilot.press("enter")
        await pilot.pause()
        assert table.row_count == 1
        assert str(table.get_row_at(0)[2]) == "widgets"
        subject = _widget_text(app.query_one("#gate-subject", Static))
        assert "github.com/example/widgets" in subject
        assert "repo-remote-identity" not in subject


@pytest.mark.asyncio
async def test_repository_and_agent_filters_use_searchable_cancelable_picker_menus():
    snapshot = _snapshot()
    rows = []
    for index in range(50):
        repository = f"github.com/example/project-{index:03d}"
        agent = f"agent-{index:03d}"
        if index == 37:
            repository = "github.com/example/needle-project"
            agent = "agent-special"
        row = _row(
            f"check-{index:03d}",
            index + 1,
            "running",
            repository_id=f"repo-{index:03d}",
            repository=repository,
        )
        row["agent"] = agent
        rows.append(row)
    snapshot["active"] = rows
    snapshot["queued"] = []
    snapshot["recent"] = []
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)

        await pilot.press("p")
        await pilot.pause()
        query = app.screen.query_one("#filter-query", Input)
        options = app.screen.query_one("#filter-options", OptionList)
        assert query.has_focus
        assert str(options.get_option_at_index(0).prompt) == "All repositories"
        for key in "needle":
            await pilot.press(key)
        await pilot.pause()
        assert options.option_count == 2
        assert str(options.get_option_at_index(1).prompt) == (
            "github.com/example/needle-project"
        )
        await pilot.press("enter")
        await pilot.pause()
        assert _table(app).row_count == 1
        assert "github.com/example/needle-project" in _screen_text(app)

        await pilot.press("p")
        await pilot.pause()
        for key in "project-001":
            await pilot.press(key)
        await pilot.press("escape")
        await pilot.pause()
        assert _table(app).row_count == 1
        assert "github.com/example/needle-project" in _screen_text(app)

        await pilot.press("a")
        await pilot.pause()
        query = app.screen.query_one("#filter-query", Input)
        options = app.screen.query_one("#filter-options", OptionList)
        assert query.has_focus
        assert str(options.get_option_at_index(0).prompt) == "All agents"
        for key in "special":
            await pilot.press(key)
        await pilot.press("enter")
        await pilot.pause()
        assert _table(app).row_count == 1
        assert "agent-special" in _screen_text(app)

        await pilot.press("p")
        await pilot.pause()
        await pilot.press("tab", "home", "enter")
        await pilot.pause()
        assert _table(app).row_count == 1
        assert "all repos" in _screen_text(app)
        assert "agent-special" in _screen_text(app)

        await pilot.press("a")
        await pilot.pause()
        await pilot.press("tab", "home", "enter")
        await pilot.pause()
        assert _table(app).row_count == 50
        assert "all agents" in _screen_text(app)


@pytest.mark.asyncio
async def test_agent_picker_omits_legacy_pid_fallbacks_and_keeps_unnamed():
    snapshot = _snapshot()
    rows = []
    for index, agent in enumerate(
        ("pid:4101", "pid:4102", "unnamed", "agent-special"),
        start=1,
    ):
        row = _row(f"check-agent-{index}", index, "running")
        row["agent"] = agent
        rows.append(row)
    snapshot["active"] = rows
    snapshot["queued"] = []
    snapshot["recent"] = []
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        await pilot.press("a")
        await pilot.pause()

        options = app.screen.query_one("#filter-options", OptionList)
        prompts = [
            str(options.get_option_at_index(index).prompt)
            for index in range(options.option_count)
        ]
        assert prompts == ["All agents", "agent-special", "unnamed"]

        for key in "unnamed":
            await pilot.press(key)
        await pilot.press("enter")
        await pilot.pause()
        assert _table(app).row_count == 1
        assert "unnamed" in _screen_text(app)


@pytest.mark.asyncio
async def test_history_toggle_is_non_destructive_cached_and_discoverable():
    client = FakeClient()
    app = build_app(lambda: client, refresh_interval=60)
    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        reads = client.calls["snapshot"]

        await pilot.press("h")
        await pilot.pause()
        assert _table_ids(app) == ["check-active", "full-waiting"]
        assert client.calls["snapshot"] == reads
        assert len(client.result["recent"]) == 1
        hidden = _screen_text(app).lower()
        assert "history hidden" in hidden and "h show" in hidden

        await pilot.press("?")
        await pilot.pause()
        assert "show completed history" in _screen_text(app).lower()
        await pilot.press("escape")
        await _settled(pilot)

        await pilot.press("h")
        await pilot.pause()
        assert _table_ids(app) == ["check-active", "full-waiting", "merge-recent"]
        assert client.calls["snapshot"] == reads
        shown = _screen_text(app).lower()
        assert "history shown" in shown and "h hide" in shown



@pytest.mark.asyncio
async def test_refresh_preserves_selected_job_and_viewport_without_scroll_snapback():
    snapshot = _snapshot()
    snapshot["active"] = []
    snapshot["queued"] = []
    snapshot["recent"] = [
        _row(
            f"check-{number:02d}",
            number,
            "passed",
            label=f"wide row {number} " + "label-" * 12,
            repository_id=f"repo-{number % 3}",
        )
        for number in range(40)
    ]
    known_ids = {row["run_id"] for row in snapshot["recent"]}
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    def ids() -> list[str]:
        table = _table(app)
        result = []
        for index in range(table.row_count):
            cells = {str(value) for value in table.get_row_at(index)}
            result.append((cells & known_ids).pop())
        return result

    async with app.run_test(size=(42, 18)) as pilot:
        await _settled(pilot)
        table = _table(app)
        target = "check-20"
        table.move_cursor(row=ids().index(target))
        table.scroll_to(
            x=min(6, table.max_scroll_x),
            y=min(7, table.max_scroll_y),
            animate=False,
            force=True,
            immediate=True,
        )
        await pilot.pause()
        before = (table.scroll_x, table.scroll_y)
        assert before[0] > 0 and before[1] > 0
        vertical_offsets: list[tuple[float, float]] = []
        app.watch(
            table,
            "scroll_y",
            lambda old, new: vertical_offsets.append((old, new)),
            init=False,
        )

        await pilot.press("r")
        await _settled(pilot)
        assert vertical_offsets == []

        changed = deepcopy(snapshot)
        changed["active"] = [_row("check-new", 100, "running", repository_id="repo-new")]
        changed["captured_at"] = "2026-08-30T12:01:00+00:00"
        client.result = changed
        known_ids.add("check-new")
        await pilot.press("r")
        await _settled(pilot)

        assert ids()[table.cursor_row] == target
        assert (table.scroll_x, table.scroll_y) == before
        assert all(new > 0 for _old, new in vertical_offsets), vertical_offsets


@pytest.mark.asyncio
async def test_snapshot_log_and_cancel_io_run_off_the_textual_event_loop():
    client = FakeClient()
    event_loop_thread = threading.get_ident()
    app = build_app(lambda: client, refresh_interval=60)
    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        assert client.threads["snapshot"]
        assert all(thread != event_loop_thread for thread in client.threads["snapshot"])

        await pilot.press("l")
        await _settled(pilot)
        assert "complete log for check-active" in _screen_text(app)
        assert all(thread != event_loop_thread for thread in client.threads["log"])

        await pilot.press("escape", "down", "c")
        await pilot.pause()
        buttons = list(app.screen.query(Button))
        assert any("keep job" in str(button.label).lower() for button in buttons)
        keep = next(button for button in buttons if "keep job" in str(button.label).lower())
        assert keep.has_focus
        await pilot.press("y")
        await _settled(pilot)
        assert client.cancelled == ["full-waiting"]
        assert all(thread != event_loop_thread for thread in client.threads["cancel"])


@pytest.mark.asyncio
async def test_running_publication_explains_that_only_queued_merge_is_cancellable():
    snapshot = _snapshot()
    snapshot["active"] = [
        _row(
            "merge-recent",
            3,
            "running",
            kind="merge",
            label="publish change 123",
            head_sha="a" * 40,
            gate_run_id="full-waiting",
            publication={"adapter": "github", "request": 123},
        )
    ]
    snapshot["queued"] = []
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)
    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        assert "cancellable only while queued" in _screen_text(app).lower()
        await pilot.press("c")
        await pilot.pause()
        assert client.calls["cancel"] == 0
        assert not app.screen.query(Button)


@pytest.mark.asyncio
async def test_land_remains_one_selected_run_across_gate_publish_and_transcript():
    snapshot = _snapshot()
    snapshot["active"] = [
        _row(
            "land-active",
            4,
            "running",
            kind="land",
            label="gate and publish change 123",
            head_sha="b" * 40,
            publication={"adapter": "github", "request": 123},
            phase="gating",
        )
    ]
    snapshot["queued"] = []
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    client.transcripts["land-active"] = (
        "gate transcript: all checks passed\n"
        "publication transcript: atomic refs updated\n"
    ).encode()
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        assert _table_ids(app) == ["land-active"]
        gating = _screen_text(app).lower()
        assert "phase: gating" in gating
        assert "gate exit: —" in gating
        assert "github" in gating and "123" in gating

        await pilot.press("enter")
        await pilot.pause()
        detail = _screen_text(app).lower()
        assert "land-active" in detail
        assert "phase: gating" in detail
        assert "gate exit: —" in detail
        await pilot.press("escape")
        await _settled(pilot)

        publishing = deepcopy(snapshot)
        publishing["captured_at"] = "2026-08-30T12:01:00+00:00"
        publishing["active"][0]["phase"] = "publishing"
        publishing["active"][0]["gate_exit_status"] = 0
        client.result = publishing
        await pilot.press("r")
        await _settled(pilot)

        assert _table_ids(app) == ["land-active"]
        selected = _screen_text(app).lower()
        assert "phase: publishing" in selected
        assert "gate exit: 0" in selected
        await pilot.press("l")
        await _settled(pilot)
        transcript = _screen_text(app).lower()
        assert "gate transcript: all checks passed" in transcript
        assert "publication transcript: atomic refs updated" in transcript
        await pilot.press("escape")
        await _settled(pilot)

        await pilot.press("c")
        await pilot.pause()
        assert client.calls["cancel"] == 0
        assert not app.screen.query(Button)
        refusal = _screen_text(app).lower()
        assert "publishing" in refusal and "cannot be cancelled" in refusal


@pytest.mark.asyncio
async def test_kind_filter_uses_searchable_cancelable_picker_menu():
    snapshot = _snapshot()
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)
        assert _table_ids(app) == ["check-active", "full-waiting", "merge-recent"]
        assert "all kinds" in _screen_text(app)

        await pilot.press("?")
        await pilot.pause()
        assert "k  kind filter" in _screen_text(app)
        await pilot.press("escape")
        await _settled(pilot)

        await pilot.press("k")
        await pilot.pause()
        query = app.screen.query_one("#filter-query", Input)
        options = app.screen.query_one("#filter-options", OptionList)
        assert query.has_focus
        assert str(options.get_option_at_index(0).prompt) == "All kinds"
        prompts = [
            str(options.get_option_at_index(i).prompt)
            for i in range(options.option_count)
        ]
        assert prompts == ["All kinds", "check", "full", "merge"]

        for key in "full":
            await pilot.press(key)
        await pilot.pause()
        assert options.option_count == 2
        assert str(options.get_option_at_index(1).prompt) == "full"
        await pilot.press("enter")
        await pilot.pause()

        assert _table_ids(app) == ["full-waiting"]
        assert "full" in _screen_text(app)
        assert "all kinds" not in _screen_text(app)

        await pilot.press("k")
        await pilot.pause()
        for key in "check":
            await pilot.press(key)
        await pilot.press("escape")
        await pilot.pause()
        assert _table_ids(app) == ["full-waiting"]

        await pilot.press("k")
        await pilot.pause()
        await pilot.press("tab", "home", "enter")
        await pilot.pause()
        assert _table_ids(app) == ["check-active", "full-waiting", "merge-recent"]
        assert "all kinds" in _screen_text(app)

        await pilot.press("k")
        await pilot.pause()
        for key in "merge":
            await pilot.press(key)
        await pilot.press("enter")
        await pilot.pause()
        assert _table_ids(app) == ["merge-recent"]
        assert "merge" in _screen_text(app)

        # Hiding history when filtered by a recent-only kind empties the table cleanly
        await pilot.press("h")
        await pilot.pause()
        assert _table_ids(app) == []
        assert "no coordinated runs" in _screen_text(app)
        assert "merge" in _screen_text(app)
        assert "history hidden" in _screen_text(app)

        # Restoring history brings back the filtered row
        await pilot.press("h")
        await pilot.pause()
        assert _table_ids(app) == ["merge-recent"]

        # Resetting kind filter restores all history rows
        await pilot.press("k")
        await pilot.pause()
        await pilot.press("tab", "home", "enter")
        await pilot.pause()
        assert _table_ids(app) == ["check-active", "full-waiting", "merge-recent"]
        assert "all kinds" in _screen_text(app)


@pytest.mark.asyncio
async def test_server_side_filtered_snapshots_and_picker_choices():
    snapshot = _snapshot()
    snapshot["available_filters"] = {
        "repositories": [
            {"id": "repo-1", "name": "/repos/one.git"},
            {"id": "repo-2", "name": "/repos/two.git"},
        ],
        "agents": ["agent-alpha", "agent-beta"],
        "kinds": ["check", "full", "land"],
    }
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(100, 30)) as pilot:
        await _settled(pilot)

        # Open kind picker and verify choices come from available_filters
        await pilot.press("k")
        await pilot.pause()
        options = app.screen.query_one("#filter-options", OptionList)
        prompts = [
            str(options.get_option_at_index(i).prompt)
            for i in range(options.option_count)
        ]
        assert prompts == ["All kinds", "check", "full", "land"]

        for key in "land":
            await pilot.press(key)
        await pilot.press("enter")
        await _settled(pilot)

        assert any(
            call.get("kind") == "land" for call in client.snapshot_calls
        )

        # Open repository picker and verify choices include repos not in visible rows
        await pilot.press("p")
        await pilot.pause()
        repo_options = app.screen.query_one("#filter-options", OptionList)
        repo_prompts = [
            str(repo_options.get_option_at_index(i).prompt)
            for i in range(repo_options.option_count)
        ]
        assert repo_prompts == ["All repositories", "/repos/one.git", "/repos/two.git"]

        for key in "two":
            await pilot.press(key)
        await pilot.press("enter")
        await _settled(pilot)

        assert any(
            call.get("repository") == "repo-2" and call.get("kind") == "land"
            for call in client.snapshot_calls
        )

        # Open agent picker and verify choices include agents from available_filters
        await pilot.press("a")
        await pilot.pause()
        agent_options = app.screen.query_one("#filter-options", OptionList)
        agent_prompts = [
            str(agent_options.get_option_at_index(i).prompt)
            for i in range(agent_options.option_count)
        ]
        assert agent_prompts == ["All agents", "agent-alpha", "agent-beta"]

        for key in "beta":
            await pilot.press(key)
        await pilot.press("enter")
        await _settled(pilot)

        assert any(
            call.get("repository") == "repo-2"
            and call.get("kind") == "land"
            and call.get("agent") == "agent-beta"
            for call in client.snapshot_calls
        )


@pytest.mark.asyncio
async def test_overflow_pool_column_detail_and_budget_status_are_visible_across_widths():
    snapshot = _snapshot()
    overflow_active = _row(
        "check-overflow",
        10,
        "running",
        label="overflow suite",
        pool="gcp-batch",
    )
    local_active = _row("check-local", 11, "running", label="local suite")
    waiting = _row("check-queued", 12, "queued", label="waiting suite", position=1)
    queued_cancelled = _row("check-never-ran", 13, "cancelled", label="cancelled early")
    queued_cancelled["started_at"] = None
    overflow_done = _row(
        "full-overflow-done",
        14,
        "passed",
        kind="full",
        label="completed cloud gate",
        pool="workstation",
    )
    snapshot["active"] = [overflow_active, local_active]
    snapshot["queued"] = [waiting]
    snapshot["recent"] = [overflow_done, queued_cancelled]
    snapshot["overflow_pools"] = [
        {
            "name": "gcp-batch",
            "capacities": {"jobs": 4, "cpu": 32, "memory": 137438953472},
            "allocations": {"jobs": 1, "cpu": 2, "memory": 4294967296},
            "budget": {
                "cpu_hours_per_day": 120.0,
                "used_cpu_hours": 2.0,
                "remaining_cpu_hours": 118.0,
                "rollover_utc": "00:00",
            },
            "cpu_hour_price": 0.04,
        }
    ]
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert table.max_scroll_x == 0
        assert [str(table.get_row(run_id)[4]) for run_id in (
            "check-overflow",
            "check-local",
            "check-queued",
            "full-overflow-done",
            "check-never-ran",
        )] == ["gcp-batch", "local", "—", "workstation", "—"]

        compact_overflow_line = table.render_line(table.header_height).text
        assert "gcp-…" in compact_overflow_line

        subject = _widget_text(app.query_one("#gate-subject", Static))
        assert "2 active (1 overflow)" in subject

        status_bar = _widget_text(app.query_one("#gate-status", Static))
        assert "overflow gcp-batch (jobs 1/4, cpu 2/32, budget 2.0/120 cpu-h used (~$0.08/$4.80))" in status_bar

        detail_pane = _widget_text(app.query_one("#gate-detail", Static))
        assert "pool: gcp-batch" in detail_pane
        assert "enforcement: admission-only" in detail_pane

        await pilot.press("enter")
        await pilot.pause()
        modal_text = _screen_text(app)
        assert "Pool: gcp-batch" in modal_text
        await pilot.press("escape")
        await _settled(pilot)

        await pilot.resize_terminal(100, 24)
        await _settled(pilot)
        assert table.max_scroll_x == 0
        wide_overflow_line = table.render_line(table.header_height).text
        assert "gcp-batch" in wide_overflow_line


PLACEMENT_CASES = [
    # (submitted with, allowed_runtimes, required_capabilities, rendered value)
    ("overflow allowed", None, [], "any runtime that fits"),
    ("--no-overflow", ["local"], [], "local only"),
    (
        "--runtime",
        ["local", "ssh-builder", "gcp-batch"],
        [],
        "local, ssh-builder, gcp-batch",
    ),
    (
        "--require-capability",
        None,
        ["userns", "kvm"],
        "any runtime that fits · needs: userns, kvm",
    ),
    (
        "--runtime and --require-capability",
        ["gcp-batch"],
        ["userns"],
        "gcp-batch · needs: userns",
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("width", [80, 120])
async def test_detail_and_modal_report_where_each_job_may_run(width):
    snapshot = _snapshot()
    rows = []
    for index, (_submitted, allowed, required, _rendered) in enumerate(PLACEMENT_CASES):
        row = _row(f"check-placement-{index}", 20 + index, "queued", position=index + 1)
        row["allowed_runtimes"] = allowed
        row["required_capabilities"] = required
        rows.append(row)
    snapshot["active"] = []
    snapshot["queued"] = rows
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(width, 24)) as pilot:
        await _settled(pilot)
        assert _table(app).max_scroll_x == 0
        for index, (_submitted, _allowed, _required, rendered) in enumerate(PLACEMENT_CASES):
            if index:
                await pilot.press("down")
                await _settled(pilot)
            detail_pane = _widget_text(app.query_one("#gate-detail", Static))
            assert f"check-placement-{index}" in detail_pane
            assert f"may run on: {rendered}\n" in detail_pane
            # Every line of the detail stays inside the pane.
            assert len(detail_pane.splitlines()) <= app.query_one("#gate-detail").size.height

            await pilot.press("enter")
            await pilot.pause()
            assert f"May run on: {rendered}\n" in _screen_text(app)
            await pilot.press("escape")
            await _settled(pilot)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_choices", [True, False])
async def test_pool_picker_filters_rows_and_refreshes_server(with_choices):
    snapshot = _snapshot()
    snapshot["active"] = [
        _row("remote", 1, "running", pool="cloud"), _row("local", 2, "running")
    ]
    snapshot["queued"] = [_row("waiting", 3, "queued")]
    snapshot["recent"] = [_row("done", 4, "passed", pool="cloud")]
    if with_choices:
        snapshot["available_filters"] = {"pools": ["local", "cloud", "hidden"]}
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    def visible_ids():
        table = _table(app)
        return [str(table.get_row_at(index)[3]) for index in range(table.row_count)]

    async with app.run_test(size=(120, 30)) as pilot:
        await _settled(pilot)
        await pilot.press("o")
        await pilot.pause()
        options = app.screen.query_one("#filter-options", OptionList)
        prompts = [str(options.get_option_at_index(i).prompt) for i in range(options.option_count)]
        expected = ["All pools", "cloud", "hidden", "local"] if with_choices else [
            "All pools", "cloud", "local"
        ]
        assert prompts == expected
        for key in "cloud":
            await pilot.press(key)
        await pilot.press("enter")
        await _settled(pilot)
        assert visible_ids() == ["remote", "done"]
        assert any(call.get("pool") == "cloud" for call in client.snapshot_calls)
        assert "cloud" in _widget_text(app.query_one("#gate-subject", Static))
        await pilot.press("o")
        await pilot.pause()
        for key in "local":
            await pilot.press(key)
        await pilot.press("enter")
        await _settled(pilot)
        assert visible_ids() == ["local", "waiting"]
        assert any(call.get("pool") == "local" for call in client.snapshot_calls)
        await pilot.press("o")
        await pilot.pause()
        await pilot.press("tab", "home", "enter")
        await _settled(pilot)
        assert visible_ids() == ["remote", "local", "waiting", "done"]
        assert client.snapshot_calls[-1].get("pool") is None


@pytest.mark.asyncio
async def test_tui_renders_compact_batch_detail_and_live_modal_bisect_history():
    snapshot = _snapshot()
    leader = _row(
        "land-leader01",
        10,
        "running",
        kind="land",
        label="land PR 21",
        head_sha="1" * 40,
        publication={"adapter": "github", "request": 21},
        phase="gating",
    )
    follower = _row(
        "land-follow02",
        11,
        "running",
        kind="land",
        label="land PR 22",
        head_sha="2" * 40,
        publication={"adapter": "github", "request": 22},
        phase="gating",
    )
    members = [
        {
            "position": 0,
            "run_id": "land-leader01",
            "branch": "feature/10",
            "head_sha": "1" * 40,
            "publication": {"adapter": "github", "request": 21},
            "status": "running",
            "failure_reason": None,
        },
        {
            "position": 1,
            "run_id": "land-follow02",
            "branch": "feature/11",
            "head_sha": "2" * 40,
            "publication": {"adapter": "github", "request": 22},
            "status": "running",
            "failure_reason": None,
        },
    ]
    step1_running = {
        "step": 1,
        "member_run_ids": ["land-leader01", "land-follow02"],
        "gated_member_run_ids": ["land-leader01", "land-follow02"],
        "dropped": [],
        "base_sha": "0" * 40,
        "gating_head_sha": "a" * 40,
        "started_at": "2026-08-30T12:00:10+00:00",
        "finished_at": None,
        "gate_reused_from": None,
        "gate_exit_status": None,
        "outcome": "running",
        "split": None,
        "published_sha": None,
    }
    leader["batch"] = {
        "leader_run_id": "land-leader01",
        "role": "leader",
        "target_branch": "main",
        "members": deepcopy(members),
        "steps": [deepcopy(step1_running)],
    }
    follower["batch"] = {
        "leader_run_id": "land-leader01",
        "role": "follower",
        "target_branch": "main",
        "members": deepcopy(members),
        "steps": [deepcopy(step1_running)],
    }
    snapshot["active"] = [leader, follower]
    snapshot["queued"] = []
    snapshot["recent"] = []
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert table.max_scroll_x == 0

        detail_widget = app.query_one("#gate-detail", Static)
        leader_detail = _widget_text(detail_widget)
        assert len(leader_detail.splitlines()) == 10
        assert detail_widget.size.height == 10
        assert "batch 1/2 (1 slice)" in leader_detail
        assert "batch: leader" in leader_detail
        assert "finished:" in leader_detail

        await pilot.press("down")
        await pilot.pause()
        follower_detail = _widget_text(detail_widget)
        follower_lines = follower_detail.splitlines()
        assert len(follower_lines) == 10
        assert len(follower_lines[1]) <= 78, follower_lines[1]
        assert len(follower_lines[3]) <= 78, follower_lines[3]
        assert "batch 2/2 (1 slice)" in follower_detail
        assert "batch: follower of land-leader01" in follower_detail

        # Open Enter modal on follower while batch is running and verify live refresh updates it.
        await pilot.press("enter")
        await pilot.pause()
        modal_live = _screen_text(app)
        assert "Batch & Bisect History:" in modal_live
        assert "Leader: land-leader01 · Role: follower · Target: main · Bisected: no" in modal_live
        assert "35s (live) · gate running · running" in modal_live

        # Advance snapshot to completed bisection in recent history while modal stays open.
        completed_members = [
            {**members[0], "status": "passed"},
            {**members[1], "status": "failed", "failure_reason": "gate-failed"},
        ]
        completed_steps = [
            {
                **step1_running,
                "finished_at": "2026-08-30T12:00:22+00:00",
                "gate_exit_status": 5,
                "outcome": "attributed-gate-failed",
                "attributed": [
                    {
                        "run_id": "land-follow02",
                        "units": ["tests/test_billing.py"],
                    }
                ],
                "split": None,
            },
            {
                "step": 2,
                "member_run_ids": ["land-leader01"],
                "gated_member_run_ids": ["land-leader01"],
                "dropped": [],
                "attributed": [],
                "base_sha": "0" * 40,
                "gating_head_sha": "b" * 40,
                "started_at": "2026-08-30T12:00:23+00:00",
                "finished_at": "2026-08-30T12:00:28+00:00",
                "gate_reused_from": None,
                "gate_exit_status": 0,
                "outcome": "published",
                "split": None,
                "published_sha": "c" * 40,
            },
            {
                "step": 3,
                "member_run_ids": ["land-follow02"],
                "gated_member_run_ids": [],
                "dropped": [],
                "attributed": [],
                "base_sha": "c" * 40,
                "gating_head_sha": "d" * 40,
                "started_at": "2026-08-30T12:00:29+00:00",
                "finished_at": "2026-08-30T12:00:29+00:00",
                "gate_reused_from": None,
                "gate_exit_status": None,
                "outcome": "deduced-gate-failed",
                "split": None,
                "published_sha": None,
            },
        ]
        done_leader = {
            **leader,
            "status": "passed",
            "phase": "complete",
            "gate_exit_status": 0,
            "exit_status": 0,
            "finished_at": "2026-08-30T12:00:35+00:00",
            "batch": {
                "leader_run_id": "land-leader01",
                "role": "leader",
                "target_branch": "main",
                "max_batch_size": 4,
                "members": deepcopy(completed_members),
                "steps": deepcopy(completed_steps),
            },
        }
        done_follower = {
            **follower,
            "status": "failed",
            "phase": "complete",
            "gate_exit_status": 5,
            "exit_status": 5,
            "failure_reason": "gate-failed",
            "finished_at": "2026-08-30T12:00:35+00:00",
            "batch": {
                "leader_run_id": "land-leader01",
                "role": "follower",
                "target_branch": "main",
                "max_batch_size": 4,
                "members": deepcopy(completed_members),
                "steps": deepcopy(completed_steps),
            },
        }
        next_snap = deepcopy(snapshot)
        next_snap["captured_at"] = "2026-08-30T12:01:00+00:00"
        next_snap["active"] = []
        next_snap["recent"] = [done_follower, done_leader]
        client.result = next_snap

        app.action_refresh()
        await _settled(pilot)
        modal_done = _screen_text(app)
        assert "Bisected: yes · Max batch (B): 4" in modal_done
        assert (
            "attributed-gate-failed -> evicted #22 (land-follow02) [tests/test_billing.py]"
            in modal_done
        )
        assert f"published -> {'c' * 40}" in modal_done
        assert "gate skipped (deduced) · deduced gate-failed" in modal_done

        await pilot.press("escape")
        await _settled(pilot)
        compact_after = _widget_text(detail_widget)
        compact_lines = compact_after.splitlines()
        assert len(compact_lines) == 10
        assert len(compact_lines[1]) <= 78, compact_lines[1]
        assert len(compact_lines[3]) <= 78, compact_lines[3]
        assert "batch 2/2 (3 slices, bisected)" in compact_after
        assert "batch: follower of land-leader01 (B=4)" in compact_after


@pytest.mark.asyncio
async def test_slow_periodic_refresh_waits_after_completion_and_log_uses_read_log():
    snapshot = _snapshot()
    snapshot["available_filters"] = {
        "repositories": {"repo-dict-1": "github.com/example/from-dict"},
        "agents": ["agent-7"],
        "kinds": ["check"],
        "pools": ["local"],
    }

    class SlowClient(FakeClient):
        def __init__(self) -> None:
            super().__init__(snapshot)
            self.windows: list[tuple[float, float]] = []
            self.read_log_calls: list[tuple[str, int | None]] = []

        def snapshot(self, **kwargs):
            start = time.monotonic()
            time.sleep(0.08)
            result = super().snapshot(**kwargs)
            self.windows.append((start, time.monotonic()))
            return result

        def read_log(
            self, run_id: str, *, offset: int = 0, max_bytes: int | None = None,
            growing: bool = False,
        ):
            self.read_log_calls.append((run_id, max_bytes))
            return {
                "run_id": run_id,
                "offset": offset,
                "next_offset": len("single-preflight log"),
                "text": "single-preflight log",
                "eof": True,
                "truncated": False,
            }

    client = SlowClient()
    client.result["active"][0]["log_bytes"] = len("single-preflight log")
    app = build_app(lambda: client, refresh_interval=0.05)

    async with app.run_test(size=(100, 30)) as pilot:
        deadline = time.monotonic() + 2.0
        while len(client.windows) < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert len(client.windows) >= 2
        periodic_gap = client.windows[1][0] - client.windows[0][1]
        assert periodic_gap >= 0.035, (
            f"periodic refresh chained immediately without waiting refresh_interval: "
            f"gap={periodic_gap:.4f}s windows={client.windows}"
        )

        # Broker-format dict `available_filters["repositories"]` populates the repository picker.
        await pilot.press("p")
        await pilot.pause()
        repo_options = app.screen.query_one("#filter-options", OptionList)
        repo_prompts = [
            str(repo_options.get_option_at_index(i).prompt)
            for i in range(repo_options.option_count)
        ]
        assert "github.com/example/from-dict" in repo_prompts
        await pilot.press("escape")
        await pilot.pause()

        # Pressing `l` uses `read_log` in one bounded client call rather than paging `log` with repeated preflights.
        await pilot.press("l")
        await _settled(pilot)
        assert client.read_log_calls == [("check-active", 128 * 1024)]
        assert "single-preflight log" in _screen_text(app)


async def _scroll_by_key(pilot, scroll: VerticalScroll, key: str) -> float:
    """Scroll as a reader does, and return where the view came to rest."""
    scroll.focus()
    await pilot.press(key)
    await pilot.wait_for_scheduled_animations()
    await pilot.pause()
    return scroll.scroll_y


class _LiveLog:
    """The log of the running job of a snapshot, open in the TUI."""

    run_id = "check-active"

    def __init__(self, tmp_path: Path) -> None:
        self.client = FakeClient()
        self.client.paths = queue_paths(state_dir=tmp_path)
        self.client.transcripts[self.run_id] = b""
        self.row = self.client.result["active"][0]
        self.app = build_app(lambda: self.client, refresh_interval=60)

    def write(self, output: bytes) -> None:
        self.client.transcripts[self.run_id] += output
        self.row["log_bytes"] = len(self.client.transcripts[self.run_id])

    def write_lines(self, name: str, count: int) -> None:
        self.write("".join(f"{name} {i:04d}\n" for i in range(count)).encode())

    def leases(self) -> list[Path]:
        return list((self.client.paths.state_dir / "log-readers").glob(f"{self.run_id}.*"))

    async def open(self, pilot) -> VerticalScroll:
        await _settled(pilot)
        await pilot.press("l")
        await _settled(pilot)
        return self.app.screen.query_one("#show-scroll", VerticalScroll)

    async def refresh(self, pilot) -> str:
        """Refresh as the timer does, and return the whole text of the view."""
        self.app.action_refresh()
        await _settled(pilot)
        return self.shown()

    def shown(self) -> str:
        return str(self.app.screen.query_one("#show-body", Static).content)


@pytest.mark.asyncio
async def test_open_log_subscribes_and_appends_lines_without_moving_a_reader(tmp_path):
    log = _LiveLog(tmp_path)
    log.write_lines("first line", 80)
    async with log.app.run_test(size=(100, 30)) as pilot:
        scroll = await log.open(pilot)
        assert len(log.leases()) == 1
        assert scroll.is_vertical_scroll_end
        previous_end = scroll.scroll_y
        log.write(b"line added while tailing\n")
        assert (await log.refresh(pilot)).endswith("\nline added while tailing\n")
        assert scroll.is_vertical_scroll_end
        assert scroll.scroll_y > previous_end

        # New output waits while the reader looks at earlier lines.
        place = await _scroll_by_key(pilot, scroll, "home")
        assert place == 0
        log.write(b"line added while reading\n")
        assert (await log.refresh(pilot)).endswith("\nline added while tailing\n")
        assert scroll.scroll_y == place

        await _scroll_by_key(pilot, scroll, "end")
        assert (await log.refresh(pilot)).endswith("tailing\nline added while reading\n")
        assert scroll.is_vertical_scroll_end

        await pilot.press("escape")
        await _settled(pilot)
        assert not log.leases()
        log.write(b"line added after close\n")
        read_calls = log.client.calls["log"]
        log.app.action_refresh()
        await _settled(pilot)
        assert log.client.calls["log"] == read_calls


@pytest.mark.asyncio
async def test_a_long_running_log_opens_at_its_end_and_stays_bounded(tmp_path, monkeypatch):
    from agcoord import tui

    left_out = "[earlier output not shown]\n"
    monkeypatch.setattr(tui, "_LIVE_LOG_BYTES", 2000)
    log = _LiveLog(tmp_path)
    log.write_lines("early", 1000)
    async with log.app.run_test(size=(100, 30)) as pilot:
        scroll = await log.open(pilot)
        assert scroll.is_vertical_scroll_end
        shown = log.shown()
        assert shown.startswith(f"{left_out}early ")
        assert shown.endswith("early 0999\n")
        assert "early 0000" not in shown

        def assert_holds_the_end(shown: str, end: str) -> None:
            assert shown.startswith(left_out)
            assert shown.count(left_out) == 1
            assert shown.endswith(end)
            assert len(shown.encode()) <= 2000 + len(left_out)
            assert scroll.is_vertical_scroll_end

        # A little more output than the view has room for, then more than it can hold at all.
        log.write_lines("late", 50)
        assert_holds_the_end(await log.refresh(pilot), "early 0999\n" + "".join(
            f"late {i:04d}\n" for i in range(50)))
        log.write_lines("later", 5000)
        assert_holds_the_end(await log.refresh(pilot), "later 4998\nlater 4999\n")

        # The view does not grow while the reader has scrolled up, however much is written.
        shown = log.shown()
        place = await _scroll_by_key(pilot, scroll, "pageup")
        assert not scroll.is_vertical_scroll_end
        log.write_lines("unseen", 5000)
        assert await log.refresh(pilot) == shown
        assert scroll.scroll_y == place
        await _scroll_by_key(pilot, scroll, "end")
        assert_holds_the_end(await log.refresh(pilot), "unseen 4999\n")

        # The end of a line that is longer than the view is still shown.
        log.write(b"." * 5000 + b"done")
        assert_holds_the_end(await log.refresh(pilot), "....done")


@pytest.mark.asyncio
async def test_a_log_whose_bytes_are_not_text_opens_bounded_too(tmp_path, monkeypatch):
    from agcoord import tui

    monkeypatch.setattr(tui, "_LIVE_LOG_BYTES", 2000)
    log = _LiveLog(tmp_path)
    # Each of these bytes is shown as a character that takes three.
    log.write(b"\xff" * 1900 + b"\n")
    async with log.app.run_test(size=(100, 30)) as pilot:
        await log.open(pilot)
        assert log.shown().endswith("\ufffd\n")
        assert len(log.shown().encode()) <= 2000 + len("[earlier output not shown]\n")


@pytest.mark.asyncio
async def test_an_open_log_shows_the_last_output_of_a_job_that_left_the_list(tmp_path):
    log = _LiveLog(tmp_path)
    log.write_lines("line", 5)
    async with log.app.run_test(size=(100, 30)) as pilot:
        scroll = await log.open(pilot)
        body = log.app.screen.query_one("#show-body", Static)
        assert body.region.y == scroll.region.y, "a short log does not begin at the top"

        # The job finishes, and newer jobs take its place in the list, before the next refresh.
        log.write(b"the job's last line\n")
        log.client.result["active"].remove(log.row)
        log.client.unlisted[log.run_id] = {**log.row, "status": "passed", "exit_status": 0}
        assert (await log.refresh(pilot)).endswith("line 0004\nthe job's last line\n")
        assert not log.leases(), "the log of a finished job kept its subscription"

        # Nothing more can arrive, so later refreshes ask for nothing.
        calls = (log.client.calls["status"], log.client.calls["log"])
        await log.refresh(pilot)
        assert (log.client.calls["status"], log.client.calls["log"]) == calls


@pytest.mark.asyncio
async def test_a_job_that_ends_while_its_reader_has_scrolled_up_is_asked_for_once(tmp_path):
    log = _LiveLog(tmp_path)
    log.write_lines("line", 80)
    async with log.app.run_test(size=(100, 30)) as pilot:
        scroll = await log.open(pilot)
        await _scroll_by_key(pilot, scroll, "home")
        log.write(b"the job's last line\n")
        log.client.result["active"].remove(log.row)
        log.client.unlisted[log.run_id] = {**log.row, "status": "passed", "exit_status": 0}
        reads = log.client.calls["log"]
        for _ in range(3):
            assert (await log.refresh(pilot)).endswith("line 0079\n")
        assert log.client.calls["status"] == 1
        assert log.client.calls["log"] == reads
        assert not log.leases()

        await _scroll_by_key(pilot, scroll, "end")
        assert (await log.refresh(pilot)).endswith("line 0079\nthe job's last line\n")
        assert log.client.calls["status"] == 1


@pytest.mark.asyncio
async def test_an_open_log_waits_for_the_rest_of_a_character(tmp_path):
    log = _LiveLog(tmp_path)
    log.write(b"price \xe2")
    async with log.app.run_test(size=(100, 30)) as pilot:
        await log.open(pilot)
        assert log.shown() == "price "
        reads = log.client.calls["log"]
        for _ in range(3):
            assert await log.refresh(pilot) == "price "
        assert log.client.calls["log"] == reads, "a log that did not grow was read again"
        log.write(b"\x82")
        assert await log.refresh(pilot) == "price "
        log.write(b"\xac 5\n")
        assert await log.refresh(pilot) == "price \u20ac 5\n"

        # Once the job has finished, no later byte can complete a character.
        log.write(b"cut \xe2\x82")
        assert await log.refresh(pilot) == "price \u20ac 5\ncut "
        log.row["status"] = "failed"
        assert await log.refresh(pilot) == "price \u20ac 5\ncut \ufffd"


def _utilization_snapshot() -> dict[str, object]:
    """A machine with one unavailable pool, one pool out of budget, and queued claims."""
    snapshot = _snapshot()
    snapshot["captured_at"] = "2026-08-30T20:48:00+00:00"
    snapshot["capacities"] = {
        "jobs": 4,
        "cpu": 8,
        "memory": 24 * 2**30,
        "tmpfs_inodes": 524288,
    }
    snapshot["allocations"] = {"jobs": 1, "cpu": 7, "memory": 4 * 2**30, "tmpfs_inodes": 0}
    snapshot["waiting"] = {"jobs": 2, "cpu": 6, "memory": 16 * 2**30, "tmpfs_inodes": 0}
    snapshot["local_runtime"] = {"privileged": False, "capabilities": ["docker"]}
    snapshot["active"] = [
        _row("check-local", 1, "running", label="local suite"),
        _row("check-cloud", 2, "running", label="cloud suite", pool="gcp-batch"),
    ]
    snapshot["overflow_pools"] = [
        {
            "name": "gcp-batch",
            "capacities": {"jobs": 4, "cpu": 32},
            "allocations": {"jobs": 1, "cpu": 16},
            "waiting": {"jobs": 1, "cpu": 4},
            "max_claim": {"cpu": 16},
            "wait_threshold": 60,
            "max_start_wait": 900,
            "max_runtime": 3600,
            "capabilities": ["userns"],
            "privileged": True,
            "available": False,
            "unavailable_since": "2026-08-30T20:40:00.000Z",
            # No probe is let through while check-cloud still runs in the pool.
            "probe_at": None,
            "probe_run_id": None,
            "last_error": "quota exceeded in the pool's region",
            "consecutive_prestart_failures": 3,
            "failure_threshold": 3,
            "probe_after": 900,
            "capacity_backoff": None,
            "consecutive_start_wait_timeouts": 0,
            "budget": {
                "cpu_hours_per_day": 120.0,
                "used_cpu_hours": 41.5,
                "remaining_cpu_hours": 78.5,
                "reserved_cpu_hours": 20.0,
                "rollover_utc": "00:00",
            },
            "cpu_hour_price": 0.04,
        },
        {
            "name": "lan-box",
            "capacities": {"jobs": 2, "cpu": 32},
            "allocations": {"jobs": 0, "cpu": 0},
            "waiting": {"jobs": 1, "cpu": 4},
            "max_claim": {},
            "wait_threshold": 0,
            "max_start_wait": 900,
            "max_runtime": 3600,
            "capabilities": [],
            "privileged": False,
            "available": True,
            "unavailable_since": None,
            "probe_at": None,
            "probe_run_id": None,
            "last_error": None,
            "consecutive_prestart_failures": 0,
            "failure_threshold": 3,
            "probe_after": 900,
            "capacity_backoff": None,
            "consecutive_start_wait_timeouts": 0,
            # A one-CPU job reserves 1.25 CPU-hours here, more than the 0.1 left.
            "budget": {
                "cpu_hours_per_day": 10.0,
                "used_cpu_hours": 9.9,
                "remaining_cpu_hours": 0.1,
                "reserved_cpu_hours": 0.0,
                "rollover_utc": "08:30",
            },
            "cpu_hour_price": None,
        },
    ]
    return snapshot


def _utilization(app) -> DataTable:
    return app.query_one("#utilization", DataTable)


def _utilization_cells(app) -> list[list[str]]:
    table = _utilization(app)
    return [
        [str(cell) for cell in table.get_row_at(index)]
        for index in range(table.row_count)
    ]


def _utilization_lines(app) -> list[str]:
    return [" ".join(cell for cell in row if cell) for row in _utilization_cells(app)]


def _meter(bar: str, percent: int) -> str:
    return f"{bar}{percent:>4d}%"


@pytest.mark.asyncio
async def test_jobs_stay_the_default_view_and_u_or_tab_switches_to_utilization():
    client = FakeClient(_utilization_snapshot())
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        jobs = app.query_one("#gates", DataTable)
        utilization = _utilization(app)
        assert jobs.display and jobs.has_focus
        assert not utilization.display
        assert "active" in _widget_text(app.query_one("#gate-subject", Static))

        await pilot.press("u")
        await _settled(pilot)
        assert utilization.display and utilization.has_focus
        assert not jobs.display
        assert _headers(utilization) == [
            "RUNTIME",
            "STATUS",
            "RESOURCE",
            "USED",
            "CAP",
            "%USED",
            "FREE",
            "WAITING",
        ]
        subject = _widget_text(app.query_one("#gate-subject", Static))
        assert "utilization · 3 runtimes · 1 no budget · 1 unavailable" in subject

        # Job actions belong to the jobs view: they neither read a log nor open a picker.
        await pilot.press("l")
        await pilot.press("k")
        await _settled(pilot)
        assert client.calls["log"] == 0
        assert not app.screen.query("#filter-picker")

        await pilot.press("tab")
        await _settled(pilot)
        assert jobs.display and jobs.has_focus and not utilization.display
        assert "active" in _widget_text(app.query_one("#gate-subject", Static))
        assert "check-local" in _widget_text(app.query_one("#gate-detail", Static))

        await pilot.press("tab")
        await _settled(pilot)
        assert utilization.display and utilization.has_focus

        # Tab inside a filter picker still moves from the search field to the choices.
        await pilot.press("u")
        await pilot.press("k")
        await _settled(pilot)
        await pilot.press("tab")
        await pilot.pause()
        assert app.screen.query_one("#filter-options", OptionList).has_focus
        assert jobs.display


@pytest.mark.asyncio
async def test_utilization_rows_show_unavailable_pool_exhausted_budget_and_queued_claims():
    app = build_app(lambda: FakeClient(_utilization_snapshot()), refresh_interval=60)

    # Thirteen rows in a 24-line terminal need the vertical scrollbar as well.
    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        assert table.show_vertical_scrollbar
        assert not table.show_horizontal_scrollbar
        assert table.max_scroll_x == 0

        assert _utilization_cells(app) == [
            # RUNTIME, STATUS, RESOURCE, USED, CAP, %USED, FREE, WAITING
            ["local", "OK", "jobs", "1", "4", _meter("█░░░", 25), "3", "2"],
            ["local", "OK", "cpu", "7", "8", _meter("████", 88), "1", "6"],
            ["local", "OK", "memory", "4.0G", "24.0G", _meter("█░░░", 17), "20.0G", "16.0G"],
            ["local", "OK", "tmpfs_inodes", "0", "524k", _meter("░░░░", 0), "524k", "0"],
            ["gcp-batch", "UNAVAILABLE", "jobs", "1", "4", _meter("█░░░", 25), "3", "1"],
            ["gcp-batch", "UNAVAILABLE", "cpu", "16", "32", _meter("██░░", 50), "16", "4"],
            ["gcp-batch", "RESETS 3h12m", "cpu-h", "41.5", "120.0", _meter("█░░░", 35), "78.5", "—"],
            ["gcp-batch", "", "reserved", "20.0", "120.0", _meter("█░░░", 17), "—", "—"],
            ["gcp-batch", "", "cost $", "1.66", "4.80", _meter("█░░░", 35), "3.14", "—"],
            ["lan-box", "NO BUDGET", "jobs", "0", "2", _meter("░░░░", 0), "2", "1"],
            ["lan-box", "NO BUDGET", "cpu", "0", "32", _meter("░░░░", 0), "32", "4"],
            ["lan-box", "RESETS 11h42m", "cpu-h", "9.9", "10.0", _meter("████", 99), "0.1", "—"],
            ["lan-box", "", "reserved", "0.0", "10.0", _meter("░░░░", 0), "—", "—"],
        ]

        # Every column keeps a gutter at 80 columns, and a long value ends in an ellipsis.
        first = table.render_line(table.header_height).text
        assert re.search(r"\blocal +OK +jobs +1 +4 +█░░░ +25% +3 +2\b", first), first
        inodes = table.render_line(table.header_height + 3).text
        assert "tmpfs_i…" in inodes

        # A fuller resource is painted in a warning colour, an emptier one is not.
        cpu_meter = table.get_row("local/resource:cpu")[5]
        jobs_meter = table.get_row("local/resource:jobs")[5]
        assert any("yellow" in str(span.style) for span in cpu_meter.spans)
        assert not any("yellow" in str(span.style) for span in jobs_meter.spans)
        full_meter = table.get_row("lan-box/budget:cpu-hours")[5]
        assert any("red" in str(span.style) for span in full_meter.spans)

        table.move_cursor(row=5)
        await pilot.pause()
        assert "runtime gcp-batch" in _widget_text(app.query_one("#gate-rule", Static))
        pane = _widget_text(app.query_one("#gate-detail", Static))
        assert "gcp-batch · overflow pool · UNAVAILABLE\n" in pane
        assert "waiting: jobs=1, cpu=4" in pane
        assert "max claim: cpu=16 · start wait: 15m00s · runtime: 1h00m" in pane
        assert "open since 2026-08-30T20:40:00.000Z" in pane
        assert "next probe after the jobs running here end" in pane
        assert "running: check-cloud" in pane

        await pilot.press("enter")
        await pilot.pause()
        modal = _screen_text(app)
        assert "Runtime: gcp-batch (overflow pool)" in modal
        assert 'Capacities: {"cpu": 32, "jobs": 4}' in modal
        assert 'Max claim: {"cpu": 16}' in modal
        assert "Max start wait: 15m00s" in modal
        assert "Max runtime: 1h00m" in modal
        assert "Capabilities: userns" in modal
        assert "3 pre-start failures in a row (threshold 3)" in modal
        assert "last error: quota exceeded in the pool's region" in modal
        assert (
            "Budget: 41.5 of 120.0 CPU-hours used (35%), 20.0 of them reserved by live "
            "jobs (17%), 78.5 left (65%) · est. cost $1.66 of $4.80 · resets in 3h12m "
            "at 00:00 UTC"
        ) in modal
        assert "Running here (1):" in modal
        assert "check-cloud · check · cloud suite" in modal
        assert "check-local" not in modal
        await pilot.press("escape")
        await _settled(pilot)

        table.move_cursor(row=0)
        await pilot.press("enter")
        await pilot.pause()
        local_modal = _screen_text(app)
        assert "Runtime: local (this machine)" in local_modal
        assert "Capabilities: docker" in local_modal
        assert "check-local · check · local suite" in local_modal
        assert "check-cloud" not in local_modal
        await pilot.press("escape")
        await _settled(pilot)

        # More width shows whole names; a pool with running jobs promises no probe time.
        await pilot.resize_terminal(110, 24)
        await _settled(pilot)
        assert table.max_scroll_x == 0
        wide = table.render_line(table.header_height + 4).text
        assert re.search(r"\bgcp-batch +UNAVAILABLE +jobs\b", wide), wide
        assert "tmpfs_inodes" in table.render_line(table.header_height + 3).text


def _large_utilization_snapshot() -> dict[str, object]:
    """Amounts at and beyond every magnitude the number columns abbreviate."""
    snapshot = _utilization_snapshot()
    gib = 2**30
    snapshot["capacities"] = {
        "jobs": 200000,
        "cpu": 99999,
        "memory": 20480 * gib,
        "storage": 1056 * gib,
    }
    snapshot["allocations"] = {
        "jobs": 123456,
        "cpu": 12345.6,
        "memory": 10240 * gib,
        "storage": 1023.5 * gib,
    }
    snapshot["waiting"] = {
        "jobs": 100000,
        "cpu": 1234567,
        "memory": 10000 * gib,
        "storage": 0,
    }
    pool = snapshot["overflow_pools"][0]
    pool["capacities"] = {"jobs": 4, "cpu": 32}
    pool["budget"] = {
        "cpu_hours_per_day": 123456.5,
        "used_cpu_hours": 1000.0,
        "remaining_cpu_hours": 122456.5,
        "reserved_cpu_hours": 99999.9,
        "rollover_utc": "00:00",
    }
    pool["cpu_hour_price"] = 2.5
    snapshot["overflow_pools"] = [pool]
    return snapshot


# USED, CAP, FREE, WAITING as shown for each row of _large_utilization_snapshot().
_LARGE_UTILIZATION_NUMBERS = [
    ["123k", "200k", "76544", "100k"],
    ["12346", "99999", "87653", "1235k"],
    ["10.0T", "20.0T", "10.0T", "9.8T"],
    ["1024G", "1056G", "32.5G", "0"],
    ["1", "4", "3", "1"],
    ["16", "32", "16", "4"],
    ["1000", "123k", "122k", "—"],
    ["100k", "123k", "—", "—"],
    ["2500", "309k", "306k", "—"],
]


def _words(line: str) -> list[tuple[str, int, int]]:
    return [(match.group(), match.start(), match.end()) for match in re.finditer(r"\S+", line)]


def _number_columns(table: DataTable, row: int) -> list[tuple[str, int, int, int]]:
    """Each number of a rendered row with its start, its end, and its header's end."""
    header = _words(table.render_line(0).text)
    assert [word for word, _start, _end in header[-5:]] == [
        "USED", "CAP", "%USED", "FREE", "WAITING",
    ]
    words = _words(table.render_line(table.header_height + row).text)
    # A row ends: USED, CAP, the bar, its percentage, FREE, WAITING.
    return [
        (*words[cell], header[label][2])
        for cell, label in ((-6, -5), (-5, -4), (-2, -2), (-1, -1))
    ]


def _assert_numbers_whole_right_aligned_and_separated(
    table: DataTable, expected: list[list[str]], *, gutter: int
) -> None:
    assert table.row_count == len(expected)
    for row, numbers in enumerate(expected):
        line = table.render_line(table.header_height + row).text
        shown = _number_columns(table, row)
        assert [text for text, _start, _end, _edge in shown] == numbers, line
        for index, (text, start, end, edge) in enumerate(shown):
            assert end == edge, (text, line)
            assert line[start - gutter : start] == " " * gutter, (text, line)
            if index < 3:
                assert line[end : end + 2] == "  ", (text, line)


@pytest.mark.asyncio
@pytest.mark.parametrize(("width", "gutter"), [(80, 2), (120, 4), (200, 4)])
async def test_utilization_shows_large_numbers_whole_right_aligned_and_apart(width, gutter):
    app = build_app(lambda: FakeClient(_large_utilization_snapshot()), refresh_interval=60)

    async with app.run_test(size=(width, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        assert table.max_scroll_x == 0
        assert not table.show_horizontal_scrollbar
        _assert_numbers_whole_right_aligned_and_separated(
            table, _LARGE_UTILIZATION_NUMBERS, gutter=gutter
        )


# The share of its capacity each row of _utilization_snapshot uses, as a percentage, and the
# cells of a 4-, 14- and 20-cell bar that share fills.
_UTILIZATION_METERS = [
    # percent, filled of 4, of 14, of 20
    (25, 1, 4, 5),  # local jobs 1/4
    (88, 4, 12, 18),  # local cpu 7/8
    (17, 1, 2, 3),  # local memory 4/24
    (0, 0, 0, 0),  # local tmpfs_inodes
    (25, 1, 4, 5),  # gcp-batch jobs 1/4
    (50, 2, 7, 10),  # gcp-batch cpu 16/32
    (35, 1, 5, 7),  # gcp-batch cpu-h 41.5/120
    (17, 1, 2, 3),  # gcp-batch reserved 20/120
    (35, 1, 5, 7),  # gcp-batch cost
    (0, 0, 0, 0),  # lan-box jobs
    (0, 0, 0, 0),  # lan-box cpu
    (99, 4, 14, 20),  # lan-box cpu-h 9.9/10
    (0, 0, 0, 0),  # lan-box reserved
]
_METER_CELLS_AT = {80: 4, 120: 14, 200: 20}


def _assert_meters(table: DataTable, width: int) -> None:
    cells = _METER_CELLS_AT[width]
    column = {4: 1, 14: 2, 20: 3}[cells]
    assert table.max_scroll_x == 0
    assert not table.show_horizontal_scrollbar
    assert table.row_count == len(_UTILIZATION_METERS)
    for row, meter in enumerate(_UTILIZATION_METERS):
        percent, filled = meter[0], meter[column]
        line = table.render_line(table.header_height + row).text
        bars = re.findall(r"[█░]+", line)
        assert bars == ["█" * filled + "░" * (cells - filled)], (width, line)
        # The percentage is whole, directly after the bar, and nothing in the row is cut.
        assert re.search(rf"[█░] *(?<!\d){percent}% ", line), (width, line)
        # A row ends: USED, CAP, the bar, its percentage, FREE, WAITING.
        assert "…" not in "".join(line.split()[-6:]), (width, line)


@pytest.mark.asyncio
@pytest.mark.parametrize("width", [80, 120, 200])
async def test_utilization_bar_grows_with_the_terminal_and_fills_to_its_percentage(width):
    app = build_app(lambda: FakeClient(_utilization_snapshot()), refresh_interval=60)

    async with app.run_test(size=(width, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        _assert_meters(_utilization(app), width)


@pytest.mark.asyncio
async def test_utilization_bar_is_redrawn_at_its_new_length_when_the_terminal_is_resized():
    app = build_app(lambda: FakeClient(_utilization_snapshot()), refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        for width in (80, 200, 120, 80):
            await pilot.resize_terminal(width, 24)
            await _settled(pilot)
            _assert_meters(table, width)


@pytest.mark.asyncio
async def test_utilization_never_cuts_an_amount_of_any_magnitude():
    snapshot = _utilization_snapshot()
    snapshot["overflow_pools"] = []
    amounts = [
        mantissa * 10**exponent
        for exponent in range(-2, 31, 2)
        for mantissa in (1, 9.9995, 12345.678)
    ]
    snapshot["resource_bindings"] = {
        f"bytes{index}": {"unit": "bytes"} for index in range(len(amounts))
    }
    snapshot["capacities"] = {
        f"{kind}{index}": amount * 3
        for index, amount in enumerate(amounts)
        for kind in ("count", "bytes")
    }
    snapshot["allocations"] = {
        f"{kind}{index}": amount
        for index, amount in enumerate(amounts)
        for kind in ("count", "bytes")
    }
    snapshot["waiting"] = dict(snapshot["allocations"])
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(80, 2 * len(amounts) + 12)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        assert table.max_scroll_x == 0
        assert table.row_count == 2 * len(amounts)
        for row in range(table.row_count):
            line = table.render_line(table.header_height + row).text
            for text, start, end, edge in _number_columns(table, row):
                assert "…" not in text and re.search(r"\d", text), line
                assert end == edge and line[start - 2 : start] == "  ", (text, line)


@pytest.mark.asyncio
async def test_utilization_number_columns_widen_before_status_does():
    app = build_app(lambda: FakeClient(_large_utilization_snapshot()), refresh_interval=60)

    def header(table: DataTable) -> dict[str, tuple[int, int]]:
        return {word: (start, end) for word, start, end in _words(table.render_line(0).text)}

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        compact = header(table)
        compact_status = compact["RESOURCE"][0] - compact["STATUS"][0]
        compact_number = compact["CAP"][1] - compact["USED"][1]

        # Spare width first shows whole names, then spreads the numbers; STATUS waits.
        await pilot.resize_terminal(98, 24)
        await _settled(pilot)
        middle = header(table)
        assert table.max_scroll_x == 0
        assert "gcp-batch" in table.render_line(table.header_height + 4).text
        assert middle["CAP"][1] - middle["USED"][1] == compact_number + 2
        assert middle["WAITING"][1] - middle["FREE"][1] >= compact_number + 2
        assert middle["RESOURCE"][0] - middle["STATUS"][0] == compact_status

        await pilot.resize_terminal(120, 24)
        await _settled(pilot)
        wide = header(table)
        assert table.max_scroll_x == 0
        assert wide["CAP"][1] - wide["USED"][1] == compact_number + 2
        assert wide["RESOURCE"][0] - wide["STATUS"][0] > compact_status


@pytest.mark.asyncio
async def test_utilization_refresh_keeps_selection_viewport_and_open_runtime_detail():
    snapshot = _utilization_snapshot()
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(80, 20)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        table.move_cursor(row=5)
        table.scroll_to(
            y=min(4, table.max_scroll_y), animate=False, force=True, immediate=True
        )
        await pilot.pause()
        before = (table.scroll_x, table.scroll_y)
        assert before[1] > 0
        offsets: list[tuple[float, float]] = []
        app.watch(table, "scroll_y", lambda old, new: offsets.append((old, new)), init=False)

        changed = deepcopy(snapshot)
        changed["captured_at"] = "2026-08-30T20:49:00+00:00"
        changed["overflow_pools"][0]["allocations"]["cpu"] = 30
        changed["overflow_pools"][0]["waiting"]["cpu"] = 12
        client.result = changed
        await pilot.press("r")
        await _settled(pilot)

        assert offsets == []
        assert (table.scroll_x, table.scroll_y) == before
        assert table.cursor_row == 5
        assert _utilization_cells(app)[5] == [
            "gcp-batch", "UNAVAILABLE", "cpu", "30", "32", _meter("████", 94), "2", "12",
        ]
        assert "RESETS 3h11m" in _utilization_lines(app)[6]

        # The open runtime detail follows later snapshots, as the job detail does.
        await pilot.press("enter")
        await pilot.pause()
        assert 'In use: {"cpu": 30, "jobs": 1}' in _screen_text(app)
        later = deepcopy(changed)
        later["overflow_pools"][0]["allocations"]["cpu"] = 8
        client.result = later
        app.action_refresh()
        await _settled(pilot)
        assert 'In use: {"cpu": 8, "jobs": 1}' in _screen_text(app)
        await pilot.press("escape")
        await _settled(pilot)

        # A pool that leaves the configuration takes its rows; the selection survives.
        removed = deepcopy(later)
        removed["overflow_pools"] = removed["overflow_pools"][:1]
        client.result = removed
        await pilot.press("r")
        await _settled(pilot)
        assert table.row_count == 9
        assert table.cursor_row == 5
        assert _utilization_cells(app)[5][:3] == ["gcp-batch", "UNAVAILABLE", "cpu"]

        # Switching views and back returns to the same selected row.
        await pilot.press("u")
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        assert table.cursor_row == 5


@pytest.mark.asyncio
async def test_utilization_marks_draining_probing_and_backing_off_runtimes():
    snapshot = _utilization_snapshot()
    snapshot["overflow_pools"][0]["probe_run_id"] = "check-probe"
    snapshot["overflow_pools"][1]["budget"]["remaining_cpu_hours"] = 5.0
    snapshot["overflow_pools"][1]["budget"]["used_cpu_hours"] = 5.0
    snapshot["overflow_pools"][1]["capacity_backoff"] = {
        "reason": "overflow-start-wait-exceeded",
        "until": "2026-08-30T21:10:00.000Z",
    }
    client = FakeClient(snapshot)
    app = build_app(lambda: client, refresh_interval=60)

    async with app.run_test(size=(110, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        lines = _utilization_lines(app)
        assert lines[4].startswith("gcp-batch UNAVAILABLE probing jobs")
        assert lines[9].startswith("lan-box BACKOFF til 21:10:00Z jobs")

        draining = deepcopy(snapshot)
        draining["maintenance"] = {
            "state": "draining",
            "drain_id": "drain-0123456789ab",
            "reason": "native host upgrade",
            "started_at": "2026-08-30T20:47:00+00:00",
            "protocol": NATIVE_PROTOCOL,
            "live": 2,
            "broker_pid": 4001,
        }
        client.result = draining
        await pilot.press("r")
        await _settled(pilot)
        lines = _utilization_lines(app)
        assert lines[0].startswith("local DRAINING jobs")
        assert lines[4].startswith("gcp-batch DRAINING jobs")
        assert lines[9].startswith("lan-box DRAINING jobs")
        assert "3 draining" in _widget_text(app.query_one("#gate-subject", Static))


@pytest.mark.asyncio
async def test_utilization_shows_local_capacity_when_no_pool_or_waiting_claims_are_reported():
    # The default fixture has no overflow pool and no waiting claims in its snapshot.
    app = build_app(lambda: FakeClient(_snapshot()), refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        assert _utilization_cells(app) == [
            ["local", "OK", "jobs", "1", "2", _meter("██░░", 50), "1", "—"],
            ["local", "OK", "cpu", "1", "4", _meter("█░░░", 25), "3", "—"],
            ["local", "OK", "browser", "1", "1", _meter("████", 100), "0", "—"],
        ]
        assert "utilization · 1 runtime ·" in _widget_text(
            app.query_one("#gate-subject", Static)
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("probe", "status", "detail"),
    [
        # The cooldown ends after the snapshot was captured at 20:48:00.
        (
            {"probe_at": "2026-08-30T20:55:00.000Z"},
            "UNAVAILABLE til 20:55:00Z",
            "next probe at 2026-08-30T20:55:00.000Z",
        ),
        # The cooldown is over and no queued job could probe the pool yet.
        (
            {"probe_at": "2026-08-30T20:45:00.000Z"},
            "UNAVAILABLE probe due",
            "probe due since 2026-08-30T20:45:00.000Z, with the next job this pool can take",
        ),
        # A broker that predates the field reports no probe time at all.
        ({}, "UNAVAILABLE", "next probe time not reported"),
    ],
)
async def test_utilization_says_when_an_idle_unavailable_pool_is_probed_next(
    probe, status, detail
):
    snapshot = _utilization_snapshot()
    snapshot["active"] = snapshot["active"][:1]
    pool = snapshot["overflow_pools"][0]
    pool["allocations"] = {"jobs": 0, "cpu": 0}
    del pool["probe_at"]
    pool.update(probe)
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(110, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u")
        await _settled(pilot)
        table = _utilization(app)
        assert _utilization_cells(app)[4][:3] == ["gcp-batch", status, "jobs"]
        table.move_cursor(row=4)
        await pilot.pause()
        pane = _widget_text(app.query_one("#gate-detail", Static))
        assert f"gcp-batch · overflow pool · {status}\n" in pane
        assert detail in pane


@pytest.mark.asyncio
async def test_utilization_header_does_not_count_jobs_the_jobs_filter_hides():
    snapshot = _utilization_snapshot()
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)

    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        assert "1 queued" in _widget_text(app.query_one("#gate-subject", Static))
        await pilot.press("u")
        await _settled(pilot)
        # WAITING covers every queued job, so the header quotes no filtered job count.
        assert "queued" not in _widget_text(app.query_one("#gate-subject", Static))



@pytest.mark.asyncio
async def test_waiting_land_shows_why_it_was_not_batched():
    row = _row("land-waiting", 1, "queued", kind="land", position=1)
    row["not_batched"] = "gate environment differs (PATH, PWD)"
    snapshot = dict(_snapshot(), active=[], queued=[row], recent=[])
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)
    async with app.run_test(size=(100, 32)) as pilot:
        await _settled(pilot)
        detail = _widget_text(app.query_one("#gate-detail", Static))
        assert "not batched: gate environment differs (PATH, PWD)" in detail
        assert len(detail.splitlines()) <= app.query_one("#gate-detail").size.height
        await pilot.press("enter")
        await pilot.pause()
        assert "Not batched: gate environment differs (PATH, PWD)" in _screen_text(app)


@pytest.mark.asyncio
async def test_job_modal_displays_the_prior_memory_limit_hit_receipt():
    snapshot = _snapshot()
    row = snapshot["active"][0]
    row.update(memory_retry=True, memory_retry_receipt={
        "requested": {"memory": 2147483648}, "applied": {"memory": 2147483648},
        "peak": {"memory": 2147483648},
        "events": [{"resource": "memory", "code": "memory-max-hit", "status": "recorded"}],
    })
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)
    async with app.run_test(size=(120, 50)) as pilot:
        await _settled(pilot)
        await pilot.press("enter")
        await _settled(pilot)
        shown = _screen_text(app)
        assert "Memory retry: yes" in shown
        assert "Memory retry receipt:" in shown
        assert '"code": "memory-max-hit"' in shown
        assert '"peak": {"memory": 2147483648}' in shown


@pytest.mark.asyncio
async def test_promoted_queued_job_is_marked_and_keeps_the_brokers_order():
    promoted = _row("check-urgent", 5, "queued", position=1)
    promoted["promoted_at"] = "2026-08-30T12:00:40.000Z"
    ordinary = _row("check-older", 2, "queued", position=2)
    ordinary["promoted_at"] = None
    # A broker of an earlier release reports no promotion at all.
    legacy = _row("check-legacy", 3, "queued", position=3)
    finished = _row("check-finished", 1, "passed")
    finished["promoted_at"] = "2026-08-30T11:00:00.000Z"
    snapshot = dict(
        _snapshot(), active=[], queued=[promoted, ordinary, legacy], recent=[finished]
    )
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)
    async with app.run_test(size=(100, 60)) as pilot:
        await _settled(pilot)
        table = _table(app)
        assert [(str(row.key.value), str(table.get_row(row.key)[0]))
                for row in table.ordered_rows] == [
            ("check-urgent", "queued ↑"),
            ("check-older", "queued"),
            ("check-legacy", "queued"),
            ("check-finished", "passed"),
        ]
        # The mark is not cut off by the fixed-width STATE column.
        assert table.ordered_columns[0].width >= len("queued ↑")
        detail = _widget_text(app.query_one("#gate-detail", Static))
        assert "promoted: 2026-08-30T12:00:40.000Z" in detail
        assert len(detail.splitlines()) <= app.query_one("#gate-detail").size.height
        await pilot.press("enter")
        await pilot.pause()
        assert "Promoted: 2026-08-30T12:00:40.000Z" in _screen_text(app)


@pytest.mark.asyncio
async def test_a_running_job_without_output_is_marked_and_its_details_say_for_how_long():
    silent = _row("check-silent", 1, "running")
    silent.update(output_age_seconds=29_100, max_runtime=36_000)
    talking = _row("check-talking", 2, "running")
    talking.update(output_age_seconds=599, max_runtime=3600)
    # A broker of an earlier release reports neither.
    legacy = _row("check-legacy", 3, "running")
    snapshot = dict(_snapshot(), active=[silent, talking, legacy], queued=[], recent=[])
    app = build_app(lambda: FakeClient(snapshot), refresh_interval=60)
    async with app.run_test(size=(100, 60)) as pilot:
        await _settled(pilot)
        table = _table(app)
        cells = {str(row.key.value): table.get_row(row.key)[0] for row in table.ordered_rows}
        assert {key: str(cell) for key, cell in cells.items()} == {
            "check-silent": "running !",
            "check-talking": "running",
            "check-legacy": "running",
        }
        assert cells["check-silent"].style != cells["check-talking"].style
        # The mark is not cut off by the fixed-width STATE column.
        assert table.ordered_columns[0].width >= len("running !")
        detail = _widget_text(app.query_one("#gate-detail", Static))
        assert "no output for 8h 05m" in detail
        assert "max runtime: 10h" in detail
        assert len(detail.splitlines()) <= app.query_one("#gate-detail").size.height
        await pilot.press("enter")
        await pilot.pause()
        shown = _screen_text(app)
        assert "Status: running · no output for 8h 05m" in shown
        assert "Max runtime: 10h" in shown


def _recorded_allocations() -> dict:
    end = datetime(2026, 8, 30, 20, 48, tzinfo=timezone.utc)
    samples = []
    for at in range(0, 301):
        if 60 <= at < 120:
            continue
        used = 0 if at < 60 else 4 if at < 180 else 8 if at < 240 else 6 if at < 300 else 4
        samples.append(
            {
                "captured_at": (end - timedelta(seconds=300 - at)).isoformat(),
                "runtimes": {
                    "local": {"capacities": {"cpu": 8}, "allocations": {"cpu": used}},
                    "gcp-batch": {"capacities": {"cpu": 32}, "allocations": {"cpu": 16}},
                },
            }
        )
    return {
        "captured_at": end.isoformat(),
        "window_seconds": 300,
        "interval_seconds": 1,
        "retention_seconds": 900,
        "state": "recorded",
        "incident": None,
        "samples": samples,
    }


@pytest.mark.asyncio
async def test_allocation_history_uses_broker_records_and_keeps_navigation_at_both_widths():
    client = FakeClient(_utilization_snapshot())
    client.history = _recorded_allocations()
    before = deepcopy(client.history)
    app = build_app(lambda: client, refresh_interval=3600)
    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        graph = app.query_one("#allocation-history", Static)
        assert not graph.display
        assert client.calls["allocation_history"] == 0
        await pilot.press("r")
        await _settled(pilot)
        assert client.calls["allocation_history"] == 0
        await pilot.press("u", "down")
        await _settled(pilot)
        assert graph.display
        text = _widget_text(graph)
        lines = text.splitlines()
        assert len(lines) == 7
        assert "local / cpu" in lines[0]
        assert "?" not in text
        assert lines[1].startswith("100% ┼") and "⠉" in lines[1][6:]
        assert lines[2].startswith("     │")
        assert lines[3].startswith(" 50% ┼") and "⠉" in lines[3][6:]
        assert lines[4].startswith("  0% ┼") and "⣀" in lines[4][6:]
        assert lines[5].startswith("     └") and "┴" in lines[5][6:]
        assert "20:43:00Z" in lines[6] and "20:48:00Z" in lines[6]
        # Unobserved 60..120s window breaks the Braille curve instead of interpolating.
        assert all(lines[row][6 + 20] == " " for row in (1, 2, 3, 4))
        assert _utilization(app).size.height >= 7
        assert graph.region.bottom <= app.query_one("#gate-detail").region.y
        assert max(len(line) for line in lines) <= graph.content_size.width
        calls = dict(client.calls)
        await pilot.resize_terminal(160, 30)
        await _settled(pilot)
        assert len(_widget_text(graph).splitlines()[1]) == 158
        await pilot.press("tab", "tab", "down", "down", "down", "down")
        await _settled(pilot)
        assert "gcp-batch / cpu" in _widget_text(graph)
        assert "⠉" in _widget_text(graph).splitlines()[3][6:]
        assert client.calls["snapshot"] == calls["snapshot"]
        assert client.calls["allocation_history"] == calls["allocation_history"] + 1
        await pilot.press("enter")
        await _settled(pilot)
        assert "Runtime gcp-batch" in _screen_text(app) and "quota exceeded" in _screen_text(app)
        await pilot.press("escape", "down")
        await _settled(pilot)
        assert "Select a resource row" in _widget_text(graph)
        await pilot.resize_terminal(80, 24)
        await _settled(pilot)
        assert graph.region.width == 80
        assert max(len(line) for line in _widget_text(graph).splitlines()) <= 78
        # Current snapshots cannot add observations, even when their allocations change.
        client.result["allocations"]["cpu"] = 1
        await pilot.press("r")
        await _settled(pilot)
        assert client.history == before
    reopened = build_app(lambda: client, refresh_interval=3600)
    async with reopened.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u", "down")
        await _settled(pilot)
        assert "⠉" in _widget_text(reopened.query_one("#allocation-history", Static)).splitlines()[1]
        assert client.history == before


@pytest.mark.asyncio
async def test_missing_history_does_not_break_current_allocations_and_recovers():
    class HistoryClient(FakeClient):
        fail = True

        def allocation_history(self):
            if self.fail:
                raise CoordinatorError("history command unavailable", code="broker-command-invalid")
            return super().allocation_history()

    client = HistoryClient(_utilization_snapshot())
    client.history = _recorded_allocations()
    app = build_app(lambda: client, refresh_interval=3600)
    async with app.run_test(size=(80, 24)) as pilot:
        await _settled(pilot)
        await pilot.press("u", "down")
        await _settled(pilot)
        graph = app.query_one("#allocation-history", Static)
        assert "History unavailable" in _widget_text(graph)
        assert _utilization_cells(app)[1][3] == "7"
        await pilot.press("enter")
        await _settled(pilot)
        assert "Runtime local" in _screen_text(app)
        await pilot.press("escape")
        client.fail = False
        await pilot.press("r")
        await _settled(pilot)
        assert "History unavailable" not in _widget_text(graph)
        client.history["state"] = "not-recorded"
        client.history["samples"] = []
        await pilot.press("r")
        await _settled(pilot)
        assert "No broker history recorded" in _widget_text(graph)


@pytest.mark.asyncio
async def test_real_broker_keeps_recording_with_tui_closed_and_history_reads_never_start_it(tmp_path):
    import sqlite3

    state = tmp_path / "state"
    state.mkdir()
    clock = state / "test-allocation-history-clock"
    clock.write_text("1800000000")
    running = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 8}, idle_timeout=None)
    client = running.start()

    def recorded_at(at):
        with sqlite3.connect(state / "queue.sqlite3") as db:
            return db.execute("SELECT EXISTS(SELECT 1 FROM allocation_history WHERE captured_at = ?)", (at,)).fetchone()[0]

    try:
        wait_for(lambda: recorded_at(1800000000), "headless history was not recorded")
        app = build_app(lambda: client, refresh_interval=3600)
        async with app.run_test(size=(80, 24)) as pilot:
            await _settled(pilot)
            await pilot.press("u", "down")
            await _settled(pilot)
            zero_row = _widget_text(app.query_one("#allocation-history", Static)).splitlines()[4]
            assert zero_row.startswith("  0% ┼")
            assert any(ch in zero_row[6:] for ch in ("⡀", "⢀", "⣀"))
        # The application is gone; only the serving broker can produce the next observation.
        next_clock = state / "clock-next"
        next_clock.write_text("1800000002")
        next_clock.replace(clock)
        wait_for(lambda: recorded_at(1800000002), "recording stopped when the TUI closed")
        running.stop()
        first = client.allocation_history()
        assert len(first["samples"]) == 2
        assert client.allocation_history() == first
        assert not (state / "broker.sock").exists()
        result = subprocess.run([sys.executable, "-m", "agcoord", "--state-dir", str(state),
                                 "--json", "allocation-history"], capture_output=True, text=True,
                                env=caller_environment(), check=True)
        assert json.loads(result.stdout) == first
        assert not (state / "broker.sock").exists()
    finally:
        running.stop()


@pytest.mark.asyncio
async def test_slow_history_read_does_not_delay_snapshot_refresh_or_jobs_navigation():
    started, release = threading.Event(), threading.Event()

    class SlowHistoryClient(FakeClient):
        def allocation_history(self):
            started.set()
            if not release.wait(120):
                raise CoordinatorError("test history read timed out")
            return super().allocation_history()

    client = SlowHistoryClient(_utilization_snapshot())
    client.history = _recorded_allocations()
    app = build_app(lambda: client, refresh_interval=3600)
    try:
        async with app.run_test(size=(80, 24)) as pilot:
            await _settled(pilot)
            await pilot.press("u", "down")
            await asyncio.to_thread(wait_for, started.is_set, "history read never started")
            client.result["allocations"]["cpu"] = 3
            await pilot.press("r")
            await asyncio.to_thread(wait_for, lambda: _utilization_cells(app)[1][3] == "3",
                                    "current allocations waited for history")
            await pilot.press("u")
            await pilot.pause()
            assert _table(app).has_focus
            assert not app.query_one("#allocation-history", Static).display
            release.set()
            await _settled(pilot)
            calls = client.calls["allocation_history"]
            await pilot.press("r")
            await _settled(pilot)
            assert client.calls["allocation_history"] == calls
    finally:
        release.set()
