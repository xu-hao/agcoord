"""Public CLI behavior without reaching a forge or another project distribution."""

from __future__ import annotations

import base64
from copy import deepcopy
from datetime import datetime, timezone
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

import pytest

from agcoord import cli
from agcoord.queue import NATIVE_PROTOCOL, CoordinatorError, queue_paths

from conftest import (
    RunningCoordinator,
    caller_environment,
    native_broker_executable,
    wait_for,
    write_broker_config,
)


def _log_page(run_id: str, offset: int, text: str, *, eof: bool) -> dict[str, object]:
    """One broker log page holding ``text``, as its exact bytes and decoded on its own."""
    data = text.encode("utf-8")
    return {
        "run_id": run_id,
        "offset": offset,
        "next_offset": offset + len(data),
        "data": base64.b64encode(data).decode("ascii"),
        "text": text,
        "eof": eof,
    }


def _pages_to_eof(client, run_id: str, offset: int):
    """Yield a fake client's log pages through EOF, as ``CoordinatorClient.iter_log_pages``."""
    while True:
        page = client.log(run_id, offset=offset)
        yield page
        if page["eof"]:
            return
        offset = page["next_offset"]


def _row(
    run_id: str,
    status: str,
    kind: str,
    label: str,
    *,
    head_sha: str | None = None,
    gate_run_id: str | None = None,
    publication: dict[str, object] | None = None,
    failure_reason: str | None = None,
    phase: str | None = None,
    gate_exit_status: int | None = None,
) -> dict[str, object]:
    selected_phase = phase or (
        "queued"
        if status == "queued"
        else ("complete" if status in {"passed", "failed", "cancelled", "interrupted"} else "running")
    )
    return {
        "run_id": run_id,
        "sequence": 1,
        "status": status,
        "kind": kind,
        "label": label,
        "agent": "agent-7",
        "repository_id": "repo-abc",
        "repository": "/repos/example.git",
        "worktree_id": "worktree-def",
        "checkout": "/worktrees/example",
        "branch": "feature/example",
        "head_sha": head_sha,
        "barrier": kind in {"merge", "land"},
        "resources": {"jobs": 1, "cpu": 1},
        "claim_identity": {"repository": "repo-abc", "kind": kind, "command": ["pytest"]},
        "submitted_resources": {"jobs": 1, "cpu": 1},
        "learned_resources": {"jobs": 1, "cpu": 1},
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
            for name in ("jobs", "cpu")
        },
        "resource_receipt": {
            "requested": {"jobs": 1, "cpu": 1},
            "applied": {},
            "peak": {},
            "events": [],
        },
        "blocked_by": [],
        "allowed_runtimes": ["local"],
        "required_capabilities": [],
        "overflow_stages": None,
        "gate_run_id": gate_run_id,
        "publication": publication,
        "batch": None,
        "failure_reason": failure_reason,
        "phase": selected_phase,
        "gate_exit_status": gate_exit_status,
        "caller_pid": 4100,
        "command": ["python", "-m", "pytest", "-q"],
        "created_at": "2026-08-30T12:00:00+00:00",
        "started_at": None if status == "queued" else "2026-08-30T12:00:01+00:00",
        "finished_at": "2026-08-30T12:00:02+00:00" if status == "passed" else None,
        "exit_status": 0 if status == "passed" else None,
        "worker_pid": 5100 if status == "running" else None,
        "cancel_requested": False,
        "log_bytes": 11,
        "position": 1 if status == "queued" else None,
    }


def _snapshot() -> dict[str, object]:
    return {
        "protocol": NATIVE_PROTOCOL,
        "broker_pid": 4001,
        "captured_at": "2026-08-30T12:00:03+00:00",
        "capacities": {"jobs": 2, "cpu": 4, "browser": 1},
        "allocations": {"jobs": 1, "cpu": 1, "browser": 0},
        "resource_bindings": {
            "memory": {
                "backend": "cgroup-v2",
                "kind": "memory",
                "mode": "best-effort",
                "unit": "bytes",
            }
        },
        "resource_capabilities": {
            "cgroup-v2": {
                "available": False,
                "kinds": [],
                "units": [],
                "operations": [],
                "reason": "backend-unavailable",
            }
        },
        "maintenance": None,
        "active": [_row("check-active", "running", "check", "unit tests")],
        "queued": [
            _row(
                "land-waiting",
                "queued",
                "land",
                "gate and publish change 123",
                head_sha="a" * 40,
                publication={"adapter": "github", "request": 123},
            )
        ],
        "recent": [
            _row(
                "full-passed",
                "passed",
                "full",
                "release gate",
                head_sha="a" * 40,
            )
        ],
    }


@pytest.fixture
def fake_client(monkeypatch):
    observations: dict[str, list] = {
        "constructed": [],
        "submitted": [],
        "landed": [],
        "status": [],
        "admitted_status": [],
        "cancel": [],
        "log": [],
        "clear": [],
        "drain": [],
        "resume": [],
        "follow": [],
        "snapshot": [_snapshot()],
        "snapshot_calls": [],
    }

    class Client:
        def __init__(self, *, state_dir=None, checkout=None, autostart=True):
            observations["constructed"].append(
                {
                    "state_dir": state_dir,
                    "checkout": checkout,
                    "autostart": autostart,
                    "thread": threading.get_ident(),
                }
            )

        def snapshot(self, *, repository=None, agent=None, kind=None, pool=None, limit=None):
            observations["snapshot_calls"].append(
                {
                    "repository": repository,
                    "agent": agent,
                    "kind": kind,
                    "pool": pool,
                    "limit": limit,
                }
            )
            return deepcopy(observations["snapshot"][0])

        def status(self, run_id):
            observations["status"].append(run_id)
            if run_id == "land-failed":
                return _row(
                    run_id,
                    "failed",
                    "land",
                    "gate and publish change 123",
                    head_sha="a" * 40,
                    publication={"adapter": "github", "request": 123},
                    failure_reason="stale-main",
                    phase="complete",
                    gate_exit_status=0,
                )
            return _row(run_id, "running", "check", "selected job")

        def admitted_run_status(self, run_id):
            observations["admitted_status"].append(run_id)
            return _row(run_id, "running", "land", "own admitted job")

        def cancel(self, run_id, *, reason=None):
            observations["cancel"].append(run_id)
            return {
                **_row(run_id, "running", "check", "selected job"),
                "cancel_requested": True,
                "cancellation_reason": reason,
            }

        def log(self, run_id, *, offset=0):
            observations["log"].append((run_id, offset))
            if offset == 0:
                return _log_page(run_id, 0, "first\n", eof=False)
            return _log_page(run_id, 6, "second\n", eof=True)

        def iter_log_pages(self, run_id, *, offset=0):
            yield from _pages_to_eof(self, run_id, offset)

        def submit(self, command, **metadata):
            observations["submitted"].append((list(command), metadata))
            return "check-new" if metadata.get("kind", "check") == "check" else "full-new"

        def submit_land(self, adapter, request, command, **metadata):
            observations["landed"].append(
                (adapter, request, list(command), metadata)
            )
            return "land-new"

        def clear(self):
            observations["clear"].append(True)
            return {"cleared": 3}

        def drain(self, *, reason=None, wait=True, cancel_queued=False):
            observations["drain"].append({
                "reason": reason, "wait": wait, "cancel_queued": cancel_queued,
            })
            return {
                "state": "draining" if not wait else "drained",
                "drain_id": "drain-0123456789ab",
                "reason": reason,
                "started_at": "2026-09-02T03:30:00+00:00",
                "protocol": 4,
                "live": 1 if not wait else 0,
                "broker_pid": 4001 if not wait else None,
                "cancelled_queued_ids": ["check-queued"] if cancel_queued else [],
                "cancelled_queued_count": int(cancel_queued),
            }

        def resume(self, drain_id):
            observations["resume"].append(drain_id)
            return {
                "state": "open",
                "drain_id": drain_id,
                "resumed": True,
            }

    def fake_follow(client, run_id, *, out):
        observations["follow"].append((client, run_id))
        print("followed exact job", file=out)
        return 7

    monkeypatch.setattr(cli, "CoordinatorClient", Client)
    monkeypatch.setattr(cli, "follow", fake_follow)
    return observations


def _args(*argv: str):
    return cli.build_parser().parse_args(list(argv))


def test_parser_and_submission_validation_use_agc_command_name(fake_client):
    parser = cli.build_parser()

    assert parser.prog == "agc"
    assert parser.format_usage().startswith("usage: agc")
    with pytest.raises(CoordinatorError, match=r"^agc run needs a command after --$"):
        cli.run(parser.parse_args(["run", "--label", "missing command"]), out=StringIO())


def test_json_cli_keeps_the_machine_readable_drain_refusal(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    class RefusingClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            raise CoordinatorError(
                "coordinator is draining; new submissions are refused",
                code="broker-draining",
            )

    monkeypatch.setattr(cli, "CoordinatorClient", RefusingClient)

    assert (
        cli.main(
            [
                "--json",
                "run",
                "--label",
                "drain refusal",
                "--checkout",
                str(tmp_path),
                "--",
                "true",
            ]
        )
        == 2
    )
    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err) == {
        "code": "broker-draining",
        "message": "coordinator is draining; new submissions are refused",
    }


@pytest.mark.parametrize("command", ["run", "full", "land"])
def test_submission_help_describes_the_stable_unnamed_agent_default(
    command: str,
    capsys,
):
    with pytest.raises(SystemExit) as stopped:
        cli.main([command, "--help"])

    assert stopped.value.code == 0
    help_text = capsys.readouterr().out
    assert "AGCOORD_AGENT or unnamed" in help_text
    assert "plain-English" in help_text
    assert "agc list" in help_text
    assert "agc tui" in help_text


def _run_cli_subprocess(state_dir: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    env = caller_environment()
    src_dir = str(Path(__file__).resolve().parent.parent / "src")
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing}" if existing else src_dir
    return subprocess.run(
        [sys.executable, "-m", "agcoord", "--state-dir", str(state_dir), *arguments],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )


def _stop_any_detached_broker(state_dir: Path) -> None:
    lock = state_dir / "broker.owner"
    if not lock.is_file():
        return
    for line in lock.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("pid="):
            try:
                os.kill(int(line.removeprefix("pid=")), 15)
            except (ProcessLookupError, ValueError):
                pass


def test_submission_commands_require_explicit_label_before_queueing_or_starting_broker(
    tmp_path: Path,
):
    checkout = tmp_path / "checkout"
    _clean_repository(checkout)
    unstarted_state = tmp_path / "unstarted-state"
    write_broker_config(
        unstarted_state,
        capacities={"jobs": 1, "cpu": 1},
        native_broker={
            "path": str(native_broker_executable()),
            "allow_development": True,
        },
    )
    running = RunningCoordinator(
        tmp_path / "live-state",
        capacities={"jobs": 1, "cpu": 1},
    )
    client = running.start()
    invocations = (
        ("run", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
        ("full", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
        ("land", "123", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
    )
    try:
        for argv in invocations:
            unstarted = _run_cli_subprocess(unstarted_state, *argv)
            assert unstarted.returncode == 2, (argv, unstarted.stdout, unstarted.stderr)
            assert "--label" in unstarted.stderr
            assert not (unstarted_state / "broker.lock").exists()
            assert not (unstarted_state / "queue.sqlite3").exists()

            live = _run_cli_subprocess(running.paths.state_dir, *argv)
            assert live.returncode == 2, (argv, live.stdout, live.stderr)
            assert "--label" in live.stderr
        snapshot = client.snapshot()
        assert snapshot["active"] == []
        assert snapshot["queued"] == []
        assert snapshot["recent"] == []
    finally:
        _stop_any_detached_broker(unstarted_state)
        running.stop()


def test_submission_commands_reject_empty_or_whitespace_labels_before_queueing(
    tmp_path: Path,
):
    checkout = tmp_path / "checkout"
    _clean_repository(checkout)
    unstarted_state = tmp_path / "unstarted-state"
    write_broker_config(
        unstarted_state,
        capacities={"jobs": 1, "cpu": 1},
        native_broker={
            "path": str(native_broker_executable()),
            "allow_development": True,
        },
    )
    running = RunningCoordinator(
        tmp_path / "live-state",
        capacities={"jobs": 1, "cpu": 1},
    )
    client = running.start()
    invocations = (
        ("run", "--label", "   ", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
        ("full", "--label", "", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
        ("land", "123", "--label", "  ", "--checkout", str(checkout), "--resource", "cpu=1", "--", "true"),
    )
    try:
        for argv in invocations:
            unstarted = _run_cli_subprocess(unstarted_state, *argv)
            assert unstarted.returncode == 2, (argv, unstarted.stdout, unstarted.stderr)
            assert "label must be a non-empty string" in unstarted.stderr
            assert not (unstarted_state / "broker.lock").exists()
            assert not (unstarted_state / "queue.sqlite3").exists()

            live = _run_cli_subprocess(running.paths.state_dir, *argv)
            assert live.returncode == 2, (argv, live.stdout, live.stderr)
            assert "label must be a non-empty string" in live.stderr
        snapshot = client.snapshot()
        assert snapshot["active"] == []
        assert snapshot["queued"] == []
        assert snapshot["recent"] == []
    finally:
        _stop_any_detached_broker(unstarted_state)
        running.stop()


def test_list_show_log_cancel_and_clear_use_stable_job_records(fake_client, tmp_path: Path):
    state_dir = tmp_path / "state"
    listed = StringIO()
    assert cli.run(_args("--state-dir", str(state_dir), "list"), out=listed) == 0
    rendered = listed.getvalue()
    assert rendered.index("check-active") < rendered.index("land-waiting") < rendered.index(
        "full-passed"
    )
    assert "check" in rendered and "land" in rendered and "full" in rendered
    assert "/repos/example.git" in rendered
    assert "admission-only" in rendered
    assert fake_client["constructed"][0]["state_dir"] == str(state_dir)

    listed_json = StringIO()
    assert cli.run(_args("--json", "list"), out=listed_json) == 0
    machine = json.loads(listed_json.getvalue())
    assert machine["resource_bindings"]["memory"]["unit"] == "bytes"
    assert machine["resource_capabilities"]["cgroup-v2"]["reason"] == (
        "backend-unavailable"
    )

    shown_json = StringIO()
    assert cli.run(_args("--json", "show", "land-failed"), out=shown_json) == 0
    shown_row = json.loads(shown_json.getvalue())
    assert shown_row["publication"] == {"adapter": "github", "request": 123}
    assert shown_row["batch"] is None
    assert shown_row["gate_run_id"] is None
    assert shown_row["head_sha"] == "a" * 40
    assert shown_row["phase"] == "complete"
    assert shown_row["gate_exit_status"] == 0
    assert shown_row["failure_reason"] == "stale-main"
    assert shown_row["resource_receipt"]["requested"] == {"cpu": 1, "jobs": 1}

    shown_plain = StringIO()
    assert cli.run(_args("show", "land-failed"), out=shown_plain) == 0
    plain_text = shown_plain.getvalue()
    assert "Run: land-failed" in plain_text
    assert "Publication: github #123" in plain_text
    assert "Failure reason: stale-main" in plain_text
    assert "Batch & Bisect History:" not in plain_text

    log = StringIO()
    assert cli.run(_args("log", "check-active"), out=log) == 0
    assert log.getvalue() == "first\nsecond\n"
    assert fake_client["log"] == [("check-active", 0), ("check-active", 6)]

    cancelled = StringIO()
    assert cli.run(_args("cancel", "check-active"), out=cancelled) == 0
    assert "check-active" in cancelled.getvalue()
    assert "cancellation" in cancelled.getvalue().lower()

    cleared = StringIO()
    assert cli.run(_args("clear"), out=cleared) == 0
    assert fake_client["clear"] == [True]
    assert "3" in cleared.getvalue()


def test_cli_table_visually_distinguishes_queued_and_completed_statuses(fake_client):
    snapshot = fake_client["snapshot"][0]
    all_runs = [*snapshot["active"], *snapshot["queued"], *snapshot["recent"]]

    plain = cli._table(all_runs, color=False)
    assert "\033[" not in plain
    assert "queued" in plain
    assert "running" in plain
    assert "passed" in plain

    colored = cli._table(all_runs, color=True)
    assert "\033[1;33mqueued" in colored
    assert "\033[1;36mrunning" in colored
    assert "\033[32mpassed" in colored
    assert "\033[2m" not in colored


def test_list_passes_filters_to_snapshot(fake_client):
    filtered = StringIO()
    assert (
        cli.run(
            _args(
                "list",
                "--repository",
                "org/repo",
                "--agent",
                "claude-1",
                "--kind",
                "check",
                "--pool",
                "local",
                "--limit",
                "10",
            ),
            out=filtered,
        )
        == 0
    )
    last_call = fake_client["snapshot_calls"][-1]
    assert last_call == {
        "repository": "org/repo",
        "agent": "claude-1",
        "kind": "check",
        "pool": "local",
        "limit": 10,
    }


def test_human_list_shows_the_durable_maintenance_receipt(fake_client):
    snapshot = fake_client["snapshot"][0]
    snapshot["broker_pid"] = None
    snapshot["maintenance"] = {
        "state": "drained",
        "drain_id": "drain-0123456789ab",
        "reason": "native host upgrade",
        "started_at": "2026-09-02T03:30:00+00:00",
        "protocol": 4,
        "live": 0,
        "broker_pid": None,
    }
    output = StringIO()

    assert cli.run(_args("list"), out=output) == 0
    rendered = output.getvalue()
    assert "drained as drain-0123456789ab" in rendered
    assert "native host upgrade" in rendered
    assert "0 live · broker none" in rendered


def test_show_uses_the_narrow_callback_only_for_its_exact_admitted_run(
    fake_client,
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv("AGCOORD_RUN_ID", "land-own")

    own = StringIO()
    assert cli.run(_args("--json", "show", "land-own"), out=own) == 0
    assert json.loads(own.getvalue())["run_id"] == "land-own"
    assert fake_client["admitted_status"] == ["land-own"]

    other = StringIO()
    assert cli.run(_args("--json", "show", "land-other"), out=other) == 0
    assert json.loads(other.getvalue())["run_id"] == "land-other"
    assert fake_client["status"][-1] == "land-other"


def test_show_renders_batch_and_bisect_history_in_plain_text_and_json(
    monkeypatch: pytest.MonkeyPatch,
):
    batch_payload = {
        "leader_run_id": "land-leader",
        "role": "follower",
        "target_branch": "main",
        "members": [
            {
                "position": 0,
                "run_id": "land-leader",
                "branch": "feat/p1",
                "head_sha": "1" * 40,
                "publication": {"adapter": "github", "request": 101},
                "status": "passed",
                "failure_reason": None,
            },
            {
                "position": 1,
                "run_id": "land-follower",
                "branch": "feat/p2",
                "head_sha": "2" * 40,
                "publication": {"adapter": "github", "request": 102},
                "status": "failed",
                "failure_reason": "gate-failed",
            },
        ],
        "steps": [
            {
                "step": 1,
                "member_run_ids": ["land-leader", "land-follower"],
                "gated_member_run_ids": ["land-leader", "land-follower"],
                "dropped": [],
                "base_sha": "0" * 40,
                "gating_head_sha": "a" * 40,
                "started_at": "2026-08-30T12:00:05+00:00",
                "finished_at": "2026-08-30T12:00:17+00:00",
                "gate_reused_from": None,
                "gate_exit_status": 1,
                "outcome": "bisected",
                "split": [1, 1],
                "published_sha": None,
            },
            {
                "step": 2,
                "member_run_ids": ["land-leader"],
                "gated_member_run_ids": ["land-leader"],
                "dropped": [],
                "base_sha": "0" * 40,
                "gating_head_sha": "b" * 40,
                "started_at": "2026-08-30T12:00:18+00:00",
                "finished_at": "2026-08-30T12:00:22+00:00",
                "gate_reused_from": "full-receipt-1",
                "gate_exit_status": 0,
                "outcome": "published",
                "split": None,
                "published_sha": "c" * 40,
            },
            {
                "step": 3,
                "member_run_ids": ["land-follower"],
                "gated_member_run_ids": [],
                "dropped": [],
                "attributed": [
                    {
                        "run_id": "land-follower",
                        "units": ["tests/test_billing.py"],
                    }
                ],
                "base_sha": "c" * 40,
                "gating_head_sha": "d" * 40,
                "started_at": "2026-08-30T12:00:23+00:00",
                "finished_at": "2026-08-30T12:00:24+00:00",
                "gate_reused_from": None,
                "gate_exit_status": 5,
                "outcome": "attributed-gate-failed",
                "split": None,
                "published_sha": None,
            },
        ],
        "max_batch_size": 4,
    }

    class BatchClient:
        def __init__(self, **_options):
            pass

        def status(self, run_id: str):
            row = _row(
                run_id,
                "failed",
                "land",
                "land PR 102",
                head_sha="2" * 40,
                publication={"adapter": "github", "request": 102},
                failure_reason="gate-failed",
                phase="complete",
                gate_exit_status=5,
            )
            row["batch"] = deepcopy(batch_payload)
            return row

    monkeypatch.setattr(cli, "CoordinatorClient", BatchClient)

    plain = StringIO()
    assert cli.run(_args("show", "land-follower"), out=plain) == 0
    rendered = plain.getvalue()
    assert "Run: land-follower" in rendered
    assert "Batch & Bisect History:" in rendered
    assert (
        "Leader: land-leader · Role: follower · Target: main · Bisected: yes · Max batch (B): 4"
        in rendered
    )
    assert "[0] land-leader (leader) · feat/p1 · github #101 · passed" in rendered
    assert "[1] land-follower (follower) · feat/p2 · github #102 · failed (gate-failed)" in rendered
    assert "gate failed (exit 1) -> bisected 2 into 1 + 1" in rendered
    assert "reused full-receipt-1" in rendered
    assert f"published -> {'c' * 40}" in rendered
    assert (
        "attributed-gate-failed -> evicted #102 (land-follower) [tests/test_billing.py]"
        in rendered
    )

    as_json = StringIO()
    assert cli.run(_args("--json", "show", "land-follower"), out=as_json) == 0
    parsed = json.loads(as_json.getvalue())
    assert parsed["batch"] == batch_payload


@pytest.mark.parametrize("command_kind", ["run", "full"])
def test_run_and_full_parse_repeatable_resources_and_follow_the_durable_job(
    fake_client,
    tmp_path: Path,
    command_kind: str,
):
    checkout = tmp_path / "checkout"
    subprocess.run(
        ["git", "init", "-b", "main", str(checkout)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(["git", "-C", str(checkout), "config", "user.name", "AGCoord test"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.email", "agcoord@example.invalid"],
        check=True,
    )
    (checkout / "tracked.txt").write_text("clean\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(checkout), "add", "tracked.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "commit", "-m", "clean head"],
        check=True,
        capture_output=True,
        text=True,
    )
    output = StringIO()
    args = _args(
        command_kind,
        "--label",
        "behavior check",
        "--checkout",
        str(checkout),
        "--resource",
        "cpu=2",
        "--resource",
        "browser=1",
        "--",
        "python",
        "-m",
        "pytest",
        "-q",
    )

    assert cli.run(args, out=output) == 7
    command, metadata = fake_client["submitted"][-1]
    assert command == ["python", "-m", "pytest", "-q"]
    assert metadata["checkout"] == str(checkout.resolve())
    assert metadata["kind"] == ("full" if command_kind == "full" else "check")
    assert metadata["label"] == "behavior check"
    assert metadata["resources"] == {"cpu": 2, "browser": 1}
    assert metadata["overflow"] is None
    expected_id = "full-new" if command_kind == "full" else "check-new"
    assert expected_id in output.getvalue()
    assert fake_client["follow"][-1][1] == expected_id


def test_run_allows_overflow_only_when_the_submitter_asks(fake_client, tmp_path: Path):
    args = _args("run", "--label", "overflow check", "--checkout", str(tmp_path), "--overflow", "--", "true")

    cli.run(args, out=StringIO())

    assert fake_client["submitted"][-1][1]["overflow"] is True


def test_no_preempt_is_a_check_option_that_reaches_the_client(fake_client, tmp_path: Path):
    cli.run(_args("run", "--label", "preempt default", "--checkout", str(tmp_path), "--", "true"), out=StringIO())
    assert fake_client["submitted"][-1][1]["preempt"] is True

    cli.run(
        _args("run", "--label", "no preempt", "--checkout", str(tmp_path), "--no-preempt", "--", "true"),
        out=StringIO(),
    )
    assert fake_client["submitted"][-1][1]["preempt"] is False

    # A full gate or a land is never preempted, so neither command offers the option.
    cli.run(_args("full", "--label", "full gate", "--checkout", str(tmp_path), "--", "true"), out=StringIO())
    assert fake_client["submitted"][-1][1]["preempt"] is True
    for command in (
        ("full", "--label", "full gate", "--checkout", str(tmp_path), "--no-preempt", "--", "true"),
        ("land", "7", "--label", "land #7", "--checkout", str(tmp_path), "--no-preempt", "--", "true"),
    ):
        with pytest.raises(SystemExit) as refused:
            _args(*command)
        assert refused.value.code == 2


def test_max_runtime_reaches_the_client_for_every_kind_of_job(fake_client, tmp_path: Path):
    for verb, submissions in (("run", "submitted"), ("full", "submitted"), ("land", "landed")):
        target = ("7",) if verb == "land" else ()
        common = (verb, *target, "--label", "limited", "--checkout", str(tmp_path))
        cli.run(_args(*common, "--", "true"), out=StringIO())
        assert fake_client[submissions][-1][-1]["max_runtime"] is None
        cli.run(_args(*common, "--max-runtime", "900", "--", "true"), out=StringIO())
        assert fake_client[submissions][-1][-1]["max_runtime"] == 900


QUIET_CASES = [
    # (fields of a running row, the notice, or None)
    ({"output_age_seconds": 599}, None),
    ({"output_age_seconds": 600}, "no output for 10m"),
    ({"output_age_seconds": 3599}, "no output for 59m"),
    ({"output_age_seconds": 29_100}, "no output for 8h 05m"),
    # A broker of an earlier release reports no age.
    ({}, None),
    ({"output_age_seconds": None}, None),
]


@pytest.mark.parametrize(("fields", "notice"), QUIET_CASES)
def test_list_and_show_point_out_a_running_job_without_output(fake_client, fields, notice):
    row = {**_row("check-active", "running", "check", "unit tests"), **fields}

    table = cli._table([row], color=True)
    shown = cli._format_run_show(row)

    if notice is None:
        assert "no output" not in table + shown
        assert cli._QUIET_COLOR not in table
    else:
        assert f"{cli._QUIET_COLOR}running ({notice})" in table
        assert f"running · {notice}\n" in shown


@pytest.mark.parametrize(
    ("pool", "expected"), [(None, True), ("builder", False)]
)
def test_show_gives_the_time_limit_of_a_job_on_this_machine(pool, expected):
    row = {
        **_row("check-active", "running", "check", "unit tests"),
        "pool": pool,
        "max_runtime": 3600,
    }

    assert ("Max runtime: 3600 s\n" in cli._format_run_show(row)) is expected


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


@pytest.mark.parametrize(
    ("allowed", "required", "rendered"),
    [case[1:] for case in PLACEMENT_CASES],
    ids=[case[0] for case in PLACEMENT_CASES],
)
def test_show_and_list_report_where_a_job_may_run(
    fake_client, monkeypatch, allowed, required, rendered
):
    row = {
        **_row("check-placement", "queued", "check", "placement"),
        "allowed_runtimes": allowed,
        "required_capabilities": required,
    }
    snapshot = _snapshot()
    snapshot["queued"] = [row]
    fake_client["snapshot"][0] = snapshot
    monkeypatch.setattr(cli.CoordinatorClient, "status", lambda _self, _run_id: row)

    shown = StringIO()
    assert cli.run(_args("show", "check-placement"), out=shown) == 0
    assert f"May run on: {rendered}\n" in shown.getvalue()

    shown_json = StringIO()
    assert cli.run(_args("--json", "show", "check-placement"), out=shown_json) == 0
    machine = json.loads(shown_json.getvalue())
    assert machine["allowed_runtimes"] == allowed
    assert machine["required_capabilities"] == required

    listed_json = StringIO()
    assert cli.run(_args("--json", "list"), out=listed_json) == 0
    listed = json.loads(listed_json.getvalue())["queued"][0]
    assert listed["allowed_runtimes"] == allowed
    assert listed["required_capabilities"] == required


def test_show_reports_attempts_and_the_preempting_run(fake_client, monkeypatch):
    rows = {
        "check-first-attempt": _row("check-first-attempt", "running", "check", "untouched"),
        "check-requeued": {
            **_row("check-requeued", "queued", "check", "preempted"),
            "attempts": 2,
            "preempted_by": "land-older",
        },
        "check-stopping": {
            **_row("check-stopping", "running", "check", "being preempted"),
            "cancel_requested": True,
            "failure_reason": "preempted",
            "attempts": 1,
            "preempted_by": "land-older",
        },
        "check-cancelling": {
            **_row("check-cancelling", "running", "check", "being cancelled"),
            "cancel_requested": True,
            "attempts": 2,
            "preempted_by": "land-older",
        },
    }
    client_type = cli.CoordinatorClient
    monkeypatch.setattr(client_type, "status", lambda _self, run_id: rows[run_id])

    def shown(run_id: str) -> str:
        output = StringIO()
        assert cli.run(_args("show", run_id), out=output) == 0
        return output.getvalue()

    untouched = shown("check-first-attempt")
    assert "Status: running\n" in untouched
    assert "Attempts: 1 · Preempted by: —" in untouched

    requeued = shown("check-requeued")
    assert "Status: queued\n" in requeued
    assert "Attempts: 2 · Preempted by: land-older" in requeued

    # A stop that a preemption requested is not presented as a cancellation.
    stopping = shown("check-stopping")
    assert "Status: running · preemption requested by land-older\n" in stopping
    assert "cancellation requested" not in stopping

    # A caller's cancellation of a check that was preempted earlier still is one.
    cancelling = shown("check-cancelling")
    assert "Status: running · cancellation requested\n" in cancelling
    assert "Attempts: 2 · Preempted by: land-older" in cancelling


@pytest.mark.parametrize("kind", ["run", "full"])
def test_inline_script_file_becomes_portable_shell_command(fake_client, tmp_path, kind):
    script = tmp_path / "check.sh"
    script.write_text("printf 'first\\n'\nprintf 'second\\n'\n", encoding="utf-8")
    cli.run(
        _args(kind, "--label", "inline script", "--checkout", str(tmp_path), "--script", str(script)),
        out=StringIO(),
    )
    command, metadata = fake_client["submitted"][-1]
    assert command == ["bash", "-ec", "printf 'first\\n'\nprintf 'second\\n'\n"]
    assert metadata["kind"] == ("full" if kind == "full" else "check")


def test_inline_script_reads_utf8_from_stdin(fake_client, monkeypatch, tmp_path):
    monkeypatch.setattr(cli.sys, "stdin", StringIO("echo from stdin\n"))
    cli.run(
        _args("run", "--label", "stdin script", "--checkout", str(tmp_path), "--script", "-"),
        out=StringIO(),
    )
    assert fake_client["submitted"][-1][0] == ["bash", "-ec", "echo from stdin\n"]


def test_inline_script_refuses_non_utf8_stdin(fake_client, monkeypatch, tmp_path):
    class BinaryStdin:
        buffer = BytesIO(b"\xff")

    monkeypatch.setattr(cli.sys, "stdin", BinaryStdin())
    with pytest.raises(CoordinatorError, match="UTF-8"):
        cli.run(
            _args("run", "--label", "bad stdin", "--checkout", str(tmp_path), "--script", "-"),
            out=StringIO(),
        )
    assert fake_client["submitted"] == []


@pytest.mark.parametrize(
    "shebang, expected, stdout",
    [
        ("#!/bin/sh\necho ok\n", ["sh", "-ec", "#!/bin/sh\necho ok\n"], "ok\n"),
        (
            "#!/usr/bin/env bash\necho ok\n",
            ["bash", "-ec", "#!/usr/bin/env bash\necho ok\n"],
            "ok\n",
        ),
        (
            "#!/usr/bin/python\nprint('ok')\n",
            ["python3", "-c", "#!/usr/bin/python\nprint('ok')\n"],
            "ok\n",
        ),
        (
            "#!/usr/bin/python3\nprint('ok')\n",
            ["python3", "-c", "#!/usr/bin/python3\nprint('ok')\n"],
            "ok\n",
        ),
    ],
)
def test_inline_script_dispatches_supported_shebangs(
    fake_client, tmp_path, shebang, expected, stdout
):
    script = tmp_path / "script"
    script.write_text(shebang, encoding="utf-8")
    cli.run(
        _args("run", "--label", "shebang script", "--checkout", str(tmp_path), "--script", str(script)),
        out=StringIO(),
    )
    command = fake_client["submitted"][-1][0]
    assert command == expected
    result = subprocess.run(command, check=True, capture_output=True, text=True)
    assert result.stdout == stdout


def test_inline_script_refuses_unsupported_shebang(fake_client, tmp_path):
    script = tmp_path / "script"
    script.write_text("#!/usr/bin/perl\nprint 'wrong';\n", encoding="utf-8")
    with pytest.raises(CoordinatorError, match="unsupported script shebang"):
        cli.run(
            _args("run", "--label", "bad shebang", "--checkout", str(tmp_path), "--script", str(script)),
            out=StringIO(),
        )
    assert fake_client["submitted"] == []


@pytest.mark.parametrize(
    "body, message",
    [("", "empty"), (" \n\t", "empty"), ("echo a\0b", "NUL")],
)
def test_inline_script_refuses_empty_or_nul_content(fake_client, tmp_path, body, message):
    script = tmp_path / "script"
    script.write_text(body, encoding="utf-8")
    with pytest.raises(CoordinatorError, match=message):
        cli.run(
            _args("run", "--label", "invalid script", "--checkout", str(tmp_path), "--script", str(script)),
            out=StringIO(),
        )
    assert fake_client["submitted"] == []


@pytest.mark.parametrize(
    "script_arg, contents, message",
    [("missing", None, "read"), ("invalid", b"\xff", "UTF-8")],
)
def test_inline_script_reports_file_read_errors(
    fake_client, tmp_path, script_arg, contents, message
):
    script = tmp_path / script_arg
    if contents is not None:
        script.write_bytes(contents)
    with pytest.raises(CoordinatorError, match=message):
        cli.run(
            _args("run", "--label", "unreadable script", "--checkout", str(tmp_path), "--script", str(script)),
            out=StringIO(),
        )
    assert fake_client["submitted"] == []


def test_inline_script_and_worker_command_are_mutually_exclusive(fake_client, tmp_path):
    script = tmp_path / "script"
    script.write_text("true\n", encoding="utf-8")
    with pytest.raises(CoordinatorError, match="cannot be combined"):
        cli.run(
            _args(
                "run",
                "--label",
                "conflicting script",
                "--checkout",
                str(tmp_path),
                "--script",
                str(script),
                "--",
                "true",
            ),
            out=StringIO(),
        )
    assert fake_client["submitted"] == []


@pytest.mark.parametrize(
    "option, expected",
    [(None, None), ("--overflow", True), ("--no-overflow", False)],
)
def test_inline_script_preserves_overflow_selection(fake_client, tmp_path, option, expected):
    script = tmp_path / "script"
    script.write_text("true\n", encoding="utf-8")
    args = ["run", "--label", "script overflow", "--checkout", str(tmp_path), "--script", str(script)]
    if option:
        args.append(option)
    cli.run(_args(*args), out=StringIO())
    assert fake_client["submitted"][-1][1]["overflow"] is expected


def test_default_overflow_opt_in_sets_reserved_worker_environment(tmp_path):
    from agcoord.queue import _overflow_environment

    checkout = tmp_path / "checkout"
    subprocess.run(
        ["git", "init", "-b", "main", str(checkout)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.name", "AGCoord test"],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.email", "agcoord@example.invalid"],
        check=True,
    )
    config = checkout / ".agcoord" / "overflow.json"
    config.parent.mkdir()
    config.write_text('{"image":"busybox:latest"}\n', encoding="utf-8")
    environment, enabled = _overflow_environment(caller_environment(), None, checkout)

    assert enabled is True
    assert environment["_AGCOORD_OVERFLOW"] == "1"


@pytest.mark.parametrize("kind", ["run", "full", "land"])
@pytest.mark.parametrize("option, expected", [(None, None), ("--overflow", True), ("--no-overflow", False)])
def test_submission_overflow_options_reach_client(fake_client, tmp_path, kind, option, expected):
    arguments = [kind] + (["123"] if kind == "land" else [])
    arguments += ["--label", "overflow option", "--checkout", str(tmp_path)]
    if option:
        arguments.append(option)
    arguments += ["--", "true"]
    cli.run(_args(*arguments), out=StringIO())
    entry = fake_client["landed"][-1][3] if kind == "land" else fake_client["submitted"][-1][1]
    assert entry["overflow"] is expected


@pytest.mark.parametrize("kind", ["run", "full", "land"])
def test_overflow_options_are_mutually_exclusive(kind):
    arguments = [kind] + (["123"] if kind == "land" else [])
    with pytest.raises(SystemExit):
        _args(*arguments, "--label", "conflicting overflow", "--overflow", "--no-overflow", "--", "true")


@pytest.mark.parametrize("kind", ["run", "full", "land"])
@pytest.mark.parametrize(
    "option, expected",
    [(None, False), ("--local-image", True), ("--no-local-image", False)],
)
def test_submission_local_image_options_reach_client(fake_client, tmp_path, kind, option, expected):
    arguments = [kind] + (["123"] if kind == "land" else [])
    arguments += ["--label", "local image option", "--checkout", str(tmp_path)]
    if option:
        arguments.append(option)
    arguments += ["--", "true"]
    cli.run(_args(*arguments), out=StringIO())
    entry = fake_client["landed"][-1][3] if kind == "land" else fake_client["submitted"][-1][1]
    assert entry["local_image"] is expected


@pytest.mark.parametrize("kind", ["run", "full", "land"])
def test_local_image_options_are_mutually_exclusive(kind):
    arguments = [kind] + (["123"] if kind == "land" else [])
    with pytest.raises(SystemExit):
        _args(
            *arguments,
            "--label",
            "conflicting local image",
            "--local-image",
            "--no-local-image",
            "--",
            "true",
        )


@pytest.mark.parametrize("kind", ["run", "full", "land"])
def test_runtime_and_capability_selectors_reach_client(fake_client, tmp_path, kind):
    arguments = [kind] + (["123"] if kind == "land" else [])
    arguments += [
        "--label",
        "selector check",
        "--checkout",
        str(tmp_path),
        "--require-capability",
        "userns",
        "--require-capability",
        "kvm",
        "--runtime",
        "local",
        "--runtime",
        "batch-priv",
        "--",
        "true",
    ]
    cli.run(_args(*arguments), out=StringIO())
    entry = fake_client["landed"][-1][3] if kind == "land" else fake_client["submitted"][-1][1]
    assert entry["require_capabilities"] == ["userns", "kvm"]
    assert entry["runtimes"] == ["local", "batch-priv"]


@pytest.mark.parametrize("kind", ["run", "full", "land"])
@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--require-capability", ""),
        ("--require-capability", "bad name"),
        ("--require-capability", "-leading"),
        ("--runtime", ""),
        ("--runtime", "pool/1"),
    ],
)
def test_invalid_runtime_or_capability_arguments_fail_closed_before_client_construction(
    fake_client,
    tmp_path,
    kind: str,
    flag: str,
    value: str,
):
    fake_client["submitted"].clear()
    fake_client["landed"].clear()
    arguments = [kind] + (["123"] if kind == "land" else [])
    arguments += ["--label", "invalid selector", "--checkout", str(tmp_path), f"{flag}={value}", "--", "true"]
    with pytest.raises(CoordinatorError):
        cli.run(_args(*arguments), out=StringIO())
    assert fake_client["submitted"] == []
    assert fake_client["landed"] == []



@pytest.mark.parametrize(
    "resource",
    ["cpu", "=1", "cpu=0", "cpu=-1", "cpu=one"],
)
def test_resource_arguments_fail_closed_before_client_construction(
    fake_client,
    resource: str,
):
    fake_client["submitted"].clear()
    try:
        args = _args("run", "--label", "invalid resource", "--resource", resource, "--", "true")
    except SystemExit:
        return
    with pytest.raises(CoordinatorError):
        cli.run(args, out=StringIO())
    assert fake_client["submitted"] == []


def test_public_full_refuses_a_dirty_checkout_before_accepting_a_receipt(
    tmp_path: Path,
):
    state_dir = tmp_path / "state"
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    checkout = tmp_path / "checkout"
    subprocess.run(
        ["git", "init", "-b", "main", str(checkout)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(["git", "-C", str(checkout), "config", "user.name", "AGCoord test"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.email", "agcoord@example.invalid"],
        check=True,
    )
    (checkout / "tracked.txt").write_text("clean\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(checkout), "add", "tracked.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "commit", "-m", "clean head"],
        check=True,
        capture_output=True,
        text=True,
    )
    (checkout / "untracked.txt").write_text("dirty\n", encoding="utf-8")

    try:
        with pytest.raises(CoordinatorError, match="clean|dirty|receipt"):
            client.submit(
                ["true"],
                checkout=str(checkout),
                kind="full",
                label="dirty full",
                resources={"cpu": 1},
            )
        snapshot = client.snapshot()
        assert snapshot["active"] == []
        assert snapshot["queued"] == []
        assert snapshot["recent"] == []
    finally:
        running.stop()


@pytest.mark.parametrize(
    ("adapter_arguments", "synchronize_target", "reuse_full"),
    [
        ((), True, False),
        (("--adapter", "github"), True, False),
        (("--no-target-sync",), False, False),
        (("--reuse-full",), True, True),
    ],
)
def test_land_dispatches_gate_and_publication_as_one_followed_request(
    fake_client,
    tmp_path: Path,
    adapter_arguments: tuple[str, ...],
    synchronize_target: bool,
    reuse_full: bool,
):
    checkout = tmp_path / "checkout"
    subprocess.run(
        ["git", "init", "-b", "feature/example", str(checkout)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(["git", "-C", str(checkout), "config", "user.name", "AGCoord test"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.email", "agcoord@example.invalid"],
        check=True,
    )
    (checkout / "tracked.txt").write_text("exact head\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(checkout), "add", "tracked.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(checkout), "commit", "-m", "exact head"],
        check=True,
        capture_output=True,
        text=True,
    )
    output = StringIO()

    assert cli.run(
        _args(
            "land",
            "123",
            *adapter_arguments,
            "--label",
            "gate and publish change 123",
            "--checkout",
            str(checkout),
            "--resource",
            "network=1",
            "--",
            "python",
            "-m",
            "pytest",
            "-q",
        ),
        out=output,
    ) == 7
    adapter, request, command, metadata = fake_client["landed"][-1]
    assert adapter == "github"
    assert request == 123
    assert command == ["python", "-m", "pytest", "-q"]
    assert metadata["checkout"] == str(checkout.resolve())
    assert metadata["label"] == "gate and publish change 123"
    assert metadata["resources"] == {"network": 1}
    assert metadata["synchronize_target"] is synchronize_target
    assert metadata["reuse_full"] is reuse_full
    assert metadata["deductive_bisect"] is True
    assert fake_client["follow"][-1][1] == "land-new"
    assert "land-new" in output.getvalue()

    assert (
        cli.run(
            _args(
                "land",
                "123",
                "--label",
                "explicit singleton bisect",
                "--no-deductive-bisect",
                "--checkout",
                str(checkout),
                "--",
                "true",
            ),
            out=StringIO(),
        )
        == 7
    )
    assert fake_client["landed"][-1][3]["deductive_bisect"] is False


def test_tui_constructs_the_client_lazily(fake_client, monkeypatch):
    from agcoord import tui

    fake_client["constructed"].clear()

    def fake_tui_run(factory):
        assert fake_client["constructed"] == []
        worker = threading.Thread(target=factory)
        worker.start()
        worker.join(timeout=2)
        assert not worker.is_alive()
        return 19

    monkeypatch.setattr(tui, "run", fake_tui_run)
    assert cli.run(_args("tui"), out=StringIO()) == 19
    assert len(fake_client["constructed"]) == 1

def test_drain_and_resume_are_explicit_non_autostarting_cli_operations(
    fake_client,
    tmp_path: Path,
):
    fake_client["constructed"].clear()
    state_dir = tmp_path / "state"

    drained = StringIO()
    assert cli.run(
        _args(
            "--state-dir",
            str(state_dir),
            "drain",
            "--reason",
            "native host upgrade",
            "--no-wait",
            "--cancel-queued",
        ),
        out=drained,
    ) == 0
    assert "drain-0123456789ab" in drained.getvalue()
    assert "draining" in drained.getvalue()
    assert "cancelled 1 queued" in drained.getvalue()
    assert fake_client["drain"] == [
        {"reason": "native host upgrade", "wait": False, "cancel_queued": True}
    ]

    resumed = StringIO()
    assert cli.run(
        _args("--json", "resume", "drain-0123456789ab"),
        out=resumed,
    ) == 0
    assert json.loads(resumed.getvalue()) == {
        "drain_id": "drain-0123456789ab",
        "resumed": True,
        "state": "open",
    }
    assert fake_client["resume"] == ["drain-0123456789ab"]
    assert fake_client["constructed"] == [
        {
            "state_dir": str(state_dir),
            "checkout": Path.cwd(),
            "autostart": False,
            "thread": threading.get_ident(),
        },
        {
            "state_dir": None,
            "checkout": Path.cwd(),
            "autostart": False,
            "thread": threading.get_ident(),
        },
    ]


def test_native_host_upgrade_is_one_public_cli_operation(monkeypatch, tmp_path: Path):
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"verified release package")
    state_dir = tmp_path / "state"
    observed: list[dict[str, object]] = []
    result = {
        "state": "complete",
        "version": "0.4.0",
        "drain_id": "drain-0123456789ab",
        "service": "active",
        "proof_run_id": "check-native-host-proof",
    }

    def fake_upgrade(
        package_path,
        *,
        state_dir,
        checkout,
        require_pin,
        broker_sha256,
        allow_downgrade,
        cancel_queued,
        progress,
    ):
        observed.append(
            {
                "package": package_path,
                "state_dir": state_dir,
                "checkout": checkout,
                "require_pin": require_pin,
                "broker_sha256": broker_sha256,
                "allow_downgrade": allow_downgrade,
                "cancel_queued": cancel_queued,
                "progress": progress,
            }
        )
        return result

    monkeypatch.setattr(cli, "upgrade_native_host", fake_upgrade, raising=False)
    output = StringIO()

    assert cli.run(
        _args(
            "--json",
            "--state-dir",
            str(state_dir),
            "host",
            "upgrade",
            str(package),
            "--cancel-queued",
        ),
        out=output,
    ) == 0
    assert json.loads(output.getvalue()) == result
    assert observed == [
        {
            "package": package.resolve(),
            "state_dir": str(state_dir),
            "checkout": Path.cwd(),
            "require_pin": False,
            "broker_sha256": None,
            "allow_downgrade": False,
            "cancel_queued": True,
            "progress": None,
        }
    ]


def _install_result() -> dict[str, object]:
    return {
        "state": "complete",
        "operation": "install",
        "version": "0.4.1",
        "service": "active",
        "proof_run_id": "check-native-host-proof",
    }


def test_native_host_install_downloads_this_client_s_matching_bundle(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import github_release

    fetched = tmp_path / "cache/agcoord-native-host-x86_64-linux.tar.gz"
    fetched.parent.mkdir(parents=True)
    fetched.write_bytes(b"downloaded release package")
    observed: list[dict[str, object]] = []

    def fake_fetch(*, expected_broker):
        observed.append({"fetched": expected_broker})
        return fetched

    def fake_install(package_path, *, state_dir, checkout, require_pin, broker_sha256):
        observed.append(
            {
                "package": package_path,
                "require_pin": require_pin,
                "broker_sha256": broker_sha256,
            }
        )
        return _install_result()

    monkeypatch.setattr(github_release, "fetch_native_host_bundle", fake_fetch)
    monkeypatch.setattr(cli, "install_native_host", fake_install, raising=False)
    output = StringIO()

    assert cli.run(_args("--json", "host", "install", "--download"), out=output) == 0
    assert json.loads(output.getvalue()) == _install_result()
    assert observed == [
        {"fetched": None},
        {"package": fetched, "require_pin": True, "broker_sha256": None},
    ]


def test_native_host_install_carries_an_operator_digest_to_both_boundaries(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import github_release

    fetched = tmp_path / "cache/agcoord-native-host-x86_64-linux.tar.gz"
    fetched.parent.mkdir(parents=True)
    fetched.write_bytes(b"downloaded release package")
    supplied = "d" * 64
    observed: list[dict[str, object]] = []

    def fake_fetch(*, expected_broker):
        observed.append({"fetched": expected_broker})
        return fetched

    def fake_install(package_path, *, state_dir, checkout, require_pin, broker_sha256):
        observed.append({"broker_sha256": broker_sha256})
        return _install_result()

    monkeypatch.setattr(github_release, "fetch_native_host_bundle", fake_fetch)
    monkeypatch.setattr(cli, "install_native_host", fake_install, raising=False)
    output = StringIO()

    assert cli.run(
        _args("--json", "host", "install", "--download", "--broker-sha256", supplied),
        out=output,
    ) == 0
    assert observed == [{"fetched": supplied}, {"broker_sha256": supplied}]


def test_native_host_install_refuses_two_bundle_sources(tmp_path: Path):
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"verified release package")

    with pytest.raises(CoordinatorError) as failure:
        cli.run(_args("host", "install", str(package), "--download"))

    assert failure.value.code == "native-host-bundle-source-conflict"


def test_native_host_install_refuses_no_bundle_source():
    with pytest.raises(CoordinatorError) as failure:
        cli.run(_args("host", "install"))

    assert failure.value.code == "native-host-bundle-source-missing"


def test_native_host_install_user_refuses_another_bundle_source(tmp_path: Path):
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"verified release package")

    with pytest.raises(CoordinatorError) as failure:
        cli.run(_args("host", "install", "--user", str(package)))
    assert failure.value.code == "native-host-bundle-source-conflict"

    with pytest.raises(CoordinatorError) as failure:
        cli.run(_args("host", "install", "--user", "--download"))
    assert failure.value.code == "native-host-bundle-source-conflict"


def test_native_host_install_user_fetches_then_installs_without_privileges(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import github_release

    observed: list[tuple[object, ...]] = []
    downloaded = tmp_path / "cache" / "agcoord-broker-x86_64-unknown-linux-musl"
    placed = tmp_path / "libexec" / "agcoord-broker"
    state_dir = tmp_path / "state"

    def fake_fetch(*, expected_broker=None):
        observed.append(("fetch", expected_broker))
        return downloaded

    def fake_install(broker, *, state_dir, broker_sha256):
        observed.append(("install", broker, state_dir, broker_sha256))
        return {
            "state": "complete",
            "operation": "install-user",
            "version": "0.6.2",
            "broker": str(placed),
            "broker_sha256": "f" * 64,
            "state_dir": str(state_dir),
            "configured": True,
        }

    monkeypatch.setattr(github_release, "fetch_native_broker", fake_fetch)
    monkeypatch.setattr(cli, "install_user_broker", fake_install)

    output = StringIO()
    assert (
        cli.run(
            _args("host", "install", "--user", "--state-dir", str(state_dir)),
            out=output,
        )
        == 0
    )
    from agcoord import __version__

    assert observed == [
        ("fetch", None),
        ("install", downloaded, str(state_dir), None),
    ]
    lines = output.getvalue().splitlines()
    assert len(lines) == 2
    assert lines[0].startswith(f"AGCoord: using agc {__version__} (")
    assert lines[1] == (
        f"AGCoord: installed user broker 0.6.2 at {placed}; spool {state_dir} configured"
    )

    output = StringIO()
    assert (
        cli.run(
            _args("--json", "host", "install", "--user", "--broker-sha256", "f" * 64),
            out=output,
        )
        == 0
    )
    assert observed[-2:] == [("fetch", "f" * 64), ("install", downloaded, None, "f" * 64)]
    assert json.loads(output.getvalue())["operation"] == "install-user"


def test_native_host_install_refuses_an_unknown_download_adapter():
    with pytest.raises(CoordinatorError) as failure:
        cli.run(_args("host", "install", "--download", "--adapter", "gitlab"))

    assert failure.value.code == "native-host-download-unknown-adapter"


def test_native_host_install_is_one_public_cli_operation(monkeypatch, tmp_path: Path):
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"verified release package")
    state_dir = tmp_path / "state"
    observed: list[dict[str, object]] = []
    result = {
        "state": "complete",
        "operation": "install",
        "version": "0.4.0",
        "service": "active",
        "proof_run_id": "check-native-host-proof",
    }

    def fake_install(package_path, *, state_dir, checkout, require_pin, broker_sha256):
        observed.append(
            {
                "package": package_path,
                "state_dir": state_dir,
                "checkout": checkout,
                "require_pin": require_pin,
                "broker_sha256": broker_sha256,
            }
        )
        return result

    monkeypatch.setattr(cli, "install_native_host", fake_install, raising=False)
    output = StringIO()

    assert cli.run(
        _args(
            "--json",
            "--state-dir",
            str(state_dir),
            "host",
            "install",
            str(package),
        ),
        out=output,
    ) == 0
    assert json.loads(output.getvalue()) == result
    assert observed == [
        {
            "package": package.resolve(),
            "state_dir": str(state_dir),
            "checkout": Path.cwd(),
            "require_pin": False,
            "broker_sha256": None,
        }
    ]


def _clean_repository(path: Path) -> str:
    subprocess.run(["git", "init", "-q", "-b", "main", str(path)], check=True)
    for key, value in (("user.name", "AGCoord test"), ("user.email", "agcoord@example.invalid")):
        subprocess.run(["git", "-C", str(path), "config", key, value], check=True)
    (path / "tracked.txt").write_text("clean\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-q", "-m", "clean head"], check=True)
    return subprocess.run(
        ["git", "-C", str(path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _verify_from_inside_a_worker(
    tmp_path: Path,
    *,
    head_sha: str | None = None,
    submitted_checkout: bool = False,
) -> tuple[str, str, str]:
    """Run `agc verify-admission` from inside an admitted full worker.

    Returns the subcommand's exit status, its standard error, and the row's terminal status.
    `$$` is the admitted worker itself; the public command runs as its child and names that PID.
    """
    import sys

    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 1})
    client = running.start()
    checkout = tmp_path / "checkout"
    exact_head = _clean_repository(checkout)
    report = tmp_path / "report.txt"
    stderr_log = tmp_path / "stderr.txt"
    verifier_checkout = '"$2"' if submitted_checkout else '"$PWD"'
    try:
        run_id = client.submit(
            [
                "/bin/sh",
                "-c",
                '"$1" -m agcoord verify-admission --state-dir "$AGCOORD_STATE_DIR" '
                f'--checkout {verifier_checkout} --run-id "$AGCOORD_RUN_ID" --kind "$AGCOORD_RUN_KIND" '
                '--head-sha "$3" --worker-pid $$ 2>"$4"; printf %s $? >"$5"',
                "agcoord-test",
                sys.executable,
                str(checkout),
                head_sha or exact_head,
                str(stderr_log),
                str(report),
            ],
            checkout=str(checkout),
            kind="full",
            label="public admission proof",
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_id)["status"] in {"passed", "failed", "cancelled"},
            "the admitted worker never reached a terminal status",
        )
        return (
            report.read_text(encoding="utf-8"),
            stderr_log.read_text(encoding="utf-8"),
            client.status(run_id)["status"],
        )
    finally:
        running.stop()


def test_verify_admission_is_a_public_subcommand_for_an_admitted_worker(tmp_path: Path):
    exit_code, stderr, status = _verify_from_inside_a_worker(tmp_path)

    assert exit_code == "0", stderr
    assert status == "passed"
    assert "invalid choice" not in stderr


def test_verify_admission_refuses_the_submitter_checkout_for_a_gate(tmp_path: Path):
    exit_code, stderr, status = _verify_from_inside_a_worker(tmp_path, submitted_checkout=True)

    assert exit_code == "2", stderr
    assert status == "passed"
    assert "no exact broker admission" in stderr


def test_verify_admission_refuses_a_wrong_head_with_the_verifier_s_message(tmp_path: Path):
    exit_code, stderr, status = _verify_from_inside_a_worker(tmp_path, head_sha="f" * 40)

    assert exit_code == "2", stderr
    assert status == "passed"  # the wrapper decides what a refusal means; the row itself ran
    assert "invalid choice" not in stderr
    assert "error:" in stderr


def _locked_error() -> CoordinatorError:
    return CoordinatorError(
        "cannot inspect gate queue protocol in /spool/queue.sqlite3: database is locked"
    )


def test_follow_retries_a_transient_coordinator_error_and_keeps_the_verdict(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    from agcoord import queue as queue_module

    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 2.0)
    calls = {"status": 0}

    class FlakyClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-flaky"

        def status(self, run_id):
            calls["status"] += 1
            if calls["status"] == 2:
                raise _locked_error()
            return _row(run_id, "running" if calls["status"] < 3 else "passed", "check", "flaky")

        def wait_for_change(self, run_id, _seen, *, log_offset=None):
            return self.status(run_id)

        def log(self, run_id, *, offset=0):
            return _log_page(run_id, offset, "", eof=True)

    monkeypatch.setattr(cli, "CoordinatorClient", FlakyClient)

    output = StringIO()
    assert cli.run(_args("run", "--label", "flaky check", "--checkout", str(tmp_path), "--", "true"), out=output) == 0
    assert "AGCoord: accepted check-flaky" in output.getvalue()
    assert "lost contact" not in capsys.readouterr().err
    assert calls["status"] >= 3


def test_follow_reports_a_lost_stream_and_exits_75_without_claiming_a_verdict(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    from agcoord import queue as queue_module

    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 0.3)

    class LockedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "full-locked"

        def status(self, _run_id):
            raise _locked_error()

        def log(self, _run_id, *, offset=0):
            raise AssertionError("the log is not read once the status poll fails")

    monkeypatch.setattr(cli, "CoordinatorClient", LockedClient)

    output = StringIO()
    assert cli.run(_args("full", "--label", "locked full", "--checkout", str(tmp_path), "--", "true"), out=output) == 75
    captured = capsys.readouterr()
    assert output.getvalue() == "AGCoord: accepted full-locked\n"
    assert "lost contact with the coordinator while following full-locked" in captured.err
    assert "database is locked" in captured.err
    assert "was not cancelled and is still queued or running" in captured.err
    assert "`agc wait full-locked`" in captured.err
    assert "--follow" not in captured.err


def test_follow_blocks_while_queued_and_while_its_running_job_prints_nothing(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import queue as queue_module

    transcript = "first\nsecond\n"
    # Each read of the run: its status and how much of the transcript its log holds.
    reads = [
        ("queued", 0),
        ("running", 0),
        ("running", len("first\n")),
        ("passed", len(transcript)),
    ]
    state = {"read": 0}
    waits: list[tuple[str, int | None]] = []

    class FollowedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-followed"

        def status(self, run_id):
            state["read"] += 1
            return _row(run_id, reads[state["read"] - 1][0], "check", "followed")

        def wait_for_change(self, run_id, seen, *, log_offset=None):
            waits.append((seen["status"], log_offset))
            return self.status(run_id)

        def log(self, run_id, *, offset=0):
            visible = reads[state["read"] - 1][1]
            return _log_page(run_id, offset, transcript[offset:visible], eof=True)

    monkeypatch.setattr(cli, "CoordinatorClient", FollowedClient)
    monkeypatch.setattr(queue_module.time, "sleep", lambda _seconds: pytest.fail("the follower slept"))

    output = StringIO()
    assert cli.run(_args("run", "--label", "followed", "--checkout", str(tmp_path), "--", "true"), out=output) == 0
    # Queued, it waits for the run to change; running, also for its log to pass what it printed.
    assert waits == [("queued", None), ("running", 0), ("running", len("first\n"))]
    assert output.getvalue().endswith(
        "Gate queue: check-followed running as pid 5100 in /worktrees/example\n" + transcript
    )


def test_follow_prints_a_preemption_notice_and_returns_the_final_attempt(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import queue as queue_module

    notice = (
        "AGCoord: preempted by check-older at 2026-08-30T12:00:02.000Z, attempt 1; "
        "requeued at its original position as attempt 2\n"
    )
    transcript = "first attempt\n" + notice + "second attempt\n"
    # What the log holds at each status poll: the stopped attempt's output is still
    # growing when the row is first seen queued again.
    polls = [
        ("running", len("first att")),
        ("queued", len("first attempt\n" + notice)),
        ("queued", len("first attempt\n" + notice)),
        ("running", len(transcript)),
        ("failed", len(transcript)),
    ]
    state = {"poll": 0}

    class PreemptedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-preempted"

        def status(self, run_id):
            state["poll"] += 1
            status, _visible = polls[state["poll"] - 1]
            row = _row(run_id, status, "check", "preempted")
            if status == "failed":
                row["exit_status"] = 7
            return row

        def wait_for_change(self, run_id, _seen, *, log_offset=None):
            return self.status(run_id)

        def log(self, run_id, *, offset=0):
            _status, visible = polls[state["poll"] - 1]
            return _log_page(run_id, offset, transcript[offset:visible], eof=True)

    monkeypatch.setattr(cli, "CoordinatorClient", PreemptedClient)
    monkeypatch.setattr(queue_module.time, "sleep", lambda _seconds: None)

    output = StringIO()
    assert cli.run(_args("run", "--label", "preempted check", "--checkout", str(tmp_path), "--", "true"), out=output) == 7
    assert output.getvalue() == (
        "AGCoord: accepted check-preempted\n"
        "Gate queue: check-preempted running as pid 5100 in /worktrees/example\n"
        "first attempt\n"
        + notice
        + "Gate queue: check-preempted waiting at position 1 for branch feature/example\n"
        "Gate queue: check-preempted running as pid 5100 in /worktrees/example\n"
        "second attempt\n"
    )


def test_json_wait_blocks_for_the_job_s_whole_life_until_the_final_row(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import queue as queue_module

    statuses = iter(["queued", "running", "passed"])
    waits: list[str] = []

    class WaitingClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-waiting"

        def status(self, run_id):
            return _row(run_id, next(statuses), "check", "waiting")

        def wait_for_change(self, run_id, seen):
            waits.append(seen["status"])
            return self.status(run_id)

    monkeypatch.setattr(cli, "CoordinatorClient", WaitingClient)
    monkeypatch.setattr(queue_module.time, "sleep", lambda _seconds: pytest.fail("a wait slept"))

    assert cli.main(["--json", "run", "--label", "json wait", "--checkout", str(tmp_path), "--", "true"]) == 0
    assert waits == ["queued", "running"]


def test_follow_reports_a_broker_stopped_job_as_no_verdict_and_returns_its_exit_status(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    class StoppedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-stopped"

        def status(self, run_id):
            row = _row(run_id, "interrupted", "check", "stopped", failure_reason="broker-stopped")
            row["exit_status"] = 125
            return row

        def log(self, run_id, *, offset=0):
            return _log_page(run_id, offset, "", eof=True)

    monkeypatch.setattr(cli, "CoordinatorClient", StoppedClient)

    assert cli.run(_args("run", "--label", "stopped check", "--checkout", str(tmp_path), "--", "true"), out=StringIO()) == 125
    err = capsys.readouterr().err
    assert "check-stopped was interrupted (broker-stopped) and claims no verdict" in err
    assert "submit it again" in err


def test_run_reports_host_oom_interruption_without_blaming_memory_claim(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    class HostOomClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-host-oom"

        def status(self, run_id):
            row = _row(run_id, "interrupted", "check", "host-oom", failure_reason="host-oom")
            row["exit_status"] = 137
            return row

        def log(self, run_id, *, offset=0):
            return _log_page(run_id, offset, "", eof=True)

    monkeypatch.setattr(cli, "CoordinatorClient", HostOomClient)

    assert cli.run(_args("run", "--label", "host oom check", "--checkout", str(tmp_path), "--", "true"), out=StringIO()) == 137
    err = capsys.readouterr().err
    assert "check-host-oom was interrupted (host-oom) and claims no verdict" in err
    assert "host ran out of memory" in err
    assert "submit it again" in err


def test_json_wait_reports_a_lost_stream_as_a_coded_object_with_the_run_id(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    from agcoord import queue as queue_module

    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 0.3)

    class LockedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-locked"

        def status(self, _run_id):
            raise _locked_error()

    monkeypatch.setattr(cli, "CoordinatorClient", LockedClient)

    assert cli.main(["--json", "run", "--label", "lost json wait", "--checkout", str(tmp_path), "--", "true"]) == 75
    captured = capsys.readouterr()
    assert captured.out == ""
    payload = json.loads(captured.err)
    assert payload["code"] == "coordinator-unreachable"
    assert payload["run_id"] == "check-locked"
    assert "database is locked" in payload["message"]


def _interrupted_submission(monkeypatch, cancel) -> list[str]:
    """Install a client whose wait is interrupted and whose ``cancel`` is ``cancel``."""
    cancelled: list[str] = []

    class InterruptedClient:
        def __init__(self, **_options):
            pass

        def submit(self, _command, **_metadata):
            return "check-interrupted"

        def status(self, _run_id):
            # The caller's interrupt arrives while the client waits for the job.
            raise KeyboardInterrupt

        def cancel(self, run_id):
            cancelled.append(run_id)
            return cancel(run_id)

    monkeypatch.setattr(cli, "CoordinatorClient", InterruptedClient)
    return cancelled


def _main_without_escape(argv: list[str]) -> int:
    try:
        return cli.main(argv)
    except KeyboardInterrupt:
        # Raised here, the interrupt would stop the whole test session, not just this test.
        pytest.fail("the interrupt escaped the client as a traceback")


@pytest.mark.parametrize(
    ("refusal", "explained"),
    [
        (
            CoordinatorError("run check-interrupted is already passed", code="broker-run-terminal"),
            "is already passed",
        ),
        (
            CoordinatorError(
                "publication is authoritative and cannot be cancelled",
                code="broker-publication-authoritative",
            ),
            "its publication continues: wait for its result with `agc wait check-interrupted`",
        ),
    ],
    ids=["finished", "publishing"],
)
def test_an_interrupted_json_submission_reports_a_refused_cancellation_with_its_reason(
    monkeypatch,
    tmp_path: Path,
    capsys,
    refusal: CoordinatorError,
    explained: str,
):
    def refuse(_run_id):
        raise refusal

    cancelled = _interrupted_submission(monkeypatch, refuse)

    assert _main_without_escape(
        ["--json", "run", "--label", "refused", "--checkout", str(tmp_path), "--", "true"]
    ) == 130
    captured = capsys.readouterr()
    assert captured.out == ""
    payload = json.loads(captured.err)
    assert payload["code"] == "cancellation-failed"
    assert (payload["reason"], payload["run_id"]) == (refusal.code, "check-interrupted")
    assert explained in payload["message"]
    assert cancelled == ["check-interrupted"]


@pytest.mark.parametrize("as_json", [True, False], ids=["json", "streaming"])
def test_a_second_interrupt_cannot_end_the_client_while_its_cancellation_is_in_flight(
    monkeypatch,
    tmp_path: Path,
    capsys,
    as_json: bool,
):
    def cancel_under_a_second_interrupt(run_id):
        # A second Ctrl-C arrives while the broker commits the cancellation. Unless the client
        # ignores it, Python raises KeyboardInterrupt here, before the receipt is returned.
        os.kill(os.getpid(), signal.SIGINT)
        return {"run_id": run_id, "status": "cancelled", "cancel_requested": True}

    cancelled = _interrupted_submission(monkeypatch, cancel_under_a_second_interrupt)
    mode = ["--json"] if as_json else []
    # SIGINT raises KeyboardInterrupt here whatever the test runner installed.
    runner_handler = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        exit_status = _main_without_escape(
            [*mode, "run", "--label", "twice", "--checkout", str(tmp_path), "--", "true"]
        )
        handler_after = signal.getsignal(signal.SIGINT)
    finally:
        signal.signal(signal.SIGINT, runner_handler)

    assert exit_status == 130
    assert handler_after is signal.default_int_handler
    err = capsys.readouterr().err
    if as_json:
        assert json.loads(err) == {
            "code": "cancellation-requested",
            "message": "cancellation requested for check-interrupted",
            "run_id": "check-interrupted",
        }
    else:
        assert "Gate queue: cancellation requested for check-interrupted" in err
    assert cancelled == ["check-interrupted"]


def test_a_claim_delegated_to_an_overflow_pool_is_labelled_delegated():
    from agcoord.resources import resource_enforcement_summary

    receipt = {
        "requested": {"cpu": 2, "jobs": 1},
        "applied": {},
        "peak": {},
        "events": [
            {
                "at": "2026-11-11T00:00:00.000Z",
                "backend": "cgroup-v2",
                "resource": "cpu",
                "stage": "prepare",
                "status": "recorded",
                "code": "overflow-delegated",
            }
        ],
    }

    assert resource_enforcement_summary(receipt) == "delegated"


def test_cli_log_drains_multipage_output_and_follows_by_waiting_at_its_end(monkeypatch):
    from agcoord import queue as queue_module

    waits: list[int | None] = []
    status_calls: list[str] = []
    pages = ["chunk-1\n", "chunk-2\n", "chunk-3\n", "chunk-4\n"]
    full_text = "".join(pages)
    run_state = {"status": "running", "available": len("chunk-1\nchunk-2\nchunk-3\n")}

    class PagedLogClient:
        def __init__(self, **_kwargs):
            pass

        def log(self, run_id: str, *, offset: int = 0):
            if run_id == "done-run":
                for idx, chunk in enumerate(pages):
                    start = sum(len(p) for p in pages[:idx])
                    if offset == start:
                        return _log_page(run_id, offset, chunk, eof=idx == len(pages) - 1)
                return _log_page(run_id, offset, "", eof=True)

            available = run_state["available"]
            remaining = full_text[offset:available]
            piece = remaining[:8]
            return _log_page(run_id, offset, piece, eof=offset + len(piece) >= available)

        def iter_log_pages(self, run_id: str, *, offset: int = 0):
            yield from _pages_to_eof(self, run_id, offset)

        def status(self, run_id: str):
            status_calls.append(run_id)
            return _row(run_id, run_state["status"], "check", "paged log")

        def wait_for_change(self, run_id: str, _seen, *, log_offset=None):
            waits.append(log_offset)
            run_state["available"] = len(full_text)
            run_state["status"] = "passed"
            return self.status(run_id)

    monkeypatch.setattr(cli, "CoordinatorClient", PagedLogClient)
    monkeypatch.setattr(queue_module.time, "sleep", lambda _seconds: pytest.fail("the log slept"))

    non_follow = StringIO()
    assert cli.run(_args("log", "done-run"), out=non_follow) == 0
    assert non_follow.getvalue() == full_text
    assert waits == []
    assert status_calls == []

    followed = StringIO()
    assert cli.run(_args("log", "live-run", "--follow"), out=followed) == 0
    assert followed.getvalue() == full_text
    # Waits once, at the live end of the log, rather than after each of the first three pages.
    assert waits == [len("chunk-1\nchunk-2\nchunk-3\n")]
    assert status_calls == ["live-run", "live-run"]


@pytest.mark.parametrize(
    ("command", "terminal", "unwritable"),
    [("run", False, False), ("run", True, False), ("log", False, False),
     ("log", True, False), ("log", True, True)],
    ids=["piped-run", "terminal-run", "piped-log-follow", "terminal-log-follow", "unwritable-lease"],
)
def test_streaming_commands_renew_only_terminal_log_subscriptions(
    monkeypatch, tmp_path, command, terminal, unwritable,
):
    run_id = "check-streamed"
    paths = queue_paths(state_dir=tmp_path)

    def leases():
        return list((tmp_path / "log-readers").glob(f"{run_id}.*"))

    if unwritable:
        (tmp_path / "log-readers").write_text("a file occupies the directory of the leases")
    renew_now = threading.Event()
    renewed = threading.Event()
    finished = threading.Event()
    clock = [1_800_000_000]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    original_touch = Path.touch

    def touch(path, *args, **kwargs):
        original_touch(path, *args, **kwargs)
        if path.parent.name == "log-readers":
            os.utime(path, (clock[0], clock[0]))

    monkeypatch.setattr(Path, "touch", touch)

    class Terminal(StringIO):
        def isatty(self):
            return terminal

    class Client:
        def __init__(self, **_options):
            self.paths = paths

        def submit(self, _command, **_metadata):
            return run_id

        def status(self, _run_id):
            return _row(run_id, "running", "check", "streamed")

        def log(self, _run_id, *, offset=0):
            return _log_page(run_id, offset, "line\n"[offset:], eof=True)

        def wait_for_change(self, _run_id, _seen, *, log_offset=None):
            if terminal and not unwritable:
                [lease] = leases()
                assert lease.stat().st_mtime == clock[0]
                clock[0] += 5
                renew_now.set()
                assert renewed.wait(10), "the lease was not renewed during the blocked wait"
                assert lease.stat().st_mtime == clock[0]
            else:
                if unwritable:
                    assert (tmp_path / "log-readers").is_file()
                else:
                    assert not leases()
            return _row(run_id, "passed", "check", "streamed")

    # The first wait lets the CLI advance the clock while it is blocked in wait_for_change.
    # The second wait acknowledges the renewal and holds until the CLI exits the subscription.
    class RenewalEvent:
        first_wait = True

        def wait(self, interval):
            assert interval == 5
            if not self.first_wait:
                renewed.set()
                return finished.wait(10)
            self.first_wait = False
            assert renew_now.wait(10)
            return False

        def set(self):
            finished.set()
            renew_now.set()

    from agcoord import log_subscription

    if not unwritable:
        monkeypatch.setattr(log_subscription, "Event", RenewalEvent)
    monkeypatch.setattr(cli, "CoordinatorClient", Client)
    if command == "run":
        arguments = _args("run", "--label", "streamed", "--checkout", str(tmp_path), "--", "true")
    else:
        arguments = _args("log", run_id, "--follow")
    output = Terminal()
    assert cli.run(arguments, out=output) == 0
    assert output.getvalue().endswith("line\n")
    if terminal and not unwritable:
        assert finished.is_set()
        assert not leases(), "a closed reader left its lease behind"


@pytest.mark.parametrize(
    ("age", "status", "pool", "warns"),
    [(6, "running", "cloud", True), (5, "running", "cloud", False),
     (6, "passed", "cloud", False), (6, "running", "ssh", False)],
)
def test_snapshot_log_reports_the_last_cloud_copy_only_when_it_is_stale(
    monkeypatch, tmp_path, capsys, age, status, pool, warns,
):
    from agcoord import log_subscription

    run_id = "check-cloud"
    paths = queue_paths(state_dir=tmp_path)
    copied = 1_800_000_000
    monkeypatch.setattr(time, "time", lambda: copied + age)
    log_subscription.record_cloud_copy(paths.state_dir, run_id, "cloud", 5, copied, copied)

    class Client:
        def __init__(self, **_options):
            self.paths = paths

        def iter_log_pages(self, _run_id, *, offset=0):
            yield _log_page(run_id, offset, "copied output\n", eof=True)

        def status(self, _run_id):
            return {**_row(run_id, status, "check", "cloud"), "pool": pool}

    monkeypatch.setattr(cli, "CoordinatorClient", Client)
    output = StringIO()
    assert cli.run(_args("log", run_id), out=output) == 0
    assert output.getvalue() == "copied output\n"
    warning = capsys.readouterr().err
    if warns:
        assert datetime.fromtimestamp(copied, timezone.utc).isoformat() in warning
        assert "--follow" in warning
    else:
        assert warning == ""
    assert not (tmp_path / "log-readers").exists()


def test_log_follow_ends_with_75_when_the_coordinator_stays_unreachable(monkeypatch, capsys):
    from agcoord import queue as queue_module

    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 0.3)
    unknown_reads: list[str] = []
    pages_served: list[int] = []

    class LosingClient:
        """Answers the first status and log reads, then stays unreachable."""

        def __init__(self, **_options):
            pass

        def status(self, run_id):
            if run_id == "check-unknown":
                unknown_reads.append(run_id)
                raise CoordinatorError(f"unknown run: {run_id}", code="broker-run-unknown")
            return _row(run_id, "running", "check", "lost log")

        def log(self, run_id, *, offset=0):
            if pages_served:
                raise _locked_error()
            pages_served.append(offset)
            return _log_page(run_id, offset, "", eof=True)

        def wait_for_change(self, _run_id, _seen, *, log_offset=None):
            raise _locked_error()

    monkeypatch.setattr(cli, "CoordinatorClient", LosingClient)

    assert cli.run(_args("log", "check-lost", "--follow"), out=StringIO()) == 75
    err = capsys.readouterr().err
    assert "lost contact with the coordinator while following check-lost" in err
    assert "was not cancelled and is still queued or running" in err
    # The first read is not retried: an unknown run is refused at once.
    with pytest.raises(CoordinatorError, match="unknown run"):
        cli.run(_args("log", "check-unknown", "--follow"), out=StringIO())
    assert unknown_reads == ["check-unknown"]


def test_host_install_and_upgrade_print_resolved_client_path_and_version_first(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import __version__

    real_dir = tmp_path / "venv" / "bin"
    real_dir.mkdir(parents=True)
    real_agc = real_dir / "agc"
    real_agc.write_text("#!/bin/sh\n", encoding="utf-8")
    link_dir = tmp_path / "local" / "bin"
    link_dir.mkdir(parents=True)
    symlink_agc = link_dir / "agc"
    symlink_agc.symlink_to(real_agc)
    monkeypatch.setattr(sys, "argv", [str(symlink_agc)])

    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"verified release package")

    def fake_install(package_path, *, state_dir, checkout, require_pin, broker_sha256):
        return {
            "state": "complete",
            "operation": "install",
            "version": __version__,
            "service": "active",
            "proof_run_id": "check-native-host-proof",
        }

    upgrade_calls: list[dict[str, object]] = []

    def fake_upgrade(
        package_path,
        *,
        state_dir,
        checkout,
        require_pin,
        broker_sha256,
        allow_downgrade=False,
        cancel_queued=False,
        progress=None,
    ):
        upgrade_calls.append({"allow_downgrade": allow_downgrade})
        if allow_downgrade:
            if progress is not None:
                progress(f"AGCoord: downgrading 99.0.0 -> {__version__}")
            return {
                "state": "complete",
                "operation": "upgrade",
                "version": __version__,
                "previous_version": "99.0.0",
                "drain_id": "drain-0123456789ab",
                "service": "active",
                "proof_run_id": "check-native-host-proof",
            }
        if progress is not None:
            progress(f"AGCoord: upgrading 0.1.0 -> {__version__}")
        return {
            "state": "complete",
            "operation": "upgrade",
            "version": __version__,
            "previous_version": "0.1.0",
            "drain_id": "drain-0123456789ab",
            "service": "active",
            "proof_run_id": "check-native-host-proof",
        }

    monkeypatch.setattr(cli, "install_native_host", fake_install)
    monkeypatch.setattr(cli, "upgrade_native_host", fake_upgrade)

    expected_first = f"AGCoord: using agc {__version__} ({real_agc.resolve()})"

    install_out = StringIO()
    assert cli.run(_args("host", "install", str(package)), out=install_out) == 0
    install_lines = install_out.getvalue().splitlines()
    assert install_lines[0] == expected_first
    assert f"installed native host {__version__}" in install_lines[1]

    upgrade_out = StringIO()
    assert cli.run(_args("host", "upgrade", str(package)), out=upgrade_out) == 0
    upgrade_lines = upgrade_out.getvalue().splitlines()
    assert upgrade_lines[0] == expected_first
    assert upgrade_lines[1] == f"AGCoord: upgrading 0.1.0 -> {__version__}"
    assert f"upgraded native host to {__version__}" in upgrade_lines[2]
    assert upgrade_calls[-1] == {"allow_downgrade": False}

    downgrade_out = StringIO()
    assert (
        cli.run(
            _args("host", "upgrade", str(package), "--allow-downgrade"),
            out=downgrade_out,
        )
        == 0
    )
    downgrade_lines = downgrade_out.getvalue().splitlines()
    assert downgrade_lines[0] == expected_first
    assert downgrade_lines[1] == f"AGCoord: downgrading 99.0.0 -> {__version__}"
    assert f"downgraded native host to {__version__}" in downgrade_lines[2]
    assert upgrade_calls[-1] == {"allow_downgrade": True}

    json_out = StringIO()
    assert cli.run(_args("--json", "host", "upgrade", str(package)), out=json_out) == 0
    parsed = json.loads(json_out.getvalue())
    assert parsed["state"] == "complete"
    assert parsed["previous_version"] == "0.1.0"


def test_host_cli_subprocess_prints_resolved_symlink_path_and_version_first(
    tmp_path: Path,
):
    from agcoord import __version__

    src_root = Path(__file__).resolve().parent.parent / "src"
    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    agc_bin = venv_bin / "agc"
    agc_bin.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        f"sys.path.insert(0, {str(src_root)!r})\n"
        "from agcoord.cli import main\n"
        "raise SystemExit(main())\n",
        encoding="utf-8",
    )
    agc_bin.chmod(0o755)
    link_dir = tmp_path / "path-bin"
    link_dir.mkdir()
    symlink_agc = link_dir / "agc"
    symlink_agc.symlink_to(agc_bin)

    missing_package = tmp_path / "missing-agcoord-native-host-x86_64-linux.tar.gz"
    for subcommand in ("install", "upgrade"):
        completed = subprocess.run(
            [str(symlink_agc), "host", subcommand, str(missing_package)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
            env=caller_environment(),
        )
        assert completed.returncode == 2
        lines = completed.stdout.splitlines()
        assert lines == [f"AGCoord: using agc {__version__} ({agc_bin.resolve()})"]
        assert "error:" in completed.stderr


def test_learned_claims_opt_out_is_forwarded_for_every_submission(fake_client):
    for arguments in (
        ("run", "--label", "exact check", "--no-learned-claims", "--detach", "--", "true"),
        ("full", "--label", "exact gate", "--no-learned-claims", "--detach", "--", "true"),
        ("land", "123", "--label", "exact landing", "--no-learned-claims", "--detach", "--", "true"),
    ):
        assert cli.run(_args(*arguments), out=StringIO()) == 0
    assert all(call[1]["learned_claims"] is False for call in fake_client["submitted"])
    assert all(call[3]["learned_claims"] is False for call in fake_client["landed"])


def test_show_displays_the_learned_claim_and_its_basis():
    row = _row("learned", "running", "check", "learned memory")
    row.update(
        resources={"jobs": 1, "memory": 4 * 1024**3},
        submitted_resources={"jobs": 1, "memory": 8 * 1024**3},
        learned_resources={"jobs": 1, "memory": 4 * 1024**3},
        claim_basis={"memory": {"samples": 3, "highest_peak": 2791728742}},
    )
    shown = cli._format_run_show(row)
    assert "Claim identity:" in shown
    assert "Submitted resources: jobs=1, memory=8589934592" in shown
    assert "Learned resources: jobs=1, memory=4294967296" in shown
    assert "Claim basis: memory: 3 samples, highest peak 2791728742" in shown


def test_show_displays_the_prior_memory_limit_hit_receipt():
    row = _row("retried", "running", "check", "retried memory")
    row.update(memory_retry=True, memory_retry_receipt={
        "requested": {"memory": 2147483648}, "applied": {"memory": 2147483648},
        "peak": {"memory": 2147483648},
        "events": [{"resource": "memory", "code": "memory-max-hit", "status": "recorded"}],
    })
    shown = cli._format_run_show(row)
    assert "Memory retry: yes" in shown
    assert "Memory retry receipt:" in shown
    assert '"code": "memory-max-hit"' in shown
    assert '"peak": {"memory": 2147483648}' in shown


def test_host_install_and_upgrade_forward_local_image_bwrap_opt_in(monkeypatch, tmp_path: Path):
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    package.write_bytes(b"pkg")
    state_dir = tmp_path / "state"
    seen_install: list[dict[str, object]] = []
    seen_upgrade: list[dict[str, object]] = []

    def fake_install(package_path, **kwargs):
        seen_install.append({"package": package_path, **kwargs})
        return {
            "state": "complete",
            "version": cli.__version__,
            "service": "active",
            "proof_run_id": "check-proof",
        }

    def fake_upgrade(package_path, **kwargs):
        seen_upgrade.append({"package": package_path, **kwargs})
        return {
            "state": "complete",
            "version": cli.__version__,
            "active_version": cli.__version__,
            "drain_id": "drain-0123456789ab",
            "service": "active",
            "proof_run_id": "check-proof",
        }

    monkeypatch.setattr(cli, "install_native_host", fake_install)
    monkeypatch.setattr(cli, "upgrade_native_host", fake_upgrade)

    assert cli.run(
        _args("--json", "--state-dir", str(state_dir), "host", "install", str(package), "--enable-local-image-bwrap"),
        out=StringIO(),
    ) == 0
    assert seen_install[-1]["enable_local_image_bwrap"] is True

    assert cli.run(
        _args("--json", "--state-dir", str(state_dir), "host", "upgrade", str(package), "--enable-local-image-bwrap"),
        out=StringIO(),
    ) == 0
    assert seen_upgrade[-1]["enable_local_image_bwrap"] is True

    assert cli.run(
        _args("--json", "--state-dir", str(state_dir), "host", "upgrade", str(package), "--disable-local-image-bwrap"),
        out=StringIO(),
    ) == 0
    assert seen_upgrade[-1]["enable_local_image_bwrap"] is False

    with pytest.raises(SystemExit):
        _args("host", "upgrade", str(package), "--enable-local-image-bwrap", "--disable-local-image-bwrap")


def test_allocation_history_cli_reports_recorded_values_and_recorder_incidents(monkeypatch):
    receipt = {
        "captured_at": "2026-12-31T12:00:00Z", "window_seconds": 900,
        "interval_seconds": 1, "retention_seconds": 900, "state": "recorded",
        "incident": {"state": "parked", "message": "storage unavailable", "failed_at": 1, "retry_at": 61},
        "samples": [{"captured_at": "2026-12-31T11:59:00Z", "runtimes": {
            "local": {"capacities": {"cpu": 8}, "allocations": {"cpu": 4}},
            "cloud": {"capacities": {"cpu": 32}, "allocations": {"cpu": 0}},
        }}],
    }
    calls = []

    class Client:
        def allocation_history(self, *, seconds):
            calls.append(seconds)
            return deepcopy(receipt)

    monkeypatch.setattr(cli, "_client", lambda *_args: Client())
    plain = StringIO()
    assert cli.run(_args("allocation-history", "--seconds", "900"), out=plain) == 0
    assert "local cpu 4/8" in plain.getvalue()
    assert "cloud cpu 0/32" in plain.getvalue()
    assert "Recording parked: storage unavailable" in plain.getvalue()
    encoded = StringIO()
    assert cli.run(_args("allocation-history", "--json", "--seconds", "900"), out=encoded) == 0
    assert json.loads(encoded.getvalue()) == receipt
    assert calls == [900, 900]
