"""Behavioral tests for how an overflow pool's daily budget is reported to users."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from conftest import RunningCoordinator, caller_environment, wait_for


def _make_git_checkout(root: Path) -> Path:
    checkout = root / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    (checkout / ".agcoord").mkdir()
    (checkout / ".agcoord" / "overflow.json").write_text(
        json.dumps({"image": "example-toolchain:1"}), encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(checkout), "add", "."], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(checkout),
            "-c",
            "user.name=AGCoord test",
            "-c",
            "user.email=agcoord@example.invalid",
            "commit",
            "-q",
            "-m",
            "initial",
        ],
        check=True,
    )
    return checkout


def _write_pool(state_dir: Path, executor: Path) -> None:
    # Each claimed CPU reserves 2/3 CPU-hour for the 600-second start wait plus the
    # 1800-second runtime, so the 1.5 CPU-hour day covers one two-CPU reservation.
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "paid",
                        "capacities": {"jobs": 4, "cpu": 8},
                        "executor": [str(executor)],
                        "max_start_wait": 600,
                        "max_runtime": 1800,
                        "budget": {"cpu_hours_per_day": 1.5},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _write_executor(path: Path) -> Path:
    path.write_text(
        '#!/bin/sh\nwhile [ "$1" != -- ]; do shift; done\nshift\nexec "$@"\n',
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def _agc(
    state_dir: Path, command: str, *arguments: str
) -> subprocess.CompletedProcess[str]:
    # The state directory precedes the arguments, which may end with a job's own command.
    return subprocess.run(
        [sys.executable, "-m", "agcoord", command, "--state-dir", str(state_dir), *arguments],
        env=caller_environment(),
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def test_a_claim_the_pool_budget_can_never_cover_is_refused_by_agc_run(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    state_dir = tmp_path / "state"
    _write_pool(state_dir, _write_executor(tmp_path / "executor"))
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 2})
    client = running.start()
    try:
        refused = _agc(
            state_dir,
            "run",
            "--checkout",
            str(checkout),
            "--label",
            "too large for the budget",
            "--resource",
            "cpu=3",
            "--",
            "true",
        )
        assert refused.returncode != 0, (refused.stdout, refused.stderr)
        assert "overflow pool paid can never hold this claim" in refused.stderr
        assert "reserves 2 CPU-hours" in refused.stderr
        assert "daily budget of 1.5 CPU-hours" in refused.stderr
        snapshot = client.snapshot()
        assert (snapshot["active"], snapshot["queued"], snapshot["recent"]) == ([], [], [])
    finally:
        running.stop()


def test_agc_show_names_the_pool_whose_budget_keeps_a_job_waiting(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    state_dir = tmp_path / "state"
    _write_pool(state_dir, _write_executor(tmp_path / "executor"))
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 1})
    client = running.start()
    entered = tmp_path / "entered"
    release = tmp_path / "release"
    hold = [
        sys.executable,
        "-c",
        "import pathlib,sys,time\n"
        "pathlib.Path(sys.argv[1]).touch()\n"
        "while not pathlib.Path(sys.argv[2]).exists():\n"
        "    time.sleep(0.02)\n",
        str(entered),
        str(release),
    ]
    try:
        # The first two-CPU job takes the pool's whole remaining budget.
        first = client.submit(
            hold,
            checkout=str(checkout),
            label="uses the budget",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(entered.exists, "the first job did not start in the pool")
        second = client.submit(
            ["true"],
            checkout=str(checkout),
            label="waits for the budget",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(second)["blocked_by"] == ["resource:cpu", "budget:paid"],
            "the waiting job did not report the pool budget",
        )
        shown = _agc(state_dir, "show", second)
        assert shown.returncode == 0, shown.stderr
        assert "Blocked by: resource:cpu, budget:paid" in shown.stdout
        release.touch()
        wait_for(
            lambda: client.status(second)["status"] == "passed",
            "the waiting job did not run once the budget was returned",
        )
        assert client.status(second)["pool"] == "paid"
        assert client.status(first)["status"] == "passed"
    finally:
        release.touch()
        running.stop()


def test_the_snapshot_reports_reserved_budget_and_the_queued_claims_each_runtime_could_hold(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    state_dir = tmp_path / "state"
    _write_pool(state_dir, _write_executor(tmp_path / "executor"))
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 1})
    client = running.start()
    release = tmp_path / "release"

    def hold(name: str) -> tuple[Path, list[str]]:
        entered = tmp_path / f"entered-{name}"
        return entered, [
            sys.executable,
            "-c",
            "import pathlib,sys,time\n"
            "pathlib.Path(sys.argv[1]).touch()\n"
            "while not pathlib.Path(sys.argv[2]).exists():\n"
            "    time.sleep(0.02)\n",
            str(entered),
            str(release),
        ]

    def submit(command: list[str], label: str, cpu: int, overflow: bool) -> str:
        return client.submit(
            command,
            checkout=str(checkout),
            label=label,
            resources={"cpu": cpu},
            overflow=overflow,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )

    try:
        idle = client.snapshot()
        assert idle["waiting"]["cpu"] == 0
        assert set(idle["waiting"]) == set(idle["capacities"])
        assert idle["local_runtime"]["privileged"] is False
        assert isinstance(idle["local_runtime"]["capabilities"], list)
        pool = idle["overflow_pools"][0]
        assert pool["waiting"] == {"jobs": 0, "cpu": 0}
        assert pool["budget"]["reserved_cpu_hours"] == 0
        assert (pool["probe_at"], pool["probe_run_id"]) == (None, None)

        # Two CPUs never fit this one-CPU machine, so the first job runs in the pool and
        # reserves 2 x (600 + 1800) CPU-seconds of its budget day.
        pooled_entered, pooled_command = hold("pooled")
        submit(pooled_command, "runs in the pool", 2, True)
        wait_for(pooled_entered.exists, "the first job did not start in the pool")
        local_entered, local_command = hold("local")
        submit(local_command, "holds this machine", 1, False)
        wait_for(local_entered.exists, "the local job did not start")
        # The pool's remaining budget cannot cover a second two-CPU reservation, and the
        # machine's one CPU is held, so both of these wait.
        for_pool = submit(["true"], "waits for the pool", 2, True)
        for_local = submit(["true"], "waits for this machine", 1, False)
        wait_for(
            lambda: client.status(for_pool)["blocked_by"] == ["resource:cpu", "budget:paid"]
            and client.status(for_local)["status"] == "queued",
            "the two waiting jobs were not both queued",
        )

        busy = client.snapshot()
        # Only the one-CPU job could ever run on this machine.
        assert busy["waiting"]["cpu"] == 1
        pool = busy["overflow_pools"][0]
        # Only the job that allowed overflow could ever run in the pool.
        assert pool["waiting"]["cpu"] == 2
        assert pool["allocations"]["cpu"] == 2
        assert pool["budget"]["reserved_cpu_hours"] == pytest.approx(2 * 2400 / 3600)
        assert pool["budget"]["used_cpu_hours"] == pytest.approx(2 * 2400 / 3600)

        listed = subprocess.run(
            [sys.executable, "-m", "agcoord", "--json", "list", "--state-dir", str(state_dir)],
            env=caller_environment(),
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        assert listed.returncode == 0, listed.stderr
        machine = json.loads(listed.stdout)
        assert machine["waiting"]["cpu"] == 1
        assert machine["overflow_pools"][0]["waiting"]["cpu"] == 2

        release.touch()
        wait_for(
            lambda: client.status(for_pool)["status"] == "passed"
            and client.status(for_local)["status"] == "passed",
            "the waiting jobs did not finish",
        )
        done = client.snapshot()
        assert done["waiting"]["cpu"] == 0
        assert done["overflow_pools"][0]["waiting"]["cpu"] == 0
        # Finished jobs keep only the CPU time they used; nothing stays reserved.
        assert done["overflow_pools"][0]["budget"]["reserved_cpu_hours"] == 0
    finally:
        release.touch()
        running.stop()


def test_a_pool_does_not_count_a_waiting_claim_its_whole_budget_can_never_cover(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    state_dir = tmp_path / "state"
    _write_pool(state_dir, _write_executor(tmp_path / "executor"))
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 3})
    client = running.start()
    entered = tmp_path / "entered"
    release = tmp_path / "release"
    try:
        client.submit(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time\n"
                "pathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.02)\n",
                str(entered),
                str(release),
            ],
            checkout=str(checkout),
            label="holds this machine",
            resources={"cpu": 3},
            overflow=False,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(entered.exists, "the local job did not start")
        # Three CPUs reserve 2 CPU-hours, more than the pool's whole 1.5 CPU-hour day, so
        # only this machine can ever run the job even though it allowed overflow.
        waiting = client.submit(
            ["true"],
            checkout=str(checkout),
            label="too large for the pool budget",
            resources={"cpu": 3},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(waiting)["blocked_by"] == ["resource:cpu", "budget:paid"],
            "the waiting job did not report the pool budget",
        )
        snapshot = client.snapshot()
        assert snapshot["waiting"]["cpu"] == 3
        assert snapshot["overflow_pools"][0]["waiting"] == {"jobs": 0, "cpu": 0}
        release.touch()
        wait_for(
            lambda: client.status(waiting)["status"] == "passed",
            "the waiting job did not run on this machine",
        )
        assert client.status(waiting)["pool"] is None
    finally:
        release.touch()
        running.stop()

