"""Behavioral tests for overflow pool pre-start circuit breaking, requeueing, and recovery."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timezone

from conftest import RunningCoordinator, caller_environment, wait_for
from agcoord.tui import _overflow_pools_summary


def _make_git_checkout(root: Path) -> Path:
    checkout = root / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    overflow_dir = checkout / ".agcoord"
    overflow_dir.mkdir(parents=True)
    (overflow_dir / "overflow.json").write_text(
        json.dumps({"image": "example-toolchain:1"}),
        encoding="utf-8",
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


def _write_script(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


def _run_agc(state_dir: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "agcoord", *arguments, "--state-dir", str(state_dir)],
        env=caller_environment(),
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def test_broken_pool_trips_after_three_prestart_failures_and_requeues_jobs_in_order(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    attempts_log = tmp_path / "broken-attempts.log"
    broken_executor = _write_script(
        tmp_path / "broken-executor",
        f"""#!/bin/sh
echo "$AGCOORD_RUN_ID" >> '{attempts_log}'
echo "agc overflow-gcp-batch: gcloud auth print-access-token failed: token expired" >&2
exit 123
""",
    )
    backup_executor = _write_script(
        tmp_path / "backup-executor",
        """#!/bin/sh
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift
    break
  fi
  shift
done
exec "$@"
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "broken",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(broken_executor)],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                        "budget": {"cpu_hours_per_day": 1.0},
                        "probe_after": 3600,
                    },
                    {
                        "name": "backup",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(backup_executor)],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 2, "cpu": 2})
    client = running.start()
    holder_entered = tmp_path / "holder-entered"
    holder_release = tmp_path / "holder-release"
    execution_order = tmp_path / "execution-order.log"

    try:
        holder_id = client.submit(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time\n"
                "pathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.02)\n",
                str(holder_entered),
                str(holder_release),
            ],
            checkout=str(checkout),
            label="hold local",
            resources={"cpu": 2},
            overflow=False,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(holder_entered.exists, "local holder never started")

        submitted_ids: list[str] = []
        initial_sequences: list[int] = []
        for index in range(1, 5):
            run_id = client.submit(
                [
                    sys.executable,
                    "-c",
                    "import os,pathlib,sys\n"
                    "with open(sys.argv[1], 'a', encoding='utf-8') as handle:\n"
                    "    handle.write(f'{sys.argv[2]}:{os.environ.get(\"AGCOORD_OVERFLOW_POOL\", \"local\")}\\n')\n",
                    str(execution_order),
                    f"job-{index}",
                ],
                checkout=str(checkout),
                label=f"overflow job {index}",
                resources={"cpu": 2},
                overflow=True,
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )
            submitted_ids.append(run_id)
            initial_sequences.append(int(client.status(run_id)["sequence"]))

        assert initial_sequences == sorted(initial_sequences)

        for run_id in submitted_ids:
            row = wait_for(
                lambda r=run_id: (
                    s if (s := client.status(r))["status"] in {"passed", "failed", "interrupted"} else None
                ),
                f"{run_id} never finished",
            )
            assert row["status"] == "passed", row
            assert row["pool"] == "backup", row
            assert int(row["sequence"]) == initial_sequences[submitted_ids.index(run_id)]

        attempts = attempts_log.read_text(encoding="utf-8").splitlines()
        assert len(attempts) == 3

        ran_lines = execution_order.read_text(encoding="utf-8").splitlines()
        assert len(ran_lines) == 4
        # Every submitted job ran on backup and none ended interrupted; job-1 kept its
        # original sequence ahead of job-4 once requeued off broken.
        assert {line.split(":")[0] for line in ran_lines} == {"job-1", "job-2", "job-3", "job-4"}
        assert all(line.endswith(":backup") for line in ran_lines)

        snap = client.snapshot()
        pools_by_name = {pool["name"]: pool for pool in snap["overflow_pools"]}
        broken_pool = pools_by_name["broken"]
        backup_pool = pools_by_name["backup"]
        assert broken_pool["available"] is False
        assert isinstance(broken_pool["unavailable_since"], str) and broken_pool["unavailable_since"]
        assert (
            broken_pool["last_error"]
            == "agc overflow-gcp-batch: gcloud auth print-access-token failed: token expired"
        )
        assert broken_pool["budget"]["used_cpu_hours"] == 0.0
        assert backup_pool["available"] is True
        assert backup_pool["unavailable_since"] is None
        assert backup_pool["last_error"] is None

        # Check `agc list` human-readable output and `--json` output.
        listed_text = _run_agc(state_dir, "list")
        assert listed_text.returncode == 0, listed_text.stderr
        assert "broken" in listed_text.stdout
        assert "unavailable" in listed_text.stdout
        assert broken_pool["unavailable_since"] in listed_text.stdout
        assert "token expired" in listed_text.stdout

        listed_json = _run_agc(state_dir, "list", "--json")
        assert listed_json.returncode == 0, listed_json.stderr
        parsed_list = json.loads(listed_json.stdout)
        json_broken = next(p for p in parsed_list["overflow_pools"] if p["name"] == "broken")
        assert json_broken["available"] is False
        assert json_broken["unavailable_since"] == broken_pool["unavailable_since"]
        assert "token expired" in json_broken["last_error"]

        tui_summary = _overflow_pools_summary(snap)
        assert "unavailable" in tui_summary

        # Release local capacity and verify a job that cannot use backup still runs locally
        # rather than being placed on the unavailable broken pool.
        holder_release.touch()
        wait_for(
            lambda: client.status(holder_id)["status"] == "passed",
            "local holder did not finish",
        )
        local_fallback_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="local fallback",
            resources={"cpu": 2},
            overflow=True,
            runtimes=("local", "broken"),
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        fallback_row = wait_for(
            lambda: (
                s
                if (s := client.status(local_fallback_id))["status"]
                in {"passed", "failed", "interrupted"}
                else None
            ),
            "local fallback job never finished",
        )
        assert fallback_row["status"] == "passed"
        assert fallback_row["pool"] is None
        assert len(attempts_log.read_text(encoding="utf-8").splitlines()) == 3
    finally:
        holder_release.touch()
        running.stop()


def test_started_job_resets_consecutive_prestart_failure_counter(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps(["fail", "fail", "run", "fail", "fail", "run"]), encoding="utf-8")
    flaky_executor = _write_script(
        tmp_path / "flaky-executor",
        f"""#!{sys.executable}
import json, pathlib, subprocess, sys

plan_path = pathlib.Path({str(plan_file)!r})
plan = json.loads(plan_path.read_text(encoding="utf-8"))
action = plan.pop(0) if plan else "run"
plan_path.write_text(json.dumps(plan), encoding="utf-8")
if action == "fail":
    sys.stderr.write("transient registry timeout\\n")
    raise SystemExit(123)
argv = sys.argv[1:]
if "--" in argv:
    argv = argv[argv.index("--") + 1:]
raise SystemExit(subprocess.call(argv))
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "flaky",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(flaky_executor)],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                        "failure_threshold": 3,
                    },
                    {
                        "name": "spare",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(_passthrough(tmp_path / "spare-executor"))],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        # A row that fails on flaky is excluded from it and runs on spare; a row that starts
        # on flaky resets its count, so two failures, a start, and two more never trip it.
        expected = ["spare", "spare", "flaky", "spare", "spare", "flaky"]
        for idx, expected_pool in enumerate(expected, start=1):
            run_id = client.submit(
                [sys.executable, "-c", "pass"],
                checkout=str(checkout),
                label=f"job {idx}",
                resources={"cpu": 2},
                overflow=True,
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )
            row = wait_for(
                lambda r=run_id: (
                    s if (s := client.status(r))["status"] in {"passed", "failed", "interrupted"} else None
                ),
                f"{run_id} never finished",
            )
            assert row["status"] == "passed", row
            assert row["pool"] == expected_pool, row

        pool = client.snapshot()["overflow_pools"][0]
        assert pool["consecutive_prestart_failures"] == 0
        assert pool["available"] is True
        assert pool["unavailable_since"] is None
        assert pool["last_error"] is None
    finally:
        running.stop()


def test_job_exceeding_prestart_return_bound_ends_interrupted_instead_of_looping(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    attempts_log = tmp_path / "attempts.log"
    always_unstarted = _write_script(
        tmp_path / "always-unstarted",
        f"""#!/bin/sh
echo "$AGCOORD_RUN_ID" >> '{attempts_log}'
echo "cannot push job image: permission denied" >&2
exit 123
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                # Each failure excludes the row from that pool, so only a row with more
                # pools than returns can reach the bound on returns.
                "overflow_pools": [
                    {
                        "name": f"pool-{index}",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(always_unstarted)],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                        "failure_threshold": 10,
                    }
                    for index in range(1, 6)
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        run_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="bounded retries",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        row = wait_for(
            lambda: (
                s
                if (s := client.status(run_id))["status"] in {"passed", "failed", "interrupted"}
                else None
            ),
            "bounded job never reached terminal status",
        )
        assert row["status"] == "interrupted"
        assert row["exit_status"] == 125
        assert row["failure_reason"] == "overflow-not-started"
        # Default bound of 3 returns allows 4 total placement attempts before ending
        # interrupted, one on each of four pools; the fifth pool is never tried.
        assert len(attempts_log.read_text(encoding="utf-8").splitlines()) == 4
        log_text = (state_dir / "logs" / f"{run_id}.log").read_text(encoding="utf-8")
        assert "after 3 requeues" in log_text, log_text
    finally:
        running.stop()


def test_prestart_max_runtime_requeues_while_poststart_max_runtime_fails(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    mode_file = tmp_path / "executor-mode"
    executor = _write_script(
        tmp_path / "timed-executor",
        f"""#!/bin/sh
mode=$(cat '{mode_file}')
if [ "$mode" = "prestart-hang" ]; then
  trap 'echo "stopped before the job started" >&2; exit 123' TERM INT
  while :; do sleep 0.05; done
fi
'{sys.executable}' -c 'import sys; from agcoord.overflow_image import report_stage; report_stage("running", sys.exit)'
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift
    break
  fi
  shift
done
exec "$@"
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "timed",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor)],
                        "wait_threshold": 0,
                        "max_runtime": 1,
                        "failure_threshold": 1,
                        "probe_after": 3600,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 2, "cpu": 2})
    client = running.start()
    holder_entered = tmp_path / "holder-entered"
    holder_release = tmp_path / "holder-release"

    try:
        mode_file.write_text("prestart-hang", encoding="utf-8")
        holder_id = client.submit(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time\n"
                "pathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.02)\n",
                str(holder_entered),
                str(holder_release),
            ],
            checkout=str(checkout),
            label="hold local",
            resources={"cpu": 2},
            overflow=False,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(holder_entered.exists, "holder never started")

        prestart_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="prestart timeout",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        # Wait for the pool to hit max_runtime before start, mark the pool unavailable,
        # and requeue prestart_id instead of failing it as overflow-runtime-exceeded.
        wait_for(
            lambda: client.snapshot()["overflow_pools"][0]["available"] is False,
            "pre-start max_runtime did not mark pool unavailable",
            timeout=10.0,
        )
        requeued = client.status(prestart_id)
        assert requeued["status"] == "queued", requeued

        # The snapshot says when the open breaker lets a probe through: one `probe_after`
        # cooldown after the failure that opened it, with no probe out yet.
        tripped = client.snapshot()["overflow_pools"][0]

        def instant(value: str) -> datetime:
            moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)

        cooldown = instant(tripped["probe_at"]) - instant(tripped["unavailable_since"])
        assert abs(cooldown.total_seconds() - 3600) < 1, tripped
        assert tripped["probe_run_id"] is None

        holder_release.touch()
        wait_for(
            lambda: client.status(holder_id)["status"] == "passed",
            "holder never finished",
        )
        passed = wait_for(
            lambda: (
                s
                if (s := client.status(prestart_id))["status"]
                in {"passed", "failed", "interrupted"}
                else None
            ),
            "requeued pre-start job never finished locally",
        )
        assert passed["status"] == "passed", passed
        assert passed["pool"] is None

        # Now reset the pool, switch to running mode, and confirm post-start max_runtime
        # still fails with 124 / overflow-runtime-exceeded.
        mode_file.write_text("run", encoding="utf-8")
        reset = _run_agc(state_dir, "pool", "reset", "timed")
        assert reset.returncode == 0, reset.stderr

        poststart_entered = tmp_path / "poststart-entered"
        poststart_never = tmp_path / "poststart-never"
        poststart_id = client.submit(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time\n"
                "pathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.05)\n",
                str(poststart_entered),
                str(poststart_never),
            ],
            checkout=str(checkout),
            label="poststart timeout",
            resources={"cpu": 4},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(poststart_entered.exists, "poststart job never started")
        failed = wait_for(
            lambda: (
                s
                if (s := client.status(poststart_id))["status"]
                in {"passed", "failed", "interrupted"}
                else None
            ),
            "poststart job never timed out",
            timeout=10.0,
        )
        assert failed["status"] == "failed"
        assert failed["exit_status"] == 124
        assert failed["failure_reason"] == "overflow-runtime-exceeded"
        assert client.snapshot()["overflow_pools"][0]["available"] is True
    finally:
        holder_release.touch()
        running.stop()


def test_automatic_cooldown_probe_and_operator_cli_reset_restore_pool(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    mode_file = tmp_path / "probe-mode.json"
    probe_events = tmp_path / "probe-events.jsonl"
    executor = _write_script(
        tmp_path / "probe-executor",
        f"""#!{sys.executable}
import json, os, pathlib, subprocess, sys, time

cfg = json.loads(pathlib.Path({str(mode_file)!r}).read_text(encoding="utf-8"))
events = pathlib.Path({str(probe_events)!r})
run_id = os.environ["AGCOORD_RUN_ID"]
with open(events, "a", encoding="utf-8") as handle:
    handle.write(json.dumps({{"event": "enter", "run_id": run_id, "at": time.monotonic()}}) + "\\n")
delay = float(cfg.get("delay", 0.0))
if delay > 0:
    time.sleep(delay)
with open(events, "a", encoding="utf-8") as handle:
    handle.write(json.dumps({{"event": "exit", "run_id": run_id, "at": time.monotonic()}}) + "\\n")
if cfg["mode"] == "fail":
    sys.stderr.write(cfg["error"] + "\\n")
    raise SystemExit(123)
argv = sys.argv[1:]
if "--" in argv:
    argv = argv[argv.index("--") + 1:]
raise SystemExit(subprocess.call(argv))
""",
    )
    mode_file.write_text(
        json.dumps({"mode": "fail", "error": "initial auth failure", "delay": 0.0}),
        encoding="utf-8",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "probed",
                        "capacities": {"jobs": 4, "cpu": 8},
                        "executor": [str(executor)],
                        "wait_threshold": 0,
                        "max_runtime": 60,
                        "failure_threshold": 3,
                        "probe_after": 2,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        # Trip the pool with three jobs of cpu=2 (none can run locally). Each fails once,
        # which excludes it from the only pool it could use, so each ends interrupted, and
        # the three failures in a row trip the pool to unavailable.
        for index in range(1, 4):
            client.submit(
                [sys.executable, "-c", "pass"],
                checkout=str(checkout),
                label=f"probe candidate {index}",
                resources={"cpu": 2},
                overflow=True,
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )
        wait_for(
            lambda: client.snapshot()["overflow_pools"][0]["available"] is False,
            "pool never tripped to unavailable",
        )
        pool_t1 = client.snapshot()["overflow_pools"][0]
        assert pool_t1["last_error"] == "initial auth failure"
        first_since = pool_t1["unavailable_since"]

        # Submit two fresh jobs so multiple eligible jobs are waiting when cooldown expires.
        probe_events.write_text("", encoding="utf-8")
        mode_file.write_text(
            json.dumps({"mode": "fail", "error": "still broken during probe", "delay": 0.35}),
            encoding="utf-8",
        )
        job_a = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="waiting a",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        job_b = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="waiting b",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )

        # Wait for the single failed cooldown probe to complete and update last_error.
        wait_for(
            lambda: (
                client.snapshot()["overflow_pools"][0]["last_error"]
                == "still broken during probe"
            ),
            "failed cooldown probe never updated pool error",
            timeout=8.0,
        )
        pool_t2 = client.snapshot()["overflow_pools"][0]
        assert pool_t2["available"] is False
        assert pool_t2["unavailable_since"] >= first_since
        records = [
            json.loads(line)
            for line in probe_events.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        # Exactly one job was probed during that cooldown window despite capacities={"jobs": 4}.
        assert [r["event"] for r in records] == ["enter", "exit"]

        # Repair the executor and wait for the next automatic cooldown probe to restore the pool.
        mode_file.write_text(
            json.dumps({"mode": "run", "error": "", "delay": 0.0}),
            encoding="utf-8",
        )
        # The failed probe excluded its job from the pool, its only runtime, so that job
        # ended interrupted; the other became the next probe and restored the pool.
        probed_id = records[0]["run_id"]
        assert probed_id in {job_a, job_b}
        for jid in (job_a, job_b):
            row = wait_for(
                lambda r=jid: (
                    s if (s := client.status(r))["status"] in {"passed", "failed", "interrupted"} else None
                ),
                f"{jid} never finished after probe recovery",
                timeout=10.0,
            )
            if jid == probed_id:
                assert row["status"] == "interrupted", row
                assert row["failure_reason"] == "overflow-not-started"
            else:
                assert row["status"] == "passed", row
                assert row["pool"] == "probed"

        pool_restored = client.snapshot()["overflow_pools"][0]
        assert pool_restored["available"] is True
        assert pool_restored["unavailable_since"] is None
        assert pool_restored["last_error"] is None

        # Verify unknown pool error and explicit operator reset via `agc pool reset --json`.
        unknown = _run_agc(state_dir, "pool", "reset", "no-such-pool")
        assert unknown.returncode == 2
        assert "no-such-pool" in unknown.stderr

        mode_file.write_text(
            json.dumps({"mode": "fail", "error": "manual outage", "delay": 0.0}),
            encoding="utf-8",
        )
        for index in range(1, 4):
            client.submit(
                [sys.executable, "-c", "pass"],
                checkout=str(checkout),
                label=f"trip again {index}",
                resources={"cpu": 2},
                overflow=True,
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )
        wait_for(
            lambda: client.snapshot()["overflow_pools"][0]["available"] is False,
            "pool did not trip a second time",
        )
        mode_file.write_text(
            json.dumps({"mode": "run", "error": "", "delay": 0.0}),
            encoding="utf-8",
        )
        reset_json = _run_agc(state_dir, "pool", "reset", "--json", "probed")
        assert reset_json.returncode == 0, reset_json.stderr
        receipt = json.loads(reset_json.stdout)
        assert receipt == {"pool": "probed", "available": True, "reset": True}
        trip_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="after the reset",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        row = wait_for(
            lambda: (
                s
                if (s := client.status(trip_id))["status"] in {"passed", "failed", "interrupted"}
                else None
            ),
            "trip_id did not run after operator pool reset",
        )
        assert row["status"] == "passed"
    finally:
        running.stop()


def test_start_wait_timeout_after_submission_shows_a_capacity_backoff_not_an_outage(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    executor = _write_script(
        tmp_path / "accepted-executor",
        f"""#!/bin/sh
trap 'exit 123' TERM INT
'{sys.executable}' -c 'import sys; from agcoord.overflow_image import report_stage; report_stage("submitted", sys.exit)'
while :; do sleep 0.05; done
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "short",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor)],
                        "wait_threshold": 0,
                        "max_start_wait": 1,
                        "max_runtime": 3600,
                        "failure_threshold": 1,
                        "probe_after": 3600,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    running = RunningCoordinator(state_dir, capacities={"jobs": 2, "cpu": 2})
    client = running.start()
    holder_entered = tmp_path / "holder-entered"
    holder_release = tmp_path / "holder-release"
    try:
        holder_id = client.submit(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time\n"
                "pathlib.Path(sys.argv[1]).touch()\n"
                "while not pathlib.Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.02)\n",
                str(holder_entered),
                str(holder_release),
            ],
            checkout=str(checkout),
            label="hold local",
            resources={"cpu": 2},
            overflow=False,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(holder_entered.exists, "holder never started")
        waiting_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="waits for a machine",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        pool = wait_for(
            lambda: (
                p
                if (p := client.snapshot()["overflow_pools"][0])["capacity_backoff"]
                else None
            ),
            "the start-wait timeout did not back the pool off",
            timeout=10.0,
        )
        assert pool["available"] is True
        assert pool["unavailable_since"] is None
        assert pool["consecutive_prestart_failures"] == 0
        assert pool["consecutive_start_wait_timeouts"] == 1
        assert pool["capacity_backoff"]["reason"] == "overflow-start-wait-exceeded"
        until = pool["capacity_backoff"]["until"]
        waiting_status = client.status(waiting_id)
        assert waiting_status["status"] == "queued"
        assert waiting_status["blocked_by"] == ["resource:cpu", "backoff:short"]
        shown = _run_agc(state_dir, "show", waiting_id)
        assert shown.returncode == 0, shown.stderr
        assert "Blocked by: resource:cpu, backoff:short" in shown.stdout

        listed_text = _run_agc(state_dir, "list")
        assert listed_text.returncode == 0, listed_text.stderr
        assert f"overflow pool short backing off until {until}" in listed_text.stdout
        assert "unavailable" not in listed_text.stdout
        listed_json = json.loads(_run_agc(state_dir, "list", "--json").stdout)
        assert listed_json["overflow_pools"][0]["capacity_backoff"]["until"] == until
        assert listed_json["queued"][0]["blocked_by"] == ["resource:cpu", "backoff:short"]
        summary = _overflow_pools_summary(client.snapshot())
        assert f"backing off until {until}" in summary
        assert "unavailable" not in summary

        # Resetting a pool that is only backing off ends the backoff and says so.
        reset = _run_agc(state_dir, "pool", "reset", "short")
        assert reset.returncode == 0, reset.stderr
        assert "already available" not in reset.stdout + reset.stderr
        assert "reset overflow pool short" in reset.stdout

        # During the backoff the job runs locally once capacity frees.
        holder_release.touch()
        passed = wait_for(
            lambda: (
                s
                if (s := client.status(waiting_id))["status"]
                in {"passed", "failed", "interrupted"}
                else None
            ),
            "the waiting job never ran locally",
        )
        assert passed["status"] == "passed", passed
        assert passed["pool"] is None
        assert client.status(holder_id)["status"] == "passed"
    finally:
        holder_release.touch()
        running.stop()


def test_probe_time_is_reported_only_once_no_job_runs_in_the_unavailable_pool(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    mode = tmp_path / "mode"
    mode.write_text("run", encoding="utf-8")
    executor = _write_script(
        tmp_path / "executor",
        f"""#!/bin/sh
if [ "$(cat '{mode}')" = "fail" ]; then
  echo "executor refused before start" >&2
  exit 123
fi
'{sys.executable}' -c 'import sys; from agcoord.overflow_image import report_stage; report_stage("running", sys.exit)'
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift
    break
  fi
  shift
done
exec "$@"
""",
    )
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "busy",
                        "capacities": {"jobs": 2, "cpu": 4},
                        "executor": [str(executor)],
                        "wait_threshold": 0,
                        "max_runtime": 3600,
                        "failure_threshold": 1,
                        "probe_after": 3600,
                    },
                    {
                        # Keeps the job that fails on busy queued: it is excluded from busy
                        # but may still wait for this pool.
                        "name": "spare",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor)],
                        "wait_threshold": 3600,
                        "max_runtime": 3600,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 1})
    client = running.start()
    entered = tmp_path / "entered"
    release = tmp_path / "release"

    def submit(command: list[str], label: str) -> str:
        return client.submit(
            command,
            checkout=str(checkout),
            label=label,
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )

    try:
        holder = submit(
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
            "runs in the pool",
        )
        wait_for(entered.exists, "the holder did not start in the pool")
        assert client.status(holder)["pool"] == "busy"

        mode.write_text("fail", encoding="utf-8")
        second = submit([sys.executable, "-c", "pass"], "opens the breaker")
        wait_for(
            lambda: client.snapshot()["overflow_pools"][0]["available"] is False,
            "the pre-start failure did not open the breaker",
            timeout=20.0,
        )
        # The broker lets no probe through while the holder still runs in the pool, so
        # the snapshot promises no probe time.
        opened = client.snapshot()["overflow_pools"][0]
        assert opened["allocations"]["cpu"] == 2, opened
        assert opened["probe_at"] is None, opened
        assert opened["probe_run_id"] is None, opened

        release.touch()
        wait_for(
            lambda: client.status(holder)["status"] == "passed",
            "the holder never finished",
        )
        # The holder started there, which closed the breaker again; the job that opened it
        # is excluded from the pool, so a fresh job opens it once more, now with the pool
        # idle.
        third = submit([sys.executable, "-c", "pass"], "opens the breaker again")
        # With the pool idle, the cooldown is all that keeps the probe back.
        idle = wait_for(
            lambda: (
                pool
                if (pool := client.snapshot()["overflow_pools"][0])["probe_at"] is not None
                else None
            ),
            "the idle unavailable pool reported no probe time",
        )
        assert idle["available"] is False, idle

        def instant(value: str) -> datetime:
            moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)

        cooldown = instant(idle["probe_at"]) - instant(idle["unavailable_since"])
        assert abs(cooldown.total_seconds() - 3600) < 1, idle
        for waiting_id in (second, third):
            row = client.status(waiting_id)
            assert row["status"] == "queued", row
            assert "excluded-pool:busy" in row["blocked_by"], row
            client.cancel(waiting_id)
    finally:
        release.touch()
        running.stop()



def _passthrough_unless_marked(path: Path, attempts_log: Path) -> Path:
    """An executor that fails before start (123) for a command naming MISSING-IMAGE.

    It records the run ID of every placement it receives and runs any other command."""
    return _write_script(
        path,
        f"""#!{sys.executable}
import os, subprocess, sys
with open({str(attempts_log)!r}, "a", encoding="utf-8") as handle:
    handle.write(os.environ["AGCOORD_RUN_ID"] + "\\n")
argv = sys.argv[1:]
argv = argv[argv.index("--") + 1:]
if any("MISSING-IMAGE" in item for item in argv):
    sys.stderr.write("cannot send toolchain image to the destination\\n")
    raise SystemExit(123)
raise SystemExit(subprocess.call(argv))
""",
    )


def _passthrough(path: Path) -> Path:
    return _write_script(
        path,
        """#!/bin/sh
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift
    break
  fi
  shift
done
exec "$@"
""",
    )


def _pools_config(state_dir: Path, pools: list[dict]) -> None:
    state_dir.mkdir(parents=True, mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps({"overflow_pools": pools}), encoding="utf-8"
    )


def _terminal(client, run_id: str) -> dict:
    return wait_for(
        lambda: (
            s
            if (s := client.status(run_id))["status"] in {"passed", "failed", "interrupted"}
            else None
        ),
        f"{run_id} never finished",
    )


def _marked_command() -> list[str]:
    return [sys.executable, "-c", "pass", "MISSING-IMAGE"]


def test_a_row_that_fails_before_start_on_a_pool_runs_on_the_next_allowed_pool(
    tmp_path: Path,
):
    """#584's worked example: the failure belongs to the row, so the pool's breaker never
    trips, and the row must not keep returning to the pool until its returns run out."""
    checkout = _make_git_checkout(tmp_path)
    picky_log = tmp_path / "picky.log"
    picky = _passthrough_unless_marked(tmp_path / "picky-executor", picky_log)
    other = _passthrough(tmp_path / "other-executor")
    state_dir = tmp_path / "state"
    _pools_config(
        state_dir,
        [
            {
                "name": "picky",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [str(picky)],
                "wait_threshold": 0,
                "max_runtime": 60,
                "failure_threshold": 10,
            },
            {
                "name": "other",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [str(other)],
                "wait_threshold": 0,
                "max_runtime": 60,
            },
        ],
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        run_id = client.submit(
            _marked_command(),
            checkout=str(checkout),
            label="needs an image picky lacks",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        row = _terminal(client, run_id)
        assert row["status"] == "passed", row
        assert row["pool"] == "other", row
        assert picky_log.read_text(encoding="utf-8").splitlines() == [run_id]
        picky_state = client.snapshot()["overflow_pools"][0]
        # The breaker counted the failure exactly as before.
        assert picky_state["consecutive_prestart_failures"] == 1
        assert picky_state["available"] is True
    finally:
        running.stop()


def test_a_row_with_no_runtime_left_ends_interrupted_at_once_naming_the_excluded_pools(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    picky_log = tmp_path / "picky.log"
    picky = _passthrough_unless_marked(tmp_path / "picky-executor", picky_log)
    state_dir = tmp_path / "state"
    _pools_config(
        state_dir,
        [
            {
                "name": "picky",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [str(picky)],
                "wait_threshold": 0,
                "max_runtime": 60,
                "failure_threshold": 10,
            }
        ],
    )
    # This machine can never hold two CPUs, so picky was the row's only runtime.
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        run_id = client.submit(
            _marked_command(),
            checkout=str(checkout),
            label="nowhere left",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        row = _terminal(client, run_id)
        assert row["status"] == "interrupted", row
        assert row["exit_status"] == 125
        assert row["failure_reason"] == "overflow-not-started"
        assert picky_log.read_text(encoding="utf-8").splitlines() == [run_id]
        log_text = (state_dir / "logs" / f"{run_id}.log").read_text(encoding="utf-8")
        assert "no runtime left" in log_text and "picky" in log_text, log_text
    finally:
        running.stop()


def test_a_pool_exclusion_is_reported_survives_a_restart_and_is_cleared_by_pool_reset(
    tmp_path: Path,
):
    checkout = _make_git_checkout(tmp_path)
    picky_log = tmp_path / "picky.log"
    picky = _passthrough_unless_marked(tmp_path / "picky-executor", picky_log)
    later = _passthrough(tmp_path / "later-executor")
    state_dir = tmp_path / "state"
    _pools_config(
        state_dir,
        [
            {
                "name": "picky",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [str(picky)],
                "wait_threshold": 0,
                "max_runtime": 60,
                "failure_threshold": 10,
            },
            {
                # Still allowed, but the row has not waited long enough for it.
                "name": "later",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [str(later)],
                "wait_threshold": 3600,
                "max_runtime": 60,
            },
        ],
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    run_id = None
    try:
        run_id = client.submit(
            _marked_command(),
            checkout=str(checkout),
            label="excluded from picky",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        row = wait_for(
            lambda: (
                s
                if (s := client.status(run_id))["status"] == "queued"
                and "excluded-pool:picky" in s["blocked_by"]
                else None
            ),
            "the row never reported its exclusion from picky",
        )
        assert row["pool"] is None

        def reported() -> None:
            shown = _run_agc(state_dir, "show", run_id, "--json")
            assert shown.returncode == 0, shown.stderr
            assert "excluded-pool:picky" in json.loads(shown.stdout)["blocked_by"], shown.stdout
            listed = json.loads(_run_agc(state_dir, "list", "--json").stdout)
            row = next(item for item in listed["queued"] if item["run_id"] == run_id)
            assert "excluded-pool:picky" in row["blocked_by"], row
            text = _run_agc(state_dir, "show", run_id)
            assert "excluded-pool:picky" in text.stdout, text.stdout
            pools = {pool["name"]: pool for pool in client.snapshot()["overflow_pools"]}
            # The row waits for later, never for picky.
            assert pools["picky"]["waiting"].get("cpu", 0) == 0, pools["picky"]
            assert pools["later"]["waiting"].get("cpu") == 2, pools["later"]

        reported()
        running.stop()
        running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
        client = running.start()
        time.sleep(0.5)
        assert client.status(run_id)["status"] == "queued"
        reported()
        assert picky_log.read_text(encoding="utf-8").splitlines() == [run_id]

        reset = _run_agc(state_dir, "pool", "reset", "picky")
        assert reset.returncode == 0, reset.stderr
        # The reset makes picky eligible again; the row fails there once more and is
        # excluded again rather than looping.
        wait_for(
            lambda: len(picky_log.read_text(encoding="utf-8").splitlines()) == 2,
            "pool reset did not make picky eligible for the row again",
        )
        wait_for(
            lambda: "excluded-pool:picky" in client.status(run_id)["blocked_by"],
            "the row was not excluded from picky again",
        )
    finally:
        if run_id is not None:
            client.cancel(run_id)
        running.stop()
