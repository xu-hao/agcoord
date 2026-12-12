"""Behavioral tests for the stage times an overflow executor reports for a placed job."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord.queue import CoordinatorClient, CoordinatorError

from conftest import RunningCoordinator, caller_environment, wait_for


def _checkout(root: Path) -> Path:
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


def _show(state_dir: Path, run_id: str) -> dict[str, object]:
    shown = subprocess.run(
        [sys.executable, "-m", "agcoord", "--json", "show", run_id, "--state-dir", str(state_dir)],
        env=caller_environment(),
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert shown.returncode == 0, shown.stderr
    return json.loads(shown.stdout)


def test_agc_show_reports_the_stage_times_an_executor_reported(tmp_path: Path):
    checkout = _checkout(tmp_path)
    receipts = tmp_path / "running-receipts.json"
    # An executor that reports its stages through the Python client, as the built-in
    # executors do, and then runs the carried command here.
    executor = tmp_path / "reporting-executor"
    executor.write_text(
        f"""#!{sys.executable}
import json, os, sys
from agcoord.overflow_image import report_stage
from agcoord.queue import CoordinatorClient

def say(message):
    print(message, file=sys.stderr, flush=True)

report_stage("image-pushed", say)
report_stage("submitted", say)
client = CoordinatorClient(state_dir=os.environ["AGCOORD_STATE_DIR"], autostart=False)
first = client.report_overflow_stage("running")
again = client.report_overflow_stage("running")
with open(sys.argv[1], "w", encoding="utf-8") as receipts:
    json.dump([first, again], receipts)
command = sys.argv[sys.argv.index("--") + 1:]
os.execvp(command[0], command)
""",
        encoding="utf-8",
    )
    executor.chmod(0o755)
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [
                    {
                        "name": "elsewhere",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor), str(receipts)],
                        "max_runtime": 600,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 2, "cpu": 1})
    try:
        client = running.start()
        placed_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="placed",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        local_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="local",
            resources={"cpu": 1},
            overflow=False,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        for run_id in (placed_id, local_id):
            wait_for(
                lambda run_id=run_id: client.status(run_id)["status"] == "passed",
                f"{run_id} never passed",
            )

        shown = _show(state_dir, placed_id)
        assert shown["pool"] == "elsewhere"
        stages = shown["overflow_stages"]
        assert set(stages) == {
            "placed",
            "image_pushed",
            "submitted",
            "scheduled",
            "running",
            "finished",
        }
        # Nobody observed a scheduling stage, so none is invented.
        assert stages["scheduled"] is None
        observed = [
            stages[name]
            for name in ("placed", "image_pushed", "submitted", "running", "finished")
        ]
        assert all(isinstance(moment, str) for moment in observed), stages
        assert observed == sorted(observed), stages
        # The first report of a stage is the one recorded.
        assert json.loads(receipts.read_text(encoding="utf-8")) == [
            stages["running"],
            stages["running"],
        ]
        assert stages["finished"] == shown["finished_at"]

        assert _show(state_dir, local_id)["overflow_stages"] is None
    finally:
        running.stop()


def test_overflow_stage_refuses_an_outside_caller_reporting_its_own_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    checkout = _checkout(tmp_path)
    entered = tmp_path / "entered"
    release = tmp_path / "release"
    executor = tmp_path / "waiting-executor"
    executor.write_text(
        f"""#!{sys.executable}
import os, sys, time
open(sys.argv[1], "w", encoding="utf-8").close()
while not os.path.exists(sys.argv[2]):
    time.sleep(0.01)
command = sys.argv[sys.argv.index("--") + 1:]
os.execvp(command[0], command)
""",
        encoding="utf-8",
    )
    executor.chmod(0o755)
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "overflow_pools": [{
                    "name": "elsewhere",
                    "capacities": {"jobs": 1, "cpu": 4},
                    "executor": [str(executor), str(entered), str(release)],
                    "max_runtime": 600,
                }]
            }
        ),
        encoding="utf-8",
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 2, "cpu": 1})
    try:
        client = running.start()
        run_id = client.submit(
            [sys.executable, "-c", "pass"],
            checkout=str(checkout),
            label="placed",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(entered.exists, "the placed executor did not start")
        monkeypatch.setenv("AGCOORD_RUN_ID", run_id)
        monkeypatch.setenv("AGCOORD_STATE_DIR", str(state_dir))
        outsider = CoordinatorClient(state_dir=state_dir, autostart=False)
        with pytest.raises(CoordinatorError) as refused:
            outsider.report_overflow_stage("running")
        assert refused.value.code == "broker-overflow-stage-refused"
        assert client.status(run_id)["overflow_stages"]["running"] is None
        release.write_text("release", encoding="utf-8")
        wait_for(lambda: client.status(run_id)["status"] == "passed", "the run did not pass")
    finally:
        running.stop()


def test_a_cloud_executor_resends_submitted_until_the_broker_accepts_it_within_a_bound():
    from agcoord.overflow_gcp import StageReports

    answers = iter([False, False, True])
    sent: list[str] = []

    def report(stage: str, _say) -> bool:
        sent.append(stage)
        return next(answers) if stage == "submitted" else True

    stages = StageReports(report, lambda _line: None, attempts=4)
    for _observation in range(5):
        stages.submitted()
    assert sent == ["submitted"] * 3

    refused: list[str] = []
    bounded = StageReports(
        lambda stage, _say: refused.append(stage) is not None, lambda _line: None, attempts=2
    )
    for _observation in range(5):
        bounded.submitted()
    assert refused == ["submitted", "submitted"]
