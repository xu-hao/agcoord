"""Behavioral tests for what a broker's exit does to the cleanup an overflow executor handed off.

A stopped overflow executor hands the deletion of its remote job to a process that outlives
the broker's kill of the executor's process group.  A service manager that stops the broker's
service ends every process still in the service as soon as the broker has exited, so a broker
that leads its session, as the managed service and a broker that ``agc`` starts do, waits for
the processes its jobs left in that session before it exits.
"""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import uuid

import pytest

from agcoord.queue import CoordinatorClient
from conftest import (
    RunningCoordinator,
    caller_environment,
    native_broker_executable,
    wait_for,
)


#: The start of the line a broker writes when it waits for processes its jobs left.
WAITING = "AGCoord: waiting up to "
#: The start of the line a broker writes when one of them outlasts its wait.
LEFT_BEHIND = "AGCoord: incident: the broker exits with "

# The handed-off cleanup records its process, then waits until the test releases it, standing
# in for a provider call that is still in flight, and only then records that it finished.
CLEANUP = (
    'echo "$$" > "$1/cleanup.tmp" && mv "$1/cleanup.tmp" "$1/cleanup"; '
    'read -r _ < "$1/release"; touch "$1/cleaned"'
)

# A placed job's executor that waits until it is stopped and then hands off its cleanup
# through the same call a built-in executor uses: ``google-cloud`` hands it off as the Batch and
# Cloud Run executors do, and ``ssh`` as the SSH executor does, through a fake ``ssh`` whose
# destination is this machine and whose container tool removes the container slowly.
EXECUTOR = """#!{python}
import os
import sys
from pathlib import Path

from agcoord.overflow_image import (
    Stopped,
    ignore_stop_signals,
    report_stage,
    run_detached,
    stop_on_signals,
)
from agcoord.overflow_ssh import SshExecutor


def say(message):
    print(message, file=sys.stderr, flush=True)


work = Path(sys.argv[1])
handoff = sys.argv[2]
stops = stop_on_signals()
try:
    report_stage("running", say)
    (work / "placed").touch()
    while True:
        stops.sleep(60)
except Stopped:
    ignore_stop_signals()
    if handoff == "ssh":
        os.environ["PATH"] = str(work / "bin") + os.pathsep + os.environ["PATH"]
        SshExecutor(
            destination="destination",
            ssh_options=[],
            local_tool="docker",
            remote_tool=str(work / "bin" / "remote-tool"),
            passed_environment=[],
        ).cleanup("agcoord-job", "agcoord-image", detached=True)
    else:
        run_detached([["sh", "-c", {cleanup!r}, "cleanup", str(work)]])
    sys.exit(143)
"""

# A fake ``ssh`` that skips its options and destination and runs the remote command here.
FAKE_SSH = """#!/bin/sh
while [ "$1" = -o ]; do shift 2; done
shift
exec sh -c "$1"
"""

# The destination's container tool: removing the job's container is the slow cleanup.
FAKE_REMOTE_TOOL = """#!/bin/sh
[ "$1" = rm ] || exit 0
exec sh -c {cleanup} cleanup {work}
"""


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


def _work(root: Path) -> Path:
    work = root / "work"
    (work / "bin").mkdir(parents=True)
    for name, body in (
        ("ssh", FAKE_SSH),
        (
            "remote-tool",
            FAKE_REMOTE_TOOL.format(cleanup=shlex.quote(CLEANUP), work=shlex.quote(str(work))),
        ),
    ):
        path = work / "bin" / name
        path.write_text(body, encoding="utf-8")
        path.chmod(0o755)
    os.mkfifo(work / "release")
    return work


def _state_dir(root: Path, work: Path, handoff: str = "google-cloud") -> Path:
    executor = root / "executor"
    executor.write_text(
        EXECUTOR.format(python=sys.executable, cleanup=CLEANUP), encoding="utf-8"
    )
    executor.chmod(0o755)
    state_dir = root / "state"
    state_dir.mkdir(mode=0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                # A stop interrupts running jobs at once.
                "stop_grace": 0,
                "overflow_pools": [
                    {
                        "name": "elsewhere",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor), str(work), handoff],
                        "max_runtime": 600,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return state_dir


def _place(client: CoordinatorClient, checkout: Path, work: Path) -> str:
    run_id = client.submit(
        [sys.executable, "-c", "pass"],
        checkout=str(checkout),
        label="placed",
        resources={"cpu": 2},
        overflow=True,
        caller_pid=os.getpid(),
        environment=caller_environment(),
    )
    wait_for(lambda: (work / "placed").exists(), f"{run_id} was never placed")
    return run_id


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


def _release(work: Path) -> None:
    """Let the handed-off cleanup finish."""

    def opened() -> int | None:
        try:
            return os.open(work / "release", os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            if error.errno == errno.ENXIO:
                return None
            raise

    descriptor = wait_for(opened, "the handed-off cleanup never waited to be released")
    try:
        os.write(descriptor, b"go\n")
    finally:
        os.close(descriptor)


def _cleanup_process(work: Path) -> int:
    return int((work / "cleanup").read_text(encoding="utf-8"))


def _end_cleanup(work: Path) -> None:
    """Kill the handed-off cleanup's process group if it is still running."""
    try:
        group = os.getpgid(_cleanup_process(work))
    except (FileNotFoundError, ProcessLookupError):
        return
    try:
        os.killpg(group, signal.SIGKILL)
    except ProcessLookupError:
        pass


@pytest.mark.parametrize("handoff", ["google-cloud", "ssh"])
def test_a_stopped_broker_exits_only_after_the_cleanup_its_executor_handed_off(
    tmp_path: Path, handoff: str
):
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work, handoff)
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1}, new_session=True)
    client = running.start()
    try:
        run_id = _place(client, checkout, work)
        os.kill(running.pid, signal.SIGTERM)
        wait_for(
            lambda: (work / "cleanup").exists(),
            "the stopped executor never handed off its cleanup",
        )
        wait_for(
            lambda: not running.is_running() or WAITING in running.stderr_text(),
            "the broker neither exited nor waited for the handed-off cleanup",
        )
        # A service manager ends whatever is left in the broker's service once the broker
        # has exited, so exiting now would kill the deletion of the remote job.
        assert running.is_running(), (
            "the broker exited while the cleanup its stopped executor handed off was still "
            f"running: {running.stderr_text()}"
        )
        stderr = running.stderr_text()
        waiting = [line for line in stderr.splitlines() if line.startswith(WAITING)]
        assert len(waiting) == 1 and str(work) in waiting[0], stderr
        _release(work)
        assert running.wait(timeout=10) == 0, running.stderr_text()
        assert (work / "cleaned").exists()
        assert LEFT_BEHIND not in running.stderr_text()

        shown = _show(state_dir, run_id)
        assert (shown["status"], shown["failure_reason"]) == ("interrupted", "broker-stopped")
    finally:
        _end_cleanup(work)
        running.stop()


def test_a_stopped_broker_reports_and_leaves_a_cleanup_that_outlasts_its_wait(
    tmp_path: Path,
):
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work)
    running = RunningCoordinator(
        state_dir,
        capacities={"jobs": 1, "cpu": 1},
        options=["--cleanup-grace", "0.5"],
        new_session=True,
    )
    client = running.start()
    try:
        _place(client, checkout, work)
        os.kill(running.pid, signal.SIGTERM)
        assert running.wait(timeout=10) == 0, running.stderr_text()
        stderr = running.stderr_text()
        incidents = [line for line in stderr.splitlines() if line.startswith(LEFT_BEHIND)]
        assert len(incidents) == 1 and str(work) in incidents[0], stderr
        # The broker does not end what it leaves: without a service manager, the cleanup
        # still finishes.
        wait_for(lambda: (work / "cleanup").exists(), "the left cleanup never started")
        _release(work)
        wait_for(lambda: (work / "cleaned").exists(), "the left cleanup never finished")
    finally:
        _end_cleanup(work)
        running.stop()


def _systemd_user_available() -> bool:
    try:
        completed = subprocess.run(
            ["systemctl", "--user", "is-system-running"],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
    return completed.stdout.strip() in {"running", "degraded"}


def _unit_active(unit: str) -> bool:
    completed = subprocess.run(
        ["systemctl", "--user", "is-active", unit],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )
    return completed.stdout.strip() in {"active", "activating", "deactivating", "reloading"}


@pytest.mark.skipif(
    os.environ.get("AGCOORD_TEST_SYSTEMD_USER") != "1",
    reason="set AGCOORD_TEST_SYSTEMD_USER=1 to run a broker in a transient user service",
)
def test_stopping_a_kill_mode_mixed_service_keeps_the_handed_off_cleanup(tmp_path: Path):
    """The broker is the main process of a test-owned transient user service with the
    installed unit's ``KillMode=mixed``, which ends every process left in the service once its
    main process has exited."""
    if not _systemd_user_available():
        pytest.fail("AGCOORD_TEST_SYSTEMD_USER is set but no user service manager is running")
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work)
    config = json.loads((state_dir / "config.json").read_text(encoding="utf-8"))
    config["native_broker"] = {"path": str(native_broker_executable()), "allow_development": True}
    (state_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
    stderr_path = tmp_path / "broker-stderr"
    unit = f"agcoord-test-{uuid.uuid4().hex}.service"
    subprocess.run(
        [
            "systemd-run",
            "--user",
            "--quiet",
            "--collect",
            f"--unit={unit}",
            "--property=KillMode=mixed",
            "--property=TimeoutStopSec=infinity",
            "--property=StandardOutput=null",
            f"--property=StandardError=append:{stderr_path}",
            "--",
            str(native_broker_executable()),
            "serve",
            "--state-dir",
            str(state_dir),
            "--capacity",
            "jobs=1",
            "--capacity",
            "cpu=1",
            "--idle-timeout",
            "600",
        ],
        check=True,
        timeout=30,
    )

    def stderr() -> str:
        try:
            return stderr_path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return ""

    try:
        client = CoordinatorClient(state_dir=state_dir, autostart=False)
        wait_for(lambda: client.snapshot(), "the broker in the transient service never served")
        _place(client, checkout, work)
        subprocess.run(
            ["systemctl", "--user", "stop", "--no-block", unit], check=True, timeout=30
        )
        wait_for(
            lambda: not _unit_active(unit) or WAITING in stderr(),
            "the service neither stopped nor waited for the handed-off cleanup",
        )
        if _unit_active(unit):
            _release(work)
        wait_for(lambda: not _unit_active(unit), "the service never stopped", timeout=30)
        assert (work / "cleaned").exists(), (
            "stopping the broker's service killed the cleanup its stopped executor had handed "
            f"off: {stderr()}"
        )
    finally:
        _end_cleanup(work)
        if _unit_active(unit):
            subprocess.run(
                ["systemctl", "--user", "kill", "--signal=SIGKILL", unit],
                check=False,
                timeout=30,
            )
            subprocess.run(["systemctl", "--user", "stop", unit], check=False, timeout=30)
        subprocess.run(
            ["systemctl", "--user", "reset-failed", unit],
            capture_output=True,
            check=False,
            timeout=30,
        )
