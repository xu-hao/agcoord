"""Behavioral tests for what a broker's exit does to the cleanup an overflow executor handed off.

A stopped overflow executor hands the deletion of its remote job to a process that outlives
the broker's kill of the executor's process group and stays in the broker's cgroup.  The
managed service's ``KillMode=mixed`` ends every process still in the service as soon as the
broker has exited, so the managed broker waits for the processes still in its own cgroup
before it exits.  A broker that a client started leaves them running and exits at once.

The development broker's ``--cleanup-grace`` makes any broker wait as the managed one does,
and ``--cleanup-cgroup`` names a directory whose ``cgroup.procs`` stands for the broker's own
cgroup, which the fake executor fills with what it leaves behind, as the kernel would.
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
import time
import uuid

import pytest

from agcoord.queue import CoordinatorClient
from conftest import (
    HANG_GUARD,
    RunningCoordinator,
    broker_listening,
    caller_environment,
    native_broker_executable,
    wait_for,
)


#: The start of the line a broker writes when it waits for the processes still in its cgroup.
WAITING = "AGCoord: waiting up to "
#: The start of the line a broker writes when one of them outlasts its wait.
LEFT_BEHIND = "AGCoord: incident: the broker exits after waiting "

# The handed-off cleanup records its process, then waits until the test releases it, standing
# in for a provider call that is still in flight, and only then records that it finished.
CLEANUP = (
    'echo "$$" > "$1/cleanup.tmp" && mv "$1/cleanup.tmp" "$1/cleanup"; '
    'read -r _ < "$1/release"; touch "$1/cleaned"'
)

# A placed job's executor that hands off its cleanup through the same call a built-in executor
# uses: ``google-cloud`` hands it off as the Batch and Cloud Run executors do, and ``ssh`` as the
# SSH executor does, through a fake ``ssh`` whose destination is this machine and whose
# container tool removes the container slowly.  A ``stopped`` executor runs until it is stopped
# and then cleans up; a ``finished`` one cleans up and ends at once.  Either then lists the
# processes it leaves behind in the stand-in for the broker's cgroup.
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


def clean_up():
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
    own = str(os.getpid())
    left = []
    for entry in os.listdir("/proc"):
        try:
            stat = Path("/proc", entry, "stat").read_text()
        except OSError:
            continue
        if stat.rsplit(")", 1)[1].split()[1] == own:
            left.append(entry)
    listed = work / "cgroup" / "cgroup.procs.tmp"
    listed.write_text("".join(pid + "\\n" for pid in left))
    listed.replace(work / "cgroup" / "cgroup.procs")


work = Path(sys.argv[1])
handoff = sys.argv[2]
ending = sys.argv[3]
stops = stop_on_signals()
try:
    report_stage("running", say)
    (work / "placed").touch()
    if ending == "finished":
        clean_up()
        sys.exit(0)
    while True:
        stops.sleep(60)
except Stopped:
    ignore_stop_signals()
    clean_up()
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
    (work / "cgroup").mkdir()
    (work / "cgroup" / "cgroup.procs").write_text("", encoding="utf-8")
    return work


def _state_dir(
    root: Path, work: Path, handoff: str = "google-cloud", ending: str = "stopped"
) -> Path:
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
                # Too small for a placed job, which therefore overflows.
                "capacities": {"jobs": 1, "cpu": 1},
                "native_broker": {
                    "path": str(native_broker_executable()),
                    "allow_development": True,
                },
                # A stop interrupts running jobs at once.
                "stop_grace": 0,
                "overflow_pools": [
                    {
                        "name": "elsewhere",
                        "capacities": {"jobs": 1, "cpu": 4},
                        "executor": [str(executor), str(work), handoff, ending],
                        "max_runtime": 600,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return state_dir


def _waiting(work: Path, grace: float = 60) -> list[str]:
    """Options that make a development broker wait as the managed one does."""
    return ["--cleanup-grace", str(grace), "--cleanup-cgroup", str(work / "cgroup")]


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


def _alive(pid: int) -> bool:
    """Whether a process exists and has not yet ended."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except FileNotFoundError:
        return False
    return stat.rsplit(")", 1)[1].split()[0] not in {"Z", "X"}


def _waiting_lines(running: RunningCoordinator) -> list[str]:
    """The complete lines that say the broker waits.

    The broker writes one line in several pieces, so the last line may still be growing.
    """
    lines = running.stderr_text().splitlines(keepends=True)
    return [line for line in lines if line.startswith(WAITING) and line.endswith("\n")]


def _client_started(state_dir: Path, monkeypatch: pytest.MonkeyPatch) -> CoordinatorClient:
    """A client that starts the state directory's broker the way ``agc`` does."""
    for variable in ("AGCOORD_RUN_ID", "AGCOORD_RUN_KIND", "AGCOORD_STATE_DIR"):
        monkeypatch.delenv(variable, raising=False)
    client = CoordinatorClient(state_dir=state_dir, autostart=True)
    wait_for_start = client._wait_for_broker_start

    def inspect_after_socket() -> None:
        # The client has spawned its broker. Wait for the socket and the published serving
        # owner before entering the client's timed startup inspection.
        wait_for(
            lambda: broker_listening(state_dir) and client.ping(),
            "the client-started broker never exposed its serving socket",
            timeout=HANG_GUARD,
        )
        wait_for_start()

    monkeypatch.setattr(client, "_wait_for_broker_start", inspect_after_socket)
    return client


def _stop_client_started(state_dir: Path) -> None:
    """Stop the broker a client started for ``state_dir`` if it is still running."""
    try:
        owner = (state_dir / "broker.owner").read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    for line in owner.splitlines():
        if not line.startswith("pid="):
            continue
        broker = int(line.removeprefix("pid="))
        try:
            command = Path(f"/proc/{broker}/cmdline").read_bytes()
        except FileNotFoundError:
            continue
        if os.fsencode(state_dir) not in command:
            continue
        for stop in (signal.SIGTERM, signal.SIGTERM, signal.SIGKILL):
            if not _alive(broker):
                break
            try:
                os.kill(broker, stop)
            except ProcessLookupError:
                break
            deadline = time.monotonic() + 5
            while _alive(broker) and time.monotonic() < deadline:
                time.sleep(0.01)
        assert not _alive(broker), f"the broker {broker} a client started did not stop"


@pytest.mark.parametrize("handoff", ["google-cloud", "ssh"])
def test_a_waiting_broker_exits_only_after_the_cleanup_its_executor_handed_off(
    tmp_path: Path, handoff: str
):
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work, handoff)
    running = RunningCoordinator(
        state_dir, capacities={"jobs": 1, "cpu": 1}, options=_waiting(work)
    )
    client = running.start()
    try:
        run_id = _place(client, checkout, work)
        os.kill(running.pid, signal.SIGTERM)
        wait_for(
            lambda: (work / "cleanup").exists(),
            "the stopped executor never handed off its cleanup",
        )
        wait_for(
            lambda: not running.is_running() or _waiting_lines(running),
            "the broker neither exited nor waited for the handed-off cleanup",
        )
        # The managed service's manager ends whatever is left in the broker's service once
        # the broker has exited, so exiting now would kill the deletion of the remote job.
        assert running.is_running(), (
            "the broker exited while the cleanup its stopped executor handed off was still "
            f"running: {running.stderr_text()}"
        )
        waiting = _waiting_lines(running)
        assert len(waiting) == 1 and str(work) in waiting[0], running.stderr_text()
        # The waiting broker still answers its clients.
        status = client.status(run_id)
        assert (status["status"], status["failure_reason"]) == ("interrupted", "broker-stopped")

        _release(work)
        assert running.wait(timeout=10) == 0, running.stderr_text()
        assert (work / "cleaned").exists()
        assert LEFT_BEHIND not in running.stderr_text()
    finally:
        _end_cleanup(work)
        running.stop()


def test_a_waiting_broker_reports_and_leaves_a_cleanup_that_outlasts_its_wait(
    tmp_path: Path,
):
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work)
    running = RunningCoordinator(
        state_dir, capacities={"jobs": 1, "cpu": 1}, options=_waiting(work, grace=0.5)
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


def test_a_broker_a_client_started_exits_at_once_after_a_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """No service manager ends what such a broker leaves, so it does not wait for it."""
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work)
    client = _client_started(state_dir, monkeypatch)
    try:
        _place(client, checkout, work)
        broker = client.snapshot()["broker_pid"]
        os.kill(broker, signal.SIGTERM)
        wait_for(
            lambda: (work / "cleanup").exists(),
            "the stopped executor never handed off its cleanup",
        )
        wait_for(
            lambda: not _alive(broker),
            "the broker a client started waited for the cleanup its stopped executor handed "
            "off instead of exiting",
        )
        assert not (work / "cleaned").exists()
        assert WAITING not in (state_dir / "broker.log").read_text(encoding="utf-8")
        _release(work)
        wait_for(lambda: (work / "cleaned").exists(), "the left cleanup never finished")
    finally:
        _end_cleanup(work)
        _stop_client_started(state_dir)


def test_a_drained_broker_a_client_started_releases_its_state_directory_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """``agc drain`` followed by a host install: the install's check for a live broker passes
    while a cleanup that a finished job's executor handed off still runs."""
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work, ending="finished")
    client = _client_started(state_dir, monkeypatch)
    try:
        run_id = _place(client, checkout, work)
        wait_for(
            lambda: (work / "cleanup").exists(),
            "the finished executor never handed off its cleanup",
        )
        wait_for(
            lambda: client.status(run_id)["status"] not in {"queued", "running"},
            f"{run_id} never finished",
        )
        drained = client.drain(reason="host install")
        assert drained["state"] == "drained"
        # Wait for the drained broker to release ownership while cleanup is still blocked.
        deadline = time.monotonic() + HANG_GUARD
        while True:
            check = subprocess.run(
                [
                    str(native_broker_executable()),
                    "host-drain-check",
                    "--state-dir",
                    str(state_dir),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
            if check.returncode == 0:
                break
            assert time.monotonic() < deadline, (
                "the drained broker kept the state directory while the handed-off cleanup ran: "
                f"{check.stderr}"
            )
            time.sleep(0.05)
        assert not (work / "cleaned").exists()
        _release(work)
        wait_for(lambda: (work / "cleaned").exists(), "the left cleanup never finished")
    finally:
        _end_cleanup(work)
        _stop_client_started(state_dir)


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
    installed unit's ``KillMode=mixed`` and delegation, which ends every process left in the
    service once its main process has exited.  ``--cleanup-grace`` makes the development
    broker wait as the managed one does, for the processes in its real cgroup."""
    if not _systemd_user_available():
        pytest.fail("AGCOORD_TEST_SYSTEMD_USER is set but no user service manager is running")
    checkout = _checkout(tmp_path)
    work = _work(tmp_path)
    state_dir = _state_dir(tmp_path, work)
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
            "--property=Delegate=yes",
            "--property=DelegateSubgroup=supervisor",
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
            "--cleanup-grace",
            "60",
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
        waiting = [line for line in stderr().splitlines() if line.startswith(WAITING)]
        assert len(waiting) == 1 and str(work) in waiting[0], stderr()
        assert LEFT_BEHIND not in stderr()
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
