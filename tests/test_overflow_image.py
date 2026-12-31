"""What the executors share: the resource contract they carry across the overflow placement
boundary, and the waits a stop ends."""

import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap

import pytest

import agcoord
from agcoord.overflow_image import (
    ContainerLimits,
    PlacementRefused,
    container_command,
    container_environment,
    container_limits,
    container_security_options,
    load_repository_config,
    placement,
)
from agcoord.resources import resource_contract


@pytest.mark.parametrize("executable", [True, False])
@pytest.mark.parametrize("inodes", [None, 2000])
def test_container_limits_emit_the_requested_mount_options(executable, inodes):
    limits = ContainerLimits(tmpfs=1024, tmpfs_inodes=inodes, tmpfs_exec=executable)
    mount = "/tmp:rw," + ("exec," if executable else "") + "size=1024"
    if inodes is not None:
        mount += f",nr_inodes={inodes}"
    assert limits.run_options() == [f"--tmpfs={mount}"]


def test_container_limits_default_to_nonexecutable_scratch():
    assert ContainerLimits(tmpfs=1024).run_options() == ["--tmpfs=/tmp:rw,size=1024"]


@pytest.mark.parametrize("executable", [True, False, None])
@pytest.mark.parametrize("inodes", [None, 2000])
def test_placement_preserves_scratch_executability(executable, inodes):
    binding = {"backend": "cgroup-v2", "kind": "tmpfs", "mode": "required", "unit": "bytes"}
    if executable is not None:
        binding["exec"] = executable
    resources = {"scratch": 1024}
    bindings = {"scratch": binding}
    if inodes is not None:
        resources["files"] = inodes
        bindings["files"] = {
            "backend": "cgroup-v2", "kind": "inodes", "mode": "required", "unit": "inodes"
        }
    placed = placement({
        "AGCOORD_RUN_ID": "check-scratch",
        "AGCOORD_OVERFLOW_MAX_RUNTIME": "60",
        "AGCOORD_OVERFLOW_MAX_START_WAIT": "60",
        "AGCOORD_OVERFLOW_RESOURCES": json.dumps(resources),
        "AGCOORD_OVERFLOW_CONTRACT": json.dumps(resource_contract(resources, bindings)),
    })

    mount = "/tmp:rw," + ("exec," if executable else "") + "size=1024"
    if inodes is not None:
        mount += f",nr_inodes={inodes}"
    assert placed.limits.run_options() == [f"--tmpfs={mount}"]


def test_admission_only_and_unclaimed_scratch_do_not_create_a_mount():
    binding = {
        "backend": None, "kind": "tmpfs", "mode": "admission-only", "unit": "bytes", "exec": True
    }
    assert container_limits({"scratch": 1024}, {"scratch": binding}).run_options() == []
    assert container_limits({}, {"scratch": binding}).run_options() == []
    assert ContainerLimits().run_options() == []


@pytest.mark.parametrize("scratch", [None, 1024])
def test_scratch_environment_needs_no_explicit_forwarding(scratch):
    environment = container_environment(
        {"TMPDIR": "/host/scratch", "CI": "1"}, [], ContainerLimits(tmpfs=scratch)
    )

    assert environment == (
        {"TMPDIR": "/tmp", "TMP": "/tmp", "TEMP": "/tmp"} if scratch else {}
    )


def test_container_security_options_enable_no_new_privileges():
    assert container_security_options() == ["--security-opt=no-new-privileges"]


def test_container_command_enforces_umask_and_preserves_arguments():
    import os
    import subprocess
    import sys

    wrapped = container_command([sys.executable, "-c", "import os, sys; print(f'{os.umask(0o022):04o}', sys.argv[1:])", "a b", "c"])
    completed = subprocess.run(wrapped, capture_output=True, text=True, check=True)
    assert completed.stdout.strip() == "0077 ['a b', 'c']"


@pytest.mark.parametrize("log_token", [None, "abc123"])
@pytest.mark.parametrize(
    ("cpus", "own", "workers"),
    [(2, None, "2"), (2, "3", "3"), (None, "3", "3"), (2, "", "2")],
    ids=["claim", "value-of-the-image", "no-claim", "empty-value"],
)
def test_pytest_starts_as_many_automatic_workers_as_the_job_claims(
    monkeypatch, cpus, own, workers, log_token,
):
    monkeypatch.delenv("PYTEST_XDIST_AUTO_NUM_WORKERS", raising=False)
    if own is not None:
        monkeypatch.setenv("PYTEST_XDIST_AUTO_NUM_WORKERS", own)
    # What `-n auto` asks pytest-xdist for, without a session that would start the workers.
    ask = "from xdist.plugin import pytest_xdist_auto_num_workers as ask; print(ask(None))"
    wrapped = container_command([sys.executable, "-c", ask], cpus=cpus, log_token=log_token)

    completed = subprocess.run(wrapped, capture_output=True, text=True)

    assert completed.returncode == 0, completed.stdout
    assert completed.stdout.strip().removeprefix("abc123:0:c:") == workers


def test_a_job_without_a_cpu_claim_gets_no_worker_count(monkeypatch):
    monkeypatch.delenv("PYTEST_XDIST_AUTO_NUM_WORKERS", raising=False)
    wrapped = container_command([sys.executable, "-c", "import os; print(sorted(os.environ))"])
    completed = subprocess.run(wrapped, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stdout
    assert "PYTEST_XDIST_AUTO_NUM_WORKERS" not in completed.stdout


def test_container_command_merges_stderr_and_sequence_tags_chunks(tmp_path):
    import subprocess
    import sys

    wrapped = container_command(
        [
            sys.executable,
            "-c",
            (
                "import os, sys\n"
                "print(f'umask={os.umask(0o022):04o}', flush=True)\n"
                "print('err:%s\\\\n', file=sys.stderr, flush=True)\n"
                "print('', flush=True)\n"
                "print('Y' * 8500, flush=True)\n"
                "print(sys.argv[1:], file=sys.stderr, flush=True)\n"
                "sys.exit(9)\n"
            ),
            "x y",
            "z",
        ],
        log_token="abc123",
    )
    completed = subprocess.run(wrapped, capture_output=True, text=True)
    assert completed.returncode == 9
    assert completed.stderr == ""
    lines = completed.stdout.splitlines()
    assert lines[0] == "abc123:0:c:umask=0077"
    assert lines[1] == "abc123:1:c:err:%s\\n"
    assert lines[2] == "abc123:2:c:"
    assert lines[3] == "abc123:3:p:" + "Y" * 4000
    assert lines[4] == "abc123:4:p:" + "Y" * 4000
    assert lines[5] == "abc123:5:c:" + "Y" * 500
    assert lines[6] == "abc123:6:c:['x y', 'z']"

    # Also exercise the pure POSIX /bin/sh fallback when awk is absent on PATH.
    fallback = subprocess.run(
        wrapped,
        env={"PATH": str(tmp_path), "HOME": os.environ["HOME"]},
        capture_output=True,
        text=True,
    )
    assert fallback.returncode == 9
    assert fallback.stdout.startswith("abc123:0:c:umask=0077\n")
    assert fallback.stdout.splitlines()[-1] == "abc123:4:c:['x y', 'z']"


_EXECUTOR_WAITS = textwrap.dedent(
    """
    import json, signal, threading, time

    from agcoord.overflow_image import Stopped, stop_on_signals

    stops = stop_on_signals()
    others = []
    signal.signal(signal.SIGUSR1, lambda number, _frame: others.append(number))

    # A signal Python handles that is not a stop leaves its byte in the pipe the waits read.
    signal.raise_signal(signal.SIGUSR1)
    deadline = time.monotonic() + 0.2
    stops.sleep(0.2)
    print(json.dumps({"other_signals": len(others), "waited_out": time.monotonic() >= deadline}))

    # A stop handled on another thread does not interrupt the main thread's wait itself.
    waiting = threading.Event()

    def stop():
        waiting.wait()
        signal.pthread_kill(threading.get_ident(), signal.SIGTERM)

    threading.Thread(target=stop, daemon=True).start()
    try:
        waiting.set()
        stops.sleep(600)
    except Stopped:
        print(json.dumps({"stopped": True}))
    """
)


def test_only_a_stop_ends_an_executor_wait_before_its_time():
    # The executor's stop handlers and signal wakeup are its process's own, so the waits run
    # in a process of their own too.
    completed = subprocess.run(
        [sys.executable, "-c", _EXECUTOR_WAITS],
        env={**os.environ, "PYTHONPATH": str(Path(agcoord.__file__).resolve().parents[1])},
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    assert [json.loads(line) for line in completed.stdout.splitlines()] == [
        {"other_signals": 1, "waited_out": True},
        {"stopped": True},
    ]


_SWALLOWED_STOP = textwrap.dedent(
    """
    import io, json, signal, sys, threading

    from agcoord.overflow_image import (
        Stopped,
        ignore_stop_signals,
        run_interruptibly,
        stop_on_signals,
    )

    # Case 1: generic `except Exception:` cleanup blocks must never swallow a stop.
    stops = stop_on_signals()
    caught_by_exception = False
    stopped_past_exception = False
    try:
        try:
            signal.raise_signal(signal.SIGTERM)
        except Exception:
            caught_by_exception = True
    except Stopped:
        ignore_stop_signals()
        stopped_past_exception = True

    # Case 2: a stop signal delivered inside a Python `__del__` finalizer (such as
    # `subprocess.Popen.__del__`) is swallowed by CPython's finalizer boundary, yet the next
    # wait must still raise `Stopped` at once without needing a second signal and without
    # writing an ignored-exception traceback to stderr.
    stops = stop_on_signals()

    class Finalized:
        def __del__(self):
            signal.raise_signal(signal.SIGTERM)

    item = Finalized()
    del item
    stopped_after_py_del = False
    try:
        stops.sleep(600)
    except Stopped:
        ignore_stop_signals()
        stopped_after_py_del = True

    # Case 3: a stop signal delivered inside an `io.TextIOWrapper` C finalizer (which clears
    # exceptions silently without `sys.unraisablehook`) must likewise raise `Stopped` on the
    # next wait.
    stops = stop_on_signals()

    class SignallingBuffer(io.BytesIO):
        def close(self):
            signal.raise_signal(signal.SIGTERM)
            super().close()

    wrapper = io.TextIOWrapper(SignallingBuffer())
    del wrapper
    stopped_after_c_io_finalize = False
    try:
        stops.sleep(600)
    except Stopped:
        ignore_stop_signals()
        stopped_after_c_io_finalize = True

    # Case 4: `run_interruptibly` streams stdin/stdout/stderr accurately and wakes at once
    # when a stop signal arrives on another thread while the child process is blocked.
    stops = stop_on_signals()
    payload = "line-" * 16000 + "\\n"
    echoed = run_interruptibly(
        [
            sys.executable,
            "-c",
            "import sys; data = sys.stdin.read(); sys.stdout.write(data); sys.stderr.write('ok\\\\n')",
        ],
        stdin=payload,
        timeout=10,
    )
    round_trip_ok = (echoed.returncode == 0 and echoed.stdout == payload and echoed.stderr == "ok\\n")

    child_ready = threading.Event()
    parked = threading.Event()
    receiver_id = []

    def receiver():
        receiver_id.append(threading.get_ident())
        parked.set()
        threading.Event().wait()

    threading.Thread(target=receiver, daemon=True).start()
    parked.wait()
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})

    def send_off_main():
        child_ready.wait()
        signal.pthread_kill(receiver_id[0], signal.SIGTERM)

    threading.Thread(target=send_off_main, daemon=True).start()
    interrupted_child = False
    try:
        child_ready.set()
        run_interruptibly([sys.executable, "-c", "import time; time.sleep(60)"], timeout=15)
    except Stopped:
        ignore_stop_signals()
        interrupted_child = True

    print(
        json.dumps(
            {
                "caught_by_exception": caught_by_exception,
                "stopped_past_exception": stopped_past_exception,
                "stopped_after_py_del": stopped_after_py_del,
                "stopped_after_c_io_finalize": stopped_after_c_io_finalize,
                "round_trip_ok": round_trip_ok,
                "interrupted_child": interrupted_child,
            }
        )
    )
    """
)


def test_a_stop_delivered_in_a_finalizer_or_exception_handler_still_stops_the_executor():
    completed = subprocess.run(
        [sys.executable, "-c", _SWALLOWED_STOP],
        env={**os.environ, "PYTHONPATH": str(Path(agcoord.__file__).resolve().parents[1])},
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    assert "Traceback" not in completed.stderr
    assert "Exception ignored" not in completed.stderr
    assert json.loads(completed.stdout) == {
        "caught_by_exception": False,
        "stopped_past_exception": True,
        "stopped_after_py_del": True,
        "stopped_after_c_io_finalize": True,
        "round_trip_ok": True,
        "interrupted_child": True,
    }


_STOP_WHILE_STARTING = textwrap.dedent(
    """
    import json, os, signal, subprocess

    from agcoord.overflow_image import Stopped, run_interruptibly, stop_on_signals

    started = []

    class StoppedWhileStarting(subprocess.Popen):
        def __init__(self, *arguments, **options):
            super().__init__(*arguments, **options)
            started.append(self.pid)
            signal.raise_signal(signal.SIGTERM)

    subprocess.Popen = StoppedWhileStarting
    stop_on_signals()
    stopped = False
    try:
        run_interruptibly(["sleep", "60"], timeout=15)
    except Stopped:
        stopped = True
    try:
        os.kill(started[0], signal.SIGKILL)
        left_running = True
    except ProcessLookupError:
        left_running = False
    print(json.dumps({"stopped": stopped, "left_running": left_running}))
    """
)


def test_a_stop_that_arrives_while_a_command_starts_ends_that_command():
    completed = subprocess.run(
        [sys.executable, "-c", _STOP_WHILE_STARTING],
        env={**os.environ, "PYTHONPATH": str(Path(agcoord.__file__).resolve().parents[1])},
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout) == {"stopped": True, "left_running": False}


def test_load_repository_config_validates_read_only_rootfs_strictly(tmp_path: Path):
    repo = tmp_path / "repo"
    (repo / ".agcoord").mkdir(parents=True)
    dockerfile = repo / ".agcoord" / "Dockerfile"
    dockerfile.write_text("FROM scratch\n", encoding="utf-8")

    # Default when omitted is False for both image and dockerfile declarations.
    (repo / ".agcoord" / "overflow.json").write_text(
        json.dumps({"image": "toolchain:v1"}), encoding="utf-8"
    )
    assert load_repository_config(repo).read_only_rootfs is False

    (repo / ".agcoord" / "overflow.json").write_text(
        json.dumps({"dockerfile": ".agcoord/Dockerfile"}), encoding="utf-8"
    )
    assert load_repository_config(repo).read_only_rootfs is False

    # Valid explicit booleans True and False are preserved across image, dockerfile, context, and caches.
    for payload, expected in (
        ({"image": "toolchain:v1", "read_only_rootfs": True}, True),
        ({"image": "toolchain:v1", "read_only_rootfs": False}, False),
        (
            {
                "dockerfile": ".agcoord/Dockerfile",
                "context": ".",
                "caches": ["pip"],
                "read_only_rootfs": True,
            },
            True,
        ),
        ({"dockerfile": ".agcoord/Dockerfile", "read_only_rootfs": False}, False),
    ):
        (repo / ".agcoord" / "overflow.json").write_text(json.dumps(payload), encoding="utf-8")
        loaded = load_repository_config(repo)
        assert loaded.read_only_rootfs is expected
        assert isinstance(loaded.read_only_rootfs, bool)

    # Non-boolean JSON values (ints 0/1, floats, strings, null, arrays, objects) are rejected strictly.
    for invalid in (1, 0, -1, 1.0, 0.0, "true", "false", "1", "", None, [True], [], {"v": True}):
        (repo / ".agcoord" / "overflow.json").write_text(
            json.dumps({"image": "toolchain:v1", "read_only_rootfs": invalid}),
            encoding="utf-8",
        )
        with pytest.raises(PlacementRefused, match="read_only_rootfs must be a JSON boolean"):
            load_repository_config(repo)

