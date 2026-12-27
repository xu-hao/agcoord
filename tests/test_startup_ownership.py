"""Ownership publication at real I/O boundaries and released-client compatibility."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import select
import subprocess

import pytest

from agcoord.queue import CoordinatorClient, CoordinatorError
from conftest import HANG_GUARD, RunningCoordinator, native_broker_executable, write_broker_config, wait_for


@pytest.fixture
def publication_pause(tmp_path):
    library = tmp_path / "pause.so"
    subprocess.run([
        "cc", "-shared", "-fPIC", "-o", str(library),
        str(Path(__file__).with_name("owner_publication_pause.c")), "-ldl",
    ], check=True, capture_output=True, timeout=HANG_GUARD)

    @contextmanager
    def paused(state):
        events, notify = os.pipe()
        release, resume = os.pipe()
        environment = dict(
            os.environ, LD_PRELOAD=str(library),
            AGCOORD_TEST_OWNER_EVENTS=str(notify), AGCOORD_TEST_OWNER_RELEASE=str(release),
        )
        process = subprocess.Popen([
            str(native_broker_executable()), "serve", "--state-dir", str(state),
            "--capacity", "jobs=1",
        ], env=environment, pass_fds=(notify, release), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        os.close(notify)
        os.close(release)
        def event(expected):
            assert select.select([events], [], [], HANG_GUARD)[0], "publication boundary hung"
            assert os.read(events, 1) == expected
        def advance():
            os.write(resume, b"1")
        try:
            yield process, event, advance
        finally:
            process.kill()
            process.communicate(timeout=HANG_GUARD)
            os.close(events)
            os.close(resume)
    return paused


def owner_record(state):
    current = state / "broker.owner"
    return current if current.exists() else state / "broker.lock"


def test_owner_publication_keeps_complete_record_and_stable_exclusion(tmp_path, publication_pause):
    state = tmp_path / "state"
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
    finally:
        broker.stop()
    previous = owner_record(state).read_bytes()
    assert b"phase=serving\n" in previous
    inode = (state / "broker.lock").stat().st_ino
    with publication_pause(state) as (process, event, advance):
        event(b"P")
        assert owner_record(state).read_bytes() == previous
        advance()
        event(b"S")
        record = owner_record(state).read_text()
        assert f"pid={process.pid}\n" in record
        assert "phase=starting\n" in record
        assert (state / "broker.lock").stat().st_ino == inode
        with (state / "broker.lock").open("r+") as contender:
            with pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
        advance()
        event(b"P")
        assert owner_record(state).read_text() == record
        inspected = subprocess.run([
            str(native_broker_executable()), "inspect", "--state-dir", str(state),
        ], capture_output=True, text=True, timeout=HANG_GUARD)
        assert inspected.returncode == 1
        assert json.loads(inspected.stderr)["code"] == "broker-starting"
        advance()
        event(b"S")
        assert "phase=serving\n" in owner_record(state).read_text()


def test_released_0171_client_refuses_starting_owner_before_spool_exists(tmp_path, publication_pause):
    python = os.environ.get("AGCOORD_TEST_RELEASED_CLIENT_PYTHON")
    if python is None:
        pytest.skip("set AGCOORD_TEST_RELEASED_CLIENT_PYTHON to a throwaway agcoord==0.17.1 venv")
    state = tmp_path / "state"
    write_broker_config(state, native_broker={"path": str(native_broker_executable()), "allow_development": True})
    with publication_pause(state) as (_, event, advance):
        event(b"P")
        advance()
        event(b"S")
        assert not (state / "queue.sqlite3").exists()
        result = subprocess.run([
            python, "-I", "-c",
            "import agcoord,json,sys; from agcoord.queue import CoordinatorClient,CoordinatorError; "
            "assert agcoord.__version__ == '0.17.1'; "
            "c=CoordinatorClient(state_dir=sys.argv[1],autostart=False); "
            "\ntry: c.ping()\nexcept CoordinatorError as e: print(json.dumps({'code':e.code,'text':str(e)}))"
            "\nelse: raise AssertionError('released client accepted a starting owner')",
            str(state),
        ], capture_output=True, text=True, timeout=HANG_GUARD)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["code"] == "broker-starting"
        with pytest.raises(CoordinatorError, match="is starting") as refused:
            CoordinatorClient(state_dir=state, autostart=False).ping()
        assert refused.value.code == "broker-starting"


def test_legacy_reused_pid_cannot_become_the_current_owner(tmp_path):
    state = tmp_path / "state"
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
    finally:
        broker.stop()
    path = owner_record(state)
    fields = dict(line.split("=", 1) for line in path.read_text().splitlines())
    fields.pop("process_start_token")
    fields.pop("phase")
    fields.update(pid=str(os.getpid()), version="earlier-owner", build="earlier-build")
    path.write_text("".join(f"{key}={value}\n" for key, value in fields.items()))
    with (state / "broker.lock").open("r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(CoordinatorError) as refused:
            CoordinatorClient(state_dir=state, autostart=False).ping()
        assert refused.value.code == "broker-owner-metadata-invalid"
        assert "does not match" not in str(refused.value)


def test_new_client_limits_legacy_inspection_to_host_maintenance(tmp_path):
    executable = os.environ.get("AGCOORD_TEST_LEGACY_BROKER")
    python = os.environ.get("AGCOORD_TEST_RELEASED_CLIENT_PYTHON")
    if executable is None or python is None:
        pytest.skip("provide a test-owned 0.17.1 broker and released-client Python")
    state = tmp_path / "state"
    write_broker_config(state, native_broker={"path": executable, "allow_development": True})
    process = subprocess.Popen([
        executable, "serve", "--state-dir", str(state), "--capacity", "jobs=1",
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        maintenance = CoordinatorClient(state_dir=state, autostart=False, host_maintenance=True)
        wait_for(maintenance.ping, "legacy broker did not serve", timeout=HANG_GUARD)
        with pytest.raises(CoordinatorError) as refused:
            CoordinatorClient(state_dir=state, autostart=False).ping()
        assert refused.value.code == "broker-owner-record-unsupported"
        assert "drain it with its matching client" in str(refused.value)
        outgoing = subprocess.run([
            python, "-I", "-c",
            "import agcoord,json,sys; from agcoord.queue import CoordinatorClient; "
            "assert agcoord.__version__ == '0.17.1'; "
            "print(json.dumps(CoordinatorClient(state_dir=sys.argv[1],autostart=False).drain(reason='legacy upgrade')))",
            str(state),
        ], capture_output=True, text=True, timeout=HANG_GUARD)
        assert outgoing.returncode == 0, outgoing.stderr
        old_drain = json.loads(outgoing.stdout)
        assert old_drain["state"] == "drained"
        wait_for(lambda: process.poll() is not None, "outgoing broker did not stop", timeout=HANG_GUARD)
        drain = maintenance.drain(reason="legacy upgrade")
        assert drain["state"] == "drained"
        assert drain["drain_id"] == old_drain["drain_id"]
    finally:
        process.terminate()
        process.communicate(timeout=HANG_GUARD)


def test_concurrent_readers_ride_out_replacement_owner_pre_rename_window(
    tmp_path, publication_pause
):
    import threading

    state = tmp_path / "state"
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    write_broker_config(
        state,
        native_broker={"path": str(native_broker_executable()), "allow_development": True},
    )
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
        client = CoordinatorClient(state_dir=state, autostart=False)
        run_id = client.submit(["/bin/true"], checkout=str(checkout), label="before replacement")
        wait_for(
            lambda: client.status(run_id)["status"] == "passed",
            "initial run did not finish",
            timeout=HANG_GUARD,
        )
    finally:
        broker.stop()

    with publication_pause(state) as (process, event, advance):
        # Paused right before `rename(..., "broker.owner")` while holding `broker.lock`.
        event(b"P")
        results = {}

        def run_inspect():
            results["inspect"] = subprocess.run(
                [
                    str(native_broker_executable()),
                    "inspect",
                    "--state-dir",
                    str(state),
                    "--include-starting",
                ],
                capture_output=True,
                text=True,
                timeout=HANG_GUARD,
            )

        def run_native_status():
            results["native_status"] = subprocess.run(
                [
                    str(native_broker_executable()),
                    "status",
                    "--state-dir",
                    str(state),
                    "--run-id",
                    run_id,
                ],
                capture_output=True,
                text=True,
                timeout=HANG_GUARD,
            )

        def run_client_snapshot():
            results["snapshot"] = CoordinatorClient(
                state_dir=state, autostart=False
            ).snapshot()

        inspect_thread = threading.Thread(target=run_inspect)
        status_thread = threading.Thread(target=run_native_status)
        snapshot_thread = threading.Thread(target=run_client_snapshot)
        for worker in (inspect_thread, status_thread, snapshot_thread):
            worker.start()

        # Let the replacement broker complete its atomic rename of `phase=starting`.
        advance()
        event(b"S")
        for worker in (inspect_thread, status_thread):
            worker.join(timeout=HANG_GUARD)
            assert not worker.is_alive()

        assert results["inspect"].returncode == 0, results["inspect"].stderr
        inspected = json.loads(results["inspect"].stdout)
        assert inspected["owner"]["pid"] == process.pid
        assert inspected["owner"]["phase"] == "starting"
        assert results["native_status"].returncode == 0, results["native_status"].stderr
        assert json.loads(results["native_status"].stdout)["status"] == "passed"

        # Now let the replacement broker publish `phase=serving`; the waiting `snapshot`
        # (`agc list`) reader finishes against the replacement owner.
        advance()
        event(b"P")
        advance()
        event(b"S")
        advance()
        snapshot_thread.join(timeout=HANG_GUARD)
        assert not snapshot_thread.is_alive()
        assert results["snapshot"]["broker_pid"] == process.pid

