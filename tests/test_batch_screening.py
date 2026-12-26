"""Observe a queued land before and after its leader screens it."""

from contextlib import closing, contextmanager
import fcntl
import json
import os
import select
import sqlite3
import subprocess
import sys

import pytest

from agcoord.queue import CoordinatorError, wait
from conftest import (
    HANG_GUARD, RunningCoordinator, broker_listening, caller_environment,
    native_broker_executable, wait_for, write_broker_config,
)
from test_land_batch import (
    _earn_batches_of_four, _env_with_gh, _install_stateful_gh, _python, _setup_remote_and_worktrees,
)


def set_gate_path(state, path):
    (state / "gate.json").write_text(json.dumps({"gate_path": path}))


@contextmanager
def running(tmp_path, **settings):
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    (state / "config.json").write_text(json.dumps(settings))
    set_gate_path(state, "/opt/tools:/usr/bin:/bin")
    broker = RunningCoordinator(state, capacities={"jobs": 2}, idle_timeout=None)
    try:
        yield broker, broker.start()
    finally:
        broker.stop()


@contextmanager
def pause(tmp_path, name):
    """The child signals its arrival on a FIFO, then waits on the parent's lock."""
    lock = tmp_path / f"{name}.lock"
    event = tmp_path / f"{name}.fifo"
    os.mkfifo(event)
    code = f"""
import fcntl, os
with open({str(lock)!r}) as lock:
    event = os.open({str(event)!r}, os.O_RDWR)
    os.write(event, b'1')
    os.close(event)
    fcntl.flock(lock, fcntl.LOCK_SH)
"""
    reader = os.open(event, os.O_RDWR | os.O_NONBLOCK)
    try:
        with lock.open("w") as held:
            fcntl.flock(held, fcntl.LOCK_EX)

            def entered():
                assert select.select([reader], [], [], HANG_GUARD)[0], f"{name} hung"
                assert os.read(reader, 1) == b"1"

            yield code, entered
    finally:
        os.close(reader)


@contextmanager
def holding_lane(client, tmp_path, checkout):
    # Every slot, not one check in a land's worktree: other worktrees' lands would pass that land.
    slots = client.snapshot()["capacities"]["jobs"]
    with pause(tmp_path, "hold") as (code, entered):
        hold = client.submit(
            _python(code), kind="check", checkout=str(checkout), label="hold for screening",
            resources={"jobs": slots}, preempt=False, environment=caller_environment(),
        )
        entered()
        yield
    assert wait(client, hold)["status"] == "passed"


def test_released_0171_client_with_host_gate_path(tmp_path):
    python = os.environ.get("AGCOORD_TEST_RELEASED_CLIENT_PYTHON")
    if not python:
        pytest.skip("set AGCOORD_TEST_RELEASED_CLIENT_PYTHON to an agcoord==0.17.1 venv")
    remote, state, checkouts, _ = _setup_remote_and_worktrees(tmp_path, [
        {"pr": i, "branch": f"feat/p{i}", "files": {str(i): "x"}} for i in (1, 2)
    ])
    env = _env_with_gh(_install_stateful_gh(tmp_path, remote, state, tmp_path / "gh.jsonl"))
    env.pop("PYTHONPATH", None)
    with running(tmp_path) as (broker, client):
        def released(*args):
            result = subprocess.run(
                [python, "-I", "-c",
                 "import agcoord; assert agcoord.__version__ == '0.17.1'; "
                 "from agcoord.cli import main; raise SystemExit(main())",
                 "--state-dir", str(broker.paths.state_dir), *args],
                env=env, cwd=tmp_path, capture_output=True, text=True, timeout=HANG_GUARD,
            )
            assert result.returncode == 0, result.stderr
            return result.stdout

        with holding_lane(client, tmp_path, checkouts[1]):
            released("list")
            assert json.loads(released("list", "--json"))["gate_path"] == "/opt/tools:/usr/bin:/bin"
            for pr in (1, 2):
                output = released(
                    "land", str(pr), "--checkout", str(checkouts[pr]), "--label", "released client",
                    "--detach", *(["--json"] if pr == 2 else []), "--", "true",
                )
                run_id = json.loads(output)["run_id"] if pr == 2 else output.split()[-1]
                assert run_id in released("show", run_id)
                assert json.loads(released("show", run_id, "--json"))["status"] == "queued"
                client.cancel(run_id)


def requests(tmp_path, count, *, other=(), conflicts=(), draft=()):
    remote, state, checkouts, prs = _setup_remote_and_worktrees(tmp_path, [
        {"pr": i, "branch": f"feat/p{i}", "base": "other" if i in other else "main",
         "files": {"shared" if i in conflicts else str(i): f"{i}\n"}}
        for i in range(1, count + 1)
    ])
    for i in draft:
        prs[str(i)]["isDraft"] = True
    state.write_text(json.dumps(prs))
    env = _env_with_gh(_install_stateful_gh(tmp_path, remote, state, tmp_path / "gh.jsonl"))
    return checkouts, env


def submit(client, checkouts, env, pr, gate, *, jobs=1, declared=("HOME",)):
    return client.submit_land(
        "github", pr, gate, checkout=str(checkouts[pr]), label="screen batch",
        resources={"jobs": jobs}, environment=env, gate_environment=declared,
    )


def test_queued_land_uses_the_path_at_start_after_restart(tmp_path):
    checkouts, env = requests(tmp_path, 2)
    observed = tmp_path / "observed"
    gate = _python("import os, sys; open(sys.argv[1], 'w').write(os.environ['PATH'])", observed)
    with running(tmp_path) as (broker, client):
        with pause(tmp_path, "running") as (code, entered):
            first = submit(client, checkouts, env, 1, _python(code))
            entered()
            land = submit(client, checkouts, env, 2, gate)
            assert client.status(land)["status"] == "queued"
            broker.kill()
            set_gate_path(broker.paths.state_dir, "/opt/changed:/usr/bin:/bin")
            client = broker.start()
            assert client.status(land)["status"] == "queued"
        assert wait(client, first)["status"] == "passed"
        assert wait(client, land)["status"] == "passed"
        assert observed.read_text() == "/opt/changed:/usr/bin:/bin"


def test_surviving_leader_claims_under_its_original_gate_path(tmp_path):
    checkouts, env = requests(tmp_path, 2)
    observed = tmp_path / "observed"
    gate = _python(
        "import os, sys; open(sys.argv[1], 'a').write(os.environ['PATH'] + '\\n')", observed
    )
    with running(tmp_path) as (broker, client):
        with pause(tmp_path, "before-claim") as (code, entered):
            hook = tmp_path / "hook"
            hook.mkdir()
            (hook / "sitecustomize.py").write_text(
                "from agcoord.queue import CoordinatorClient\n"
                "claim = CoordinatorClient.claim_batch\n"
                "def paused(*args, **kwargs):\n"
                f"    exec({code!r})\n"
                "    return claim(*args, **kwargs)\n"
                "CoordinatorClient.claim_batch = paused\n"
            )
            env["PYTHONPATH"] = str(hook) + os.pathsep + env["PYTHONPATH"]
            _earn_batches_of_four(client, checkouts[1])
            with holding_lane(client, tmp_path, checkouts[1]):
                first, second = [submit(client, checkouts, env, i, gate) for i in (1, 2)]
            entered()
            assert client.status(second)["status"] == "queued"
            broker.kill()
            set_gate_path(broker.paths.state_dir, "/opt/changed:/usr/bin:/bin")
            client = broker.start()
            assert client.snapshot()["gate_path"] == "/opt/changed:/usr/bin:/bin"
        leader = wait(client, first)
        follower = wait(client, second)
        assert leader["status"] == follower["status"] == "passed"
        assert follower["batch"]["leader_run_id"] == first
        assert observed.read_text().splitlines() == ["/opt/tools:/usr/bin:/bin"]


def test_unknown_target_keeps_the_last_confirmed_reason(tmp_path):
    checkouts, env = requests(tmp_path, 3, other=(2,))
    with running(tmp_path) as (_, client):
        with pause(tmp_path, "other") as (other, entered_other):
            with pause(tmp_path, "main") as (main, entered_main):
                _earn_batches_of_four(client, checkouts[1])
                with holding_lane(client, tmp_path, checkouts[1]):
                    first = submit(client, checkouts, env, 1, _python(main))
                    second = submit(client, checkouts, env, 2, _python(other))
                    third = submit(client, checkouts, env, 3, _python(other))
                entered_main()
                assert client.status(third)["not_batched"] == "gate command differs"
                # The second leader cannot learn the third request's target.
                state = tmp_path / "pr-state.json"
                prs = json.loads(state.read_text())
                del prs["3"]
                state.write_text(json.dumps(prs))
            assert wait(client, first)["status"] == "passed"
            entered_other()
            assert client.status(third)["not_batched"] == "gate command differs"
            client.cancel(third)
        assert wait(client, second)["status"] == "passed"


@pytest.mark.parametrize("limit", [1, 2])
def test_incompatibilities_take_precedence_over_batch_size(tmp_path, limit):
    checkouts, env = requests(tmp_path, 8, conflicts=(1, 4), draft=(3,))
    with running(tmp_path, land_max_batch_size=limit) as (_, client):
        with pause(tmp_path, "gate") as (code, entered):
            _earn_batches_of_four(client, checkouts[1])
            with holding_lane(client, tmp_path, checkouts[1]):
                ids = {}
                for i in checkouts:
                    gate = _python(code)
                    if i == 5:
                        gate.append("different")
                    ids[i] = submit(
                        client, checkouts, env, i, gate, jobs=2 if i == 6 else 1,
                        declared=["HOME", "MODE"] if i == 7 else ["HOME"],
                    )
            entered()
            expected = {
                ids[3]: "merge or readiness screening failed",
                ids[4]: "merge or readiness screening failed",
                ids[5]: "gate command differs",
                ids[6]: "resource envelope differs",
                ids[7]: "gate environment differs (MODE)",
                ids[8]: "batch size reached",
            }
            if limit == 1:
                expected[ids[2]] = "batch size reached"
            queued = {row["run_id"]: row["not_batched"] for row in client.snapshot()["queued"]}
            for run_id in queued:
                client.cancel(run_id)
            assert queued == expected
        assert wait(client, ids[1])["status"] == "passed"


@pytest.mark.parametrize("released", [False, True], ids=["fixture", "0.17.1"])
def test_offline_status_of_queued_land_before_upgrade(tmp_path, released):
    if released:
        executable = os.environ.get("AGCOORD_TEST_LEGACY_BROKER")
        python = os.environ.get("AGCOORD_TEST_RELEASED_CLIENT_PYTHON")
        if not executable or not python:
            pytest.skip("provide a test-owned 0.17.1 broker and released-client Python")
    else:
        executable = str(native_broker_executable())
        python = sys.executable

    state = tmp_path / "state"
    checkouts, env = requests(tmp_path, 1)
    write_broker_config(
        state, native_broker={"path": executable, "allow_development": True}, stop_grace=0,
    )
    with pause(tmp_path, "hold") as (code, entered):
        owner = subprocess.Popen([
            executable, "serve", "--state-dir", str(state), "--capacity", "jobs=1",
        ], stderr=subprocess.PIPE)
        try:
            wait_for(lambda: broker_listening(state), "broker did not listen", timeout=HANG_GUARD)
            submitted = subprocess.run([
                python, *(["-I"] if released else []), "-c", """
import os, sys
from agcoord.queue import CoordinatorClient
client = CoordinatorClient(state_dir=sys.argv[1], autostart=False)
options = dict(checkout=sys.argv[2], label="before upgrade", resources={"jobs": 1},
               caller_pid=os.getppid())
client.submit([sys.executable, "-c", sys.argv[3]], kind="check", **options)
print(client.submit_land("github", 1, ["true"], **options))
""", str(state), str(checkouts[1]), code,
            ], env=env, capture_output=True, text=True, timeout=HANG_GUARD)
            assert submitted.returncode == 0, submitted.stderr
            land = submitted.stdout.strip()
            entered()
        finally:
            owner.terminate()
            try:
                _, stderr = owner.communicate(timeout=HANG_GUARD)
            except subprocess.TimeoutExpired:
                owner.kill()
                owner.wait()
                raise
        assert owner.returncode == 0, stderr

    with closing(sqlite3.connect(state / "queue.sqlite3")) as db:
        if not released:
            # Exercise the same protocol-5 layout in CI without a release binary.
            db.executescript("""
                DROP TRIGGER clear_land_batch_wait;
                DROP TABLE land_batch_wait;
                DROP TABLE land_gate_paths;
                DELETE FROM coordinator_meta WHERE key = 'gate_path';
            """)

        def schema():
            return db.execute("""
                SELECT key FROM coordinator_meta WHERE key = 'gate_path'
                UNION SELECT name FROM sqlite_master WHERE name IN ('land_gate_paths', 'land_batch_wait')
            """).fetchall()

        assert schema() == []
        result = subprocess.run([
            native_broker_executable(), "status", "--state-dir", str(state), "--run-id", land,
        ], capture_output=True, text=True, timeout=HANG_GUARD)
        assert result.returncode == 0, result.stderr
        row = json.loads(result.stdout)
        assert row["status"] == "queued"
        assert row["not_batched"] is None
        assert schema() == []


def test_missing_batch_wait_table_is_not_a_null_reason(tmp_path):
    checkouts, env = requests(tmp_path, 1)
    with running(tmp_path) as (broker, client):
        _earn_batches_of_four(client, checkouts[1])
        with holding_lane(client, tmp_path, checkouts[1]):
            land = submit(client, checkouts, env, 1, ["true"])
            with closing(sqlite3.connect(broker.paths.state_dir / "queue.sqlite3")) as db:
                db.execute("ALTER TABLE land_batch_wait RENAME TO hidden_wait")
                try:
                    with pytest.raises(CoordinatorError, match="land_batch_wait"):
                        client.status(land)
                finally:
                    db.execute("ALTER TABLE hidden_wait RENAME TO land_batch_wait")
                    client.cancel(land)


def test_undeclared_land_keeps_submitter_environment_with_host_gate_path(tmp_path):
    checkouts, env = requests(tmp_path, 1)
    env["EXTRA_GATE_INPUT"] = "retained"
    output = tmp_path / "received"
    gate = _python(
        "import json, os, sys; json.dump([os.environ['PATH'], os.environ['EXTRA_GATE_INPUT']], "
        "open(sys.argv[1], 'w'))", output
    )
    with running(tmp_path) as (_, client):
        run_id = submit(client, checkouts, env, 1, gate, declared=None)
        assert wait(client, run_id)["status"] == "passed"
        assert json.loads(output.read_text()) == [env["PATH"], "retained"]


def test_placed_gate_keeps_image_path_with_host_gate_path(tmp_path):
    from test_overflow_ssh import Destination

    image = tmp_path / "image"
    image.mkdir()
    destination = Destination(image)
    destination._git("add", "untracked.txt")
    destination._git("commit", "-qm", "gate checkout")
    (destination.state / "image-path").write_text("/image/bin:/usr/bin:/bin")
    (destination.state / "remote-has-toolchain").touch()
    output = tmp_path / "path"
    pool = {
        "name": "image", "capacities": {"jobs": 1}, "wait_threshold": 0, "max_runtime": 600,
        "executor": [sys.executable, "-m", "agcoord.overflow_ssh", "--env=PATH", "--env=HOME",
                     "builder@workstation"],
    }
    env = caller_environment()
    env["PATH"] = str(destination.bin) + os.pathsep + env["PATH"]
    env["FAKE_STATE"] = str(destination.state)
    with running(tmp_path, overflow_pools=[pool]) as (_, client):
        run_id = client.submit(
            _python("import sys, os; open(sys.argv[1], 'w').write(os.environ['PATH'])", output),
            kind="full", checkout=str(destination.repository), label="gate in image",
            resources={"jobs": 1}, environment=env, gate_environment=["HOME"], runtimes=["image"],
        )
        row = wait(client, run_id)
        assert row["status"] == "passed", client.log(run_id)["text"]
        assert row["pool"] == "image"
        assert output.read_text() == "/image/bin:/usr/bin:/bin"


@pytest.mark.parametrize("document", [
    None, [], {"unknown": 1}, {"gate_path": None}, {"gate_path": []}, {"gate_path": ""},
    {"gate_path": "relative"}, {"gate_path": "/bin:"}, {"gate_path": "/bin\0"},
    {"gate_path": "/bin\n"},
])
def test_broker_refuses_invalid_gate_settings(tmp_path, document):
    (tmp_path / "gate.json").write_text(json.dumps(document))
    result = subprocess.run(
        [str(native_broker_executable()), "serve", "--state-dir", str(tmp_path),
         "--capacity", "jobs=1", "--idle-timeout", "0.1"],
        capture_output=True, text=True, timeout=HANG_GUARD,
    )
    assert result.returncode == 1
    assert json.loads(result.stderr)["code"] == "broker-config-invalid"
