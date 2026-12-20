"""A declared gate environment narrows what a gate receives and keys land batching."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import subprocess

import pytest

from agcoord import cli
from agcoord.queue import CoordinatorError

from conftest import HANG_GUARD, ROOT, RunningCoordinator, caller_environment, wait_for
from test_land_batch import (
    _env_with_gh,
    _install_stateful_gh,
    _python,
    _setup_remote_and_worktrees,
    _submit_hold,
    _wait_terminal,
)
from test_repo_config import _agc, _repository

# Appends the environment each gate ran with, and the files it gated, to the file named
# by its first argument. A second argument names a file whose presence fails the gate.
RECORDING_GATE = """
import json, os, sys
from pathlib import Path

files = sorted(p.name for p in Path.cwd().iterdir() if p.name != ".git")
with Path(sys.argv[1]).open("a", encoding="utf-8") as stream:
    stream.write(json.dumps({"environment": dict(os.environ), "files": files}) + "\\n")
if len(sys.argv) > 2 and {"left.txt", sys.argv[2]} <= set(files):
    raise SystemExit(5)
"""


def _gates(log: Path) -> list[dict]:
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line]


def _pull_requests(tmp_path: Path, files: dict[int, str]):
    remote, state_file, checkouts, _ = _setup_remote_and_worktrees(
        tmp_path,
        [
            {"pr": pr, "base": "main", "branch": f"feat/p{pr}", "files": {name: "x\n"}}
            for pr, name in files.items()
        ],
    )
    bin_dir = _install_stateful_gh(tmp_path, remote, state_file, tmp_path / "gh.jsonl")
    return remote, checkouts, bin_dir


def _land(client, pr: int, checkout: Path, gate: list[str], environment, declared):
    return client.submit_land(
        "github",
        pr,
        gate,
        checkout=str(checkout),
        label=f"land #{pr} gate environment",
        resources={"jobs": 1},
        caller_pid=os.getpid(),
        environment=environment,
        gate_environment=declared,
    )


def test_a_full_gate_receives_only_its_declared_environment(coordinator, tmp_path: Path):
    _broker, client = coordinator
    checkout = _repository(tmp_path / "checkout", {})
    log = tmp_path / "gates.jsonl"

    def gate_environment(declared) -> dict[str, str]:
        log.unlink(missing_ok=True)
        run_id = client.submit(
            _python(RECORDING_GATE, log),
            kind="full",
            checkout=str(checkout),
            label="full gate environment",
            resources={"jobs": 1},
            caller_pid=os.getpid(),
            environment={
                **caller_environment(),
                "GATE_KEPT": "kept",
                "GATE_DROPPED": "dropped",
                "AGCOORD_TEST_OVERRIDE": "submitter",
            },
            gate_environment=declared,
        )
        _wait_terminal(client, run_id, "passed")
        (gate,) = _gates(log)
        return gate["environment"]

    undeclared = gate_environment(None)
    assert undeclared["GATE_KEPT"] == "kept"
    assert undeclared["GATE_DROPPED"] == "dropped"
    assert undeclared["AGCOORD_TEST_OVERRIDE"] == "submitter"

    declared = gate_environment(["GATE_KEPT", "GATE_NEVER_SET"])
    assert declared["GATE_KEPT"] == "kept"
    assert declared["AGCOORD_RUN_KIND"] == "full"
    assert declared["AGCOORD_STATE_DIR"] == str(client.paths.state_dir)
    assert declared["AGCOORD_RUN_ID"].startswith("full-")
    # A declaration that leaves PATH out gets the coordinator's fixed search path.
    assert declared["PATH"] == "/usr/bin:/bin"
    # Everything else here is what the coordinator or the gate's interpreter adds by
    # itself: without a locale, Python sets LC_CTYPE for its own process.
    submitted = set(caller_environment()) | {"GATE_DROPPED", "AGCOORD_TEST_OVERRIDE"}
    assert not (set(declared) & submitted) - {"PATH", "LC_CTYPE"}

    assert gate_environment([]).get("GATE_KEPT") is None


def test_a_land_gate_receives_only_its_declared_environment(coordinator, tmp_path: Path):
    _broker, client = coordinator
    remote, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt"})
    log = tmp_path / "gates.jsonl"
    # The land worker still finds the forge client through the submitter's PATH, which
    # the declaration leaves out of the gate.
    environment = _env_with_gh(
        bin_dir,
        {
            "GATE_KEPT": "kept",
            "GATE_DROPPED": "dropped",
            "HOME": str(tmp_path),
            "TMPDIR": "/submitter/tmp",
        },
    )

    run_id = _land(
        client, 1, checkouts[1], _python(RECORDING_GATE, log), environment, ["GATE_KEPT"]
    )
    _wait_terminal(client, run_id, "passed")

    (gate,) = _gates(log)
    received = gate["environment"]
    assert received["GATE_KEPT"] == "kept"
    assert received["AGCOORD_RUN_ID"] == run_id
    assert received["AGCOORD_RUN_KIND"] == "land"
    assert received["PATH"] == "/usr/bin:/bin"
    # No scratch was claimed, so the gate has no scratch directory either.
    assert "TMPDIR" not in received
    # Without a locale, the gate's interpreter sets LC_CTYPE for its own process.
    assert not (set(received) & set(environment)) - {"GATE_KEPT", "PATH", "LC_CTYPE"}
    assert "one.txt" in subprocess.run(
        ["git", "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


@pytest.mark.parametrize("declared", [None, ["GATE_MODE"]], ids=["undeclared", "declared"])
def test_lands_with_different_gate_environments_never_share_a_gate(
    coordinator, tmp_path: Path, declared
):
    _broker, client = coordinator
    _remote, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt", 2: "two.txt"})
    log = tmp_path / "gates.jsonl"
    gate = _python(RECORDING_GATE, log)
    hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "split")

    run_ids = {
        pr: _land(
            client,
            pr,
            checkouts[pr],
            gate,
            _env_with_gh(bin_dir, {"GATE_MODE": f"submitter-{pr}"}),
            declared,
        )
        for pr in (1, 2)
    }
    hold_release.touch()
    _wait_terminal(client, hold_id, "passed")
    results = {pr: _wait_terminal(client, run_id, "passed") for pr, run_id in run_ids.items()}

    assert [(entry["environment"]["GATE_MODE"], entry["files"]) for entry in _gates(log)] == [
        ("submitter-1", ["base.txt", "one.txt"]),
        ("submitter-2", ["base.txt", "one.txt", "two.txt"]),
    ]
    assert results[1]["batch"] is None
    assert results[2]["batch"] is None


def test_lands_with_one_declared_gate_environment_batch_and_bisect_under_it(
    coordinator, tmp_path: Path
):
    _broker, client = coordinator
    remote, checkouts, bin_dir = _pull_requests(
        tmp_path, {21: "p21.txt", 22: "left.txt", 23: "right_boom.txt", 24: "p24.txt"}
    )
    log = tmp_path / "gates.jsonl"
    # The gate fails only on a tree that holds both left.txt and right_boom.txt.
    gate = _python(RECORDING_GATE, log, "right_boom.txt")
    hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[21], "bisect")

    # Each submitter's shell differs outside the declaration, which must not matter.
    run_ids = {
        pr: _land(
            client,
            pr,
            checkouts[pr],
            gate,
            _env_with_gh(bin_dir, {"GATE_MODE": "shared", "GATE_NOISE": f"submitter-{pr}"}),
            ["GATE_MODE", "GATE_NEVER_SET"],
        )
        for pr in (21, 22, 23, 24)
    }
    hold_release.touch()
    _wait_terminal(client, hold_id, "passed")
    rows = {
        pr: _wait_terminal(client, run_ids[pr], "failed" if pr == 23 else "passed")
        for pr in run_ids
    }

    for pr, row in rows.items():
        assert row["batch"] is not None, pr
        assert row["batch"]["leader_run_id"] == run_ids[21]
        assert [member["run_id"] for member in row["batch"]["members"]] == list(run_ids.values())
    gates = _gates(log)
    # All four, then the left pair, then each of the right pair alone: the last two
    # slices do not contain the leader.
    assert [entry["files"] for entry in gates] == [
        ["base.txt", "left.txt", "p21.txt", "p24.txt", "right_boom.txt"],
        ["base.txt", "left.txt", "p21.txt"],
        ["base.txt", "left.txt", "p21.txt", "right_boom.txt"],
        ["base.txt", "left.txt", "p21.txt", "p24.txt"],
    ]
    for entry in gates:
        assert entry["environment"]["GATE_MODE"] == "shared"
        assert "GATE_NOISE" not in entry["environment"]
        assert "GATE_NEVER_SET" not in entry["environment"]
    assert set(
        subprocess.run(
            ["git", "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
    ) == {"base.txt", "p21.txt", "left.txt", "p24.txt"}


def test_lands_declaring_different_names_never_share_a_gate(coordinator, tmp_path: Path):
    _broker, client = coordinator
    _remote, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt", 2: "two.txt"})
    log = tmp_path / "gates.jsonl"
    gate = _python(RECORDING_GATE, log)
    hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "names")
    environment = _env_with_gh(bin_dir, {"GATE_MODE": "shared", "GATE_EXTRA": "extra"})

    first = _land(client, 1, checkouts[1], gate, environment, ["GATE_MODE"])
    second = _land(client, 2, checkouts[2], gate, environment, ["GATE_MODE", "GATE_EXTRA"])
    hold_release.touch()
    _wait_terminal(client, hold_id, "passed")
    assert _wait_terminal(client, first, "passed")["batch"] is None
    assert _wait_terminal(client, second, "passed")["batch"] is None

    assert [entry["environment"].get("GATE_EXTRA") for entry in _gates(log)] == [None, "extra"]


def test_a_land_reuses_a_full_verdict_only_from_the_same_gate_environment(
    coordinator, tmp_path: Path
):
    _broker, client = coordinator
    _remote, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt", 2: "two.txt"})
    log = tmp_path / "gates.jsonl"
    gate = _python(RECORDING_GATE, log)
    declared = ["GATE_MODE"]

    def full(pr: int, mode: str) -> str:
        run_id = client.submit(
            gate,
            kind="full",
            checkout=str(checkouts[pr]),
            label=f"full #{pr}",
            resources={"jobs": 1},
            caller_pid=os.getpid(),
            environment=_env_with_gh(bin_dir, {"GATE_MODE": mode}),
            gate_environment=declared,
        )
        _wait_terminal(client, run_id, "passed")
        return run_id

    def land(pr: int, mode: str, noise: str) -> dict[str, object]:
        run_id = client.submit_land(
            "github",
            pr,
            gate,
            checkout=str(checkouts[pr]),
            label=f"land #{pr}",
            resources={"jobs": 1},
            caller_pid=os.getpid(),
            environment=_env_with_gh(bin_dir, {"GATE_MODE": mode, "GATE_NOISE": noise}),
            gate_environment=declared,
            reuse_full=True,
        )
        return _wait_terminal(client, run_id, "passed")

    # A verdict reached under another declared value is not this land's verdict.
    full(1, "lenient")
    strict = land(1, "strict", "a")
    assert strict["gate_run_id"] is None
    assert [entry["environment"]["GATE_MODE"] for entry in _gates(log)] == ["lenient", "strict"]

    # The same declared value is, whatever else differs in the two shells. The second
    # land's head is its submitted one only while the target has not moved, so the
    # receipt is taken on a fresh pull request.
    remote, checkouts, bin_dir = _pull_requests(tmp_path / "second", {3: "three.txt"})
    log.unlink()
    receipt = full(3, "strict")
    reused = land(3, "strict", "b")
    assert reused["gate_run_id"] == receipt
    assert len(_gates(log)) == 1


@pytest.mark.parametrize(
    ("names", "message"),
    [
        ("GATE_MODE", "must be a list"),
        (["GATE_MODE", 3], "not a valid variable name"),
        ([""], "not a valid variable name"),
        (["GATE=MODE"], "not a valid variable name"),
        (["1GATE"], "not a valid variable name"),
        (["GATE_MODE", "GATE_MODE"], "names 'GATE_MODE' twice"),
        (["AGCOORD_RUN_ID"], "'AGCOORD_RUN_ID' is set by AGCoord"),
        (["TMPDIR"], "'TMPDIR' is set by AGCoord"),
        (["_AGCOORD_OVERFLOW"], "'_AGCOORD_OVERFLOW' is set by AGCoord"),
        (["AGCOORD_OVERFLOW_POOL"], "'AGCOORD_OVERFLOW_POOL' is set by AGCoord"),
    ],
)
def test_the_client_refuses_a_malformed_gate_environment(
    coordinator, tmp_path: Path, names, message
):
    _broker, client = coordinator
    checkout = _repository(tmp_path / "checkout", {})

    with pytest.raises(CoordinatorError) as refused:
        client.submit(
            ["true"],
            kind="full",
            checkout=str(checkout),
            label="malformed",
            resources={"jobs": 1},
            environment=caller_environment(),
            gate_environment=names,
        )

    assert message in str(refused.value)
    assert client.snapshot()["recent"] == []


def test_only_a_gate_takes_a_gate_environment(coordinator, tmp_path: Path):
    _broker, client = coordinator
    checkout = _repository(tmp_path / "checkout", {})

    with pytest.raises(CoordinatorError, match="only a full or land gate"):
        client.submit(
            ["true"],
            kind="check",
            checkout=str(checkout),
            label="check",
            resources={"jobs": 1},
            environment=caller_environment(),
            gate_environment=["GATE_MODE"],
        )
    with pytest.raises(CoordinatorError, match="reserved _AGCOORD_GATE_ENVIRONMENT"):
        client.submit(
            ["true"],
            kind="full",
            checkout=str(checkout),
            label="reserved",
            resources={"jobs": 1},
            environment={**caller_environment(), "_AGCOORD_GATE_ENVIRONMENT": "[]"},
        )


def test_agc_full_applies_the_repository_gate_environment(coordinator, tmp_path: Path):
    _broker, client = coordinator
    log = tmp_path / "gates.jsonl"
    gate = _python(RECORDING_GATE, log)
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": (
                f"[gate]\ncommand = {json.dumps(gate)}\nno_overflow = true\n"
                'environment = ["GATE_KEPT", "HOME"]\n'
            )
        },
    )

    gated = subprocess.run(
        [
            *_python("from agcoord.cli import main; raise SystemExit(main())"),
            "--state-dir",
            str(client.paths.state_dir),
            "--json",
            "full",
            "--label",
            "repository gate environment",
            "--checkout",
            str(checkout),
        ],
        env={
            **caller_environment(),
            "PYTHONPATH": str(ROOT / "src"),
            "GATE_KEPT": "kept",
            "GATE_DROPPED": "dropped",
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )

    assert gated.returncode == 0, gated.stdout + gated.stderr
    (entry,) = _gates(log)
    assert entry["environment"]["GATE_KEPT"] == "kept"
    assert entry["environment"]["HOME"] == os.environ["HOME"]
    assert "GATE_DROPPED" not in entry["environment"]
    assert "PYTHONPATH" not in entry["environment"]


@pytest.mark.parametrize("configured", [None, "/opt/tools/bin:/usr/bin:/bin"])
def test_host_gate_path_and_settings(tmp_path: Path, configured):
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    if configured:
        (state / "config.json").write_text(json.dumps({"gate_path": configured}))
    broker = RunningCoordinator(state, capacities={"jobs": 2})
    try:
        client = broker.start()
        expected = configured or "/usr/bin:/bin"
        assert json.loads(_agc(state, "list").stdout)["gate_path"] == expected
        _, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt"})
        log = tmp_path / "gates.jsonl"
        gate = _python(RECORDING_GATE, log)
        environment = _env_with_gh(bin_dir)
        for declared in (["HOME"], ["HOME", "PATH"], None):
            full = client.submit(
                gate, kind="full", checkout=str(checkouts[1]), label="check gate path",
                resources={"jobs": 1}, environment=environment, gate_environment=declared,
            )
            _wait_terminal(client, full, "passed")
        land = _land(client, 1, checkouts[1], gate, environment, ["HOME"])
        _wait_terminal(client, land, "passed")
        assert [entry["environment"]["PATH"] for entry in _gates(log)] == [
            expected, environment["PATH"], environment["PATH"], expected,
        ]
    finally:
        broker.stop()


def _blocking_gate(tmp_path: Path, prefix: str = "") -> list[str]:
    return _python(
        """
import fcntl, sys
from pathlib import Path
with open(sys.argv[1]) as lock:
    Path(sys.argv[2]).touch()
    fcntl.flock(lock, fcntl.LOCK_SH)
""",
        tmp_path / f"{prefix}lock", tmp_path / f"{prefix}entered",
    )


@pytest.mark.parametrize("declared", [None, ["HOME"]])
def test_batch_across_worktrees_and_show_why_a_land_waited(coordinator, tmp_path, declared, capsys):
    _, client = coordinator
    _, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt", 2: "two.txt"})
    hold, release = _submit_hold(client, tmp_path, checkouts[1], "shells")
    ids = []
    with (tmp_path / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for pr in (1, 2):
            env = _env_with_gh(bin_dir)
            env.update(
                PATH=f"secret-bin-{pr}:" + env["PATH"],
                PWD=f"secret-tree-{pr}",
                VIRTUAL_ENV=f"secret-venv-{pr}",
            )
            ids.append(_land(client, pr, checkouts[pr], _blocking_gate(tmp_path), env, declared))
        release.touch()
        _wait_terminal(client, hold, "passed")
        wait_for((tmp_path / "entered").exists, "gate did not start", timeout=HANG_GUARD)
        if declared is None:
            args = ["--state-dir", str(client.paths.state_dir), "show", ids[1]]
            assert cli.main(args) == 0
            shown = capsys.readouterr().out
            result = _agc(client.paths.state_dir, "show", ids[1])
            assert result.returncode == 0, result.stderr
            row = json.loads(result.stdout)
            assert row["status"] == "queued"
            reason = "gate environment differs (PATH, PWD, VIRTUAL_ENV)"
            assert row["not_batched"] == reason
            assert f"Not batched: {reason}" in shown
            assert "secret-" not in shown + result.stdout
            assert client.snapshot()["queued"][0]["not_batched"] == reason
    for run_id in ids:
        row = _wait_terminal(client, run_id, "passed")
        assert (row["batch"] is not None) == (declared is not None)
        assert row.get("not_batched") is None


def test_batch_reasons_include_worker_screening_and_respect_the_target(coordinator, tmp_path):
    _, client = coordinator
    specs = [
        {"pr": pr, "branch": f"feat/p{pr}", "base": "other" if pr == 7 else "main",
         "files": {"shared" if pr in (1, 2) else str(pr): f"{pr}\n"}}
        for pr in range(1, 8)
    ]
    remote, state, checkouts, _ = _setup_remote_and_worktrees(tmp_path, specs)
    env = _env_with_gh(_install_stateful_gh(tmp_path, remote, state, tmp_path / "gh.jsonl"))
    hold, release = _submit_hold(client, tmp_path, checkouts[1], "reasons")
    ids = {}
    with (tmp_path / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for pr, checkout in checkouts.items():
            gate = _blocking_gate(tmp_path)
            if pr in (3, 7):
                gate.append("different")
            ids[pr] = client.submit_land(
                "github", pr, gate, checkout=str(checkout), label="screen batch",
                resources={"jobs": 2 if pr == 4 else 1}, environment=env, gate_environment=[],
            )
        release.touch()
        _wait_terminal(client, hold, "passed")
        wait_for((tmp_path / "entered").exists, "batch did not start", timeout=HANG_GUARD)
        queued = {row["run_id"]: row.get("not_batched") for row in client.snapshot()["queued"]}
        assert queued == {
            ids[2]: "merge or readiness screening failed",
            ids[3]: "gate command differs",
            ids[4]: "resource envelope differs",
            ids[6]: "batch size reached",
            ids[7]: None,
        }
        for run_id in queued:
            client.cancel(run_id)
    for pr in (1, 5):
        _wait_terminal(client, ids[pr], "passed")


def test_changed_host_gate_path_prevents_reuse(coordinator, tmp_path):
    broker, client = coordinator
    _, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one.txt"})
    log = tmp_path / "gates.jsonl"
    gate = _python(RECORDING_GATE, log)
    options = dict(
        checkout=str(checkouts[1]), label="test gate reuse", resources={"jobs": 1},
        environment=_env_with_gh(bin_dir), gate_environment=["HOME"],
    )
    full = client.submit(gate, kind="full", **options)
    _wait_terminal(client, full, "passed")
    broker.stop()
    config = broker.paths.state_dir / "config.json"
    changed = "/opt/new-tools:/usr/bin:/bin"
    config.write_text(json.dumps({**json.loads(config.read_text()), "gate_path": changed}))
    client = broker.start()
    land = client.submit_land("github", 1, gate, reuse_full=True, **options)
    assert _wait_terminal(client, land, "passed")["gate_run_id"] is None
    assert [entry["environment"]["PATH"] for entry in _gates(log)] == ["/usr/bin:/bin", changed]


def test_latest_batch_reason_replaces_a_bounded_names_only_difference(coordinator, tmp_path):
    _, client = coordinator
    _, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one", 2: "two", 3: "three"})
    hold, release = _submit_hold(client, tmp_path, checkouts[1], "latest")
    names = [f"VAR_{index:02}" for index in range(20)]
    first_gate = _blocking_gate(tmp_path)
    second_gate = _blocking_gate(tmp_path, "second-")
    env = _env_with_gh(bin_dir)
    with (tmp_path / "second-lock").open("w") as second_lock:
        fcntl.flock(second_lock, fcntl.LOCK_EX)
        with (tmp_path / "lock").open("w") as first_lock:
            fcntl.flock(first_lock, fcntl.LOCK_EX)
            first = _land(client, 1, checkouts[1], first_gate, env, names)
            second = _land(client, 2, checkouts[2], second_gate, env, names)
            third = _land(
                client, 3, checkouts[3], first_gate,
                {**env, **dict.fromkeys(names, "credential")}, names,
            )
            release.touch()
            _wait_terminal(client, hold, "passed")
            wait_for((tmp_path / "entered").exists, "first gate did not start", timeout=HANG_GUARD)
            assert client.status(third)["not_batched"] == (
                f"gate environment differs ({', '.join(names[:16])}, …)"
            )
        _wait_terminal(client, first, "passed")
        wait_for((tmp_path / "second-entered").exists, "second gate did not start", timeout=HANG_GUARD)
        assert client.status(third)["not_batched"] == "gate command differs"
        client.cancel(third)
        assert _wait_terminal(client, third, "cancelled")["not_batched"] is None
    _wait_terminal(client, second, "passed")


def test_single_land_limit_explains_a_ready_peer(tmp_path):
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    (state / "config.json").write_text(json.dumps({"land_max_batch_size": 1}))
    broker = RunningCoordinator(state, capacities={"jobs": 2})
    try:
        client = broker.start()
        _, checkouts, bin_dir = _pull_requests(tmp_path, {1: "one", 2: "two"})
        hold, release = _submit_hold(client, tmp_path, checkouts[1], "single")
        with (tmp_path / "lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            first, second = [
                _land(client, pr, checkouts[pr], _blocking_gate(tmp_path), _env_with_gh(bin_dir), [])
                for pr in (1, 2)
            ]
            release.touch()
            _wait_terminal(client, hold, "passed")
            wait_for((tmp_path / "entered").exists, "gate did not start", timeout=HANG_GUARD)
            assert client.status(second)["not_batched"] == "batch size reached"
            client.cancel(second)
        _wait_terminal(client, first, "passed")
    finally:
        broker.stop()
