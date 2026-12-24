"""Behavioral tests for `[gate] host_preflight_command` during `agc land`."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile

import pytest

from agcoord import cli
from agcoord.queue import CoordinatorClient, CoordinatorError

from conftest import RunningCoordinator, caller_environment, wait_for, write_broker_config
from test_land_batch import (
    _env_with_gh,
    _git,
    _head,
    _install_stateful_gh,
    _python,
    _setup_remote_and_worktrees,
    _submit_hold,
    _wait_terminal,
)
from test_local_image import (
    _bwrap_available,
    _land_env,
    _log_text,
    _make_fake_docker,
    _setup_local_image_prs,
    _start_scratch_broker,
    wait as wait_local_image,
)
from test_queue import (
    _install_land_gh,
    _land_environment,
    _publication_repository,
    _row,
)


def test_repo_config_host_preflight_command_applies_only_to_land(
    tmp_path: Path, monkeypatch, capsys
):
    """String/argv forms in agcoord.toml & pyproject.toml apply only to `agc land`."""
    recorded: list[dict] = []

    class Client:
        def __init__(self, **_options):
            pass

        def submit(self, command, **metadata):
            recorded.append({"kind": metadata.get("kind"), "command": list(command), **metadata})
            return "full-recorded"

        def submit_land(self, adapter, request, command, **metadata):
            recorded.append(
                {"kind": "land", "request": request, "command": list(command), **metadata}
            )
            return "land-recorded"

    monkeypatch.setattr(cli, "CoordinatorClient", Client)
    monkeypatch.setattr(cli, "follow", lambda _client, _run_id, *, out: 0)

    repo = tmp_path / "repo-pyproject"
    repo.mkdir()
    subprocess.run(["git", "init", "-b", "feat/hook", str(repo)], check=True, capture_output=True)
    _git(repo, "config", "user.name", "AGCoord test")
    _git(repo, "config", "user.email", "test@example.invalid")
    (repo / "pyproject.toml").write_text(
        """\
[tool.agcoord.gate]
command = ["pytest", "-q"]
host_preflight_command = "python3 scripts/check.py --flag 'two words'"
environment = ["CI"]
""",
        encoding="utf-8",
    )
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "initial")

    assert cli.main(["repo-config", "--checkout", str(repo), "--json"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["gate"]["host_preflight_command"] == [
        "python3",
        "scripts/check.py",
        "--flag",
        "two words",
    ]

    for argv in (
        ["run", "--label", "check", "--checkout", str(repo), "--", "true"],
        ["full", "--label", "full", "--checkout", str(repo)],
        ["land", "42", "--label", "land default", "--checkout", str(repo)],
        ["land", "42", "--label", "land custom", "--checkout", str(repo), "--", "custom-gate"],
    ):
        assert cli.main(argv) == 0

    assert "host_preflight_command" not in recorded[0]
    assert "host_preflight_command" not in recorded[1]
    assert recorded[2]["host_preflight_command"] == (
        "python3",
        "scripts/check.py",
        "--flag",
        "two words",
    )
    assert recorded[3]["command"] == ["custom-gate"]
    assert recorded[3]["host_preflight_command"] == (
        "python3",
        "scripts/check.py",
        "--flag",
        "two words",
    )


def test_submit_land_refuses_host_preflight_on_older_broker_and_invalid_command(
    tmp_path: Path,
):
    """Older brokers lacking `host_preflight=1` refuse fail-closed; invalid commands refuse early."""
    checkout, _remote, branch, head = _publication_repository(tmp_path / "repo")
    state = tmp_path / "state"
    broker = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 1})
    client = broker.start()
    try:
        env = _land_environment(
            _install_land_gh(tmp_path),
            branch=branch,
            head_sha=head,
            tag="older-broker",
            event_log=tmp_path / "events",
        )
        with pytest.raises(CoordinatorError, match="non-empty"):
            client.submit_land(
                "github",
                123,
                ["true"],
                checkout=str(checkout),
                label="invalid hook",
                environment=env,
                host_preflight_command=[],
            )
        with pytest.raises(CoordinatorError, match="NUL"):
            client.submit_land(
                "github",
                123,
                ["true"],
                checkout=str(checkout),
                label="nul hook",
                environment=env,
                host_preflight_command=["echo", "bad\0arg"],
            )

        owner_path = state / "broker.owner"
        original = owner_path.read_text(encoding="utf-8")
        assert "host_preflight=1\n" in original
        owner_path.write_text(original.replace("host_preflight=1\n", ""), encoding="utf-8")
        try:
            with pytest.raises(CoordinatorError) as exc_info:
                client.submit_land(
                    "github",
                    123,
                    ["true"],
                    checkout=str(checkout),
                    label="older broker hook",
                    environment=env,
                    host_preflight_command=["true"],
                )
            assert exc_info.value.code == "broker-host-preflight-unsupported"
        finally:
            owner_path.write_text(original, encoding="utf-8")
    finally:
        broker.stop()


def test_single_land_host_preflight_fail_fast_and_pass_before_overflow_gate(
    tmp_path: Path,
):
    """Host preflight runs with `.git` and host creds before overflow; failure skips overflow."""
    checkout, remote, branch, _head_sha = _publication_repository(tmp_path / "repo")
    (checkout / ".agcoord").mkdir()
    (checkout / ".agcoord" / "overflow.json").write_text(
        '{"image":"test/toolchain:1"}', encoding="utf-8"
    )
    _git(checkout, "add", ".agcoord")
    _git(checkout, "commit", "-m", "declare overflow")
    _git(checkout, "push", "origin", branch)
    head = _head(checkout)

    overflow_ran = tmp_path / "overflow-ran"
    overflow_archive = tmp_path / "overflow-context.tar"
    overflow_env_dump = tmp_path / "overflow-env.json"
    executor = tmp_path / "executor"
    executor.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys\n"
        "from pathlib import Path\n"
        "from agcoord.overflow_image import repository_root, write_build_context\n"
        f"Path({str(overflow_ran)!r}).write_text('ran\\n', encoding='utf-8')\n"
        f"with open({str(overflow_archive)!r}, 'wb') as stream:\n"
        "    write_build_context(repository_root(Path.cwd()), 'test/toolchain:1', stream)\n"
        "declared = json.loads(os.environ.get('AGCOORD_OVERFLOW_GATE_ENVIRONMENT', '[]'))\n"
        "container_env = {k: os.environ[k] for k in declared if k in os.environ}\n"
        f"Path({str(overflow_env_dump)!r}).write_text(json.dumps(container_env), encoding='utf-8')\n"
        "cmd = sys.argv[sys.argv.index('--') + 1:]\n"
        "raise SystemExit(subprocess.call(cmd, env={**container_env, 'PATH': os.environ['PATH']}))\n",
        encoding="utf-8",
    )
    executor.chmod(0o755)

    state = tmp_path / "state"
    write_broker_config(
        state,
        overflow_pools=[
            {
                "name": "remote",
                "capacities": {"jobs": 1, "cpu": 2},
                "executor": [str(executor)],
                "max_runtime": 60,
            }
        ],
    )
    broker = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 1})
    client = broker.start()
    try:
        gh_bin = _install_land_gh(tmp_path)
        env = _land_environment(
            gh_bin,
            branch=branch,
            head_sha=head,
            tag="overflow-host-preflight",
            event_log=tmp_path / "events",
        )
        env["HOST_FORGE_SECRET"] = "secret-token-value"
        env["SAFE_GATE_VAR"] = "visible-in-gate"

        # 1. Fail-fast with exit status 125 (must NOT trip overflow executor_failed / circuit breaker).
        fail_hook = _python(
            "import sys; print('HOST_PREFLIGHT: rejecting PR metadata'); sys.exit(125)"
        )
        fail_run = client.submit_land(
            "github",
            123,
            _python("import sys; sys.exit(0)"),
            checkout=str(checkout),
            label="overflow land failing host preflight",
            resources={"cpu": 2},
            caller_pid=os.getpid(),
            environment=env,
            gate_environment=["SAFE_GATE_VAR"],
            host_preflight_command=fail_hook,
        )
        fail_row = _row(client, fail_run, "failed", "interrupted", "passed")
        fail_log = client.log(fail_run, offset=0, limit=65536)["text"]
        assert fail_row["status"] == "failed", fail_log
        assert fail_row["failure_reason"] == "host-preflight-failed", fail_log
        assert fail_row["exit_status"] == 125, fail_log
        assert not overflow_ran.exists(), "overflow executor must not run when host preflight fails"
        assert "HOST_PREFLIGHT: rejecting PR metadata" in fail_log
        assert "host preflight failed with exit status 125; publication was not attempted" in fail_log
        # Pool must remain available (circuit breaker untouched).
        pools = client.snapshot()["overflow_pools"]
        assert pools[0]["available"] is True

        # 2. Passing host preflight sees .git, admission vars, and host credentials,
        #    omits AGCOORD_OVERFLOW_* and AGCOORD_BATCH_ATTRIBUTION_FILE, then runs overflow gate.
        hook_report = tmp_path / "hook-report.json"
        pass_hook = _python(
            """
import json, os, subprocess, sys
from pathlib import Path

head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
report = {
    "has_git": Path(".git").exists(),
    "head": head,
    "run_id": os.environ.get("AGCOORD_RUN_ID"),
    "run_kind": os.environ.get("AGCOORD_RUN_KIND"),
    "state_dir": os.environ.get("AGCOORD_STATE_DIR"),
    "secret": os.environ.get("HOST_FORGE_SECRET"),
    "has_attr": "AGCOORD_BATCH_ATTRIBUTION_FILE" in os.environ,
    "overflow_vars": sorted(k for k in os.environ if k.startswith("AGCOORD_OVERFLOW_")),
}
Path(sys.argv[1]).write_text(json.dumps(report), encoding="utf-8")
""",
            hook_report,
        )
        pass_run = client.submit_land(
            "github",
            123,
            _python("import os; assert 'HOST_FORGE_SECRET' not in os.environ"),
            checkout=str(checkout),
            label="overflow land passing host preflight",
            resources={"cpu": 2},
            caller_pid=os.getpid(),
            environment=env,
            gate_environment=["SAFE_GATE_VAR"],
            host_preflight_command=pass_hook,
        )
        pass_row = _row(client, pass_run, "passed", "failed")
        pass_log = client.log(pass_run, offset=0, limit=65536)["text"]
        assert pass_row["status"] == "passed", pass_log
        assert pass_row["pool"] == "remote"
        assert overflow_ran.exists()
        observed = json.loads(hook_report.read_text(encoding="utf-8"))
        assert observed["has_git"] is True
        assert observed["head"] == head
        assert observed["run_id"] == pass_run
        assert observed["run_kind"] == "land"
        assert Path(observed["state_dir"]).resolve() == state.resolve()
        assert observed["secret"] == "secret-token-value"
        assert observed["has_attr"] is False
        assert observed["overflow_vars"] == []
        # Overflow container context never contains .git or host secret.
        with tarfile.open(overflow_archive) as stream:
            assert not any(name == "workspace/.git" or name.startswith("workspace/.git/") for name in stream.getnames())
        assert json.loads(overflow_env_dump.read_text(encoding="utf-8")) == {
            "SAFE_GATE_VAR": "visible-in-gate"
        }
        assert _git(remote, "rev-parse", "refs/heads/main") != ""
    finally:
        broker.stop()


def test_reuse_full_still_executes_host_preflight_before_publication(tmp_path: Path):
    """`--reuse-full` still runs `host_preflight_command` so PR metadata edits are caught."""
    repo_dir = tmp_path / "reuse-full"
    remote, state_file, checkouts, _ = _setup_remote_and_worktrees(
        repo_dir,
        [{"pr": 1, "base": "main", "branch": "feat/reuse", "files": {"change.txt": "ok\n"}}],
    )
    bin_dir = _install_stateful_gh(repo_dir / "bin", remote, state_file, repo_dir / "gh.jsonl")
    main_before = _git(remote, "rev-parse", "refs/heads/main")

    state = tmp_path / "state"
    broker = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 2})
    client = broker.start()
    try:
        gate_runs = tmp_path / "gate-runs.txt"
        hook_runs = tmp_path / "hook-runs.txt"
        metadata_flag = tmp_path / "pr-metadata-ok"
        gate_cmd = _python(
            """
import sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write("gate\\n")
""",
            gate_runs,
        )
        hook_cmd = _python(
            """
import sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write("hook\\n")
if not Path(sys.argv[2]).exists():
    print("PR body contains forbidden closing keyword")
    sys.exit(3)
""",
            hook_runs,
            metadata_flag,
        )
        env = _env_with_gh(bin_dir, {"SAFE": "1"})

        # Run standalone `full` (creates reusable receipt).
        full_id = client.submit(
            gate_cmd,
            checkout=str(checkouts[1]),
            kind="full",
            label="standalone full",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env,
            gate_environment=["SAFE"],
        )
        assert _wait_terminal(client, full_id, "passed")["status"] == "passed"
        assert gate_runs.read_text(encoding="utf-8").splitlines() == ["gate"]

        # 1. Land with --reuse-full while PR metadata is bad -> hook blocks publication!
        bad_land = client.submit_land(
            "github",
            1,
            gate_cmd,
            checkout=str(checkouts[1]),
            label="reuse land blocked by hook",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env,
            reuse_full=True,
            gate_environment=["SAFE"],
            host_preflight_command=hook_cmd,
        )
        bad_row = _wait_terminal(client, bad_land, "failed")
        assert bad_row["failure_reason"] == "host-preflight-failed"
        assert bad_row["exit_status"] == 3
        assert bad_row["gate_run_id"] is None
        assert hook_runs.read_text(encoding="utf-8").splitlines() == ["hook"]
        assert gate_runs.read_text(encoding="utf-8").splitlines() == ["gate"]
        assert _git(remote, "rev-parse", "refs/heads/main") == main_before

        # 2. Fix PR metadata -> land with --reuse-full runs hook, reuses full receipt, publishes!
        metadata_flag.write_text("clean\n", encoding="utf-8")
        good_land = client.submit_land(
            "github",
            1,
            gate_cmd,
            checkout=str(checkouts[1]),
            label="reuse land after fixing metadata",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env,
            reuse_full=True,
            gate_environment=["SAFE"],
            host_preflight_command=hook_cmd,
        )
        good_row = _wait_terminal(client, good_land, "passed")
        assert good_row["gate_run_id"] == full_id
        assert hook_runs.read_text(encoding="utf-8").splitlines() == ["hook", "hook"]
        assert gate_runs.read_text(encoding="utf-8").splitlines() == ["gate"]
        assert _git(remote, "rev-parse", "refs/heads/main") != main_before
    finally:
        broker.stop()


def test_batched_land_host_preflight_batch_slice_attribution_bisection_and_mismatch(
    tmp_path: Path,
):
    """Cross-worktree batching, batch_slice inspection, attribution eviction, bisection, mismatch."""
    state = tmp_path / "state"
    broker = RunningCoordinator(state, capacities={"jobs": 2, "cpu": 2})
    client = broker.start()
    try:
        # --- Part 1: Attribution eviction across worktrees + batch_slice + verify-admission ---
        attr_dir = tmp_path / "batch-attr"
        remote, state_file, checkouts, _ = _setup_remote_and_worktrees(
            attr_dir,
            [
                {"pr": 1, "base": "main", "branch": "feat/good", "files": {"src/good.py": "ok\n"}},
                {"pr": 2, "base": "main", "branch": "feat/bad", "files": {"src/bad.py": "bad\n"}},
            ],
        )
        bin_dir = _install_stateful_gh(attr_dir / "bin", remote, state_file, attr_dir / "gh.jsonl")
        hook_log = attr_dir / "hook-events.jsonl"
        gate_log = attr_dir / "gate-events.jsonl"
        script_path = attr_dir / "check_hook.py"
        script_path.write_text(
            f"""#!{sys.executable}
import json, os, subprocess, sys
from pathlib import Path
from agcoord.queue import CoordinatorClient

head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
c = CoordinatorClient(state_dir=os.environ["AGCOORD_STATE_DIR"], checkout=os.getcwd(), autostart=False)
c.verify_admission(
    os.environ["AGCOORD_RUN_ID"],
    kind=os.environ["AGCOORD_RUN_KIND"],
    checkout=os.getcwd(),
    head_sha=head,
    worker_pid=os.getppid(),
)
row = c.admitted_run_status(os.environ["AGCOORD_RUN_ID"])
bs = row.get("batch_slice") or {{}}
prs = [m["publication"]["request"] for m in bs.get("members", [])]
event = {{
    "head": head,
    "slice_head": bs.get("gating_head_sha"),
    "prs": prs,
    "has_attr": "AGCOORD_BATCH_ATTRIBUTION_FILE" in os.environ,
    "has_git": Path(".git").exists(),
}}
with Path({str(hook_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(event) + "\\n")

if Path("src/bad.py").exists():
    attr = os.environ.get("AGCOORD_BATCH_ATTRIBUTION_FILE")
    if attr:
        Path(attr).write_text(
            json.dumps({{
                "format": "agcoord-failure-attribution-v1",
                "failures": [{{"unit": "pr-hygiene", "causal_paths": ["src/bad.py"]}}],
            }}),
            encoding="utf-8",
        )
    print("host preflight rejected src/bad.py")
    sys.exit(9)
""",
            encoding="utf-8",
        )
        script_path.chmod(0o755)
        gate_cmd = _python(
            """
import json, os, sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"good": Path("src/good.py").exists(), "bad": Path("src/bad.py").exists()}) + "\\n")
""",
            gate_log,
        )
        hold, release = _submit_hold(client, attr_dir, checkouts[1], "attr")
        # Different worktree-specific vars (PWD, VIRTUAL_ENV) with matching declared gate_environment.
        env1 = _env_with_gh(bin_dir, {"CI": "1", "VIRTUAL_ENV": "/venv/one", "HOST_TAG": "wt1"})
        env2 = _env_with_gh(bin_dir, {"CI": "1", "VIRTUAL_ENV": "/venv/two", "HOST_TAG": "wt2"})
        # Also test leading "./" normalization equivalence for host_preflight_command.
        r1 = client.submit_land(
            "github",
            1,
            gate_cmd,
            checkout=str(checkouts[1]),
            label="land #1 good",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env1,
            gate_environment=["CI"],
            host_preflight_command=[sys.executable, str(script_path), "./check"],
        )
        r2 = client.submit_land(
            "github",
            2,
            gate_cmd,
            checkout=str(checkouts[2]),
            label="land #2 bad",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env2,
            gate_environment=["CI"],
            host_preflight_command=[sys.executable, str(script_path), "check"],
        )
        release.touch()
        _wait_terminal(client, hold, "passed")
        row1 = _wait_terminal(client, r1, "passed")
        row2 = _wait_terminal(client, r2, "failed")

        assert row2["failure_reason"] == "host-preflight-failed"
        assert row2["exit_status"] == 9
        hook_events = [json.loads(line) for line in hook_log.read_text(encoding="utf-8").splitlines()]
        assert len(hook_events) == 2
        assert hook_events[0]["prs"] == [1, 2]
        assert hook_events[0]["slice_head"] == hook_events[0]["head"]
        assert hook_events[0]["has_attr"] is True
        assert hook_events[0]["has_git"] is True
        assert hook_events[1]["prs"] == [1]
        assert hook_events[1]["slice_head"] == hook_events[1]["head"]
        assert hook_events[1]["has_attr"] is False
        # Gate ran ONLY ONCE (for PR #1 alone), never for the combined failing slice!
        gate_events = [json.loads(line) for line in gate_log.read_text(encoding="utf-8").splitlines()]
        assert gate_events == [{"good": True, "bad": False}]
        assert [s["outcome"] for s in row1["batch"]["steps"]] == [
            "attributed-gate-failed",
            "published",
        ]
        assert row1["batch"]["steps"][0]["attributed"] == [
            {"run_id": r2, "units": ["pr-hygiene"]}
        ]
        landed_files = _git(remote, "ls-tree", "-r", "--name-only", "refs/heads/main").splitlines()
        assert "src/good.py" in landed_files
        assert "src/bad.py" not in landed_files

        # --- Part 2: Bisection without attribution (no deductive skip, gate skipped on bad PR) ---
        bisect_dir = tmp_path / "batch-bisect"
        remote_b, state_file_b, checkouts_b, _ = _setup_remote_and_worktrees(
            bisect_dir,
            [
                {"pr": 1, "base": "main", "branch": "feat/ok", "files": {"ok.txt": "1\n"}},
                {"pr": 2, "base": "main", "branch": "feat/fail", "files": {"fail.txt": "2\n"}},
            ],
        )
        bin_b = _install_stateful_gh(bisect_dir / "bin", remote_b, state_file_b, bisect_dir / "gh.jsonl")
        b_gate_log = bisect_dir / "gate.txt"
        b_hook = _python(
            """
import sys
from pathlib import Path
if Path("fail.txt").exists():
    print("bad metadata on PR #2")
    sys.exit(5)
"""
        )
        b_gate = _python(
            """
import sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write("gate\\n")
""",
            b_gate_log,
        )
        hold_b, release_b = _submit_hold(client, bisect_dir, checkouts_b[1], "bisect")
        env_b = _env_with_gh(bin_b, {"CI": "1"})
        rb1 = client.submit_land(
            "github", 1, b_gate, checkout=str(checkouts_b[1]), label="bisect #1",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_b,
            gate_environment=["CI"], host_preflight_command=b_hook,
        )
        rb2 = client.submit_land(
            "github", 2, b_gate, checkout=str(checkouts_b[2]), label="bisect #2",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_b,
            gate_environment=["CI"], host_preflight_command=b_hook,
        )
        release_b.touch()
        _wait_terminal(client, hold_b, "passed")
        row_b1 = _wait_terminal(client, rb1, "passed")
        row_b2 = _wait_terminal(client, rb2, "failed")
        assert row_b2["failure_reason"] == "host-preflight-failed"
        assert row_b2["exit_status"] == 5
        assert [s["outcome"] for s in row_b1["batch"]["steps"]] == [
            "bisected",
            "published",
            "host-preflight-failed",
        ]
        # Gate ran ONLY ONCE (for PR #1), never for [1, 2] or [2]!
        assert b_gate_log.read_text(encoding="utf-8").splitlines() == ["gate"]

        # --- Part 3: Mismatched host_preflight_command refuses batching with diagnostic ---
        mm_dir = tmp_path / "batch-mismatch"
        remote_m, state_file_m, checkouts_m, _ = _setup_remote_and_worktrees(
            mm_dir,
            [
                {"pr": 1, "base": "main", "branch": "feat/m1", "files": {"m1.txt": "1\n"}},
                {"pr": 2, "base": "main", "branch": "feat/m2", "files": {"m2.txt": "2\n"}},
            ],
        )
        bin_m = _install_stateful_gh(mm_dir / "bin", remote_m, state_file_m, mm_dir / "gh.jsonl")
        env_m = _env_with_gh(bin_m, {"CI": "1"})
        entered_m = mm_dir / "entered"
        release_m_gate = mm_dir / "release-gate"
        wait_gate = _python(
            """
import sys, time
from pathlib import Path
Path(sys.argv[1]).touch()
while not Path(sys.argv[2]).exists():
    time.sleep(0.02)
""",
            entered_m,
            release_m_gate,
        )
        hold_m, release_m = _submit_hold(client, mm_dir, checkouts_m[1], "mismatch")
        rm1 = client.submit_land(
            "github", 1, wait_gate, checkout=str(checkouts_m[1]), label="mismatch #1",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_m,
            gate_environment=["CI"], host_preflight_command=["/bin/true"],
        )
        rm2 = client.submit_land(
            "github", 2, wait_gate, checkout=str(checkouts_m[2]), label="mismatch #2",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_m,
            gate_environment=["CI"], host_preflight_command=None,
        )
        release_m.touch()
        _wait_terminal(client, hold_m, "passed")
        wait_for(entered_m.exists, "leader gate did not start")
        # Peer #2 must remain queued and report host preflight command differs.
        wait_for(
            lambda: client.status(rm2).get("not_batched") == "host preflight command differs",
            "expected not_batched diagnostic for mismatched host_preflight_command",
            timeout=10.0,
        )
        release_m_gate.touch()
        row_m1 = _wait_terminal(client, rm1, "passed")
        row_m2 = _wait_terminal(client, rm2, "passed")
        assert row_m1["batch"] is None
        assert row_m2["batch"] is None
        # --- Part 4: Batched --reuse-full still executes host preflight on singleton slice ---
        rb_dir = tmp_path / "batch-reuse"
        remote_r, state_file_r, checkouts_r, _ = _setup_remote_and_worktrees(
            rb_dir,
            [
                {"pr": 1, "base": "main", "branch": "feat/r1", "files": {"r1.txt": "1\n"}},
                {"pr": 2, "base": "main", "branch": "feat/r2", "files": {"r2.txt": "2\n"}},
            ],
        )
        bin_r = _install_stateful_gh(rb_dir / "bin", remote_r, state_file_r, rb_dir / "gh.jsonl")
        env_r = _env_with_gh(bin_r, {"CI": "1"})
        r_gate_log = rb_dir / "gate.txt"
        r_hook_log = rb_dir / "hook.txt"
        r_gate = _python(
            """
import sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write("gate\\n")
""",
            r_gate_log,
        )
        r_hook = _python(
            """
import json, os, sys
from pathlib import Path
with Path(sys.argv[1]).open("a", encoding="utf-8") as fh:
    fh.write("hook\\n")
if Path("r2.txt").exists():
    attr = os.environ.get("AGCOORD_BATCH_ATTRIBUTION_FILE")
    if attr:
        Path(attr).write_text(
            json.dumps({
                "format": "agcoord-failure-attribution-v1",
                "failures": [{"unit": "r2-hygiene", "causal_paths": ["r2.txt"]}],
            }),
            encoding="utf-8",
        )
    sys.exit(4)
""",
            r_hook_log,
        )
        full_r1 = client.submit(
            r_gate,
            checkout=str(checkouts_r[1]),
            kind="full",
            label="full r1",
            resources={"cpu": 1},
            caller_pid=os.getpid(),
            environment=env_r,
            gate_environment=["CI"],
        )
        assert _wait_terminal(client, full_r1, "passed")["status"] == "passed"
        assert r_gate_log.read_text(encoding="utf-8").splitlines() == ["gate"]

        hold_r, release_r = _submit_hold(client, rb_dir, checkouts_r[1], "batch-reuse")
        rr1 = client.submit_land(
            "github", 1, r_gate, checkout=str(checkouts_r[1]), label="batch reuse #1",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_r,
            reuse_full=True, gate_environment=["CI"], host_preflight_command=r_hook,
        )
        rr2 = client.submit_land(
            "github", 2, r_gate, checkout=str(checkouts_r[2]), label="batch reuse #2",
            resources={"cpu": 1}, caller_pid=os.getpid(), environment=env_r,
            gate_environment=["CI"], host_preflight_command=r_hook,
        )
        release_r.touch()
        _wait_terminal(client, hold_r, "passed")
        row_rr1 = _wait_terminal(client, rr1, "passed")
        row_rr2 = _wait_terminal(client, rr2, "failed")
        assert row_rr2["failure_reason"] == "host-preflight-failed"
        assert row_rr1["gate_run_id"] == full_r1
        assert r_hook_log.read_text(encoding="utf-8").splitlines() == ["hook", "hook"]
        # Gate never re-ran during the batch land (1 run total, from full_r1)!
        assert r_gate_log.read_text(encoding="utf-8").splitlines() == ["gate"]
        assert row_rr1["batch"]["steps"][1]["gate_reused_from"] == full_r1
    finally:
        broker.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_land_host_preflight_isolation_batch_and_reuse_full(tmp_path: Path):
    """--local-image: fail-fast, cross-worktree batch attribution, container isolation, --reuse-full."""
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"good.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"bad.txt": "2\n"}},
                {"pr": 3, "branch": "feat/p3", "files": {"reuse.txt": "3\n"}},
            ],
            base_files={".agcoord/overflow.json": json.dumps({"image": "toolchain:test"})},
        )

        # --- 1. Batched --local-image land across worktrees with host preflight attribution ---
        hook_events = tmp_path / "local-image-hook.jsonl"
        hook_script = tmp_path / "host_hook.py"
        hook_script.write_text(
            f"""#!{sys.executable}
import json, os, subprocess, sys
from pathlib import Path

head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
with Path({str(hook_events)!r}).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{
        "has_git": Path(".git").exists(),
        "head": head,
        "secret": os.environ.get("HOST_FORGE_SECRET"),
        "run_id": os.environ.get("AGCOORD_RUN_ID"),
        "run_kind": os.environ.get("AGCOORD_RUN_KIND"),
        "state_dir": os.environ.get("AGCOORD_STATE_DIR"),
        "has_attr": "AGCOORD_BATCH_ATTRIBUTION_FILE" in os.environ,
    }}) + "\\n")
if Path("bad.txt").exists():
    attr = os.environ.get("AGCOORD_BATCH_ATTRIBUTION_FILE")
    if attr:
        Path(attr).write_text(
            json.dumps({{
                "format": "agcoord-failure-attribution-v1",
                "failures": [{{"unit": "host-hygiene", "causal_paths": ["bad.txt"]}}],
            }}),
            encoding="utf-8",
        )
    print("host preflight rejected bad.txt")
    # Exit 125 intentionally to prove it is NOT misclassified as local-image-unavailable.
    sys.exit(125)
""",
            encoding="utf-8",
        )
        hook_script.chmod(0o755)

        container_gate = (
            'git_state=$(if [ -d /workspace/.git ]; then '
            'test -z "$(ls -A /workspace/.git)" && echo masked || echo leaked; '
            'else test ! -s /workspace/.git && echo masked || echo leaked; fi); '
            'echo "CONTAINER git=$git_state '
            'secret=${HOST_FORGE_SECRET:-unset} '
            'agcoord_vars=[$(env | grep \'^_*AGCOORD_\' || true)]"; '
            'test "$git_state" = masked && test -z "${HOST_FORGE_SECRET:-}"'
        )
        hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "local-image-batch")
        run_ids = {
            pr: client.submit_land(
                "github",
                pr,
                ["/bin/sh", "-c", container_gate],
                checkout=str(checkouts[pr]),
                label=f"local-image host preflight #{pr}",
                resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
                environment=_land_env(
                    gh_bin,
                    tool_dir,
                    tmp_path,
                    tag=f"li-preflight-{pr}",
                    extra={
                        "HOST_FORGE_SECRET": "host-only-secret",
                        "WORKTREE_ONLY": f"wt-{pr}",
                    },
                ),
                overflow=False,
                local_image=True,
                host_preflight_command=[sys.executable, str(hook_script)],
            )
            for pr in (1, 2)
        }
        hold_release.touch()
        assert wait_local_image(client, hold_id)["status"] == "passed"
        row1 = wait_local_image(client, run_ids[1])
        row2 = wait_local_image(client, run_ids[2])
        log1 = _log_text(client, run_ids[1])

        assert row1["status"] == "passed", log1
        assert (row2["status"], row2["failure_reason"], row2["exit_status"]) == (
            "failed",
            "host-preflight-failed",
            125,
        ), log1
        events = [json.loads(line) for line in hook_events.read_text(encoding="utf-8").splitlines()]
        assert len(events) == 2
        assert all(e["has_git"] and e["secret"] == "host-only-secret" for e in events)
        assert events[0]["has_attr"] is True
        assert events[1]["has_attr"] is False
        # Container gate ran ONLY ONCE (for PR #1), completely isolated from .git & host secrets.
        container_lines = [line for line in log1.splitlines() if line.startswith("CONTAINER ")]
        assert container_lines == ["CONTAINER git=masked secret=unset agcoord_vars=[]"], log1
        assert [step["outcome"] for step in row1["batch"]["steps"]] == [
            "attributed-gate-failed",
            "published",
        ]
        landed = _git(remote, "ls-tree", "-r", "--name-only", "refs/heads/main").splitlines()
        assert "good.txt" in landed
        assert "bad.txt" not in landed

        # --- 2. --local-image + --reuse-full still runs host_preflight_command ---
        # Rebase/update PR #3 onto current main so --reuse-full matches exact head without target sync.
        _git(checkouts[3], "fetch", "origin", "main")
        _git(checkouts[3], "merge", "--no-ff", "-m", "sync main", "origin/main")
        _git(checkouts[3], "push", "origin", "feat/p3")
        new_head_3 = _head(checkouts[3])
        state_json = json.loads(state_file.read_text(encoding="utf-8"))
        state_json["3"]["headRefOid"] = new_head_3
        state_file.write_text(json.dumps(state_json, indent=2), encoding="utf-8")

        env3 = _land_env(
            gh_bin,
            tool_dir,
            tmp_path,
            tag="li-reuse-3",
            extra={"HOST_FORGE_SECRET": "host-only-secret"},
        )
        full_3 = client.submit(
            ["/bin/sh", "-c", container_gate],
            checkout=str(checkouts[3]),
            kind="full",
            label="local-image full #3",
            resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
            environment=env3,
            overflow=False,
            local_image=True,
        )
        assert wait_local_image(client, full_3)["status"] == "passed"

        reuse_flag = tmp_path / "reuse-pr3-ok"
        reuse_hook = _python(
            """
import sys
from pathlib import Path
if not Path(sys.argv[1]).exists():
    print("PR #3 metadata rejected")
    sys.exit(125)
""",
            reuse_flag,
        )
        # Failing hook blocks --reuse-full without entering container or misclassifying as unavailable!
        bad_3 = client.submit_land(
            "github",
            3,
            ["/bin/sh", "-c", container_gate],
            checkout=str(checkouts[3]),
            label="local-image reuse #3 fail",
            resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
            environment=env3,
            overflow=False,
            local_image=True,
            reuse_full=True,
            host_preflight_command=reuse_hook,
        )
        bad_3_row = wait_local_image(client, bad_3)
        bad_3_log = _log_text(client, bad_3)
        assert (bad_3_row["status"], bad_3_row["failure_reason"], bad_3_row["exit_status"]) == (
            "failed",
            "host-preflight-failed",
            125,
        ), bad_3_log
        assert bad_3_row["gate_run_id"] is None
        assert "CONTAINER " not in bad_3_log

        # Fixing hook -> runs hook, reuses full_3 (no container re-run!), publishes PR #3!
        reuse_flag.write_text("ok\n", encoding="utf-8")
        good_3 = client.submit_land(
            "github",
            3,
            ["/bin/sh", "-c", container_gate],
            checkout=str(checkouts[3]),
            label="local-image reuse #3 pass",
            resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
            environment=env3,
            overflow=False,
            local_image=True,
            reuse_full=True,
            host_preflight_command=reuse_hook,
        )
        good_3_row = wait_local_image(client, good_3)
        good_3_log = _log_text(client, good_3)
        assert good_3_row["status"] == "passed", good_3_log
        assert good_3_row["gate_run_id"] == full_3
        assert "CONTAINER " not in good_3_log
        landed = _git(remote, "ls-tree", "-r", "--name-only", "refs/heads/main").splitlines()
        assert "reuse.txt" in landed
    finally:
        running.stop()
