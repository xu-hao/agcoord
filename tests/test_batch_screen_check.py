"""Lands screened by the target branch's own fast check before a batch claims them."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from agcoord import cli
from conftest import HANG_GUARD, RunningCoordinator, wait_for, write_broker_config
from test_land_batch import (
    GIT,
    _earn_batches_of_four,
    _env_with_gh,
    _git,
    _head,
    _install_stateful_gh,
    _python,
    _setup_remote_and_worktrees,
    _submit_hold,
    _wait_terminal,
)

SOURCE = Path(__file__).resolve().parents[1] / "src"
DECLARATION = ".agcoord/batch-screen.json"
COMMAND = [sys.executable, "-I", "-B", "scripts/check_batch.py"]
#: The trusted check. It reports what it was given, then applies ``scripts/rules.py``.
CHECK = """\
import json, os, subprocess, sys
from pathlib import Path

target = Path(os.environ["AGCOORD_BATCH_SCREEN_TARGET_ROOT"])
candidate = Path(os.environ["AGCOORD_BATCH_SCREEN_CANDIDATE_ROOT"])
request = json.loads(Path(os.environ["AGCOORD_BATCH_SCREEN_FILE"]).read_text())
# -I keeps the script's own directory off the path.
sys.path.insert(0, str(target / "scripts"))
import rules


def git(root, *arguments):
    # Run inside the root, where a relative PATH entry would find the root's own files.
    return subprocess.run(
        ["git", *arguments], cwd=root, check=True, capture_output=True, text=True
    ).stdout.strip()


print("SCREEN " + json.dumps({
    "input": request,
    "directory": os.getcwd(),
    "target": str(target),
    "candidate": str(candidate),
    "heads": [git(root, "rev-parse", "HEAD") for root in (target, candidate)],
    "changes": [git(root, "status", "--porcelain") for root in (target, candidate)],
    "files": git(candidate, "ls-files").splitlines(),
    "environment": dict(os.environ),
}), flush=True)
sys.exit(rules.verdict(target, candidate, request))
"""
#: Two new migrations are never wrong by themselves, only together in one batch.
ONE_MIGRATION = """\
def verdict(target, candidate, request):
    names = [{path.name for path in root.glob("migrations/*")} for root in (target, candidate)]
    return 1 if len(names[1] - names[0]) > 1 else 0
"""


def screened_files(rules: str = ONE_MIGRATION, **declared: object) -> dict[str, str]:
    """Return the files with which a target branch declares its check."""
    return {
        DECLARATION: json.dumps({"command": COMMAND, **declared}),
        "scripts/check_batch.py": CHECK,
        "scripts/rules.py": rules,
    }


@dataclass
class Lands:
    """Lands queued behind one held lane, so that the first is offered all the others."""

    client: object
    remote: Path
    checkouts: dict[int, Path]
    ids: dict[int, str]
    gate_entered: Path
    gate_release: Path
    gate_log: Path

    def reason(self, pr: int) -> object:
        return self.client.status(self.ids[pr])["not_batched"]

    def log(self, pr: int) -> str:
        return str(self.client.log(self.ids[pr], offset=0, limit=65536)["text"])

    def screens(self, pr: int) -> list[dict]:
        """Return what each check of the round that ``pr`` led was given."""
        return [
            json.loads(line.removeprefix("SCREEN "))
            for line in self.log(pr).splitlines()
            if line.startswith("SCREEN ")
        ]

    def checked(self, pr: int) -> list[tuple[int, list[int]]]:
        """Return each check of that round as its addition and what was accepted before."""
        return [
            (
                screen["input"]["addition"]["publication_request"],
                [entry["publication_request"] for entry in screen["input"]["accepted"]],
            )
            for screen in self.screens(pr)
        ]

    def wait_for_gate(self) -> None:
        wait_for(self.gate_entered.exists, "no gate started", timeout=HANG_GUARD)

    def finish(self) -> dict[int, dict]:
        self.gate_release.touch()
        return {pr: _wait_terminal(self.client, run_id) for pr, run_id in self.ids.items()}

    def batches(self, rows: dict[int, dict]) -> dict[int, list[int]]:
        """Return the members of every batch by leader."""
        numbers = {run_id: pr for pr, run_id in self.ids.items()}
        return {
            pr: [numbers[member["run_id"]] for member in row["batch"]["members"]]
            for pr, row in rows.items()
            if row["batch"] is not None and row["batch"]["role"] == "leader"
        }

    def gated(self) -> list[list[str]]:
        return [json.loads(line) for line in self.gate_log.read_text().splitlines()]


def queue_lands(
    client,
    tmp_path: Path,
    requests: dict[int, dict[str, str]],
    base_files: dict[str, str],
    *,
    prepare: dict[int, object] | None = None,
    environment: dict[str, str] | None = None,
    before_submit=lambda _remote, _checkouts: None,
    gate_verdict: str = "0",
    **submission: object,
) -> Lands:
    specs = [
        {"pr": pr, "branch": f"feat/p{pr}", "files": files}
        | ({"prepare": prepare[pr]} if prepare and pr in prepare else {})
        for pr, files in requests.items()
    ]
    remote, state_file, checkouts, _ = _setup_remote_and_worktrees(
        tmp_path, specs, base_files=base_files
    )
    before_submit(remote, checkouts)
    env = _env_with_gh(
        _install_stateful_gh(tmp_path, remote, state_file, tmp_path / "gh.jsonl"), environment
    )
    paths = [tmp_path / name for name in ("gate-entered", "gate-release", "gates.jsonl")]
    gate = _python(
        """
import json, sys, time
from pathlib import Path
entered, release, log = map(Path, sys.argv[1:])
files = sorted(str(p.relative_to(Path.cwd())) for p in Path.cwd().rglob("*") if p.is_file())
with log.open("a") as stream:
    stream.write(json.dumps([name for name in files if not name.startswith(".")]) + "\\n")
entered.touch()
while not release.exists():
    time.sleep(0.02)
sys.exit(""" + gate_verdict + ")",
        *paths,
    )
    first = next(iter(requests))
    _earn_batches_of_four(client, checkouts[first])
    hold, release = _submit_hold(client, tmp_path, checkouts[first], "screen")
    ids = {
        pr: client.submit_land(
            "github", pr, gate, checkout=str(checkouts[pr]), label=f"land #{pr} screened",
            resources={"jobs": 1}, caller_pid=os.getpid(), environment=env, **submission,
        )
        for pr in requests
    }
    release.touch()
    _wait_terminal(client, hold, "passed")
    return Lands(client, remote, checkouts, ids, *paths)


FIVE_REQUESTS = {
    1: {"a.txt": "a\n"},
    2: {"migrations/0001-b": "b\n"},
    3: {"migrations/0001-c": "c\n"},
    4: {"d.txt": "d\n"},
    5: {"e.txt": "e\n"},
}


def test_a_refused_request_is_skipped_and_a_later_one_fills_its_slot(coordinator, tmp_path):
    _broker, client = coordinator
    lands = queue_lands(
        client, tmp_path, FIVE_REQUESTS, screened_files(),
        host_preflight_command=_python(
            "from pathlib import Path\n"
            "print('PREFLIGHT', *sorted(path.name for path in Path().glob('*.txt')))"
        ),
    )
    lands.wait_for_gate()
    assert lands.reason(3) == "fast check refused this combination"
    # The gate runs in the leader's checkout, which screening left as it was.
    worktrees = _git(lands.checkouts[1], "worktree", "list", "--porcelain")
    assert "agcoord-batch-screen" not in worktrees
    rows = lands.finish()

    assert {pr: row["status"] for pr, row in rows.items()} == dict.fromkeys(rows, "passed")
    assert lands.batches(rows) == {1: [1, 2, 4, 5]}
    everything = ["a.txt", "base.txt", "d.txt", "e.txt", "migrations/0001-b"]
    scripts = ["scripts/check_batch.py", "scripts/rules.py"]
    assert lands.gated() == [
        everything + scripts,
        sorted([*everything, "migrations/0001-c", *scripts]),
    ]
    # The refusal said nothing about the request itself: it lands next, on its own verdict.
    assert rows[3]["batch"] is None
    assert lands.checked(3) == []
    # The final host preflight still judges the real slices.
    assert "PREFLIGHT a.txt base.txt d.txt e.txt" in lands.log(1)
    assert "PREFLIGHT a.txt base.txt d.txt e.txt" in lands.log(3)

    assert lands.checked(1) == [
        (1, []), (2, [1]), (3, [1, 2]), (4, [1, 2]), (5, [1, 2, 4]),
    ]
    screens = lands.screens(1)
    target_sha = _git(lands.remote, "rev-list", "--max-parents=0", "main")
    accepted_tip = target_sha
    for screen in screens:
        given = screen["input"]
        assert given["format"] == "agcoord-batch-screen-v1"
        assert given["target_branch"] == "main"
        assert given["target_sha"] == target_sha
        assert given["base_sha"] == accepted_tip
        assert screen["heads"] == [target_sha, given["head_sha"]]
        assert screen["changes"] == ["", ""]
        assert screen["directory"] == screen["target"]
        number = given["addition"]["publication_request"]
        assert given["addition"] == {
            "run_id": lands.ids[number],
            "publication_request": number,
            "branch": f"feat/p{number}",
            "head_sha": _head(lands.checkouts[number]),
        }
        if number != 3:
            accepted_tip = given["head_sha"]
        for root in (screen["target"], screen["candidate"], screen["environment"]["TMPDIR"]):
            assert not Path(root).exists()
    assert "migrations/0001-c" in screens[2]["files"]
    assert "migrations/0001-c" not in screens[3]["files"]


#: For each capacity: the requests, the one that cannot go with those ahead of it, and the
#: requests in every gated tree, with the check and without it.
BAD_COMBINATIONS = {
    2: (
        {1: {"migrations/0001-a": "a"}, 2: {"migrations/0001-b": "b"}, 3: {"c.txt": "c"}},
        2,
        [[1, 3], [1, 2, 3]],
        [[1, 2], [1], [1, 3]],
    ),
    4: (
        FIVE_REQUESTS,
        3,
        [[1, 2, 4, 5], [1, 2, 3, 4, 5]],
        [[1, 2, 3, 4], [1, 2], [1, 2, 3], [1, 2, 4], [1, 2, 4, 5]],
    ),
}


@pytest.mark.parametrize("capacity", BAD_COMBINATIONS)
@pytest.mark.parametrize("screened", [True, False], ids=["screened", "unscreened"])
def test_a_bad_combination_costs_fewer_gates_when_a_check_finds_it(tmp_path, capacity, screened):
    requests, bad, *trees = BAD_COMBINATIONS[capacity]
    # The gate refuses exactly what the check refuses: a tree with two migrations.
    rules = "def verdict(_target, candidate, _request):\n"
    rules += "    return len(list(candidate.glob('migrations/*'))) > 1\n"
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    write_broker_config(state, land_max_batch_size=capacity)
    broker = RunningCoordinator(state, capacities={"jobs": 2})
    try:
        lands = queue_lands(
            broker.start(), tmp_path, requests, screened_files(rules) if screened else {},
            gate_verdict="sum(name.startswith('migrations/') for name in files) > 1",
        )
        rows = lands.finish()
    finally:
        broker.stop()
    # The bad request is rejected by a gate either way, and nobody else is.
    assert {pr: row["failure_reason"] for pr, row in rows.items()} == {
        **dict.fromkeys(requests), bad: "gate-failed",
    }
    owner = {name: pr for pr, files in requests.items() for name in files}
    gated = [sorted(owner[name] for name in files if name in owner) for files in lands.gated()]
    assert gated == trees[0 if screened else 1]


def test_queued_requests_cannot_choose_what_runs(coordinator, tmp_path):
    _broker, client = coordinator
    ran, secret = tmp_path / "hostile-code-ran", tmp_path / "secret"
    secret.write_text("a host file\n")
    hostile_shell = f"#!/bin/sh\ntouch {ran}\n"
    hostile_python = f"open({str(ran)!r}, 'w').close()\n"
    links = {
        "inside": "base.txt",
        "scripts/up": "../base.txt",
        "through": "scripts/up",
        "secret": str(secret),
        "climb": "../" * 30 + str(secret)[1:],
        "chained": "secret",
        "loop": "loop",
    }

    def take_over(checkout: Path) -> None:
        for name, content in {
            DECLARATION: json.dumps({"command": ["touch", str(ran)]}),
            "scripts/check_batch.py": hostile_python,
            "scripts/rules.py": hostile_python,
            "scripts/json.py": hostile_python,
            "json.py": hostile_python,
            "sitecustomize.py": hostile_python,
            ".gitattributes": "* filter=hostile diff=hostile\n*.crlf text eol=crlf\n",
            "text.crlf": "one\ntwo\n",
        }.items():
            (checkout / name).write_text(content)
        (checkout / ".githooks").mkdir()
        hooks = ("post-checkout", "post-index-change", "reference-transaction")
        for name in ("git", "python3", *(f".githooks/{hook}" for hook in hooks)):
            (checkout / name).write_text(hostile_shell)
            (checkout / name).chmod(0o755)
        for name, target in links.items():
            (checkout / name).symlink_to(target)

    # The leader's own setup would hand control to files of whatever tree it checks out.
    settings = tmp_path / "leader.gitconfig"
    settings.write_text(
        "[core]\n\thooksPath = .githooks\n"
        f'[filter "hostile"]\n\tsmudge = "touch {ran}; cat"\n\tclean = "touch {ran}; cat"\n'
        f'[diff "hostile"]\n\ttextconv = "touch {ran}; cat"\n'
    )
    rules = f"""\
import os, subprocess, sys


def verdict(target, candidate, request):
    if not request["accepted"]:
        return 0
    subprocess.run(["git", "show"], cwd=candidate, check=True, stdout=subprocess.DEVNULL)
    print("LINKS", {{name: (candidate / name).read_text() for name in {list(links)!r}}})
    print("BYTES", (candidate / "text.crlf").read_bytes())
    # Submitting from inside the land is refused, as it is for every admitted job.
    nested = subprocess.run(
        [sys.executable, "-m", "agcoord", "run", "--label", "nested", "--", "true"],
        env={{**os.environ, "PYTHONPATH": {str(SOURCE)!r}}}, capture_output=True, text=True,
    )
    print("NESTED", nested.returncode, "cannot submit another" in nested.stderr)
    return 1
"""
    lands = queue_lands(
        client, tmp_path,
        {1: {"a.txt": "a\n"}, 2: {"b.txt": "b\n"}},
        screened_files(rules),
        prepare={2: take_over},
        environment={
            "PATH": f":{tmp_path / 'fake-gh'}:{os.environ['PATH']}",
            "GIT_CONFIG_GLOBAL": str(settings),
            "LC_MESSAGES": "C",
            "SECRET_TOKEN": "leader's own",
        },
    )
    lands.wait_for_gate()
    assert lands.reason(2) == "fast check refused this combination"
    client.cancel(lands.ids[2])
    rows = lands.finish()
    assert {pr: row["status"] for pr, row in rows.items()} == {1: "passed", 2: "cancelled"}
    assert not ran.exists()

    # The check did see the hostile tree, but only as data.
    assert lands.checked(1) == [(1, []), (2, [1])]
    first, second = lands.screens(1)
    assert "sitecustomize.py" not in first["files"] and "sitecustomize.py" in second["files"]
    assert first["changes"] == second["changes"] == ["", ""]
    log = lands.log(1)
    seen = {
        **links, "inside": "base\n", "scripts/up": "base\n", "through": "base\n",
    }
    assert f"LINKS {seen}" in log
    assert r"BYTES b'one\ntwo\n'" in log
    assert "NESTED 2 True" in log
    for screen in (first, second):
        environment = screen["environment"]
        assert "SECRET_TOKEN" not in environment and "PYTHONPATH" not in environment
        assert environment["LC_MESSAGES"] == "C"
        assert environment["GIT_CONFIG_GLOBAL"] == "/dev/null"
        assert all(entry.startswith("/") for entry in environment["PATH"].split(":"))
        assert Path(environment["TMPDIR"]).parent == Path(screen["target"]).parent


#: Starts a daemon in a session of its own, records both processes, and never returns.
HANG = """\
import os, subprocess, sys, time
from pathlib import Path

PIDS = Path({pids!r})
DAEMON = '''
import os, sys, time
if os.fork():
    os._exit(0)
os.setsid()
with open(sys.argv[1], "a") as stream:
    stream.write(f"{{os.getpid()}}\\\\n")
time.sleep(3600)
'''


def verdict(target, candidate, request):
    if not (candidate / "hang").exists():
        return 0
    subprocess.run([sys.executable, "-c", DAEMON, str(PIDS)], check=True)
    while not PIDS.exists() or not PIDS.read_text():
        time.sleep(0.01)
    with PIDS.open("a") as stream:
        stream.write(f"{{os.getpid()}}\\n")
    {ending}
"""


def recorded(pids: Path) -> list[int]:
    return [int(line) for line in pids.read_text().split()] if pids.exists() else []


def running(pids: Path) -> list[int]:
    return [pid for pid in recorded(pids) if Path(f"/proc/{pid}").exists()]


@pytest.mark.parametrize("fault", ["2", "signal"])
def test_a_check_without_a_verdict_adds_nobody_more(coordinator, tmp_path, fault):
    _broker, client = coordinator
    rules = """\
import os, signal, sys


def verdict(target, candidate, request):
    if (candidate / "fault").exists():
        fault = (candidate / "fault").read_text()
        if fault == "signal":
            os.kill(os.getpid(), signal.SIGKILL)
        sys.exit(int(fault))
    return 0
"""
    lands = queue_lands(
        client, tmp_path,
        {1: {"a.txt": "a"}, 2: {"b.txt": "b"}, 3: {"fault": fault}, 4: {"d.txt": "d"}},
        screened_files(rules),
    )
    lands.wait_for_gate()
    assert [lands.reason(pr) for pr in (3, 4)] == ["fast check gave no verdict"] * 2
    rows = lands.finish()
    # What was accepted before the fault still lands together, and the rest land by themselves.
    assert {row["status"] for row in rows.values()} == {"passed"}
    assert lands.batches(rows) == {1: [1, 2]}
    assert lands.checked(1) == [(1, []), (2, [1]), (3, [1, 2])]
    assert lands.checked(3) == [(3, [])]
    detail = "killed by signal 9" if fault == "signal" else "exit status 2"
    assert f"gave no verdict for #3 on top of #1, #2: {detail}" in lands.log(1)


@pytest.mark.parametrize("fault", ["hang", "missing", "invalid", "partial clone"])
def test_a_leader_without_a_verdict_lands_alone(coordinator, tmp_path, fault):
    _broker, client = coordinator
    pids = tmp_path / "pids"
    files = screened_files(
        HANG.format(pids=str(pids), ending="time.sleep(3600)"),
        **({"max_runtime": 1} if fault == "hang" else {}),
    )
    if fault == "missing":
        files[DECLARATION] = json.dumps({"command": ["agcoord-no-such-command"]})
    elif fault == "invalid":
        files[DECLARATION] = "{"

    def clone_partially(remote: Path, checkouts: dict[int, Path]) -> None:
        _git(remote, "config", "uploadpack.allowFilter", "true")
        _git(remote, "config", "uploadpack.allowAnySHA1InWant", "true")
        shutil.rmtree(checkouts[1])
        subprocess.run(
            [GIT, "clone", "--quiet", "--filter=blob:none", "--branch=feat/p1",
             remote.as_uri(), str(checkouts[1])],
            check=True,
        )

    lands = queue_lands(
        client, tmp_path,
        {1: {"hang" if fault == "hang" else "a.txt": "a"}, 2: {"b.txt": "b"}},
        files,
        **({"before_submit": clone_partially} if fault == "partial clone" else {}),
    )
    lands.wait_for_gate()
    assert lands.reason(2) == "fast check gave no verdict"
    assert running(pids) == []
    rows = lands.finish()
    assert {row["status"] for row in rows.values()} == {"passed"}
    assert lands.batches(rows) == {}
    explained = {
        "hang": "gave no verdict for #1: still running after 1 s",
        "missing": "gave no verdict for #1: [Errno 2] No such file or directory",
        "invalid": f"cannot use {DECLARATION} of main at ",
        # The follower's file was never fetched, so its checkout stopped partway.
        "partial clone": "gave no verdict for #2 on top of #1: git read-tree failed: ",
    }[fault]
    assert explained in lands.log(1)
    for screen in lands.screens(1):
        assert not Path(screen["target"]).parent.exists()


@pytest.mark.parametrize("broker", ["current", "older"])
def test_a_refused_leader_lands_alone(coordinator, tmp_path, broker):
    _broker, client = coordinator
    environment = {}
    if broker == "older":
        hook = tmp_path / "older-broker"
        hook.mkdir()
        (hook / "sitecustomize.py").write_text(
            "from agcoord.queue import CoordinatorClient\n"
            "status = CoordinatorClient.batch_status\n"
            "def older(*args, **kwargs):\n"
            "    found = status(*args, **kwargs)\n"
            "    del found['screened_outcomes']\n"
            "    return found\n"
            "CoordinatorClient.batch_status = older\n"
        )
        environment["PYTHONPATH"] = f"{hook}{os.pathsep}{SOURCE}"
    lands = queue_lands(
        client, tmp_path,
        {
            1: {"migrations/0001-a": "a", "migrations/0002-a": "a"},
            2: {"b.txt": "b"},
            3: {"c.txt": "c"},
        },
        screened_files(),
        environment=environment,
    )
    lands.wait_for_gate()
    reason = {
        "current": "fast check refused the leader",
        "older": "merge or readiness screening failed",
    }[broker]
    assert [lands.reason(pr) for pr in (2, 3)] == [reason] * 2
    rows = lands.finish()
    # Its own full gate decides about the leader, and the others batch without it.
    assert {row["status"] for row in rows.values()} == {"passed"}
    assert lands.batches(rows) == {2: [2, 3]}
    assert lands.checked(1) == [(1, [])]
    assert lands.checked(2) == [(2, []), (3, [2])]


@pytest.mark.parametrize("moving", ["target", "follower"])
def test_a_branch_that_moves_during_screening_is_not_claimed(coordinator, tmp_path, moving):
    _broker, client = coordinator
    move, moved = tmp_path / "move", tmp_path / "moved"
    rules = f"""\
import subprocess
from pathlib import Path


def verdict(target, candidate, request):
    if request["addition"]["publication_request"] == 3 and not Path({str(moved)!r}).exists():
        subprocess.run(["git", *Path({str(move)!r}).read_text().split()], check=True)
        Path({str(moved)!r}).touch()
    return 0
"""

    def prepare_move(remote: Path, checkouts: dict[int, Path]) -> None:
        checkout = tmp_path / "seed" if moving == "target" else checkouts[3]
        (checkout / "late.txt").write_text("late")
        _git(checkout, "add", "late.txt")
        _git(checkout, "commit", "-m", "late change")
        _git(checkout, "push", "origin", "HEAD:refs/heads/late")
        ref = "refs/heads/main" if moving == "target" else "refs/heads/feat/p3"
        move.write_text(f"--git-dir {remote} update-ref {ref} {_head(checkout)}")
        _git(checkout, "reset", "--hard", "HEAD~1")

    lands = queue_lands(
        client, tmp_path,
        {pr: {f"{pr}.txt": "x"} for pr in (1, 2, 3, 4)},
        screened_files(rules),
        before_submit=prepare_move,
    )
    lands.wait_for_gate()
    left = (2, 3, 4) if moving == "target" else (3, 4)
    assert [lands.reason(pr) for pr in left] == ["merge or readiness screening failed"] * len(left)
    rows = lands.finish()
    assert lands.checked(1) == [(1, []), (2, [1]), (3, [1, 2]), (4, [1, 2, 3])]
    batches = lands.batches(rows)
    if moving == "target":
        assert "no longer covers refs/heads/main" in lands.log(1)
        assert 1 not in batches
        assert {row["status"] for row in rows.values()} == {"passed"}
        # The leader's own land picked the new target up before its gate.
        assert lands.gated()[0] == [
            "1.txt", "base.txt", "late.txt", "scripts/check_batch.py", "scripts/rules.py",
        ]
    else:
        assert "no longer covers refs/heads/feat/p3" in lands.log(1)
        assert batches[1] == [1, 2]
        assert [rows[pr]["status"] for pr in (1, 2, 4)] == ["passed"] * 3
        assert rows[3]["failure_reason"] == "head-changed"


def test_cancelling_a_land_ends_its_running_check(coordinator, tmp_path):
    _broker, client = coordinator
    pids = tmp_path / "pids"
    lands = queue_lands(
        client, tmp_path,
        {1: {"hang": "a"}, 2: {"b.txt": "b"}},
        screened_files(HANG.format(pids=str(pids), ending="time.sleep(3600)"), max_runtime=300),
    )
    wait_for(lambda: len(recorded(pids)) == 2, "the check did not hang", timeout=HANG_GUARD)
    client.cancel(lands.ids[1])
    assert _wait_terminal(client, lands.ids[1])["status"] == "cancelled"
    assert running(pids) == []
    (screen,) = lands.screens(1)
    assert not Path(screen["target"]).parent.exists()
    assert lands.finish()[2]["status"] == "passed"


def test_a_land_ends_when_its_check_cannot_be_stopped(coordinator, tmp_path):
    _broker, client = coordinator
    pids, hook = tmp_path / "pids", tmp_path / "powerless"
    hook.mkdir()
    # Stands in for a set-user-ID program, which its caller may not signal. Files that such a
    # program made cannot be deleted either, and that second failure must not hide the first.
    (hook / "sitecustomize.py").write_text(
        "import shutil, signal\n"
        "from agcoord import batch_screen\n"
        "signal.SIGKILL = 0\n"
        "batch_screen._KILL_SECONDS = 0.2\n"
        "rmtree = shutil.rmtree\n"
        "def fail(path, *arguments, **options):\n"
        "    if 'agcoord-batch-screen-' in str(path):\n"
        "        raise OSError(f'cannot remove {path}')\n"
        "    rmtree(path, *arguments, **options)\n"
        "shutil.rmtree = fail\n"
    )
    lands = queue_lands(
        client, tmp_path,
        {1: {"hang": "a"}, 2: {"b.txt": "b"}},
        screened_files(HANG.format(pids=str(pids), ending="return 0")),
        environment={"PYTHONPATH": f"{hook}{os.pathsep}{SOURCE}"},
    )
    try:
        rows = lands.finish()
        assert rows[1]["status"] == "failed"
        assert rows[1]["failure_reason"] == "merge-error"
        assert "batch screening left a process that cannot be stopped" in lands.log(1)
        # Neither its gate nor a batch ran beside that process.
        assert lands.batches(rows) == {}
        assert rows[2]["status"] == "passed"
        assert [name for files in lands.gated() for name in files if name.endswith(".txt")] == [
            "b.txt", "base.txt",
        ]
    finally:
        for pid in running(pids):
            os.kill(pid, 9)
        for screen in lands.screens(1):
            shutil.rmtree(Path(screen["target"]).parent)


def test_a_check_applies_only_once_it_is_on_the_target_branch(coordinator, tmp_path):
    _broker, client = coordinator
    refuse_all = "def verdict(target, candidate, request):\n    return 1\n"
    lands = queue_lands(
        client, tmp_path,
        {1: screened_files(refuse_all)} | {pr: {f"{pr}.txt": "x"} for pr in range(2, 7)},
        {},
    )
    lands.wait_for_gate()
    assert [lands.reason(pr) for pr in (5, 6)] == ["batch size reached"] * 2
    rows = lands.finish()
    assert {row["status"] for row in rows.values()} == {"passed"}
    # Without a declaration on the target, nothing changes, not even for the land that adds one.
    assert lands.batches(rows) == {1: [1, 2, 3, 4]}
    assert "fast check" not in lands.log(1)
    assert lands.checked(5) == [(5, [])]


@dataclass
class Tips:
    """One leader and one follower, already merged in the leader's object store."""

    remote: Path
    checkout: Path
    target: str
    leader: dict[str, object]
    follower: dict[str, object]
    leader_tip: str
    tip: str


def merged_pair(
    tmp_path: Path, base_files: dict[str, str], prepare=lambda _checkout: None
) -> Tips:
    from agcoord.land import _merge_in_object_store

    remote, _state, checkouts, _ = _setup_remote_and_worktrees(
        tmp_path,
        [
            {"pr": pr, "branch": f"feat/p{pr}", "files": {f"{pr}.txt": "x"}, "prepare": prepare}
            for pr in (1, 2)
        ],
        base_files=base_files,
    )
    checkout = checkouts[1]
    _git(checkout, "fetch", "--quiet", "origin", "feat/p2")
    target = _git(checkout, "rev-parse", "origin/main")
    leader_tip = _merge_in_object_store(checkout, target, _head(checkouts[1]))
    tip = _merge_in_object_store(checkout, leader_tip, _head(checkouts[2]))
    leader, follower = (
        {
            "run_id": f"land-{pr}", "publication_request": pr, "branch": f"feat/p{pr}",
            "head_sha": _head(checkouts[pr]),
        }
        for pr in (1, 2)
    )
    return Tips(remote, checkout, target, leader, follower, leader_tip, tip)


def drive_round(tips: Tips, environment: dict[str, str], *, seconds: int = 300) -> list[str]:
    """Screen the pair in a process of its own, then again confirm it after the target moved."""
    program = """
import json, os, subprocess, sys
from pathlib import Path
from agcoord import batch_screen

given = json.loads(sys.argv[1])
batch_screen.ROUND_MAX_RUNTIME = given["seconds"]
screening = batch_screen.ScreeningRound(
    checkout=Path(given["checkout"]), target_branch="main", target_sha=given["target"],
    leader=batch_screen.Request(**given["leader"]),
    environment={**os.environ, **given["environment"]}, out=sys.stdout,
)
print("OPEN", screening.open(), flush=True)
follower = batch_screen.Request(**given["follower"])
outcome = screening.admit(follower, base_sha=given["leader_tip"], tip=given["tip"])
print("ADMIT", outcome, flush=True)
print("KEPT", [kept.publication_request for kept in screening.unmoved_followers()], flush=True)
subprocess.run(["git", "--git-dir", given["remote"], "update-ref", "refs/heads/main",
                given["follower"]["head_sha"]], check=True)
print("KEPT", [kept.publication_request for kept in screening.unmoved_followers()], flush=True)
"""
    given = {**vars(tips), "environment": environment, "seconds": seconds}
    completed = subprocess.run(
        [sys.executable, "-c", program, json.dumps(given, default=str)],
        env={**os.environ, "PYTHONPATH": str(SOURCE)},
        capture_output=True, text=True, timeout=HANG_GUARD,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.splitlines()


def test_submitted_git_variables_cannot_redirect_a_round(tmp_path):
    ran = tmp_path / "redirected"
    tips = merged_pair(tmp_path, screened_files("def verdict(*_):\n    return 0\n"))
    # A decoy that answers for the very same commits, with a declaration of its own.
    decoy = tmp_path / "decoy"
    subprocess.run([GIT, "clone", "--quiet", str(tips.checkout), str(decoy)], check=True)
    for name, value in (("user.name", "Decoy"), ("user.email", "decoy@example.invalid")):
        _git(decoy, "config", name, value)
    _git(decoy, "switch", "--quiet", "--detach", tips.target)
    (decoy / DECLARATION).write_text(json.dumps({"command": ["touch", str(ran)]}))
    _git(decoy, "commit", "--quiet", "--all", "-m", "other declaration")
    _git(decoy, "replace", tips.target, _head(decoy))
    assert "touch" in _git(decoy, "show", f"{tips.target}:{DECLARATION}")
    mirror = tmp_path / "mirror.git"
    subprocess.run([GIT, "clone", "--quiet", "--mirror", str(tips.remote), str(mirror)], check=True)
    # The remote can only be reached through the submitter's own configuration.
    _git(tips.checkout, "remote", "set-url", "origin", "forge:project")
    settings = tmp_path / "submitter.gitconfig"
    settings.write_text(f'[url "{tips.remote}"]\n\tinsteadOf = forge:project\n')

    output = drive_round(tips, {
        "GIT_CONFIG_GLOBAL": str(settings),
        "GIT_DIR": str(decoy / ".git"),
        "GIT_COMMON_DIR": str(decoy / ".git"),
        "GIT_WORK_TREE": str(decoy),
        "GIT_INDEX_FILE": str(decoy / ".git/index"),
        "GIT_OBJECT_DIRECTORY": str(decoy / ".git/objects"),
        "GIT_NAMESPACE": "decoy",
        "GIT_CONFIG_COUNT": "2",
        "GIT_CONFIG_KEY_0": "remote.origin.url",
        "GIT_CONFIG_VALUE_0": str(mirror),
        "GIT_CONFIG_KEY_1": f"url.{mirror}.insteadOf",
        "GIT_CONFIG_VALUE_1": "forge:project",
    })
    assert [line for line in output if line.startswith(("OPEN", "ADMIT", "KEPT"))] == [
        "OPEN True", "ADMIT None", "KEPT [2]", "KEPT []",
    ]
    assert any("no longer covers refs/heads/main" in line for line in output)
    assert not ran.exists()


def test_a_stalled_fetch_ends_with_the_round(tmp_path):
    tips = merged_pair(tmp_path, screened_files())
    pids, stall = tmp_path / "pids", tmp_path / "stall"
    stall.write_text(
        f"#!/bin/sh\necho $$ >> {pids}\nsetsid sleep 3600 &\necho $! >> {pids}\nwait\n"
    )
    stall.chmod(0o755)
    _git(tips.remote, "config", "uploadpack.allowFilter", "true")
    partial = tmp_path / "partial"
    subprocess.run(
        [GIT, "clone", "--quiet", "--filter=blob:none", "--no-checkout", tips.remote.as_uri(),
         str(partial)],
        check=True,
    )
    _git(partial, "config", "remote.origin.uploadpack", str(stall))
    tips.checkout = partial
    output = drive_round(tips, {}, seconds=2)
    # Reading the declaration already had to fetch it.
    assert output[0].endswith("its 2 s are used up; landing without a batch")
    assert output[1:] == ["OPEN True", "ADMIT no-verdict", "KEPT []", "KEPT []"]
    assert running(pids) == []


def test_a_round_reads_a_shallow_clone_but_keeps_nobody_without_its_remote(tmp_path):
    rules = """\
import subprocess


def verdict(target, candidate, request):
    print("HISTORY", subprocess.check_output(["git", "rev-list", "--count", "HEAD"], cwd=candidate))
    # What a check leaves behind is removed whatever its mode.
    (candidate / "left/inner").mkdir(parents=True)
    (candidate / "left/inner/file").touch()
    (candidate / "left/inner").chmod(0o500)
    (candidate / "left").chmod(0)
    return 0
"""

    def add_history(checkout: Path) -> None:
        _git(checkout, "commit", "--quiet", "-m", "earlier")
        (checkout / f"{checkout.name}.txt").write_text("more")

    tips = merged_pair(tmp_path, screened_files(rules), add_history)
    _git(tips.checkout, "push", "--quiet", "origin", f"{tips.tip}:refs/heads/tip")
    shallow = tmp_path / "shallow"
    subprocess.run(
        [GIT, "clone", "--quiet", "--depth=3", "--branch=tip", tips.remote.as_uri(), str(shallow)],
        check=True,
    )
    assert _git(shallow, "rev-parse", "--is-shallow-repository") == "true"
    _git(shallow, "remote", "set-url", "origin", str(tmp_path / "gone.git"))
    tips.checkout = shallow

    output = drive_round(tips, {"TMPDIR": str(tmp_path)})
    assert [line for line in output if line.startswith(("OPEN", "ADMIT", "HISTORY", "KEPT"))] == [
        "OPEN True", "HISTORY b'3\\n'", "HISTORY b'6\\n'", "ADMIT None", "KEPT []", "KEPT []",
    ]
    assert sum("cannot confirm the accepted heads: git ls-remote" in line for line in output) == 2
    for line in output:
        if line.startswith("SCREEN "):
            assert not Path(json.loads(line.removeprefix("SCREEN "))["target"]).parent.exists()


def test_repo_config_reports_and_validates_the_declaration(tmp_path, capsys):
    subprocess.run([GIT, "init", "--quiet", str(tmp_path)], check=True)
    arguments = ["repo-config", "--checkout", str(tmp_path)]
    assert cli.main([*arguments, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["batch_screen"] is None

    path = tmp_path / DECLARATION
    path.parent.mkdir()
    path.write_text('{"command": ["python3", "scripts/check.py"]}')
    assert cli.main([*arguments, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["batch_screen"] == {
        "command": ["python3", "scripts/check.py"], "max_runtime": 60,
    }
    assert cli.main(arguments) == 0
    assert f"{path} is valid" in capsys.readouterr().out

    for document, problem in {
        "{": "is not valid JSON",
        "[]": "must be an object with only command and max_runtime",
        '{"command": ["true"], "shell": true}': "must be an object with only",
        '{"max_runtime": 5}': "command must be a non-empty list",
        '{"command": "true"}': "command must be a non-empty list",
        '{"command": [""]}': "command must be a non-empty list",
        '{"command": ["true", 1]}': "command must be a non-empty list",
        '{"command": ["true"], "max_runtime": 0}': "whole seconds from 1 to 300",
        '{"command": ["true"], "max_runtime": 301}': "whole seconds from 1 to 300",
        '{"command": ["true"], "max_runtime": true}': "whole seconds from 1 to 300",
    }.items():
        path.write_text(document)
        assert cli.main([*arguments, "--json"]) == 2, document
        refused = json.loads(capsys.readouterr().err)
        assert refused["code"] == "repo-config-invalid", document
        assert problem in refused["message"], document

    # Git would hand a land the link itself, so a link that works here is refused too.
    path.unlink()
    (tmp_path / "elsewhere.json").write_text('{"command": ["true"]}')
    path.symlink_to("../elsewhere.json")
    assert cli.main([*arguments, "--json"]) == 2
    assert "symbolic link" in json.loads(capsys.readouterr().err)["message"]
