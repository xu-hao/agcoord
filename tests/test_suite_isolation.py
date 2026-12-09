"""The suite keeps every test away from the state home its own session started with.

A client given no state directory resolves the user's default one, where a live
coordinator may be serving. Each test here runs an inner pytest session that loads this
suite's ``conftest.py`` with a test-owned stand-in for that state home, and checks what a
test inside it can reach.
"""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess
import sys
from xml.etree import ElementTree

import pytest

from conftest import ROOT, RunningCoordinator, caller_environment, native_broker_executable


def _inner_session(
    tmp_path: Path,
    source: str,
    environment: dict[str, str],
    *,
    session: Path | None = None,
) -> tuple[subprocess.CompletedProcess[str], dict[str, str | None]]:
    """Run ``source`` as the only test module of a pytest session with this suite's conftest.

    The session runs in ``session`` (a fresh directory by default). Returns the completed
    session and, per test, its failure message or ``None``.
    """
    session = session or tmp_path / "inner"
    session.mkdir(parents=True)
    (session / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (session / "test_inner.py").write_text(source, encoding="utf-8")
    report = tmp_path / "inner-report.xml"
    home = tmp_path / "inner-home"
    home.mkdir()
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "conftest",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:asyncio",
            "-q",
            "--basetemp",
            str(tmp_path / "inner-basetemp"),
            "--junitxml",
            str(report),
            "test_inner.py",
        ],
        cwd=session,
        env={
            **caller_environment(),
            "HOME": str(home),
            "PYTHONPATH": os.pathsep.join([str(ROOT / "tests"), str(ROOT / "src")]),
            "AGCOORD_TEST_NATIVE_BROKER": str(native_broker_executable()),
            **environment,
        },
        capture_output=True,
        text=True,
        timeout=180,
    )
    outcomes: dict[str, str | None] = {}
    if report.exists():
        for case in ElementTree.parse(report).getroot().iter("testcase"):
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")
            outcomes[case.get("name", "")] = (
                None if failure is None else failure.get("message", "")
            )
    return completed, outcomes


FORGOTTEN_STATE_DIRECTORY = '''
import os
import re
import subprocess
import sys

import pytest

from agcoord.queue import CoordinatorClient, CoordinatorError
from conftest import caller_environment


def _checkout(path):
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    subprocess.run(
        [
            "git", "-C", str(path),
            "-c", "user.name=AGCoord test", "-c", "user.email=agcoord@example.invalid",
            "commit", "-q", "--allow-empty", "-m", "initial",
        ],
        check=True,
    )
    return path


def test_a_child_client(tmp_path):
    checkout = _checkout(tmp_path / "checkout")
    # The state directory follows the job's command, so the job, not agc, receives it.
    completed = subprocess.run(
        [
            sys.executable, "-m", "agcoord", "run", "--label", "forgotten by a child",
            "--checkout", str(checkout), "--resource", "cpu=1",
            "--", "true", "--state-dir", str(tmp_path / "state"),
        ],
        env=caller_environment(),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode != 0, completed.stdout + completed.stderr
    assert os.environ["HOME"] in completed.stderr, completed.stderr


def test_an_in_process_client(tmp_path):
    checkout = _checkout(tmp_path / "checkout")
    with pytest.raises(CoordinatorError, match=re.escape(os.environ["HOME"])):
        CoordinatorClient(checkout=checkout).snapshot()


def test_its_own_checkout_and_tools():
    with open("test_inner.py", encoding="utf-8") as source:
        assert "def test_its_own_checkout_and_tools" in source.read()
    subprocess.run(["git", "--version"], check=True, capture_output=True)
'''


@pytest.mark.parametrize("found_by", ["state home", "admitted run"])
def test_a_client_given_no_state_directory_fails_in_its_test_instead_of_reaching_the_session_coordinator(
    tmp_path: Path,
    found_by: str,
):
    # The session's default state home serves a coordinator, as a user's live one would.
    state_home = tmp_path / "state-home"
    live = RunningCoordinator(state_home / "agcoord", capacities={"jobs": 1, "cpu": 1})
    client = live.start()
    environment = {"XDG_STATE_HOME": str(state_home)}
    session = None
    if found_by == "admitted run":
        # The suite itself runs as an admitted job of that coordinator, from a checkout
        # inside the coordinator's state directory, as `agc full` runs a gate.
        environment.update(
            AGCOORD_STATE_DIR=str(live.paths.state_dir),
            AGCOORD_RUN_ID="full-0123456789ab",
            AGCOORD_RUN_KIND="full",
        )
        session = live.paths.state_dir / "gate-trees" / "0123456789abcdef" / "checkout"
    try:
        inner, outcomes = _inner_session(
            tmp_path, FORGOTTEN_STATE_DIRECTORY, environment, session=session
        )
        snapshot = client.snapshot()
    finally:
        live.stop()

    reached = [row["label"] for group in ("active", "queued", "recent") for row in snapshot[group]]
    assert (reached, outcomes) == (
        [],
        {
            "test_a_child_client": None,
            "test_an_in_process_client": None,
            "test_its_own_checkout_and_tools": None,
        },
    ), inner.stdout + inner.stderr


TOUCHES = '''
import os
import socket
import subprocess
import sys

from agcoord.queue import CoordinatorClient
from conftest import caller_environment

SESSION_STATE = {session_state!r}


def test_reads_it_in_process():
    try:
        CoordinatorClient(state_dir=SESSION_STATE, autostart=False).snapshot()
    except Exception:
        pass  # Code under test may swallow its own errors; the test must still fail.


def test_connects_to_its_socket():
    with socket.socket(socket.AF_UNIX) as connection:
        try:
            connection.connect(os.path.join(SESSION_STATE, "broker.sock"))
        except OSError:
            pass


def test_names_it_to_a_child():
    subprocess.run(
        [sys.executable, "-m", "agcoord", "--state-dir", SESSION_STATE, "list"],
        env=caller_environment(),
        capture_output=True,
    )


def test_names_it_in_a_child_environment():
    subprocess.run(
        [sys.executable, "-m", "agcoord", "list"],
        env={{**caller_environment(), "AGCOORD_STATE_DIR": SESSION_STATE}},
        capture_output=True,
    )


def test_gives_a_child_the_state_home_that_resolves_it():
    subprocess.run(
        [sys.executable, "-m", "agcoord", "list"],
        env={{**caller_environment(), "XDG_STATE_HOME": os.path.dirname(SESSION_STATE)}},
        capture_output=True,
    )


def test_stays_in_its_own_home(tmp_path):
    (tmp_path / "state").mkdir()
    subprocess.run(
        [sys.executable, "-c", "import sys; open(sys.argv[1], 'w').close()", str(tmp_path / "state" / "file")],
        env={{**caller_environment(), "AGCOORD_STATE_DIR": str(tmp_path / "state")}},
        check=True,
    )
'''


def test_the_suite_fails_each_test_that_touches_the_state_home_its_session_started_with(
    tmp_path: Path,
):
    # The stand-in is unreadable: the check must name it without ever opening it.
    state_home = tmp_path / "state-home"
    session_state = state_home / "agcoord"
    session_state.mkdir(parents=True)
    session_state.chmod(0)
    try:
        inner, outcomes = _inner_session(
            tmp_path,
            TOUCHES.format(session_state=str(session_state)),
            {"XDG_STATE_HOME": str(state_home)},
        )
        mode = stat.S_IMODE(session_state.stat().st_mode)
    finally:
        session_state.chmod(0o700)

    assert mode == 0
    assert list(session_state.iterdir()) == []
    refusal = f"{session_state} is a state directory this test session started with"
    assert {
        name: message is not None and refusal in message for name, message in outcomes.items()
    } == {
        "test_reads_it_in_process": True,
        "test_connects_to_its_socket": True,
        "test_names_it_to_a_child": True,
        "test_names_it_in_a_child_environment": True,
        "test_gives_a_child_the_state_home_that_resolves_it": True,
        "test_stays_in_its_own_home": False,
    }, inner.stdout + inner.stderr
    assert inner.returncode == 1, inner.stdout + inner.stderr
