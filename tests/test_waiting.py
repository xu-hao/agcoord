"""Clients waiting for queued work hold one blocking broker wait instead of polling.

Every test owns one native broker and a wrapper around its executable that records each
broker process a client starts, so the cost of waiting is observable at the process table:
the boundary the host pays for.
"""

from __future__ import annotations

import json
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

import pytest

from agcoord import queue as queue_module
from agcoord.config import config_path
from agcoord.queue import CoordinatorClient, CoordinatorUnreachable, wait

from conftest import RunningCoordinator, caller_environment, native_broker_executable, wait_for


WAITING_CLIENTS = 30


def _repository(path: Path) -> Path:
    path.mkdir()
    for arguments in (
        ["init", "-q", "-b", "main"],
        ["-c", "user.name=AGCoord test", "-c", "user.email=agcoord@example.invalid",
         "commit", "-q", "--allow-empty", "-m", "initial"],
    ):
        subprocess.run(["git", "-C", str(path), *arguments], check=True)
    return path


class Waiting:
    """A test-owned broker with one running blocker, and the clients a test starts."""

    def __init__(self, tmp_path: Path, *, refuse_wait: bool = False) -> None:
        self.state = tmp_path / "state"
        self.checkout = _repository(tmp_path / "checkout")
        self.release = tmp_path / "release"
        self.calls = tmp_path / "broker-calls.log"
        self.calls.touch()
        self.running = RunningCoordinator(self.state, capacities={"jobs": 1})
        self.replacement: RunningCoordinator | None = None
        self.client = self.running.start()
        self.wrapper = tmp_path / "bin" / "agcoord-broker"
        self.wrapper.parent.mkdir(mode=0o755)
        refusal = (
            'if [ "$1" = wait ]; then\n'
            '  echo \'{"code":"broker-command-invalid","message":"unknown command: wait"}\' >&2\n'
            "  exit 2\n"
            "fi\n"
            if refuse_wait
            else ""
        )
        self.wrapper.write_text(
            "#!/bin/sh\n"
            f'printf "%s\\n" "$1" >> "{self.calls}"\n'
            + refusal
            + f'exec "{native_broker_executable()}" "$@"\n',
            encoding="utf-8",
        )
        self.wrapper.chmod(0o755)
        self._select_wrapper()
        self.clients: list[subprocess.Popen[str]] = []
        self.blocker = self.client.submit(
            [
                "sh",
                "-c",
                'i=0; while [ ! -e "$0" ] && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done',
                str(self.release),
            ],
            checkout=str(self.checkout),
            label="blocker",
            resources={"jobs": 1},
        )
        wait_for(
            lambda: self.client.status(self.blocker)["status"] == "running",
            "the blocker never started",
        )

    def _select_wrapper(self) -> None:
        path = config_path(self.state)
        document = json.loads(path.read_text(encoding="utf-8"))
        document["native_broker"] = {"path": str(self.wrapper), "allow_development": True}
        path.write_text(json.dumps(document), encoding="utf-8")

    def counted(self) -> list[str]:
        return self.calls.read_text(encoding="utf-8").splitlines()

    def waiting_client(self) -> CoordinatorClient:
        """An API client that selects the counting wrapper and never starts a broker."""
        return CoordinatorClient(state_dir=self.state, autostart=False)

    def agc(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "agcoord", "--state-dir", str(self.state), *arguments],
            cwd=self.checkout,
            env=caller_environment(),
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )

    def start_agc(self, *arguments: str, output: int = subprocess.PIPE) -> subprocess.Popen[str]:
        process = subprocess.Popen(
            [sys.executable, "-m", "agcoord", "--state-dir", str(self.state), *arguments],
            cwd=self.checkout,
            env=caller_environment(),
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=output,
            text=True,
        )
        self.clients.append(process)
        return process

    def queued(self) -> int:
        return len(self.client.snapshot()["queued"])

    def restart(self) -> None:
        """Crash the broker and start a replacement after a gap the waiter must notice."""
        self.running.kill()
        time.sleep(0.6)
        self.replacement = RunningCoordinator(self.state, capacities={"jobs": 1})
        self.replacement.start()
        self._select_wrapper()

    def close(self) -> None:
        self.release.touch()
        for process in self.clients:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)
        for running in (self.running, self.replacement):
            if running is not None:
                running.stop()


@pytest.fixture
def waiting(tmp_path: Path):
    selected = Waiting(tmp_path)
    try:
        yield selected
    finally:
        selected.close()


def _children_waiting(parents: set[int]) -> set[int]:
    """The parents among ``parents`` that have a live broker ``wait`` child."""
    found: set[int] = set()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            parent = int((entry / "stat").read_text().rsplit(")", 1)[1].split()[1])
            argv = (entry / "cmdline").read_bytes().split(b"\0")
        except (OSError, IndexError, ValueError):
            continue
        if parent in parents and argv[1:2] == [b"wait"]:
            found.add(parent)
    return found


def _broker_waits_for(run_id: str) -> bool:
    """Whether any broker ``wait`` process for ``run_id`` is alive, whatever its parent."""
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            argv = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if argv[1:2] == [b"wait"] and run_id.encode() in argv:
            return True
    return False


def test_queued_clients_start_no_broker_process_while_they_wait(waiting: Waiting):
    """Broker processes started by waiting clients do not grow with the time waited.

    The broker socket is removed once every client is queued, so any request a client makes
    becomes a visible process, as it does when a busy broker's listen backlog overflows or a
    restricted session cannot use sockets.
    """
    for index in range(WAITING_CLIENTS):
        waiting.start_agc(
            "run", "--label", f"waiting {index}", "--", "true", output=subprocess.DEVNULL
        )
    wait_for(
        lambda: waiting.queued() == WAITING_CLIENTS,
        "the waiting clients were not all queued",
        timeout=120,
    )
    (waiting.state / "broker.sock").unlink()
    parents = {process.pid for process in waiting.clients}
    deadline = time.monotonic() + 20
    while _children_waiting(parents) != parents and time.monotonic() < deadline:
        time.sleep(0.1)

    before = len(waiting.counted())
    time.sleep(2)
    started = waiting.counted()[before:]

    assert started == []
    assert all(process.poll() is None for process in waiting.clients)


def test_a_waiting_client_reports_start_completion_and_cancellation_as_before(
    waiting: Waiting,
):
    passing = waiting.start_agc("run", "--label", "passing", "--", "sleep", "0.3")
    failing = waiting.start_agc(
        "run", "--label", "failing", "--", "sh", "-c", "sleep 0.3; exit 3"
    )
    cancelled = waiting.start_agc("run", "--label", "cancelled", "--", "true")
    wait_for(lambda: waiting.queued() == 3, "the clients were not queued", timeout=60)
    wait_for(
        lambda: len(_children_waiting({passing.pid, failing.pid, cancelled.pid})) == 3,
        "the queued clients never held a blocking broker wait",
    )
    victim = next(
        row["run_id"] for row in waiting.client.snapshot()["queued"] if row["label"] == "cancelled"
    )
    assert waiting.agc("cancel", victim).returncode == 0
    assert cancelled.wait(timeout=10) == 130
    waiting.release.touch()

    assert passing.wait(timeout=30) == 0
    assert failing.wait(timeout=30) == 3
    for process, run_started in ((passing, True), (failing, True), (cancelled, False)):
        output = process.stdout.read()
        assert "AGCoord: accepted " in output
        assert " waiting at position " in output
        assert (" running as pid " in output) is run_started


def test_a_waiting_client_survives_a_broker_restart(waiting: Waiting):
    client = waiting.waiting_client()
    run_id = client.submit(
        ["true"], checkout=str(waiting.checkout), label="survivor", resources={"jobs": 1}
    )
    result: dict[str, object] = {}
    def waiter_body() -> None:
        try:
            result["row"] = wait(client, run_id)
        except BaseException as exc:  # reported by the assertion below
            result["error"] = exc

    waiter = threading.Thread(target=waiter_body)
    waiter.start()
    try:
        wait_for(lambda: "wait" in waiting.counted(), "the client never blocked in a wait")
        waiting.restart()
        wait_for(
            lambda: waiting.counted().count("wait") >= 2,
            f"the client did not wait again on the replacement broker: {result}"
            f" {waiting.counted()}",
        )
    finally:
        waiting.release.touch()
        waiter.join(timeout=30)

    assert not waiter.is_alive()
    assert result["row"]["status"] == "passed"


def test_an_unreachable_broker_ends_the_wait_without_cancelling_the_run(
    waiting: Waiting,
    monkeypatch,
):
    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 1.0)
    client = waiting.waiting_client()
    run_id = client.submit(
        ["true"], checkout=str(waiting.checkout), label="stranded", resources={"jobs": 1}
    )
    outcome: dict[str, BaseException] = {}

    def waiter() -> None:
        try:
            wait(client, run_id)
        except BaseException as exc:  # recorded for the assertion below
            outcome["error"] = exc

    thread = threading.Thread(target=waiter)
    thread.start()
    wait_for(lambda: "wait" in waiting.counted(), "the client never blocked in a wait")
    waiting.running.kill()
    thread.join(timeout=15)

    assert not thread.is_alive()
    assert isinstance(outcome["error"], CoordinatorUnreachable)
    assert outcome["error"].run_id == run_id
    stored = subprocess.run(
        [str(native_broker_executable()), "status", "--state-dir", str(waiting.state),
         "--run-id", run_id],
        capture_output=True, text=True, check=True,
    )
    row = json.loads(stored.stdout)
    assert row["status"] == "queued"
    assert row["cancel_requested"] is False


def test_detach_returns_the_run_id_and_wait_exits_with_the_run_s_result(waiting: Waiting):
    detached = waiting.agc("run", "--detach", "--label", "detached", "--", "sh", "-c", "exit 4")
    assert detached.returncode == 0, detached.stderr
    assert detached.stdout.startswith("AGCoord: accepted check-")
    run_id = detached.stdout.split()[-1]
    as_json = waiting.agc("--json", "run", "--detach", "--label", "detached json", "--", "true")
    assert as_json.returncode == 0, as_json.stderr
    json_run_id = json.loads(as_json.stdout)["run_id"]
    assert waiting.client.status(run_id)["status"] == "queued"

    waiter = waiting.start_agc("wait", run_id)
    json_waiter = waiting.start_agc("--json", "wait", json_run_id)
    wait_for(
        lambda: len(_children_waiting({waiter.pid, json_waiter.pid})) == 2,
        "agc wait never held a blocking broker wait",
        timeout=30,
    )
    waiting.release.touch()

    assert waiter.wait(timeout=30) == 4
    assert waiter.stdout.read() == f"AGCoord: {run_id} failed (exit status 4)\n"
    assert json_waiter.wait(timeout=30) == 0
    final = json.loads(json_waiter.stdout.read())
    assert (final["run_id"], final["status"], final["exit_status"]) == (json_run_id, "passed", 0)
    unknown = waiting.agc("wait", "check-000000000000")
    assert unknown.returncode == 2


def test_an_interrupted_agc_wait_stops_waiting_without_cancelling_the_run(waiting: Waiting):
    detached = waiting.agc("run", "--detach", "--label", "kept", "--", "true")
    run_id = detached.stdout.split()[-1]
    waiter = waiting.start_agc("wait", run_id)
    wait_for(lambda: _children_waiting({waiter.pid}), "agc wait never blocked", timeout=30)
    waiter.send_signal(signal.SIGINT)

    assert waiter.wait(timeout=10) == 130
    assert "it was not cancelled" in waiter.stderr.read()
    row = waiting.client.status(run_id)
    assert row["status"] == "queued"
    assert row["cancel_requested"] is False


def test_a_client_polls_a_broker_released_before_the_blocking_wait(tmp_path: Path):
    waiting = Waiting(tmp_path, refuse_wait=True)
    try:
        client = waiting.waiting_client()
        run_id = client.submit(
            ["true"], checkout=str(waiting.checkout), label="older", resources={"jobs": 1}
        )
        waiting.release.touch()
        row = wait(client, run_id)
    finally:
        waiting.close()

    assert row["status"] == "passed"
    assert waiting.counted().count("wait") == 1


def test_signals_on_a_waiting_client_keep_their_meaning(waiting: Waiting):
    """SIGINT cancels the waiting client's job; SIGTERM ends only the client and its wait."""
    interrupted = waiting.start_agc("run", "--label", "interrupted", "--", "true")
    terminated = waiting.start_agc("run", "--label", "terminated", "--", "true")
    parents = {interrupted.pid, terminated.pid}
    wait_for(
        lambda: _children_waiting(parents) == parents,
        "the queued clients never held a blocking broker wait",
        timeout=60,
    )
    runs = {row["label"]: row["run_id"] for row in waiting.client.snapshot()["queued"]}

    interrupted.send_signal(signal.SIGINT)
    terminated.send_signal(signal.SIGTERM)

    assert interrupted.wait(timeout=10) == 130
    assert "cancellation requested" in interrupted.stderr.read()
    assert terminated.wait(timeout=10) == -signal.SIGTERM
    wait_for(
        lambda: not _broker_waits_for(runs["terminated"]),
        "the broker wait outlived its terminated client",
    )
    assert waiting.client.status(runs["interrupted"])["status"] == "cancelled"
    kept = waiting.client.status(runs["terminated"])
    assert kept["status"] == "queued"
    assert kept["cancel_requested"] is False
