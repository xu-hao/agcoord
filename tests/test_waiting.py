"""Clients waiting for queued work, or following a running job that prints nothing, hold one
blocking broker wait instead of polling.

Every test owns one native broker and a wrapper around its executable that records each
broker process a client starts, so the cost of waiting is observable at the process table:
the boundary the host pays for.
"""

from __future__ import annotations

from collections import Counter
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

import pytest

from agcoord import queue as queue_module
from agcoord.config import config_path
from agcoord.queue import CoordinatorClient, CoordinatorError, CoordinatorUnreachable, wait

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
        # The blocker keeps the only slot until the test releases it or this test process
        # exits. A timer of its own could free the slot before a test's own deadline, at a
        # moment no test chose.
        self.blocker = self.client.submit(
            [
                "sh",
                "-c",
                'while [ ! -e "$0" ] && kill -0 "$1" 2>/dev/null; do sleep 0.05; done',
                str(self.release),
                str(os.getpid()),
            ],
            checkout=str(self.checkout),
            label="blocker",
            resources={"jobs": 1},
            environment=caller_environment(),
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

    def start_queued(self, label: str, *command: str) -> subprocess.Popen[str]:
        """Start an ``agc run`` client and return once the broker reports its run queued.

        Admission follows submission order, and clients started together reach the broker in
        either order, so a test that needs one run queued before another submits them this way.
        """
        process = self.start_agc("run", "--label", label, "--", *command)
        wait_for(
            lambda: any(row["label"] == label for row in self.client.snapshot()["queued"]),
            f"the {label} client was not queued",
            timeout=60,
        )
        return process

    def queued(self) -> int:
        return len(self.client.snapshot()["queued"])

    def start_replacement(self) -> None:
        """Start a broker in place of the one the test killed, and keep counting calls."""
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
    # Measure only once every client holds its wait: a client still on its way there starts
    # broker processes, because the socket is gone, and they would land in the window.
    wait_for(
        lambda: _children_waiting(parents) == parents,
        "the queued clients did not all hold a blocking broker wait",
        timeout=60,
    )

    before = len(waiting.counted())
    time.sleep(2)
    started = waiting.counted()[before:]

    assert started == []
    assert all(process.poll() is None for process in waiting.clients)


def _held(hold: Path, exit_status: int) -> list[str]:
    """A job that runs until the test removes ``hold``, then exits with ``exit_status``."""
    hold.touch()
    return [
        "sh",
        "-c",
        'i=0; while [ -e "$0" ] && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done; '
        f"exit {exit_status}",
        str(hold),
    ]


def _collect(process: subprocess.Popen[str]) -> tuple[list[str], threading.Thread]:
    """Read a client's output lines as they arrive; the reader ends with the output."""
    lines: list[str] = []
    reader = threading.Thread(target=lambda: lines.extend(process.stdout), daemon=True)
    reader.start()
    return lines, reader


def _quiet_until_told(hold: Path) -> list[str]:
    """A job that prints `started`, then nothing until `<hold>.more` exists, prints `more`, and
    ends once the test removes ``hold``; each wait is bounded so the job never outlives the test.
    """
    hold.touch()
    return [
        "sh",
        "-c",
        'echo started; i=0; while [ ! -e "$0.more" ] && [ "$i" -lt 600 ]; do sleep 0.05; '
        "i=$((i + 1)); done; echo more; "
        'i=0; while [ -e "$0" ] && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done; '
        "echo finished",
        str(hold),
    ]


def _eventually(observe, *, timeout: float) -> bool:
    """Whether ``observe`` becomes true within ``timeout`` seconds, without failing the test."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if observe():
            return True
        time.sleep(0.01)
    return False


@pytest.mark.parametrize("follower", ["agc run", "agc log --follow"])
def test_a_client_following_a_running_job_sends_no_request_while_the_job_prints_nothing(
    waiting: Waiting,
    tmp_path: Path,
    follower: str,
):
    """Requests from a client streaming a running job do not grow with the time it prints nothing.

    The broker socket is removed once the client has streamed the job's first line, so any
    request it makes becomes a visible process, as it does when a busy broker cannot accept it.
    """
    waiting.release.touch()
    wait_for(
        lambda: waiting.client.status(waiting.blocker)["status"] == "passed",
        "the blocker never finished",
        timeout=30,
    )
    hold = tmp_path / "hold"
    command = _quiet_until_told(hold)
    if follower == "agc run":
        client = waiting.start_agc("run", "--label", "followed", "--", *command)
    else:
        run_id = waiting.client.submit(
            command, checkout=str(waiting.checkout), label="followed", resources={"jobs": 1},
            environment=caller_environment(),
        )
        client = waiting.start_agc("log", run_id, "--follow")
    lines, reader = _collect(client)
    wait_for(
        lambda: "started\n" in lines, f"{follower} never streamed the job's first line", timeout=60
    )
    (waiting.state / "broker.sock").unlink()
    holding = _eventually(lambda: _children_waiting({client.pid}), timeout=10)

    before = len(waiting.counted())
    time.sleep(2)
    started = waiting.counted()[before:]

    assert holding and started == [], (
        f"while its job printed nothing for two seconds, {follower} started these broker "
        f"processes: {dict(Counter(started))}"
        + ("" if holding else "; it never held a blocking broker wait")
    )
    Path(f"{hold}.more").touch()
    wait_for(
        lambda: "more\n" in lines,
        f"{follower} never streamed what the running job printed later",
        timeout=30,
    )
    assert client.poll() is None
    hold.unlink()
    assert client.wait(timeout=30) == 0
    reader.join(timeout=10)
    text = "".join(lines)
    assert [text.count(line) for line in ("started\n", "more\n", "finished\n")] == [1, 1, 1]
    assert text.index("started\n") < text.index("more\n") < text.index("finished\n")


def _wait_in_thread(
    client: CoordinatorClient, run_id: str
) -> tuple[threading.Thread, dict[str, object]]:
    """Start ``wait(client, run_id)`` in a thread; its final row or its error lands in the dict."""
    result: dict[str, object] = {}

    def body() -> None:
        try:
            result["row"] = wait(client, run_id)
        except BaseException as exc:  # reported by the caller's assertions
            result["error"] = exc

    thread = threading.Thread(target=body)
    thread.start()
    return thread, result


def test_a_waiting_client_reports_start_completion_and_cancellation_as_before(
    waiting: Waiting,
    tmp_path: Path,
):
    holds = {name: tmp_path / f"hold-{name}" for name in ("passing", "failing")}
    # Queued in this order, the one slot goes to `passing` and then to `failing`; each keeps it
    # until the test has seen its client report the run and removed its hold.
    passing = waiting.start_queued("passing", *_held(holds["passing"], 0))
    failing = waiting.start_queued("failing", *_held(holds["failing"], 3))
    cancelled = waiting.start_queued("cancelled", "true")
    collected = {process.pid: _collect(process) for process in (passing, failing, cancelled)}
    output = {pid: lines for pid, (lines, _reader) in collected.items()}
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

    for name, process in (("passing", passing), ("failing", failing)):
        wait_for(
            lambda: any(" running as pid " in line for line in output[process.pid]),
            f"the {name} client never reported its job running",
            timeout=30,
        )
        holds[name].unlink()
    assert passing.wait(timeout=30) == 0
    assert failing.wait(timeout=30) == 3
    for process, run_started in ((passing, True), (failing, True), (cancelled, False)):
        lines, reader = collected[process.pid]
        # The client has exited, so its reader ends once it has every line.
        reader.join(timeout=10)
        assert not reader.is_alive()
        text = "".join(lines)
        assert "AGCoord: accepted " in text
        assert " waiting at position " in text
        assert (" running as pid " in text) is run_started


def test_a_waiting_client_survives_a_broker_restart(waiting: Waiting, monkeypatch):
    # Surviving must not depend on how fast the replacement starts, so the retry window here
    # outlasts the time this test allows the replacement; the window's own bound is tested
    # where the broker stays unreachable.
    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 30.0)
    client = waiting.waiting_client()
    run_id = client.submit(
        ["true"], checkout=str(waiting.checkout), label="survivor", resources={"jobs": 1},
        environment=caller_environment(),
    )
    waiter, result = _wait_in_thread(client, run_id)
    try:
        wait_for(lambda: _broker_waits_for(run_id), "the client never blocked in a wait")
        waiting.running.kill()
        # A replacement that took ownership before the wait's next read would hide the
        # restart from it, so it starts only once that wait has returned for the lost owner.
        wait_for(
            lambda: not _broker_waits_for(run_id),
            f"the client's wait outlived its broker: {result}",
        )
        waiting.start_replacement()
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
        ["true"], checkout=str(waiting.checkout), label="stranded", resources={"jobs": 1},
            environment=caller_environment()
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
    """A client whose broker refuses ``wait`` polls instead and still reports the result.

    The run stays queued until the client has asked for ``wait``, which this broker refuses,
    so the result reaches the client by polling however late the client reads the run.
    """
    waiting = Waiting(tmp_path, refuse_wait=True)
    try:
        client = waiting.waiting_client()
        run_id = client.submit(
            ["true"], checkout=str(waiting.checkout), label="older", resources={"jobs": 1},
            environment=caller_environment(),
        )
        waiter, result = _wait_in_thread(client, run_id)
        try:
            wait_for(
                lambda: "wait" in waiting.counted(),
                f"the client never asked the broker to wait: {result}",
            )
        finally:
            waiting.release.touch()
            waiter.join(timeout=30)
    finally:
        waiting.close()

    assert not waiter.is_alive()
    assert result["row"]["status"] == "passed"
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


def test_a_drain_with_no_broker_ends_the_wait_at_the_bound_without_cancelling(
    waiting: Waiting,
    monkeypatch,
):
    """A readable spool that no broker owns admits nothing, so the wait ends with exit 75."""
    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 1.0)
    client = waiting.waiting_client()
    run_id = client.submit(
        ["true"], checkout=str(waiting.checkout), label="drained", resources={"jobs": 1},
        environment=caller_environment(),
    )
    assert client.drain(reason="maintenance", wait=False)["state"] == "draining"
    waiting.running.kill()
    before = len(waiting.counted())

    started = time.monotonic()
    with pytest.raises(CoordinatorUnreachable) as lost:
        wait(client, run_id)
    elapsed = time.monotonic() - started

    assert lost.value.run_id == run_id
    assert elapsed < 5
    started_processes = waiting.counted()[before:]
    assert "wait" not in started_processes
    assert len(started_processes) <= 20
    stored = subprocess.run(
        [str(native_broker_executable()), "status", "--state-dir", str(waiting.state),
         "--run-id", run_id],
        capture_output=True, text=True, check=True,
    )
    row = json.loads(stored.stdout)
    assert row["status"] == "queued"
    assert row["cancel_requested"] is False


def test_a_follower_reads_a_job_printing_with_no_broker_at_most_every_quarter_second(
    waiting: Waiting,
    monkeypatch,
):
    """With no broker to hold the wait, a follower paces its own reads of a job that prints.

    The blocker stands in for a job that keeps printing after its broker died during a drain:
    it prints while the client pauses for a quarter second, so a client that read before
    pausing finds nothing new.
    """
    client = waiting.waiting_client()
    assert client.drain(reason="maintenance", wait=False)["state"] == "draining"
    waiting.running.kill()
    seen = client.status(waiting.blocker)
    log = waiting.state / "logs" / f"{waiting.blocker}.log"
    test_thread = threading.get_ident()
    pauses: list[float] = []

    class PrintingClock:
        """The clock as the client module sees it, on this test's thread only.

        Every other pause, and every other thread, keeps the real clock, so nothing else that
        runs in this process can print for the job.
        """

        def __getattr__(self, name: str):
            return getattr(time, name)

        def sleep(self, seconds: float) -> None:
            if threading.get_ident() != test_thread or seconds != 0.25:
                time.sleep(seconds)
                return
            pauses.append(seconds)
            with log.open("a", encoding="utf-8") as output:
                output.write("printed\n")

    before = len(waiting.counted())
    monkeypatch.setattr(queue_module, "time", PrintingClock())
    for _ in range(3):
        row = client.wait_for_change(waiting.blocker, seen, log_offset=seen["log_bytes"])
        assert row["status"] == "running"
        assert row["log_bytes"] == seen["log_bytes"] + len("printed\n"), pauses
        seen = row
    monkeypatch.undo()

    assert pauses == [0.25, 0.25, 0.25]
    assert "wait" not in waiting.counted()[before:]


def test_the_polling_fallback_doubles_its_delay_to_one_second(tmp_path: Path, monkeypatch):
    waiting = Waiting(tmp_path, refuse_wait=True)
    try:
        client = waiting.waiting_client()
        run_id = client.submit(
            ["true"], checkout=str(waiting.checkout), label="older", resources={"jobs": 1},
            environment=caller_environment(),
        )
        sleeps: list[float] = []
        monkeypatch.setattr(queue_module.time, "sleep", sleeps.append)
        seen = client.status(run_id)
        for _ in range(6):
            assert client.wait_for_change(run_id, seen)["status"] == "queued"
        monkeypatch.undo()
        waiting.release.touch()
        wait_for(
            lambda: client.status(run_id)["status"] != "queued", "the run never started"
        )
        monkeypatch.setattr(queue_module.time, "sleep", sleeps.append)
        changed = client.wait_for_change(run_id, seen)
        client.wait_for_change(run_id, changed)
        monkeypatch.undo()
    finally:
        waiting.close()

    assert sleeps == pytest.approx([0.1, 0.2, 0.4, 0.8, 1.0, 1.0, 1.0, 0.1])
    assert waiting.counted().count("wait") == 1


def test_a_refused_wait_argument_is_reported_not_read_as_an_older_broker(waiting: Waiting):
    client = waiting.waiting_client()
    run_id = client.submit(
        ["true"], checkout=str(waiting.checkout), label="strict", resources={"jobs": 1},
        environment=caller_environment(),
    )
    seen = client.status(run_id)

    with pytest.raises(CoordinatorError) as refused:
        client.wait_for_change(run_id, {**seen, "attempts": 0})
    assert refused.value.code == "broker-wait-invalid"

    waiting.release.touch()
    assert client.wait_for_change(run_id, seen)["status"] != "queued"
    assert waiting.counted().count("wait") == 2


def test_sigint_on_a_json_submission_cancels_its_job_and_reports_a_coded_object(
    waiting: Waiting,
):
    """A `--json` client submitted its job, so an interrupt cancels it as a streaming one does."""
    client_process = waiting.start_agc("--json", "run", "--label", "json", "--", "true")
    wait_for(lambda: waiting.queued() == 1, "the run was not queued", timeout=60)
    run_id = waiting.client.snapshot()["queued"][0]["run_id"]
    wait_for(lambda: _broker_waits_for(run_id), "the client never waited", timeout=30)
    client_process.send_signal(signal.SIGINT)

    assert client_process.wait(timeout=10) == 130
    assert client_process.stdout.read() == ""
    reported = json.loads(client_process.stderr.read())
    assert (reported["code"], reported["run_id"]) == ("cancellation-requested", run_id)
    assert run_id in reported["message"]
    row = waiting.client.status(run_id)
    assert row["status"] == "cancelled"
    assert row["cancel_requested"] is True


def test_a_run_that_finishes_as_its_broker_leaves_returns_its_verdict(waiting: Waiting):
    """A drain completes when the run finishes, so the broker is gone, not the verdict."""
    client = waiting.waiting_client()
    run_id = client.submit(
        ["sh", "-c", "exit 5"], checkout=str(waiting.checkout), label="last",
        resources={"jobs": 1}, environment=caller_environment(),
    )
    seen = client.status(run_id)
    assert client.drain(reason="maintenance", wait=False)["state"] == "draining"
    waiting.release.touch()
    assert waiting.running.wait(timeout=30) == 0

    final = client.wait_for_change(run_id, seen)

    assert (final["status"], final["exit_status"]) == ("failed", 5)


def test_the_polling_fallback_ends_at_the_bound_when_no_broker_owns_the_spool(
    tmp_path: Path,
    monkeypatch,
):
    monkeypatch.setattr(queue_module, "FOLLOW_RETRY_SECONDS", 1.0)
    waiting = Waiting(tmp_path, refuse_wait=True)
    try:
        client = waiting.waiting_client()
        run_id = client.submit(
            ["true"], checkout=str(waiting.checkout), label="older", resources={"jobs": 1},
            environment=caller_environment(),
        )
        seen = client.status(run_id)
        assert client.wait_for_change(run_id, seen)["status"] == "queued"
        assert client.drain(reason="maintenance", wait=False)["state"] == "draining"
        waiting.running.kill()

        started = time.monotonic()
        with pytest.raises(CoordinatorUnreachable):
            wait(client, run_id)
        elapsed = time.monotonic() - started
    finally:
        waiting.close()

    assert elapsed < 5
    assert waiting.counted().count("wait") == 1
