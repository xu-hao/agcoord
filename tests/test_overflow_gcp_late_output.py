"""A finished cloud job whose output Cloud Logging shows late, or never.

Cloud Logging can hold every line of a finished job and still answer a search without them for
a while.  These tests run both Google Cloud executors in this process against the fake cloud of
``gcp_fakes``, on a clock that a wait moves forward at once, so three minutes of waiting take no
real time.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
import io
import json
import os
from pathlib import Path
import sys
import time
from types import ModuleType

import pytest

from agcoord import overflow_gcp, overflow_gcp_batch, overflow_gcp_run, overflow_image
from agcoord.log_subscription import (
    LEASES,
    has_log_subscriber,
    read_cloud_copy,
    subscribe,
)
from agcoord.queue import quiet_notice
from gcp_fakes import MEMORY, PROJECT, RUN_ID, Cloud, entry


#: The longest the executors read a finished job's output, as the coordinator guide states it.
BUDGET = 180.0
#: Google allows one project this many log reads a minute, for all of its jobs together.
READS_PER_MINUTE = 60
STDOUT = "run.googleapis.com%2Fstdout"
OUTPUT = ["collected 7 items", "FAILED tests/test_x.py::test_y", "1 failed, 6 passed in 2.1s"]


@dataclass
class Executor:
    """One executor, with what it waited and read once its job had finished."""

    cloud: Cloud
    module: ModuleType
    log: str
    #: Seconds by which the waits so far moved the clock.
    waited: list[float] = field(default_factory=lambda: [0.0])
    finished_at: float | None = None
    #: The moment of every read of the job's output after the job finished.
    reads: list[float] = field(default_factory=list)

    def lines(self) -> list[dict[str, str]]:
        return [entry(f"a{number}", text, self.log) for number, text in enumerate(OUTPUT, 1)]

    def finish(self, exit_code: int) -> None:
        """Make the job run once and end with ``exit_code``."""
        self.cloud.answer("states", ["RUNNING", "FAILED" if exit_code else "SUCCEEDED"])
        self.cloud.state.joinpath("exit-code").write_text(str(exit_code))
        self.cloud.state.joinpath("task-result.json").write_text(
            json.dumps({"exitCode": exit_code})
        )


@pytest.fixture(params=["batch", "run"])
def executor(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Executor]:
    if request.param == "batch":
        chosen = Executor(
            Cloud(tmp_path, "overflow-gcp-batch"), overflow_gcp_batch, "batch_task_logs"
        )
    else:
        chosen = Executor(Cloud(tmp_path, "overflow-gcp-run"), overflow_gcp_run, STDOUT)
    real = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real() + chosen.waited[0])

    def sleep(self: overflow_image.StopSignals, seconds: float) -> None:
        self.check()
        chosen.waited[0] += seconds

    monkeypatch.setattr(overflow_image.StopSignals, "sleep", sleep)

    def report_stage(stage: str, say, *, exit_status: int | None = None, shape=None) -> bool:
        if stage == "command-finished":
            chosen.finished_at = chosen.waited[0]
        return True

    monkeypatch.setattr(chosen.module, "report_stage", report_stage)
    original = overflow_gcp.Gcloud.json

    def recording_json(self, *arguments, **kwargs):
        if arguments[:2] == ("logging", "read") and "agcoord_memory" not in arguments[2]:
            if chosen.finished_at is not None:
                chosen.reads.append(chosen.waited[0])
        return original(self, *arguments, **kwargs)

    monkeypatch.setattr(overflow_gcp.Gcloud, "json", recording_json)
    yield chosen


def test_output_that_the_log_shows_only_after_many_reads_is_relayed_whole(
    executor: Executor, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    executor.finish(1)
    # The searches succeed and return nothing for a while, though the lines are stored.
    executor.cloud.answer("logs", [*[[]] * 9, executor.lines(), []])

    rc = executor.cloud.run_in_process(monkeypatch, executor.module, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 1, captured.err
    assert captured.out == "\n".join(OUTPUT) + "\n"
    assert "could not be read" not in captured.err


def test_output_that_never_arrives_ends_the_wait_with_the_verdict_and_the_read_command(
    executor: Executor, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    executor.finish(3)
    executor.cloud.answer("logs", [[]])

    rc = executor.cloud.run_in_process(monkeypatch, executor.module, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 3, captured.err
    assert captured.out == ""
    assert "none of the command's output arrived within 180s" in captured.err
    assert "read it later with: gcloud logging read" in captured.err
    assert f"--project={PROJECT}" in captured.err
    assert executor.finished_at is not None
    assert BUDGET / 2 < executor.reads[-1] - executor.finished_at <= BUDGET
    # Every pool of a project shares its read quota, so waiting must not use it up: once the
    # pauses have grown, one job takes no more than a tenth of it.
    last_minute = [at for at in executor.reads if at - executor.finished_at > BUDGET - 60]
    assert 0 < len(last_minute) <= READS_PER_MINUTE / 10


def test_output_that_is_already_complete_is_not_waited_for(
    executor: Executor, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    executor.finish(0)
    executor.cloud.answer("logs", [executor.lines(), []])

    rc = executor.cloud.run_in_process(monkeypatch, executor.module, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 0, captured.err
    assert captured.out == "\n".join(OUTPUT) + "\n"
    # The first final read copies the unwatched job's output, then the usual quiet reads end it.
    assert len(executor.reads) == 1 + overflow_gcp.LOG_DRAIN_READS
    assert "could not be read" not in captured.err


@pytest.mark.parametrize(
    ("renew_at", "unreadable", "fail_at", "expected"),
    [
        ((), False, None, [300, 600, 900, 1200]),
        ((6, 15), False, None, [10, 15, 20, 25, 325, 625, 925]),
        ((), True, None, [300, 600, 900, 1200]),
        ((), False, 300, [300, 305, 605, 905]),
    ],
    ids=["unwatched", "lease-renewed-then-expired", "unreadable-lease", "failed-copy"],
)
def test_running_log_reads_follow_the_lease_and_keep_unwatched_output_fresh(
    executor: Executor, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    renew_at: tuple[int, ...], unreadable: bool, fail_at: int | None, expected: list[int],
):
    executor.finish(0)
    job_type = (
        overflow_gcp_batch.BatchJob if executor.module is overflow_gcp_batch
        else overflow_gcp_run.RunJob
    )
    polls: list[float] = []
    live_reads: list[float] = []
    last_delivered = last_written = 0.0
    duration = 1205
    epoch = 1_800_000_000
    lease = executor.cloud.broker_state / LEASES / f"{RUN_ID}.reader"
    lease.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(time, "time", lambda: epoch + executor.waited[0])

    class LocalLog(io.StringIO):
        def write(self, text: str) -> int:
            nonlocal last_written
            last_written = executor.waited[0]
            return super().write(text)

    output = LocalLog()
    monkeypatch.setattr(sys, "stdout", output)
    if unreadable:
        original_stat = Path.stat

        def stat(path, *args, **kwargs):
            if path == lease:
                raise PermissionError("lease unreadable")
            return original_stat(path, *args, **kwargs)

        monkeypatch.setattr(Path, "stat", stat)

    def state(_job):
        elapsed = executor.waited[0]
        polls.append(elapsed)
        for renewed in (at for at in renew_at if elapsed - 5 < at <= elapsed):
            lease.touch()
            os.utime(lease, (epoch + renewed, epoch + renewed))
        row = {
            "status": "running", "overflow_stages": {"running": True},
            "output_age_seconds": int(elapsed - last_written),
        }
        assert quiet_notice(row) is None
        copied = [at for at in live_reads if at != fail_at]
        record = read_cloud_copy(executor.cloud.broker_state, RUN_ID)
        assert record is not None
        assert record.last_copy == (epoch + copied[-1] if copied else None)
        return "SUCCEEDED" if elapsed == duration else "RUNNING"

    monkeypatch.setattr(job_type, "state", state)
    original_json = overflow_gcp.Gcloud.json

    def json_with_output(gcloud, *args, **kwargs):
        nonlocal last_delivered
        if args[:2] != ("logging", "read"):
            return original_json(gcloud, *args, **kwargs)
        elapsed = min(executor.waited[0], duration)
        if executor.finished_at is None:
            live_reads.append(elapsed)
        if elapsed == fail_at:
            raise overflow_image.ExecutorError("temporary read failure")
        new_output = [
            entry(f"line-{second}", f"output at {second}s", executor.log)
            for second in range(int(last_delivered) + 5, int(elapsed) + 1, 5)
        ]
        if new_output:
            last_delivered = elapsed
        return new_output

    monkeypatch.setattr(overflow_gcp.Gcloud, "json", json_with_output)
    rc = executor.cloud.run_in_process(
        monkeypatch, executor.module, "pytest", "-q", options=("--poll-interval=5",)
    )
    captured = capsys.readouterr()

    assert rc == 0, captured.err
    assert polls == list(range(5, duration + 1, 5))
    assert live_reads == expected
    assert output.getvalue().splitlines() == [f"output at {second:g}s" for second in polls]
    if fail_at is not None:
        assert "temporarily unable to read job output" in captured.err
        assert "resumed reading job output" in captured.err


def test_an_unwatched_job_that_prints_a_lot_is_copied_over_the_next_polls(
    executor: Executor, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    executor.finish(0)
    job_type = (
        overflow_gcp_batch.BatchJob if executor.module is overflow_gcp_batch
        else overflow_gcp_run.RunJob
    )
    monkeypatch.setattr(
        job_type, "state", lambda _job: "SUCCEEDED" if executor.waited[0] >= 320 else "RUNNING"
    )
    # More than one copy fetches: it reads four pages of 500 lines.
    lines = [
        {
            **entry(f"line-{number}", f"output {number}", executor.log),
            "timestamp": f"2026-11-11T00:{number // 60:02d}:{number % 60:02d}Z",
        }
        for number in range(2600)
    ]
    executor.cloud.answer("logs", [lines])
    live_reads: list[float] = []
    original_json = overflow_gcp.Gcloud.json

    def json_with_time(gcloud, *arguments, **kwargs):
        if arguments[:2] == ("logging", "read") and executor.finished_at is None:
            live_reads.append(executor.waited[0])
        return original_json(gcloud, *arguments, **kwargs)

    monkeypatch.setattr(overflow_gcp.Gcloud, "json", json_with_time)

    rc = executor.cloud.run_in_process(
        monkeypatch, executor.module, "pytest", "-q", options=("--poll-interval=5",)
    )
    captured = capsys.readouterr()

    assert rc == 0, captured.err
    assert live_reads == [300] * 4 + [305] * 2
    assert captured.out.splitlines() == [line["textPayload"] for line in lines]


@pytest.mark.parametrize("module", ["overflow-gcp-batch", "overflow-gcp-run"])
def test_a_reader_that_closes_leaves_the_others_subscribed_until_the_executor_ends(
    tmp_path: Path, module: str,
):
    cloud = Cloud(tmp_path, module)
    logs, leases = cloud.broker_state / "logs", cloud.broker_state / LEASES

    # The job may still be queued, so no executor has begun to copy its log.
    with subscribe(cloud.broker_state, RUN_ID):
        with subscribe(cloud.broker_state, RUN_ID):
            pass
        assert has_log_subscriber(cloud.broker_state, RUN_ID)
    assert list(leases.iterdir()) == [], "a reader that closed left its lease"

    # What a reader leaves that was killed.
    (leases / f"{RUN_ID}.killed").touch()
    completed = cloud.run("pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert logs.is_dir(), "the executor kept no record of its copies while it ran"
    assert [*logs.iterdir(), *leases.iterdir()] == [], "the executor left files behind"


def test_the_records_agcoord_writes_itself_are_not_taken_for_the_commands_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    attempt = "late-output-attempt"
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", attempt)
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", lambda *_args, **_options: True)
    monkeypatch.setattr(overflow_image.StopSignals, "sleep", lambda self, seconds: self.check())

    def record(identity: str, label: str, name: str, value: object) -> dict[str, object]:
        return {
            "insertId": identity,
            "timestamp": f"2026-11-11T00:00:0{identity[-1]}Z",
            "labels": {label: attempt},
            "jsonPayload": {name: value},
        }

    records = [
        record("r1", "agcoord-preparation", "agcoord_preparation",
               {"attempt": attempt, "prepared": True}),
        record("r9", "agcoord-reading", "agcoord_memory",
               {"limit": MEMORY, "peak": MEMORY // 2, "oom_kill": 0}),
    ]
    lines = [entry(f"a{number}", text) for number, text in enumerate(OUTPUT, 2)]
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("1")
    # Only AGCoord's own two records can be found at first, then the command's lines too.
    cloud.answer("logs", [*[records] * 9, [*records, *lines]])

    rc = cloud.run_in_process(monkeypatch, overflow_gcp_batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 1, captured.err
    relayed = captured.out.splitlines()
    assert [line for line in relayed if not line.startswith("{")] == OUTPUT
    assert json.loads(cloud.state.joinpath("reading").read_text())["peak"] == MEMORY // 2


def test_a_command_that_never_ran_is_not_waited_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    waited = [0.0]
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_PREPARATION", str(cloud.state / "preparation"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "refused-attempt")
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", lambda *_args, **_options: True)

    def sleep(self: overflow_image.StopSignals, seconds: float) -> None:
        self.check()
        waited[0] += seconds

    monkeypatch.setattr(overflow_image.StopSignals, "sleep", sleep)
    cloud.answer("states", ["FAILED"])
    cloud.answer("preparations", [{"attempt": "refused-attempt", "prepared": False}])
    cloud.state.joinpath("exit-code").write_text("1")
    cloud.answer("logs", [[]])

    rc = cloud.run_in_process(monkeypatch, overflow_gcp_batch, "pytest", "-q")
    captured = capsys.readouterr()

    # The broker places the job again after this status, so the refusal must not be held up.
    assert rc == 123, captured.err
    assert waited[0] < 10
    assert "could not be read" not in captured.err
