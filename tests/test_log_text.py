"""A run's log prints exactly as the job wrote it, however the broker's pages split it.

The broker serves a log in pages of at most 64 KiB, and a follower reads up to whatever the job
has written so far, so a page can end inside a multi-byte UTF-8 character. Every test owns one
native broker and compares what the clients print with the run's log file, byte for byte.
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord.queue import CoordinatorClient

from conftest import RunningCoordinator, caller_environment, wait_for


PAGE = 64 * 1024

# A two-, a three- and a four-byte character, each split after every byte it can be split
# after: six splits in all.
SPLITS = [
    (character.encode("utf-8"), split)
    for character in ("é", "€", "\U0001f600")
    for split in range(1, len(character.encode("utf-8")))
]


def _repository(path: Path) -> Path:
    path.mkdir()
    for arguments in (
        ["init", "-q", "-b", "main"],
        ["-c", "user.name=AGCoord test", "-c", "user.email=agcoord@example.invalid",
         "commit", "-q", "--allow-empty", "-m", "initial"],
    ):
        subprocess.run(["git", "-C", str(path), *arguments], check=True)
    return path


class Logs:
    """A test-owned broker, a checkout, and the clients a test starts against them."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.state = tmp_path / "state"
        self.checkout = _repository(tmp_path / "checkout")
        self.running = RunningCoordinator(self.state, capacities={"jobs": 1})
        self.client: CoordinatorClient = self.running.start()
        self.clients: list[subprocess.Popen[bytes]] = []

    def agc(self, *arguments: str, timeout: float = 60) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            [sys.executable, "-m", "agcoord", "--state-dir", str(self.state), *arguments],
            cwd=self.checkout,
            env=caller_environment(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=timeout,
        )

    def start_agc(self, output: Path, *arguments: str) -> subprocess.Popen[bytes]:
        with open(output, "wb") as stream:
            process = subprocess.Popen(
                [sys.executable, "-m", "agcoord", "--state-dir", str(self.state), *arguments],
                cwd=self.checkout,
                env=caller_environment(),
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=subprocess.PIPE,
            )
        self.clients.append(process)
        return process

    def log_file(self, run_id: str) -> bytes:
        return (self.client.paths.logs / f"{run_id}.log").read_bytes()

    def close(self) -> None:
        for process in self.clients:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)
        self.running.stop()


@pytest.fixture
def logs(tmp_path: Path):
    selected = Logs(tmp_path)
    try:
        yield selected
    finally:
        selected.close()


def _job(script: str, *arguments: str | Path) -> list[str]:
    return [sys.executable, "-c", script, *(str(argument) for argument in arguments)]


def _streamed(output: bytes, log: bytes) -> bytes:
    """The part of a following client's output from where the log begins."""
    return output[output.index(log[:16]):]


def test_a_character_split_by_the_page_size_prints_whole(logs: Logs) -> None:
    # Each page boundary falls inside one character, after each byte it can fall after.
    expected = bytearray(b"log begins\n")
    for index, (character, split) in enumerate(SPLITS, start=1):
        expected += b"a" * (PAGE * index - split - len(expected))
        expected += character + b"\n"
    expected += b"log ends\n"
    source = logs.tmp_path / "expected.log"
    source.write_bytes(expected)
    followed = logs.agc(
        "run", "--label", "split characters", "--",
        *_job("import sys; sys.stdout.buffer.write(open(sys.argv[1], 'rb').read())", source),
    )
    assert followed.returncode == 0, followed.stderr
    run_id = logs.client.snapshot()["recent"][0]["run_id"]
    log = logs.log_file(run_id)
    assert log == expected

    printed = logs.agc("log", run_id)

    assert printed.returncode == 0, printed.stderr
    assert printed.stdout == log
    assert _streamed(followed.stdout, log) == log
    assert logs.client.read_log(run_id)["text"].encode("utf-8") == log


@pytest.mark.parametrize("follower", ["agc run", "agc log --follow"])
def test_a_follower_prints_a_character_whole_when_the_job_has_written_part_of_it(
    logs: Logs,
    follower: str,
) -> None:
    # The job writes a marker and the first bytes of a character together, then waits until
    # the follower has printed the marker, so the follower's read ends inside the character.
    release = logs.tmp_path / "release"
    release.mkdir()
    script = "\n".join([
        "import os, sys, time",
        "release = sys.argv[1]",
        f"splits = {SPLITS!r}",
        "rest = b'log begins\\n'",
        "for index, (character, split) in enumerate(splits):",
        "    os.write(1, rest + b'mark %d\\n' % index + character[:split])",
        "    deadline = time.monotonic() + 60",
        "    while not os.path.exists(os.path.join(release, str(index))):",
        "        if time.monotonic() > deadline:",
        "            sys.exit(3)",
        "        time.sleep(0.01)",
        "    rest = character[split:] + b'\\n'",
        "os.write(1, rest + b'log ends\\n')",
    ])
    output = logs.tmp_path / "follower.out"
    if follower == "agc run":
        process = logs.start_agc(output, "run", "--label", "partial characters", "--",
                                 *_job(script, release))
        run_id = wait_for(
            lambda: [row["run_id"] for row in logs.client.snapshot()["active"]],
            "the job never started",
            timeout=60,
        )[0]
    else:
        submitted = logs.agc("--json", "run", "--detach", "--label", "partial characters",
                             "--", *_job(script, release))
        assert submitted.returncode == 0, submitted.stderr
        run_id = json.loads(submitted.stdout)["run_id"]
        process = logs.start_agc(output, "log", run_id, "--follow")

    for index in range(len(SPLITS)):
        wait_for(
            lambda: b"mark %d\n" % index in output.read_bytes(),
            f"the follower never printed mark {index}",
            timeout=60,
        )
        (release / str(index)).touch()
    _stdout, stderr = process.communicate(timeout=60)

    assert process.returncode == 0, stderr
    log = logs.log_file(run_id)
    assert log.endswith(b"log ends\n")
    assert _streamed(output.read_bytes(), log) == log


def test_a_read_cut_short_inside_a_character_resumes_at_its_first_byte(logs: Logs) -> None:
    written = b"log begins\n\xc3\xa9\n\xe2\x82\xac\n\xf0\x9f\x98\x80\nlog ends\n"
    finished = logs.agc("run", "--label", "short reads", "--",
                        *_job(f"import os; os.write(1, {written!r})"))
    assert finished.returncode == 0, finished.stderr
    run_id = logs.client.snapshot()["recent"][0]["run_id"]
    assert logs.log_file(run_id) == written

    for character, split in SPLITS:
        start = written.index(character)
        cut = logs.client.read_log(run_id, max_bytes=start + split)
        resumed = logs.client.read_log(run_id, offset=cut["next_offset"])

        assert cut["truncated"] is True
        assert cut["text"].encode("utf-8") == written[:start]
        assert cut["next_offset"] == start
        assert resumed["text"].encode("utf-8") == written[start:]
        assert resumed["eof"] is True


def test_a_read_of_a_growing_log_leaves_a_character_that_is_still_arriving(logs: Logs) -> None:
    written = b"log begins\n\xe2\x82"
    finished = logs.agc("run", "--label", "half a character", "--",
                        *_job(f"import os; os.write(1, {written!r})"))
    assert finished.returncode == 0, finished.stderr
    run_id = logs.client.snapshot()["recent"][0]["run_id"]

    growing = logs.client.read_log(run_id, growing=True)
    ended = logs.client.read_log(run_id, offset=growing["next_offset"])

    assert growing["text"] == "log begins\n"
    assert growing["next_offset"] == len(b"log begins\n")
    assert growing["eof"] is True
    assert growing["truncated"] is False
    assert ended["text"] == "\ufffd"
    assert ended["next_offset"] == len(written)


def test_a_log_that_is_not_utf8_prints_replacements_and_ends_its_follower(logs: Logs) -> None:
    # Invalid bytes, a sequence cut short by a later byte, and an incomplete sequence at the very
    # end of the log, which no later byte will complete.
    written = b"log begins\n\xff\xfe invalid \xc3( cut \xe2\x82"
    followed = logs.agc(
        "run", "--label", "not utf-8", "--",
        *_job(f"import os; os.write(1, {written!r})"),
    )
    assert followed.returncode == 0, followed.stderr
    run_id = logs.client.snapshot()["recent"][0]["run_id"]
    log = logs.log_file(run_id)
    assert log == written
    replaced = log.decode("utf-8", errors="replace").encode("utf-8")

    printed = logs.agc("log", run_id)
    following = logs.agc("log", run_id, "--follow")

    assert printed.returncode == 0, printed.stderr
    assert printed.stdout == replaced
    assert following.returncode == 0, following.stderr
    assert following.stdout == replaced
    assert _streamed(followed.stdout, replaced) == replaced
