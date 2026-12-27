"""Readers and concurrent writers of the executor doubles see complete, serialized JSON state."""

import json
import os
from pathlib import Path
import select
import subprocess
import sys

import pytest

from conftest import HANG_GUARD, wait_for
from gcp_fakes import PROJECT, REGISTRY, Cloud


HELD_PARTIAL_WRITE_SCRIPT = """
import builtins, io, os, runpy, sys
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
prefix = os.environ["HELD_PREFIX"]
ready_fd = int(os.environ["READY_FD"])
release_fd = int(os.environ["RELEASE_FD"])
original_open = io.open
intercepted = False


class PartialWriteWrapper:
    def __init__(self, stream):
        self._stream = stream
        self._paused = False

    def write(self, data):
        global intercepted
        if not self._paused and not intercepted and data:
            self._paused = True
            intercepted = True
            cut = max(1, len(data) // 2)
            written = self._stream.write(data[:cut])
            self._stream.flush()
            os.write(ready_fd, b"1")
            os.read(release_fd, 1)
            return written + self._stream.write(data[cut:])
        return self._stream.write(data)

    def __getattr__(self, name):
        return getattr(self._stream, name)

    def __enter__(self):
        self._stream.__enter__()
        return self

    def __exit__(self, *exc):
        return self._stream.__exit__(*exc)


def held_open(file, mode="r", *args, **kwargs):
    stream = original_open(file, mode, *args, **kwargs)
    try:
        path = Path(file)
    except TypeError:
        return stream
    if (
        not intercepted
        and ("w" in mode or "a" in mode)
        and "b" not in mode
        and path.parent == state
        and path.name.startswith(prefix)
        and not path.name.endswith(".lock")
    ):
        return PartialWriteWrapper(stream)
    return stream


builtins.open = held_open
io.open = held_open
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def _start_held_double(
    cloud: Cloud,
    command: list[str],
    *,
    prefix: str,
    stdin: str | None = None,
) -> tuple[subprocess.Popen[str], int, int, int, int]:
    ready_read, ready_write = os.pipe()
    release_read, release_write = os.pipe()
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            HELD_PARTIAL_WRITE_SCRIPT,
            str(cloud.bin / command[0]),
            *command[1:],
        ],
        env=cloud.environment(
            HELD_PREFIX=prefix,
            READY_FD=str(ready_write),
            RELEASE_FD=str(release_read),
        ),
        pass_fds=(ready_write, release_read),
        stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if stdin is not None:
        assert process.stdin is not None
        process.stdin.write(stdin)
        process.stdin.close()
        process.stdin = None
    return process, ready_read, ready_write, release_read, release_write


def _finish_held_double(
    process: subprocess.Popen[str],
    fds: tuple[int, int, int, int],
    *,
    released: bool,
) -> tuple[str, str]:
    ready_read, ready_write, release_read, release_write = fds
    try:
        if not released:
            os.write(release_write, b"1")
        return process.communicate(timeout=HANG_GUARD)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=HANG_GUARD)
        for fd in (ready_read, ready_write, release_read, release_write):
            os.close(fd)


@pytest.mark.parametrize("mutation", ["image-delete", "tag-delete", "push"])
def test_registry_read_during_mutation_sees_complete_state(tmp_path, mutation):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    tag = f"{REGISTRY}/run:original"
    new_tag = f"{REGISTRY}/run:next"
    (cloud.state / "registry.json").write_text(json.dumps({tag: "sha256:example"}))
    (cloud.state / "images.json").write_text(json.dumps({new_tag: "sha256:example"}))
    command = {
        "image-delete": ["gcloud", "artifacts", "docker", "images", "delete", tag],
        "tag-delete": ["gcloud", "artifacts", "docker", "tags", "delete", tag],
        "push": ["docker", "push", new_tag],
    }[mutation]
    ready_read, ready_write = os.pipe()
    release_read, release_write = os.pipe()
    # Stop the real double precisely after its write opens/truncates its output.
    # A provider-state reader must still see the previous complete snapshot.
    script = '''
import os, runpy, sys
from pathlib import Path
original = Path.write_text
def held_write(path, data, *args, **kwargs):
    if path.parent == Path(os.environ['FAKE_STATE']) and path.name.startswith('registry'):
        with path.open('w') as stream:
            os.write(int(os.environ['READY_FD']), b'1')
            os.read(int(os.environ['RELEASE_FD']), 1)
            return stream.write(data)
    return original(path, data, *args, **kwargs)
Path.write_text = held_write
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(cloud.bin / command[0]), *command[1:]],
        env=cloud.environment(READY_FD=str(ready_write), RELEASE_FD=str(release_read)),
        pass_fds=(ready_write, release_read), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        assert select.select([ready_read], [], [], HANG_GUARD)[0], "writer did not reach barrier"
        assert os.read(ready_read, 1) == b"1"
        assert cloud.job_tags() == {tag}
    finally:
        os.write(release_write, b"1")
        try:
            output = process.communicate(timeout=HANG_GUARD)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=HANG_GUARD)
            for fd in (ready_read, ready_write, release_read, release_write):
                os.close(fd)
    assert process.returncode == 0, output
    assert cloud.job_tags() == ({tag, new_tag} if mutation == "push" else set())


@pytest.mark.parametrize(
    ("first_command", "second_command", "prefix"),
    [
        (
            ["gcloud", "auth", "print-access-token", f"--project={PROJECT}", "--quiet"],
            [
                "gcloud",
                "batch",
                "jobs",
                "delete",
                f"projects/{PROJECT}/locations/us-central1/jobs/agcoord-job-1",
                f"--project={PROJECT}",
                "--quiet",
            ],
            "gcloud.log",
        ),
        (
            ["docker", "image", "inspect", f"{REGISTRY}/run:attempt-1"],
            ["docker", "rmi", "-f", f"{REGISTRY}/run:attempt-1"],
            "docker.log",
        ),
    ],
)
def test_call_log_read_during_partial_append_sees_complete_records(
    tmp_path: Path,
    first_command: list[str],
    second_command: list[str],
    prefix: str,
):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    seed = subprocess.run(
        [str(cloud.bin / first_command[0]), *first_command[1:]],
        env=cloud.environment(),
        capture_output=True,
        text=True,
        check=True,
    )
    assert seed.returncode == 0

    process, ready_read, ready_write, release_read, release_write = _start_held_double(
        cloud, second_command, prefix=prefix
    )
    released = False
    try:
        assert select.select([ready_read], [], [], HANG_GUARD)[0], "writer did not reach barrier"
        assert os.read(ready_read, 1) == b"1"
        # While a detached cleanup subprocess has flushed only half of a new JSONL record,
        # polling readers must still decode the complete prior log without JSONDecodeError.
        if prefix == "gcloud.log":
            assert cloud.gcloud() == [first_command[1:]]
            assert cloud.called("batch", "jobs", "delete") == []
        else:
            assert [record["argv"] for record in cloud.docker()] == [first_command[1:]]
        os.write(release_write, b"1")
        released = True
        output = _finish_held_double(
            process,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
    except BaseException:
        _finish_held_double(
            process,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
        raise

    if second_command[:2] != ["docker", "rmi"]:
        assert process.returncode == 0, output
    if prefix == "gcloud.log":
        assert cloud.gcloud() == [first_command[1:], second_command[1:]]
    else:
        assert [record["argv"] for record in cloud.docker()] == [
            first_command[1:],
            second_command[1:],
        ]


@pytest.mark.parametrize("kind", ["states", "flaky", "job"])
def test_json_state_read_during_partial_mutation_sees_complete_state(
    tmp_path: Path,
    kind: str,
):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    job_ref = f"projects/{PROJECT}/locations/us-central1/jobs/agcoord-job-1"
    stdin: str | None = None
    if kind == "states":
        cloud.answer("states", ["QUEUED", "RUNNING", "SUCCEEDED"])
        command = ["gcloud", "batch", "jobs", "describe", job_ref]
        prefix = "states.json"
    elif kind == "flaky":
        cloud.fail_times("describe", 2)
        command = ["gcloud", "batch", "jobs", "describe", job_ref]
        prefix = "gcloud-fails-times.json"
    else:
        first_job = {"taskGroups": [{"taskCount": 1}], "labels": {"attempt": "first"}}
        second_job = {"taskGroups": [{"taskCount": 1}], "labels": {"attempt": "second"}}
        subprocess.run(
            [
                str(cloud.bin / "gcloud"),
                "batch",
                "jobs",
                "submit",
                "agcoord-job-1",
                "--location=us-central1",
                "--config=-",
            ],
            env=cloud.environment(),
            input=json.dumps(first_job),
            capture_output=True,
            text=True,
            check=True,
        )
        command = [
            "gcloud",
            "batch",
            "jobs",
            "submit",
            "agcoord-job-2",
            "--location=us-central1",
            "--config=-",
        ]
        stdin = json.dumps(second_job)
        prefix = "job.json"

    process, ready_read, ready_write, release_read, release_write = _start_held_double(
        cloud, command, prefix=prefix, stdin=stdin
    )
    released = False
    try:
        assert select.select([ready_read], [], [], HANG_GUARD)[0], "writer did not reach barrier"
        assert os.read(ready_read, 1) == b"1"
        if kind == "states":
            assert json.loads((cloud.state / "states.json").read_text()) == [
                "QUEUED",
                "RUNNING",
                "SUCCEEDED",
            ]
        elif kind == "flaky":
            assert json.loads((cloud.state / "gcloud-fails-times.json").read_text()) == {
                "match": "describe",
                "times": 2,
            }
        else:
            assert cloud.job()["labels"] == {"attempt": "first"}
        os.write(release_write, b"1")
        released = True
        output = _finish_held_double(
            process,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
    except BaseException:
        _finish_held_double(
            process,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
        raise

    expected_rc = 1 if kind == "flaky" else 0
    assert process.returncode == expected_rc, output
    if kind == "states":
        assert json.loads((cloud.state / "states.json").read_text()) == ["RUNNING", "SUCCEEDED"]
    elif kind == "flaky":
        assert json.loads((cloud.state / "gcloud-fails-times.json").read_text()) == {
            "match": "describe",
            "times": 1,
        }
    else:
        assert cloud.job()["labels"] == {"attempt": "second"}


def test_concurrent_writers_serialize_without_losing_records_or_tags(tmp_path: Path):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    tag_delete = f"{REGISTRY}/run:delete-me"
    tag_keep = f"{REGISTRY}/run:keep-me"
    tag_push = f"{REGISTRY}/run:pushed-concurrently"
    (cloud.state / "registry.json").write_text(
        json.dumps(
            {
                tag_delete: "sha256:" + "11" * 32,
                tag_keep: "sha256:" + "99" * 32,
            }
        )
    )
    (cloud.state / "images.json").write_text(json.dumps({tag_push: "12" * 32}))

    # Hold image deletion mid-write on registry.json while a concurrent push updates registry.json.
    deleter, ready_read, ready_write, release_read, release_write = _start_held_double(
        cloud,
        ["gcloud", "artifacts", "docker", "images", "delete", tag_delete],
        prefix="registry",
    )
    pusher: subprocess.Popen[str] | None = None
    released = False
    try:
        assert select.select([ready_read], [], [], HANG_GUARD)[0], "deleter did not reach barrier"
        assert os.read(ready_read, 1) == b"1"
        pusher = subprocess.Popen(
            [str(cloud.bin / "docker"), "push", tag_push],
            env=cloud.environment(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        wait_for(
            lambda: [record["argv"] for record in cloud.docker()] == [["push", tag_push]],
            "concurrent docker push never recorded its invocation",
            timeout=HANG_GUARD,
        )
        # Lock-free readers still see the intact pre-mutation snapshot while the deleter is held.
        assert cloud.job_tags() == {tag_delete, tag_keep}
        os.write(release_write, b"1")
        released = True
        deleter_out = _finish_held_double(
            deleter,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
        pusher_out = pusher.communicate(timeout=HANG_GUARD)
    except BaseException:
        _finish_held_double(
            deleter,
            (ready_read, ready_write, release_read, release_write),
            released=released,
        )
        if pusher is not None:
            if pusher.poll() is None:
                pusher.kill()
            pusher.communicate(timeout=HANG_GUARD)
        raise

    assert deleter.returncode == 0, deleter_out
    assert pusher is not None and pusher.returncode == 0, pusher_out
    assert cloud.job_tags() == {tag_keep, tag_push}
    assert cloud.gcloud() == [["artifacts", "docker", "images", "delete", tag_delete]]
    assert [record["argv"] for record in cloud.docker()] == [["push", tag_push]]
