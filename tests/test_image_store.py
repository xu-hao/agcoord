"""Behavioral contract for the unpacked copies of repository images: ``agc image``."""

from __future__ import annotations

import contextlib
import errno
import fcntl
import io
import json
import os
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import HANG_GUARD, caller_environment

from agcoord import cli, image_store, land, overflow_image
from agcoord import config as broker_config_module
from agcoord.overflow_local_images import ImagesInUse, LocalImages

#: Stands in for Docker. ``images/KEY`` holds one image, where KEY is the first 24 digits of its
#: content ID and the tag of every reference to it; ``remote/KEY`` holds one only a pull can get.
#: A step named in ``broken`` fails and takes one line of that file with it. While ``gate`` exists,
#: an export stops halfway, says so in ``halfway``, and goes on once ``gate`` is written to.
#: ``tags`` holds the local tags, and ``gone/KEY`` marks an image that lost its last one, until a
#: build makes it again. An executable ``after-tag`` or ``before-create`` runs at that moment.
TOOL = r"""#!/bin/sh
here=$(dirname "$0")
printf '%s\n' "$1" >>"$here/calls"
if [ "$(head -n 1 "$here/broken")" = "$1" ]; then
    sed -i 1d "$here/broken"
    echo "the stand-in broke $1" >&2
    [ "$1" != export ] || head -c 3000 "$here/images/$(cat "$here/containers/$2")/rootfs.tar"
    exit 1
fi
case "$1" in
build)
    key=$(sed 's/^FROM //' "$4")
    rm -f "$here/gone/$key"
    cat "$here/images/$key/id" ;;
tag)
    touch "$here/tags/$3"
    [ ! -x "$here/after-tag" ] || "$here/after-tag" ;;
rmi) rm "$here/tags/$2" && touch "$here/gone/${2##*:}" ;;
builder) ;;
pull) mv "$here/remote/${2##*:}" "$here/images/" ;;
image)
    if [ "$2" = ls ]; then
        ls "$here/tags"
        exit
    fi
    if [ -e "$here/gone/${3##*:}" ]; then
        echo "Error response from daemon: No such image: $3" >&2
        exit 1
    fi
    cat "$here/images/${3##*:}/inspect.json" ;;
create)
    [ ! -x "$here/before-create" ] || "$here/before-create"
    if [ -e "$here/gone/$(printf '%.24s' "$6")" ]; then
        echo "Error response from daemon: No such image: sha256:$6" >&2
        exit 1
    fi
    printf '%.24s' "$6" >"$here/containers/$3" ;;
rm) rm -f "$here/containers/$3" ;;
export)
    files=$here/images/$(cat "$here/containers/$2")/rootfs.tar
    if [ -e "$here/gate" ]; then
        head -c 6000 "$files"
        echo >"$here/halfway"
        read -r _ <"$here/gate"
        exec tail -c +6001 "$files"
    fi
    exec cat "$files" ;;
*) exit 64 ;;
esac
"""

#: Runs one agc command and then lives on until its standard input ends, as a job that entered
#: the image would.
HOLDER = """
import sys
from agcoord import cli
status = cli.main(sys.argv[1:])
print("HOLDING", flush=True)
sys.stdin.read()
sys.exit(status)
"""

FILES = {
    "bin/tool": b"tool",
    "data/large": b"x" * 9000,
    "private/secret": b"unreadable directory",
    "usr/lib/dev/module": b"not a device",
}


def process_group_exists(group: int) -> bool:
    """Tell whether any process, even one that has died and is not yet reaped, is in the group."""
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    return True


class Host:
    """One repository, the stand-in container tool, and the state directory of the store."""

    def __init__(self, root: Path) -> None:
        self.tool = root / "container-tool"
        for name in ("images", "remote", "containers", "tags", "gone"):
            (self.tool / name).mkdir(parents=True)
        (self.tool / "broken").touch()
        (self.tool / "docker").write_text(TOOL, encoding="utf-8")
        (self.tool / "docker").chmod(0o755)
        self.state = root / "state"
        self.store = self.state / "images"
        self.checkout = root / "checkout"
        (self.checkout / ".agcoord").mkdir(parents=True)
        subprocess.run(["git", "init", "-q", str(self.checkout)], check=True)
        self._started: list[subprocess.Popen[str]] = []

    def set_limit(self, limit: int) -> Path:
        """Write the owner-only image-store limit in ``images.json`` beside ``config.json``."""
        self.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.state / "images.json"
        path.write_text(json.dumps({"image_store_limit": limit}), encoding="utf-8")
        return path

    def close(self, *, timeout: float = HANG_GUARD) -> None:
        """Kill every process group started by this fixture and return once each is gone.

        Reaping a group's leader says nothing about the rest of it: a member the kill ended
        stays in the group, as a zombie, until whoever adopted it reaps it. So wait, for at most
        ``timeout`` seconds, until no member is left, and raise ``AssertionError`` if one is.
        """
        groups = [process.pid for process in self._started]
        for group in groups:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(group, signal.SIGKILL)
        for process in self._started:
            with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                process.wait(timeout=HANG_GUARD)
            for stream in (process.stdin, process.stdout, process.stderr):
                if stream is not None:
                    with contextlib.suppress(OSError):
                        stream.close()
        self._started.clear()
        deadline = time.monotonic() + timeout
        while survivors := [group for group in groups if process_group_exists(group)]:
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"process group {survivors[0]} outlived SIGKILL by {timeout:g} seconds"
                    + (f" (groups still present: {survivors})" if len(survivors) > 1 else "")
                )
            time.sleep(0.01)

    def image(self, digit: str, *, size: int = 10000, where: str = "images") -> str:
        """Add an image to the container tool, have the repository build it, return its ID."""
        image_id = digit * 64
        directory = self.tool / where / image_id[:24]
        directory.mkdir()
        (directory / "id").write_text(f"sha256:{image_id}\n", encoding="utf-8")
        config = {"Env": ["PATH=/image/bin"], "User": "worker", "WorkingDir": "/work"}
        (directory / "inspect.json").write_text(
            json.dumps([{"Id": f"sha256:{image_id}", "Size": size, "Config": config}]),
            encoding="utf-8",
        )
        with tarfile.open(directory / "rootfs.tar", "w") as archive:
            # A device cannot be created without privileges; a real export holds some too.
            device = tarfile.TarInfo("dev/console")
            device.type = tarfile.CHRTYPE
            archive.addfile(device)
            modes = {"data": 0o555, "private": 0o000}
            for name, content in FILES.items():
                parent = tarfile.TarInfo(str(Path(name).parent))
                parent.type, parent.mode = tarfile.DIRTYPE, modes.get(parent.name, 0o755)
                archive.addfile(parent)
                member = tarfile.TarInfo(name)
                member.size, member.mode = len(content), 0o644
                archive.addfile(member, io.BytesIO(content))
        self.declare(image_id)
        return image_id

    def declare(self, image_id: str) -> None:
        """Make the repository's Dockerfile build this image."""
        (self.checkout / ".agcoord/Dockerfile").write_text(
            f"FROM {image_id[:24]}\n", encoding="utf-8"
        )
        self.declaration({"dockerfile": ".agcoord/Dockerfile"})

    def declaration(self, document: dict[str, str]) -> None:
        (self.checkout / ".agcoord/overflow.json").write_text(
            json.dumps(document), encoding="utf-8"
        )

    def break_steps(self, *steps: str) -> None:
        (self.tool / "broken").write_text("".join(f"{s}\n" for s in steps), encoding="utf-8")

    def calls(self, step: str) -> int:
        calls = self.tool / "calls"
        return calls.read_text(encoding="utf-8").split().count(step) if calls.exists() else 0

    def arguments(self, *command: str) -> list[str]:
        return ["--state-dir", str(self.state), "--json", "image", *command]

    def prepare_arguments(self) -> list[str]:
        return self.arguments("prepare", "--checkout", str(self.checkout))

    def start(
        self, program: list[str], arguments: list[str], *, own_session: bool = True
    ) -> subprocess.Popen[str]:
        """Start a process that leads a process group of its own, in a new session by default."""
        process = subprocess.Popen(
            [sys.executable, *program, *arguments],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=own_session,
            process_group=None if own_session else 0,
            env=caller_environment(),
        )
        self._started.append(process)
        return process

    def start_prepare(self) -> subprocess.Popen[str]:
        return self.start(["-m", "agcoord"], self.prepare_arguments())

    def run(self, *command: str) -> subprocess.CompletedProcess[str]:
        process = self.start(["-m", "agcoord"], self.arguments(*command))
        output, errors = process.communicate(timeout=HANG_GUARD)
        return subprocess.CompletedProcess(command, process.returncode, output, errors)

    def prepare(self) -> subprocess.CompletedProcess[str]:
        return self.run("prepare", "--checkout", str(self.checkout))

    def prepared(self) -> dict[str, object]:
        done = self.prepare()
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)

    def listed(self) -> dict[str, dict[str, object]]:
        done = self.run("list")
        assert done.returncode == 0, done.stderr
        return {str(entry["image"]): entry for entry in json.loads(done.stdout)["images"]}

    def copies(self) -> list[str]:
        """Every directory in the store: published, unfinished, or set aside."""
        return sorted(path.name for path in self.store.iterdir() if path.is_dir())

    def assert_complete(self, image_id: str) -> None:
        root = self.store / image_id / "rootfs"
        assert {name: (root / name).read_bytes() for name in FILES} == FILES

    @contextlib.contextmanager
    def in_use(self) -> Iterator[subprocess.Popen[str]]:
        """Keep a live process that prepared the repository's image."""
        holder = self.start(["-c", HOLDER], self.prepare_arguments())
        assert holder.stdout is not None
        try:
            for line in holder.stdout:
                if line == "HOLDING\n":
                    break
            yield holder
        finally:
            if holder.stdin is not None and holder.stdin.closed:
                holder.stdin = None
            output, errors = holder.communicate(timeout=HANG_GUARD)
            assert holder.returncode == 0, output + errors

    def placed_images(self) -> LocalImages:
        """The local images as the executor of a job placed from this state directory has them."""
        return LocalImages(
            str(self.tool / "docker"),
            self.state / "overflow-images",
            pool="pool",
            build_cache_limit=1,
            say=lambda _line: None,
        )

    def end_placed_job_at(self, moment: str) -> None:
        """Have a placed job end, and tidy in its own process, whenever the tool gets there."""
        # An earlier placed job recorded the names that a tidy removes.
        with self.placed_images().in_use():
            pass
        hook = self.tool / moment
        tidy = [
            sys.executable, "-m", "agcoord.overflow_local_images",
            f"--tool={self.tool / 'docker'}", f"--directory={self.state / 'overflow-images'}",
            "--pool=pool",
        ]  # fmt: skip
        hook.write_text(
            f"#!/bin/sh\n{shlex.join(tidy)} && echo tidied >>{shlex.quote(str(self.tool))}/calls\n",
            encoding="utf-8",
        )
        hook.chmod(0o755)

    def tags(self) -> list[str]:
        return sorted(path.name for path in (self.tool / "tags").iterdir())

    def gate_exports(self) -> None:
        os.mkfifo(self.tool / "gate")
        os.mkfifo(self.tool / "halfway")

    def wait_halfway(self) -> None:
        """Return once an export has written half of its image and stopped."""
        (self.tool / "halfway").read_text(encoding="utf-8")

    def open_gate(self) -> None:
        """Let the export that stopped go on, and later ones pass."""
        with (self.tool / "gate").open("w", encoding="utf-8") as gate:
            (self.tool / "gate").unlink()
            gate.write("\n")


def wait_for_line(process: subprocess.Popen[str], text: str) -> str:
    """Read standard error up to the line that contains the text, and return what was read."""
    assert process.stderr is not None
    read = ""
    for line in process.stderr:
        read += line
        if text in line:
            return read
    raise AssertionError(f"{text!r} never appeared in: {read}")


def finish(process: subprocess.Popen[str]) -> dict[str, object]:
    """Return what a started ``prepare`` printed, whatever was read of its errors before."""
    assert process.stdout is not None and process.stderr is not None
    errors = process.stderr.read()
    output = process.stdout.read()
    assert process.wait(timeout=HANG_GUARD) == 0, errors
    return json.loads(output)


class Clock:
    """The store's clock in this process. Only its own waits make it advance."""

    def __init__(self, *, stretch: float = 1.0) -> None:
        self.now = 1000.0
        self.stretch = stretch
        self.waits: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += seconds * self.stretch


@pytest.fixture
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Host]:
    selected = Host(tmp_path)
    monkeypatch.setenv("PATH", f"{selected.tool}{os.pathsep}{os.environ['PATH']}")
    try:
        yield selected
    finally:
        selected.close()
        # The images hold directories their owner may not change.
        for directory, _names, _files in os.walk(tmp_path):
            os.chmod(directory, 0o700)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    selected = Clock()
    monkeypatch.setattr(image_store, "time", selected)
    return selected


def incident(errors: str) -> str:
    """Return the one incident line, which is the last thing a failed preparation says."""
    lines = [line for line in errors.splitlines() if "incident" in line]
    assert len(lines) == 1 and lines[0].startswith("AGCoord: incident: "), errors
    assert errors.splitlines()[-1] == lines[0]
    return lines[0]


# Unpacking once


def test_prepare_unpacks_the_declared_image_once_and_checks_it_on_every_use(host: Host):
    image_id = host.image("a")
    first = host.prepared()
    root = host.store / image_id / "rootfs"
    assert first["image"] == image_id and first["path"] == str(root)
    assert first["unpacked"] is True
    host.assert_complete(image_id)
    # Only the image's own device files are left out, not other files below a "dev".
    assert not (root / "dev/console").exists()
    record = json.loads((host.store / image_id / "image.json").read_text(encoding="utf-8"))
    assert record["environment"] == ["PATH=/image/bin"]
    assert record["user"] == "worker" and record["working_directory"] == "/work"
    assert stat.S_IMODE(host.store.stat().st_mode) == 0o700

    assert host.prepared() == {**first, "unpacked": False}
    assert host.calls("export") == 1
    assert list((host.tool / "containers").iterdir()) == []


def test_a_named_image_is_fetched_only_when_the_container_tool_lacks_it(host: Host):
    image_id = host.image("a", where="remote")
    host.declaration({"image": f"registry.example/toolchain:{image_id[:24]}"})
    assert host.prepared()["image"] == image_id
    assert host.prepared()["unpacked"] is False
    assert (host.calls("pull"), host.calls("build"), host.calls("export")) == (1, 0, 1)


def test_two_callers_that_need_one_image_at_once_unpack_it_once(host: Host):
    image_id = host.image("a")
    host.gate_exports()
    first = host.start_prepare()
    host.wait_halfway()
    second = host.start_prepare()
    wait_for_line(second, "waiting")
    host.open_gate()
    assert [finish(first)["unpacked"], finish(second)["unpacked"]] == [True, False]
    assert host.calls("export") == 1
    host.assert_complete(image_id)


# Copies that are not complete


def test_the_next_caller_removes_what_a_killed_unpack_left(host: Host):
    killed = host.image("a")
    host.gate_exports()
    process = host.start_prepare()
    host.wait_halfway()
    os.killpg(process.pid, signal.SIGKILL)
    process.communicate(timeout=HANG_GUARD)
    (host.tool / "gate").unlink()
    assert host.copies() != [] and killed not in host.copies()
    assert host.listed() == {}

    other = host.image("b")
    assert host.prepared()["image"] == other
    assert host.copies() == [other]
    assert list((host.tool / "containers").iterdir()) == []

    host.declare(killed)
    assert host.prepared()["unpacked"] is True
    host.assert_complete(killed)


def test_the_next_caller_waits_for_an_unpack_that_outlives_its_killed_command(host: Host):
    image_id = host.image("a")
    host.gate_exports()
    killed = host.start_prepare()
    host.wait_halfway()
    # Only the command itself dies. The processes it started still write files.
    killed.kill()
    killed.wait(timeout=HANG_GUARD)
    following = host.start_prepare()
    wait_for_line(following, "waiting")
    host.open_gate()
    assert finish(following)["unpacked"] is True
    killed.communicate(timeout=HANG_GUARD)
    assert host.calls("export") == 2
    assert host.copies() == [image_id]
    host.assert_complete(image_id)


def test_an_interrupted_unpack_leaves_nothing(host: Host):
    host.image("a")
    host.gate_exports()
    process = host.start_prepare()
    host.wait_halfway()
    process.send_signal(signal.SIGINT)
    _output, errors = process.communicate(timeout=HANG_GUARD)
    assert process.returncode == 130, errors
    assert "Traceback" not in errors
    assert host.copies() == []
    assert list((host.tool / "containers").iterdir()) == []


@pytest.mark.parametrize("damage", ["removed", "truncated", "added", "rewritten", "record"])
def test_a_damaged_copy_is_removed_and_unpacked_again(host: Host, damage: str):
    image_id = host.image("a")
    host.prepared()
    root = host.store / image_id / "rootfs"
    large = root / "data/large"
    if damage == "removed":
        (root / "bin/tool").unlink()
    elif damage == "truncated":
        os.truncate(large, 10)
    elif damage == "added":
        (root / "bin/extra").touch()
    elif damage == "rewritten":
        # Nothing but the content differs, and the file's times are put back.
        before = large.stat()
        with large.open("r+b") as stream:
            stream.write(b"y" * before.st_size)
        os.utime(large, ns=(before.st_atime_ns, before.st_mtime_ns))
    else:
        (host.store / image_id / "image.json").write_text("{", encoding="utf-8")
    done = host.prepare()
    assert done.returncode == 0, done.stderr
    assert "damaged" in done.stderr
    assert json.loads(done.stdout)["unpacked"] is True
    assert host.copies() == [image_id]
    host.assert_complete(image_id)
    assert not (root / "bin/extra").exists()
    assert host.prepared()["unpacked"] is False


def test_a_damaged_copy_stays_until_the_process_that_uses_it_ends(host: Host):
    image_id = host.image("a")
    with host.in_use():
        root = host.store / image_id / "rootfs"
        used = os.open(root, os.O_RDONLY)
        try:
            (root / "bin/extra").touch()
            assert host.prepared()["unpacked"] is True
            assert len(host.copies()) == 2
            os.close(os.open("bin/tool", os.O_RDONLY, dir_fd=used))
        finally:
            os.close(used)
    assert host.prepared()["unpacked"] is False
    assert host.copies() == [image_id]


def test_grown_damaged_copy_counts_actual_bytes_while_held(host: Host, clock: Clock, capfd):
    image_id = host.image("a")
    with host.in_use():
        size = int(host.listed()[image_id]["bytes"])
        host.set_limit(2 * size)
        (host.store / image_id / "rootfs/data").chmod(0o700)
        (host.store / image_id / "rootfs/data/extra").write_bytes(b"x" * (2 * size))
        assert cli.main(host.prepare_arguments()) == 125
        assert "step room failed" in incident(capfd.readouterr().err)
        copies = host.copies()
        assert len(copies) == 1 and copies[0].startswith(".removed-")
        listed = host.run("list")
        assert listed.returncode == 0, listed.stderr
        retained = json.loads(listed.stdout)["images"][0]
        assert retained["bytes"] > size
        assert retained["bytes"] == image_store._listing(host.store / copies[0] / "rootfs")[2]
    assert host.prepared()["unpacked"] is True
    assert host.copies() == [image_id]


# Steps that fail


def test_a_step_that_fails_once_is_tried_again(host: Host, clock: Clock, capfd):
    image_id = host.image("a")
    host.break_steps("export")
    assert cli.main(host.prepare_arguments()) == 0
    captured = capfd.readouterr()
    assert json.loads(captured.out)["unpacked"] is True
    assert "attempt 1 of 3 failed: export: " in captured.err
    assert "incident" not in captured.err
    assert len(clock.waits) == 1
    assert host.copies() == [image_id]
    host.assert_complete(image_id)


@pytest.mark.parametrize(
    ("failure", "step"),
    [
        ("build", "build"),
        ("pull", "fetch"),
        ("export", "export"),
        ("archive", "unpack"),
        ("tar", "unpack"),
        ("sync", "unpack"),
    ],
)
def test_a_step_that_keeps_failing_ends_in_one_incident_that_names_it(
    host: Host, clock: Clock, capfd, failure: str, step: str
):
    image_id = host.image("a")
    if failure in ("archive", "tar"):
        # More than a pipe holds, so the export is still writing if tar gives up.
        garbage = b"not an archive" * 50000
        (host.tool / "images" / image_id[:24] / "rootfs.tar").write_bytes(garbage)
    if failure in ("tar", "sync"):
        # Files that could not be flushed to disk must not be published either.
        (host.tool / failure).write_text("#!/bin/sh\nexit 9\n", encoding="utf-8")
        (host.tool / failure).chmod(0o755)
    host.break_steps(*[failure] * 9)
    if failure == "pull":
        host.declaration({"image": "registry.example/toolchain:absent"})
    assert cli.main(host.prepare_arguments()) == 125
    captured = capfd.readouterr()
    assert captured.out == ""
    assert f"step {step} failed on attempt 3 of 3" in incident(captured.err)
    assert host.calls("export" if step == "unpack" else failure) == 3
    assert len(clock.waits) == 2
    assert not host.store.exists() or host.copies() == []


def test_no_attempt_starts_after_fifteen_minutes(host: Host, clock: Clock, capfd):
    host.image("a")
    host.break_steps(*["build"] * 9)
    # The first pause leaves three seconds, which is less than the second would take.
    clock.stretch = 448.5
    assert cli.main(host.prepare_arguments()) == 125
    assert "step build failed on attempt 2 of 3" in incident(capfd.readouterr().err)
    assert host.calls("build") == 2


def test_a_step_that_hangs_is_stopped_when_the_time_is_over(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd
):
    host.image("a")
    host.gate_exports()
    monkeypatch.setattr(image_store, "WATCH_INTERVAL", 0.01)
    real = image_store.subprocess.Popen.communicate

    def late(process, *arguments, **options):
        # Time passes only while the unpack is waited for.
        if process.args[0] == "tar":
            clock.now += 5 * 60
        return real(process, *arguments, **options)

    monkeypatch.setattr(image_store.subprocess.Popen, "communicate", late)
    assert cli.main(host.prepare_arguments()) == 125
    assert "step unpack failed on attempt 1 of 3" in incident(capfd.readouterr().err)
    assert host.copies() == []
    assert list((host.tool / "containers").iterdir()) == []


def test_waiting_for_another_caller_ends_after_fifteen_minutes(host: Host, clock: Clock, capfd):
    host.image("a")
    host.gate_exports()
    busy = host.start_prepare()
    host.wait_halfway()
    started = clock.now
    assert cli.main(host.prepare_arguments()) == 125
    assert "step wait failed on attempt 1 of 3" in incident(capfd.readouterr().err)
    assert 15 * 60 <= clock.now - started < 15 * 60 + 1
    host.open_gate()
    assert finish(busy)["unpacked"] is True


def test_a_repository_without_a_valid_declaration_is_refused_at_once(host: Host):
    for document, reason in ((None, "missing"), ({"image": "a b"}, "one image reference")):
        if document is not None:
            host.declaration(document)
        done = host.prepare()
        assert done.returncode == 2
        refusal = json.loads(done.stderr)
        assert refusal["code"] == "image-declaration-invalid" and reason in refusal["message"]
    assert not host.state.exists()


def test_a_store_that_cannot_be_read_is_refused(host: Host):
    host.state.mkdir()
    host.store.write_text("not a directory", encoding="utf-8")
    refused = host.run("list")
    assert refused.returncode == 2
    assert json.loads(refused.stderr)["code"] == "image-store-unreadable"


# The limit


def test_the_least_recently_used_image_goes_first_when_the_store_is_full(host: Host):
    first = host.image("a")
    size = int(host.prepared()["bytes"])
    second = host.image("b")
    host.set_limit(2 * size)
    host.prepared()
    host.declare(first)
    assert host.prepared()["unpacked"] is False
    third = host.image("c")
    done = host.prepare()
    assert done.returncode == 0, done.stderr
    assert second[:12] in done.stderr
    assert host.copies() == [first, third] == sorted(host.listed())


def test_an_image_in_use_is_neither_evicted_nor_removed(host: Host):
    used = host.image("a")
    with host.in_use() as holder:
        size = int(host.listed()[used]["bytes"])
        assert host.listed()[used]["processes"] == [holder.pid]
        host.set_limit(2 * size)
        second = host.image("b")
        host.prepared()
        third = host.image("c")
        host.prepared()
        assert host.copies() == [used, third]
        assert host.calls("export") == 3

        refused = host.run("remove", used[:12])
        assert refused.returncode == 2
        refusal = json.loads(refused.stderr)
        assert refusal["code"] == "image-in-use" and str(holder.pid) in refusal["message"]
        assert host.copies() == [used, third]
        assert second not in host.listed()
    assert host.listed()[used]["processes"] == []
    assert host.run("remove", used[:12]).returncode == 0
    assert host.copies() == [third]


def test_an_unpack_that_can_never_fit_writes_and_evicts_nothing(
    host: Host, clock: Clock, capfd
):
    kept = host.image("a")
    host.prepared()
    for digit, limit, reason in (("b", None, "image_store_limit"), ("c", 2**62, "disk")):
        host.image(digit, size=10**17)
        if limit is not None:
            host.set_limit(limit)
        capfd.readouterr()
        assert cli.main(host.prepare_arguments()) == 125
        line = incident(capfd.readouterr().err)
        assert "step room failed on attempt 3 of 3" in line and reason in line
        assert host.copies() == [kept]
    assert (host.calls("create"), host.calls("export")) == (1, 1)


def test_an_image_larger_than_its_tool_reported_is_not_kept(host: Host, clock: Clock, capfd):
    host.image("a", size=0)
    host.set_limit(4096)
    assert cli.main(host.prepare_arguments()) == 125
    assert "step room" in incident(capfd.readouterr().err)
    assert host.copies() == []


def test_an_unpack_that_fills_the_disk_is_stopped(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd
):
    host.image("a", size=0)
    host.gate_exports()
    monkeypatch.setattr(image_store, "WATCH_INTERVAL", 0.01)
    observed = []

    def filling(_path: object) -> SimpleNamespace:
        # Roomy when the store looks before the unpack, and full from then on.
        observed.append(len(observed))
        free = 900 if len(observed) % 2 else 100
        return SimpleNamespace(f_frsize=4096, f_blocks=1000, f_bfree=free, f_bavail=free)

    monkeypatch.setattr(image_store.os, "statvfs", filling)
    assert cli.main(host.prepare_arguments()) == 125
    line = incident(capfd.readouterr().err)
    assert "step unpack failed on attempt 3 of 3" in line and "disk" in line
    assert host.copies() == []


# Listing and removing


def test_list_shows_size_last_use_and_whether_a_process_uses_each_image(
    host: Host, clock: Clock, capsys
):
    text = ["--state-dir", str(host.state), "image", "list"]
    assert cli.main(text) == 0
    assert "no unpacked images" in capsys.readouterr().out

    image_id = host.image("a")
    clock.now = 86400.0
    # This process prepares the image and lives on, so it uses the image.
    assert cli.main(host.prepare_arguments()) == 0
    size = json.loads(capsys.readouterr().out)["bytes"]
    assert size >= sum(len(content) for content in FILES.values())
    assert host.listed() == {
        image_id: {
            "image": image_id,
            "bytes": size,
            "last_used": "1970-01-02T00:00:00+00:00",
            "processes": [os.getpid()],
            "published": True,
        }
    }
    assert cli.main(text) == 0
    header, row = capsys.readouterr().out.splitlines()
    assert header.split() == ["IMAGE", "SIZE", "LAST", "USED", "IN", "USE"]
    assert row.split()[0] == image_id[:12] and "1970-01-02T00:00:00+00:00" in row
    assert row.endswith(f"yes ({os.getpid()})")


def test_remove_needs_the_start_of_exactly_one_unpacked_image(host: Host):
    for digit in ("a", "b"):
        host.image(digit)
        host.prepared()
    renamed = "a" * 63 + "b"
    shutil.copytree(host.store / ("b" * 64), host.store / renamed, symlinks=True)
    for prefix, code in (
        ("c", "image-unknown"),
        ("../", "image-unknown"),
        ("a", "image-ambiguous"),
    ):
        refused = host.run("remove", prefix)
        assert refused.returncode == 2
        assert json.loads(refused.stderr)["code"] == code
    done = host.run("remove", renamed)
    assert done.returncode == 0 and json.loads(done.stdout) == {"image": renamed, "removed": True}
    assert host.copies() == ["a" * 64, "b" * 64]


@pytest.mark.parametrize("damage", ["unreadable", "missing", "non-directory"])
def test_damaged_rootfs_stays_visible_and_removable(
    host: Host, monkeypatch: pytest.MonkeyPatch, capfd, damage: str
):
    image_id = host.image("a")
    size = host.prepared()["bytes"]
    other = host.image("b")
    host.prepared()
    root = host.store / image_id / "rootfs"
    if damage == "unreadable":
        scandir = os.scandir

        def deny_rootfs(path):
            if not isinstance(path, int) and os.fsdecode(path) == str(root):
                raise PermissionError("cannot read rootfs")
            return scandir(path)

        monkeypatch.setattr(image_store.os, "scandir", deny_rootfs)
    else:
        root.rename(root.with_name("old-rootfs"))
        if damage == "non-directory":
            root.touch()

    assert cli.main(host.arguments("list")) == 0
    copies = json.loads(capfd.readouterr().out)["images"]
    assert (image_id, size) in [(copy["image"], copy["bytes"]) for copy in copies]
    for selected in (other, image_id):
        assert cli.main(host.arguments("remove", selected[:12])) == 0
        assert json.loads(capfd.readouterr().out)["image"] == selected
    assert host.copies() == []


def test_prepare_can_evict_a_copy_with_missing_rootfs(host: Host):
    damaged = host.image("a")
    size = int(host.prepared()["bytes"])
    root = host.store / damaged / "rootfs"
    root.rename(root.with_name("old-rootfs"))
    host.set_limit(size)
    next_image = host.image("b")
    assert host.prepared()["image"] == next_image
    assert host.copies() == [next_image]


@pytest.mark.parametrize("during_unpack", [False, True])
def test_incomplete_scan_of_grown_copy_stops_admission(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, during_unpack: bool
):
    damaged = host.image("a")
    with host.in_use() as holder:
        size = int(host.listed()[damaged]["bytes"])
        root = host.store / damaged / "rootfs"
        (root / "bin/visible").write_bytes(b"x" * size)
        hidden = root / "private"
        hidden.chmod(0o700)
        (hidden / "extra").write_bytes(b"x" * (2 * size))
        # Neither the record nor the visible files reveal that this copy fills the store.
        host.set_limit(int(host.listed()[damaged]["bytes"]))
        # A tool reporting zero leaves the first check exactly at the limit.
        new = host.image("b", size=0 if during_unpack else size)
        incoming = host.store / f".incoming-{new}"
        scandir = os.scandir

        def deny_subtree(path):
            if (
                not isinstance(path, int)
                and os.fsdecode(path) == str(hidden)
                and (not during_unpack or incoming.exists())
            ):
                raise PermissionError("cannot read subtree")
            return scandir(path)

        monkeypatch.setattr(image_store.os, "scandir", deny_subtree)
        assert cli.main(host.prepare_arguments()) == 125
        error = incident(capfd.readouterr().err)
        assert "step room failed on attempt 3 of 3" in error
        assert damaged[:12] in error and "remove" in error and "retry" in error
        assert host.calls("export") == (4 if during_unpack else 1)
        assert host.copies() == [damaged]
        assert cli.main(host.arguments("list")) == 0
        [copy] = json.loads(capfd.readouterr().out)["images"]
        assert copy["image"] == damaged and copy["processes"] == [holder.pid]
    assert cli.main(host.arguments("remove", damaged)) == 0
    assert host.prepared()["image"] == new


@pytest.mark.parametrize("record", [True, False])
def test_failed_measurement_is_identified_in_list_and_does_not_block_removal(
    host: Host, monkeypatch: pytest.MonkeyPatch, capfd, record: bool
):
    damaged = host.image("a")
    size = host.prepared()["bytes"]
    path = host.store / damaged
    if not record:
        (path / "image.json").unlink()
    scandir = os.scandir

    def fail_scan(directory):
        if not isinstance(directory, int) and os.fsdecode(directory) == str(path / "rootfs"):
            raise OSError("read failed")
        return scandir(directory)

    monkeypatch.setattr(image_store.os, "scandir", fail_scan)
    assert cli.main(host.arguments("list")) == 0
    [copy] = json.loads(capfd.readouterr().out)["images"]
    assert copy["image"] == damaged and copy["bytes"] == (size if record else None)
    assert copy.get("size_source") == ("recorded" if record else "unknown")
    assert cli.main(["--state-dir", str(host.state), "image", "list"]) == 0
    assert copy["size_source"] in capfd.readouterr().out
    assert cli.main(host.arguments("remove", damaged)) == 0
    assert host.copies() == []


def test_reuse_needs_no_measurement_of_another_unreadable_copy(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd
):
    other = host.image("a")
    host.prepared()
    wanted = host.image("b")
    host.prepared()
    root = host.store / other / "rootfs"
    scandir = os.scandir

    def deny_other(path):
        if not isinstance(path, int) and os.fsdecode(path) == str(root):
            raise PermissionError("cannot read other copy")
        return scandir(path)

    monkeypatch.setattr(image_store.os, "scandir", deny_other)
    assert cli.main(host.prepare_arguments()) == 0
    result = json.loads(capfd.readouterr().out)
    assert result["image"] == wanted and result["unpacked"] is False
    assert host.calls("export") == 2


@pytest.mark.parametrize("damage", ["missing", "shrunken", "linked", "open"])
def test_disk_pressure_cannot_be_paid_with_unreleased_blocks(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, damage: str
):
    with monkeypatch.context() as large:
        large.setitem(FILES, "data/large", b"x" * (512 * 1024))
        old = host.image("a")
    assert int(host.prepared()["bytes"]) >= 512 * 1024
    root = host.store / old / "rootfs"
    data = root / "data/large"
    new = host.image("b")
    incoming = host.store / f".incoming-{new}"

    # Only the unpack puts the disk 40 blocks past the threshold. Even if evicted,
    # the old copy can release at most 16 blocks while the large file stays allocated.
    def disk(_path):
        free = 70 if incoming.exists() else 900
        if not (host.store / old).exists():
            free += 16
        return SimpleNamespace(f_frsize=4096, f_blocks=1000, f_bfree=free, f_bavail=free)

    with data.open("rb") if damage == "open" else contextlib.nullcontext():
        if damage == "missing":
            root.rename(host.state / "elsewhere")
        elif damage == "shrunken":
            data.write_bytes(b"")
        elif damage == "linked":
            os.link(data, host.state / "other-link")
        monkeypatch.setattr(image_store.os, "statvfs", disk)
        assert cli.main(host.prepare_arguments()) == 125
        error = incident(capfd.readouterr().err)
        assert "step room failed" in error and "89%" in error
        assert new not in host.copies() and not incoming.exists()
        if damage != "open":
            assert host.copies() == [old]


@pytest.mark.parametrize("released", [False, True])
def test_disk_room_after_eviction_must_be_confirmed_before_export(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, released: bool
):
    old = host.image("a")
    host.prepared()
    new = host.image("b", size=8192)

    def disk(_path):
        # Exactly 89% full until the filesystem actually returns the blocks.
        free = 120 if released and not (host.store / old).exists() else 110
        return SimpleNamespace(f_frsize=4096, f_blocks=1000, f_bfree=free, f_bavail=free)

    monkeypatch.setattr(image_store.os, "statvfs", disk)
    if released:
        assert cli.main(host.prepare_arguments()) == 0
        assert host.copies() == [new]
        assert host.calls("export") == 2
    else:
        assert cli.main(host.prepare_arguments()) == 125
        assert "89%" in incident(capfd.readouterr().err)
        assert host.calls("export") == 1
        assert new not in host.copies()


def test_disk_room_at_publication_includes_the_copy_records(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd
):
    image_id = host.image("a")
    incoming = host.store / f".incoming-{image_id}"

    def disk(_path):
        free = 109 if (incoming / "use.json").exists() else 900
        return SimpleNamespace(f_frsize=4096, f_blocks=1000, f_bfree=free, f_bavail=free)

    monkeypatch.setattr(image_store.os, "statvfs", disk)
    assert cli.main(host.prepare_arguments()) == 125
    assert "89%" in incident(capfd.readouterr().err)
    assert host.copies() == []


@pytest.mark.parametrize("command", ["list", "prepare"])
def test_last_hard_link_is_not_charged_again_after_unlink(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, command: str
):
    old = host.image("a")
    size = int(host.prepared()["bytes"])
    directory = host.store / old / "rootfs/bin"
    first, second = directory / "first", directory / "second"
    first.write_bytes(b"x" * 65536)
    os.link(first, second)
    expected = size + first.stat().st_blocks * 512
    scandir = os.scandir

    def unlink_between_links(path):
        if not isinstance(path, int) and os.fsdecode(path) == str(directory) and first.exists():
            with scandir(path) as scan:
                entries = {entry.name: entry for entry in scan}

            def children():
                yield entries["first"]
                first.unlink()
                yield entries["second"]
                yield entries["tool"]

            return contextlib.nullcontext(children())
        return scandir(path)

    monkeypatch.setattr(image_store.os, "scandir", unlink_between_links)
    if command == "list":
        assert cli.main(host.arguments("list")) == 0
        assert json.loads(capfd.readouterr().out)["images"][0]["bytes"] == expected
    else:
        host.set_limit(expected + size)
        new = host.image("b", size=size)
        assert cli.main(host.prepare_arguments()) == 0
        assert host.copies() == [old, new]
    assert not first.exists() and second.stat().st_nlink == 1


@pytest.mark.parametrize("command", ["list", "prepare"])
def test_a_mid_scan_unlink_counts_the_remaining_live_copy(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, command: str
):
    image_id = host.image("a")
    with host.in_use():
        directory = host.store / image_id / "rootfs/bin"
        # The remaining tree is larger than the unpack record.
        (directory / "extra").write_bytes(b"x" * 65536)
        size = int(host.listed()[image_id]["bytes"])
        transient = directory / "transient"
        scandir = os.scandir

        def unlink_after_reading_directory(path):
            if (
                not isinstance(path, int)
                and os.fsdecode(path) == str(directory)
                and transient.exists()
            ):
                with scandir(path) as scan:
                    children = list(scan)
                transient.unlink()
                return contextlib.nullcontext(iter(children))
            return scandir(path)

        monkeypatch.setattr(image_store.os, "scandir", unlink_after_reading_directory)
        transient.touch()
        if command == "list":
            assert cli.main(host.arguments("list")) == 0
            copies = json.loads(capfd.readouterr().out)["images"]
            assert [(copy["image"], copy["bytes"]) for copy in copies] == [(image_id, size)]
            return

        host.set_limit(size)
        host.image("b")
        assert cli.main(host.prepare_arguments()) == 125
        assert "step room failed" in incident(capfd.readouterr().err)
        assert host.calls("export") == 1
        assert host.copies() == [image_id]


@pytest.mark.parametrize("change", ["new-entry", "growing-link", "growing-file"])
def test_growth_during_the_last_scan_cannot_slip_past_the_limit(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd, change: str
):
    old = host.image("a")
    with host.in_use():
        directory = host.store / old / "rootfs/bin"
        if change == "growing-link":
            os.link(directory / "tool", directory / "second")
        size = int(host.listed()[old]["bytes"])
        host.set_limit(2 * size)
        new = host.image("b", size=size)
        incoming = host.store / f".incoming-{new}"
        scandir = os.scandir
        changed = False

        def grow_after_first_entry(path):
            if (
                not changed
                and incoming.exists()
                and not isinstance(path, int)
                and os.fsdecode(path) == str(directory)
            ):
                with scandir(path) as scan:
                    entries = list(scan)

                def children():
                    nonlocal changed
                    yield entries[0]
                    changed = True
                    if change == "new-entry":
                        (directory / "extra").write_bytes(b"x" * size)
                        os.utime(directory, (1, 1))
                    else:
                        (directory / "tool").write_bytes(b"x" * size)
                    yield from entries[1:]

                return contextlib.nullcontext(children())
            return scandir(path)

        monkeypatch.setattr(image_store.os, "scandir", grow_after_first_entry)
        assert cli.main(host.prepare_arguments()) == 125
        assert "step room failed" in incident(capfd.readouterr().err)
        assert changed and host.copies() == [old]


def test_only_the_new_copy_is_hashed_during_unpack_and_list_does_not_hash(
    host: Host, monkeypatch: pytest.MonkeyPatch, capfd
):
    image_id = host.image("a")
    host.prepared()
    root = host.store / image_id / "rootfs"
    (root / "data").chmod(0o755)
    os.link(root / "data/large", root / "data/linked")
    (root / "bin/link").symlink_to("tool")
    expected_size = image_store._listing(root)[2]
    sha256 = image_store.hashlib.sha256
    listing_hashes = []

    def count_listing_hashes(*args, **kwargs):
        if not args:
            listing_hashes.append(True)
        return sha256(*args, **kwargs)

    monkeypatch.setattr(image_store.hashlib, "sha256", count_listing_hashes)
    assert cli.main(host.arguments("list")) == 0
    assert json.loads(capfd.readouterr().out)["images"][0]["bytes"] == expected_size
    list_hashes = len(listing_hashes)
    host.image("b")
    assert cli.main(host.prepare_arguments()) == 0
    assert (list_hashes, len(listing_hashes) - list_hashes) == (0, 1)


@pytest.mark.parametrize("command", ["list", "remove"])
def test_list_skips_idle_set_aside_rootfs_and_remove_skips_all_sizing(
    host: Host, monkeypatch: pytest.MonkeyPatch, capfd, command: str
):
    image_id = host.image("a")
    host.prepared()
    idle = host.store / f".removed-{image_id}-0"
    shutil.copytree(host.store / image_id, idle)
    scandir = os.scandir
    scanned = []

    def record_rootfs_scans(path):
        if not isinstance(path, int) and Path(os.fsdecode(path)).name == "rootfs":
            scanned.append(Path(os.fsdecode(path)).parent)
        return scandir(path)

    monkeypatch.setattr(image_store.os, "scandir", record_rootfs_scans)
    if command == "list":
        assert cli.main(host.arguments("list")) == 0
        assert scanned == [host.store / image_id]
        assert len(json.loads(capfd.readouterr().out)["images"]) == 1
    else:
        assert cli.main(host.arguments("remove", image_id)) == 0
        assert scanned and all(path.name.startswith(".removed-") and path != idle for path in scanned)


@pytest.mark.parametrize("method", ["listed", "published"])
def test_copy_that_disappears_after_sizing_is_not_listed(
    host: Host, monkeypatch: pytest.MonkeyPatch, method: str
):
    image_id = host.image("a")
    host.prepared()
    read_use = image_store._read_use

    def remove_before_reading_use(path):
        if path == host.store / image_id and path.exists():
            path.rename(path.with_name("gone"))
        return read_use(path)

    monkeypatch.setattr(image_store, "_read_use", remove_before_reading_use)
    store = image_store.ImageStore(host.state, limit=None, say=print)
    assert getattr(store, method)() == []


@pytest.mark.parametrize("method", ["listed", "published"])
def test_same_id_republication_lists_the_replacement_and_its_user(
    host: Host, monkeypatch: pytest.MonkeyPatch, method: str
):
    image_id = host.image("a")
    host.prepared()
    path = host.store / image_id
    (path / "rootfs/bin/extra").write_bytes(b"x" * 65536)
    old = path.rename(host.state / "old")
    with host.in_use() as holder:
        expected = host.listed()[image_id]
        assert expected["processes"] == [holder.pid]
        replacement = path.rename(host.state / "replacement")
        old.rename(path)
        read_use = image_store._read_use

        def publish_after_gap(copy):
            if copy == path and replacement.exists():
                path.rename(old)
                use = read_use(copy)
                replacement.rename(path)
                return use
            return read_use(copy)

        monkeypatch.setattr(image_store, "_read_use", publish_after_gap)
        store = image_store.ImageStore(host.state, limit=None, say=print)
        assert [copy.as_dict() for copy in getattr(store, method)()] == [expected]
        assert not replacement.exists()


# Regression tests for review findings 1-11


def test_make_room_evicts_idle_set_aside_copy_of_same_image_without_self_contention(host: Host):
    # Finding 1a: _prepare holds ID.lock, so _make_room must not self-contend on ID.lock
    # when evicting an idle .removed-<ID>-* copy of the same image.
    image_id = host.image("a", size=0)
    with host.in_use() as holder:
        size = int(host.listed()[image_id]["bytes"])
        host.set_limit(size)
        (host.store / image_id / "rootfs/bin/extra").touch()
        host.gate_exports()
        repair = host.start_prepare()
        try:
            host.wait_halfway()
            # End the holder while export is in flight (after _sweep, before post-unpack _make_room).
            assert holder.stdin is not None
            holder.stdin.close()
            holder.wait(timeout=HANG_GUARD)
            host.open_gate()
            assert repair.stdout is not None and repair.stderr is not None
            errors = repair.stderr.read()
            output = repair.stdout.read()
            assert repair.wait(timeout=HANG_GUARD) == 0, errors
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(repair.pid, signal.SIGKILL)
    assert "attempt 1 of 3 failed" not in errors, errors
    assert host.calls("export") == 2  # 1 initial prepare + 1 single-attempt repair
    assert json.loads(output)["unpacked"] is True
    assert host.copies() == [image_id]
    host.assert_complete(image_id)


def test_make_room_evicts_duplicate_id_set_aside_copy_without_double_prefix(
    host: Host, clock: Clock, capfd
):
    # Finding 1b: two copies with the same image ID (an older in-use .removed-* and a newer
    # idle published copy) must not self-contend on ID.lock in _make_room, and evicting a
    # .removed-* copy must keep a _COPY_NAME-matchable name instead of double-prefixing.
    first = host.image("a")
    with host.in_use():
        size = int(host.listed()[first]["bytes"])
        (host.store / first / "rootfs/bin/extra").touch()
        assert host.prepared()["unpacked"] is True
        assert len(host.copies()) == 2
        second = host.image("b", size=size)
        host.set_limit(2 * size)
        capfd.readouterr()
        assert cli.main(host.prepare_arguments()) == 0, capfd.readouterr().err
        captured = capfd.readouterr()
        assert json.loads(captured.out)["image"] == second
        assert first not in host.copies()
        assert second in host.copies()

    # Also verify _set_aside never produces a double-prefixed name outside _COPY_NAME.
    aside_name = f".removed-{second}-deadbeef"
    aside = host.store / aside_name
    aside.mkdir()
    store = image_store.ImageStore(host.state, limit=size, say=lambda _line: None)
    with store._locked("store", image_store._Deadline(10.0)):
        renamed = store._set_aside(aside)
    assert image_store._COPY_NAME.fullmatch(renamed.name) is not None
    assert not renamed.name.startswith(".removed-.removed-")


def test_damaged_copy_waits_for_store_lock_before_set_aside(host: Host):
    # Finding 2: _check must not rename a damaged copy without holding store.lock.
    damaged = host.image("a")
    host.prepared()
    (host.store / damaged / "rootfs/bin/extra").touch()

    other = host.image("b")
    host.gate_exports()
    unpacking = host.start_prepare()
    repair: subprocess.Popen[str] | None = None
    try:
        host.wait_halfway()
        host.declare(damaged)
        repair = host.start_prepare()
        wait_for_line(repair, "waiting")
        # While store.lock is held by the other unpack, damaged must NOT have been renamed aside.
        assert (host.store / damaged).exists()
        assert not any(name.startswith(".removed-") for name in host.copies())

        host.open_gate()
        assert finish(unpacking)["image"] == other
        assert finish(repair)["unpacked"] is True
    finally:
        for proc in (unpacking, repair):
            if proc is not None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                    proc.wait(timeout=HANG_GUARD)
    assert host.copies() == [damaged, other]
    host.assert_complete(damaged)


def test_image_store_limit_lives_in_images_json_and_rejects_null(host: Host):
    # Findings 3 & 8: image_store_limit belongs in images.json beside config.json,
    # config.json stays strict without image_store_limit, and null is rejected.
    host.image("a")
    size = int(host.prepared()["bytes"])
    (host.state / "images.json").write_text(
        json.dumps({"image_store_limit": 2 * size}), encoding="utf-8"
    )
    second = host.image("b")
    host.prepared()
    third = host.image("c")
    host.prepared()
    assert host.copies() == [second, third]

    with pytest.raises(broker_config_module.BrokerConfigError, match="unknown"):
        broker_config_module.parse_broker_config(json.dumps({"image_store_limit": 1024}))

    for raw in (
        json.dumps({"image_store_limit": None}),
        json.dumps({"image_store_limit": 0}),
        json.dumps({"image_store_limit": -1}),
        json.dumps({"image_store_limit": 2**63}),
        json.dumps({"image_store_limit": 1.5}),
        json.dumps({"image_store_limit": "20GiB"}),
        json.dumps({"image_store_limit": True}),
        json.dumps({"other": 1}),
        "[]",
        "{",
    ):
        (host.state / "images.json").write_text(raw, encoding="utf-8")
        refused = host.run("list")
        assert refused.returncode == 2, raw
        assert json.loads(refused.stderr)["code"] == "image-config-invalid", raw
    (host.state / "images.json").write_bytes(b"\xff")
    refused = host.run("list")
    assert refused.returncode == 2
    assert json.loads(refused.stderr)["code"] == "image-config-invalid"


def test_use_json_is_written_before_publish_and_missing_use_json_uses_mtime(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capsys
):
    # Finding 4: use.json must exist before incoming.rename publishes ID/, and a missing
    # use.json must fall back to directory mtime instead of epoch 0.0.
    image_id = host.image("a")
    clock.now = 86400.0
    use_existed_at_rename: list[bool] = []
    real_rename = Path.rename

    def check_rename(self: Path, target: Path) -> Path:
        if self.name == f".incoming-{image_id}" and target.name == image_id:
            use_existed_at_rename.append((self / "use.json").exists())
        return real_rename(self, target)

    monkeypatch.setattr(Path, "rename", check_rename)
    assert cli.main(host.prepare_arguments()) == 0
    capsys.readouterr()
    assert use_existed_at_rename == [True]

    (host.store / image_id / "use.json").unlink()
    listed = host.listed()[image_id]
    assert listed["last_used"] != "1970-01-01T00:00:00+00:00"


def test_remove_refuses_empty_or_blank_prefix_even_with_one_image(host: Host):
    # Finding 5: empty/blank prefix must not match via startswith("").
    image_id = host.image("a")
    host.prepared()
    for blank in ("", "   "):
        refused = host.run("remove", blank)
        assert refused.returncode == 2
        assert json.loads(refused.stderr)["code"] == "image-unknown"
    assert host.copies() == [image_id]


def test_export_reports_unpack_on_epipe_nonzero_and_captures_export_stderr(
    host: Host, clock: Clock, capfd
):
    # Finding 6: EPIPE-catching CLI exiting non-zero must not hide step unpack / tar stderr,
    # and export stderr must be folded into step export failure detail.
    image_id = host.image("a")
    host.break_steps("export", "export", "export")
    assert cli.main(host.prepare_arguments()) == 125
    err = incident(capfd.readouterr().err)
    assert "step export failed on attempt 3 of 3" in err
    assert "the stand-in broke export" in err

    # Now make the container CLI trap SIGPIPE and exit 1 on EPIPE while streaming garbage.
    epipe_tool = TOOL.replace(
        '    exec cat "$files" ;;',
        '    trap "" PIPE; cat "$files" || { echo "write /dev/stdout: broken pipe" >&2; exit 1; } ;;',
    )
    (host.tool / "docker").write_text(epipe_tool, encoding="utf-8")
    (host.tool / "docker").chmod(0o755)
    (host.tool / "images" / image_id[:24] / "rootfs.tar").write_bytes(b"not an archive" * 50000)
    capfd.readouterr()
    assert cli.main(host.prepare_arguments()) == 125
    err = incident(capfd.readouterr().err)
    assert "step unpack failed on attempt 3 of 3" in err
    assert "tar" in err.lower()


def test_export_failure_without_stderr_reports_export(host: Host, clock: Clock, capfd):
    host.image("a")
    tool = TOOL.replace(
        '    exec cat "$files" ;;',
        '    exit 7 ;;',
    )
    (host.tool / "docker").write_text(tool, encoding="utf-8")
    assert cli.main(host.prepare_arguments()) == 125
    err = incident(capfd.readouterr().err)
    assert "step export failed on attempt 3 of 3" in err
    assert "export exited 7" in err


def test_export_wrapper_that_returns_sigpipe_without_stderr_reports_unpack(
    host: Host, clock: Clock, capfd
):
    host.image("a")
    tool = TOOL.replace(
        '    exec cat "$files" ;;',
        """    sh -c 'kill -s PIPE "$$"'; exit $? ;;""",
    )
    (host.tool / "docker").write_text(tool, encoding="utf-8")
    assert cli.main(host.prepare_arguments()) == 125
    assert "step unpack failed on attempt 3 of 3" in incident(capfd.readouterr().err)


def test_host_fixture_close_kills_and_reaps_gated_process_groups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Finding 7: Host teardown must kill and reap any started process groups.
    isolated = Host(tmp_path / "isolated")
    monkeypatch.setenv("PATH", f"{isolated.tool}{os.pathsep}{os.environ['PATH']}")
    isolated.image("a")
    isolated.gate_exports()
    process = isolated.start_prepare()
    isolated.wait_halfway()
    try:
        assert hasattr(isolated, "close"), "Host must provide close() teardown"
        isolated.close()
        assert process.poll() is not None
        # close() returns only once the whole group, reparented grandchildren included, is gone.
        with pytest.raises(ProcessLookupError):
            os.killpg(process.pid, 0)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            process.wait(timeout=HANG_GUARD)
        for directory, _names, _files in os.walk(tmp_path / "isolated"):
            os.chmod(directory, 0o700)


#: A process that outlives every test that starts it unless its group is killed.
LINGER = "import time; time.sleep(600)"


def start_group_with_straggler(
    host: Host,
) -> tuple[subprocess.Popen[str], subprocess.Popen[bytes]]:
    """Start a process group of two that a kill ends at once but that is gone only later.

    The host tracks the leader. The test process, not the host, is the parent of the second
    member, so the kill leaves it a zombie in the group until the test reaps it, as it would
    stay in the group, once reparented, until its new parent got round to reaping it. Both
    share this session, because a group cannot be joined from outside its session.
    """
    leader = host.start(["-c", LINGER], [], own_session=False)
    straggler = subprocess.Popen(
        [sys.executable, "-c", LINGER],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        process_group=leader.pid,
        env=caller_environment(),
    )
    return leader, straggler


def test_host_close_waits_until_a_killed_group_member_is_reaped(tmp_path: Path):
    isolated = Host(tmp_path / "isolated")
    leader, straggler = start_group_with_straggler(isolated)
    # The straggler is reaped well after the kill, and the leader's reaping tells nothing about it.
    reaper = threading.Timer(0.3, straggler.wait)
    reaper.start()
    try:
        isolated.close()
        assert leader.poll() is not None
        with pytest.raises(ProcessLookupError):
            os.killpg(leader.pid, 0)
    finally:
        reaper.cancel()
        reaper.join(timeout=HANG_GUARD)
        with contextlib.suppress(ProcessLookupError):
            os.killpg(leader.pid, signal.SIGKILL)
        straggler.wait(timeout=HANG_GUARD)


def test_host_close_fails_when_a_process_group_outlasts_the_wait(tmp_path: Path):
    isolated = Host(tmp_path / "isolated")
    leader, straggler = start_group_with_straggler(isolated)
    try:
        with pytest.raises(AssertionError, match=rf"process group {leader.pid} outlived SIGKILL"):
            isolated.close(timeout=0.2)
        # The failure comes after the leader is reaped.
        assert leader.poll() is not None
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(leader.pid, signal.SIGKILL)
        straggler.wait(timeout=HANG_GUARD)
    with pytest.raises(ProcessLookupError):
        os.killpg(leader.pid, 0)
    isolated.close()


def test_list_surfaces_in_use_set_aside_copies_and_pids(host: Host):
    # Finding 9: live .removed-* copies count against the limit and must appear in list.
    image_id = host.image("a")
    with host.in_use() as holder:
        (host.store / image_id / "rootfs/bin/extra").touch()
        assert host.prepared()["unpacked"] is True
        done_json = host.run("list")
        assert done_json.returncode == 0, done_json.stderr
        entries = json.loads(done_json.stdout)["images"]
        assert len(entries) == 2
        retiring = [e for e in entries if not e.get("published", True)]
        assert len(retiring) == 1
        assert retiring[0]["image"] == image_id
        assert retiring[0]["processes"] == [holder.pid]

        # Text output also surfaces the set-aside copy and its holding PID.
        text_proc = host.start(
            ["-m", "agcoord"], ["--state-dir", str(host.state), "image", "list"]
        )
        out, err = text_proc.communicate(timeout=HANG_GUARD)
        assert text_proc.returncode == 0, err
        assert str(holder.pid) in out and "removing" in out


def test_build_toolchain_applies_remaining_timeout_and_captures_stderr_on_tag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    # Finding 10: build_toolchain(timeout=...) must enforce remaining timeout on tag
    # and capture tag stderr.
    checkout = tmp_path / "repo"
    (checkout / ".agcoord").mkdir(parents=True)
    (checkout / ".agcoord/Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
    cfg = overflow_image.RepositoryOverflow(
        dockerfile=checkout / ".agcoord/Dockerfile",
        context=checkout / ".agcoord",
        image=None,
    )
    now = 100.0
    calls: list[tuple[str, float | None]] = []

    def clock() -> float:
        return now

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        nonlocal now
        calls.append((command[1], kwargs.get("timeout")))
        if command[1] == "build":
            now += 0.25
            return subprocess.CompletedProcess(command, 0, "sha256:" + "a" * 64 + "\n")
        assert command[1] == "tag"
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    images = LocalImages(
        "docker", tmp_path / "overflow-images", pool="", build_cache_limit=1, say=print
    )
    with images.in_use() as in_use, monkeypatch.context() as controlled:
        controlled.setattr(overflow_image.time, "monotonic", clock)
        controlled.setattr(overflow_image.subprocess, "run", run)
        with pytest.raises(subprocess.TimeoutExpired) as timed_out:
            overflow_image.build_toolchain("docker", checkout, cfg, in_use, timeout=1.0)
    assert timed_out.value.cmd[1] == "tag"
    assert calls == [("build", 1.0), ("tag", 0.75)]

    fail_tag = tmp_path / "docker-fail-tag"
    fail_tag.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = build ]; then echo "sha256:' + "a" * 64 + '"; exit 0; fi\n'
        'if [ "$1" = tag ]; then echo "daemon tag refused" >&2; exit 1; fi\n'
        "exit 1\n",
        encoding="utf-8",
    )
    fail_tag.chmod(0o755)
    with images.in_use() as in_use:
        with pytest.raises(overflow_image.ExecutorError, match="daemon tag refused"):
            overflow_image.build_toolchain(str(fail_tag), checkout, cfg, in_use, timeout=5.0)


def test_remove_maps_concurrent_eviction_to_image_unknown(host: Host):
    # Finding 11: TOCTOU between unlocked published() and locked _set_aside() must return
    # image-unknown instead of image-remove-failed.
    image_id = host.image("a")
    host.prepared()
    lock_fd = os.open(host.store / "store.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        removing = host.start(["-m", "agcoord"], host.arguments("remove", image_id[:12]))
        wait_for_line(removing, "waiting")
        # Simulate another process evicting the image while holding store.lock.
        for directory, _names, _files in os.walk(host.store / image_id):
            os.chmod(directory, 0o700)
        shutil.rmtree(host.store / image_id)
    finally:
        os.close(lock_fd)
    _out, err = removing.communicate(timeout=HANG_GUARD)
    assert removing.returncode == 2
    assert json.loads(err)["code"] == "image-unknown"


@pytest.mark.parametrize("timing", ["vanished-temp", "ctime-twice"])
@pytest.mark.parametrize("command", ["list", "prepare"])
def test_concurrent_note_use_does_not_break_admission_or_list(
    host: Host,
    clock: Clock,
    monkeypatch: pytest.MonkeyPatch,
    capfd,
    command: str,
    timing: str,
):
    healthy = host.image("a")
    size = int(host.prepared()["bytes"])
    copy = host.store / healthy
    other = host.image("b") if command == "prepare" else None

    real_scandir = os.scandir
    real_replace = Path.replace
    phase = 0
    completed_cycles = 0
    created: threading.Event | None = None
    allow_replace: threading.Event | None = None
    worker: threading.Thread | None = None
    worker_errors: list[BaseException] = []

    def hooked_replace(self: Path, target: Path) -> Path:
        if self == copy / "use.json.new" and created is not None and allow_replace is not None:
            created.set()
            assert allow_replace.wait(timeout=HANG_GUARD)
        return real_replace(self, target)

    def run_note_use() -> None:
        try:
            image_store._note_use(copy)
        except BaseException as exc:  # pragma: no cover - surfaced by assertion below
            worker_errors.append(exc)

    def finish_replace() -> None:
        nonlocal completed_cycles, created, allow_replace, worker
        assert allow_replace is not None and worker is not None
        allow_replace.set()
        worker.join(timeout=HANG_GUARD)
        assert not worker.is_alive()
        worker = None
        created = None
        allow_replace = None
        completed_cycles += 1

    def interleaved_scandir(path):
        nonlocal phase, created, allow_replace, worker
        if not isinstance(path, int) and os.fsdecode(path) == str(copy):
            phase += 1
            if phase % 2 == 1:
                with real_scandir(path) as scan:
                    entries = list(scan)

                def step_create():
                    nonlocal created, allow_replace, worker
                    created = threading.Event()
                    allow_replace = threading.Event()
                    worker = threading.Thread(target=run_note_use)
                    worker.start()
                    assert created.wait(timeout=HANG_GUARD)
                    yield from entries

                return contextlib.nullcontext(step_create())

            with real_scandir(path) as scan:
                entries = list(scan)
            assert any(entry.name == "use.json.new" for entry in entries)
            if timing == "vanished-temp":
                finish_replace()
                return contextlib.nullcontext(iter(entries))

            def step_replace_after_entries():
                yield from entries
                finish_replace()

            return contextlib.nullcontext(step_replace_after_entries())
        return real_scandir(path)

    with monkeypatch.context() as patched:
        patched.setattr(Path, "replace", hooked_replace)
        patched.setattr(image_store.os, "scandir", interleaved_scandir)
        try:
            if command == "list":
                assert cli.main(host.arguments("list")) == 0
                captured = capfd.readouterr()
                [listed] = json.loads(captured.out)["images"]
                assert listed["image"] == healthy
                assert listed["bytes"] == size
                assert "size_source" not in listed
            else:
                assert cli.main(host.prepare_arguments()) == 0
                captured = capfd.readouterr()
                assert json.loads(captured.out)["image"] == other
                assert "cannot measure copy" not in captured.err
                assert "attempt 1 of 3 failed" not in captured.err
                assert host.copies() == [healthy, other]
                assert host.calls("export") == 2
        finally:
            if allow_replace is not None:
                allow_replace.set()
            if worker is not None:
                worker.join(timeout=HANG_GUARD)
                assert not worker.is_alive()

    assert worker_errors == []
    assert completed_cycles >= 1


def test_concurrent_reuse_stress_never_breaks_admission_or_list(host: Host):
    healthy = host.image("a")
    size = int(host.prepared()["bytes"])
    copy = host.store / healthy
    stop_flag = host.state / "stop-reuse-stress"
    reuse_loop = """
import sys
from pathlib import Path
from agcoord import image_store

state_dir = Path(sys.argv[1])
image_id = sys.argv[2]
stop_flag = Path(sys.argv[3])
store = image_store.ImageStore(state_dir, limit=None, say=lambda _line: None)
copy = store.root / image_id
deadline = image_store._Deadline(120.0)
print("READY", flush=True)
count = 0
while not stop_flag.exists():
    with store._locked(image_id, deadline):
        image_store._note_use(copy)
    count += 1
print(count, flush=True)
"""
    hammer = host.start(["-c", reuse_loop], [str(host.state), healthy, str(stop_flag)])
    assert hammer.stdout is not None
    try:
        assert hammer.stdout.readline() == "READY\n"
        for _ in range(1000):
            assert image_store._copy_size(copy) == size
            listed = image_store._listed_copy(copy, healthy)
            assert listed.bytes == size and listed.size_source == "measured"
        other = host.image("b")
        done = host.prepare()
        assert done.returncode == 0, done.stderr
        assert "cannot measure copy" not in done.stderr
        assert "attempt 1 of 3 failed" not in done.stderr
        assert json.loads(done.stdout)["image"] == other
        assert host.copies() == [healthy, other]
    finally:
        stop_flag.touch()
        out, err = hammer.communicate(timeout=HANG_GUARD)
    assert hammer.returncode == 0, err
    assert int(out.strip()) > 0


def test_stray_file_added_to_copy_root_during_last_scan_cannot_slip_past_limit(
    host: Host, clock: Clock, monkeypatch: pytest.MonkeyPatch, capfd
):
    old = host.image("a")
    with host.in_use():
        size = int(host.listed()[old]["bytes"])
        host.set_limit(2 * size)
        new = host.image("b", size=size)
        incoming = host.store / f".incoming-{new}"
        copy = host.store / old
        scandir = os.scandir
        changed = False

        def add_stray_during_scan(path):
            if (
                not changed
                and incoming.exists()
                and not isinstance(path, int)
                and os.fsdecode(path) == str(copy)
            ):
                with scandir(path) as scan:
                    entries = list(scan)

                def children():
                    nonlocal changed
                    yield entries[0]
                    changed = True
                    (copy / "stray").write_bytes(b"x" * size)
                    os.utime(copy, (1, 1))
                    yield from entries[1:]

                return contextlib.nullcontext(children())
            return scandir(path)

        with monkeypatch.context() as patched:
            patched.setattr(image_store.os, "scandir", add_stray_during_scan)
            assert cli.main(host.prepare_arguments()) == 125
        assert "step room failed" in incident(capfd.readouterr().err)
        assert changed and host.copies() == [old]


def test_listed_copy_generation_check_does_not_follow_symlink(
    host: Host, monkeypatch: pytest.MonkeyPatch
):
    image_id = host.image("a")
    host.prepared()
    path = host.store / image_id
    relocated = host.state / "relocated-copy"
    read_use = image_store._read_use

    def replace_with_symlink(copy: Path):
        if copy == path and not relocated.exists():
            path.rename(relocated)
            path.symlink_to(relocated)
        return read_use(copy)

    monkeypatch.setattr(image_store, "_read_use", replace_with_symlink)
    with pytest.raises(OSError) as error:
        image_store._listed_copy(path, image_id)
    assert error.value.errno in (errno.ENOTDIR, errno.ELOOP)


# Placed jobs that tidy the container tool's images meanwhile


@pytest.mark.parametrize("selected_by", ["option", "environment"])
@pytest.mark.parametrize("moment", ["after-tag", "before-create"])
def test_a_placed_job_that_ends_during_a_preparation_leaves_its_toolchain(
    host: Host,
    clock: Clock,
    monkeypatch: pytest.MonkeyPatch,
    capfd,
    moment: str,
    selected_by: str,
):
    image_id = host.image("a")
    host.end_placed_job_at(moment)
    arguments = host.prepare_arguments()
    if selected_by == "environment":
        monkeypatch.setenv("AGCOORD_STATE_DIR", str(host.state))
        arguments = arguments[2:]

    status = cli.main(arguments)

    output, errors = capfd.readouterr()
    assert status == 0, errors
    assert json.loads(output)["image"] == image_id
    assert (host.calls("tidied"), host.calls("build"), host.calls("rmi")) == (1, 1, 0)
    host.assert_complete(image_id)
    # The preparation is over, so the next placed job to end removes the toolchain.
    assert host.tags() == [f"agcoord-toolchain:{image_id[:24]}"]
    host.placed_images().tidy()
    assert host.tags() == []


def test_a_placed_job_that_ends_while_a_land_resolves_its_image_leaves_the_toolchain(host: Host):
    image_id = host.image("a")
    host.end_placed_job_at("after-tag")
    assert land._resolve_local_image_id(host.checkout, state_dir=host.state) == image_id
    assert (host.calls("tidied"), host.calls("rmi")) == (1, 0)
    host.placed_images().tidy()
    assert host.tags() == []


@contextlib.contextmanager
def tidying(host: Host) -> Iterator[None]:
    """Hold the images lock as a placed job does while it removes images."""
    host.placed_images().directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(
        host.placed_images().directory / "images.lock", os.O_RDWR | os.O_CREAT, 0o600
    )
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


def test_a_preparation_waits_for_a_tidy_before_it_builds_or_takes_a_store_lock(host: Host):
    image_id = host.image("a")
    host.prepared()
    with tidying(host):
        waiting = host.start_prepare()
        wait_for_line(waiting, "waiting for another job to finish removing unused images")
        assert host.calls("build") == 1
        # Whoever waits for the images holds none of the locks that come after them.
        for name in ("store", image_id):
            lock = image_store.try_flock(host.store, name)
            assert lock is not None
            os.close(lock)
    assert finish(waiting)["unpacked"] is False
    assert host.calls("build") == 2


def test_an_export_holds_up_neither_a_placed_job_nor_its_tidy(host: Host):
    image_id = host.image("a")
    host.gate_exports()
    exporting = host.start_prepare()
    host.wait_halfway()
    # The exporter holds every lock of a preparation now, and stays until the gate opens.
    assert image_store.try_flock(host.store, "store") is None
    assert image_store.try_flock(host.store, image_id) is None

    def refuse_to_wait() -> None:
        raise AssertionError("a placed job waited for the export")

    with host.placed_images().in_use(wait=refuse_to_wait):
        pass
    host.placed_images().tidy()
    assert host.calls("rmi") == 0

    host.open_gate()
    assert finish(exporting)["unpacked"] is True


def test_waiting_for_a_tidy_ends_after_fifteen_minutes(host: Host, clock: Clock, capfd):
    host.image("a")
    with tidying(host):
        started = clock.now
        assert cli.main(host.prepare_arguments()) == 125
        assert 15 * 60 <= clock.now - started < 15 * 60 + 1
        line = incident(capfd.readouterr().err)
        assert "step wait failed" in line and "images.lock" in line

        # A land that cannot resolve its image runs its gate instead.
        errors = io.StringIO()
        assert (
            land._resolve_local_image_id(host.checkout, state_dir=host.state, err=errors) is None
        )
        assert "running gate instead" in errors.getvalue()
    assert host.calls("build") == 0


def test_a_toolchain_is_built_only_under_the_held_images_lock(host: Host):
    image_id = host.image("a")
    config = overflow_image.load_repository_config(host.checkout)
    with pytest.raises(TypeError, match="in_use"):
        overflow_image.build_toolchain("docker", host.checkout, config)
    for forged in (None, SimpleNamespace(require_held=lambda: None)):
        with pytest.raises(TypeError, match="LocalImages.in_use"):
            overflow_image.build_toolchain("docker", host.checkout, config, forged)
    with pytest.raises(TypeError, match="LocalImages.in_use"):
        ImagesInUse()
    assert host.calls("build") == 0
    with host.placed_images().in_use() as in_use:
        reference = overflow_image.build_toolchain("docker", host.checkout, config, in_use)
    assert reference == f"agcoord-toolchain:{image_id[:24]}"
    with pytest.raises(RuntimeError, match="already released"):
        overflow_image.build_toolchain("docker", host.checkout, config, in_use)
    assert host.calls("build") == 1


def test_nothing_is_built_when_the_images_lock_cannot_be_opened(host: Host, clock: Clock, capfd):
    host.image("a")
    host.state.mkdir(mode=0o700)
    (host.state / "overflow-images").write_text("not a directory", encoding="utf-8")
    assert cli.main(host.prepare_arguments()) == 125
    line = incident(capfd.readouterr().err)
    assert "step wait failed" in line and "images.lock" in line
    assert host.calls("build") == 0


def test_the_first_preparation_creates_a_private_state_directory(host: Host):
    host.image("a")
    host.prepared()
    assert stat.S_IMODE(host.state.stat().st_mode) == 0o700
