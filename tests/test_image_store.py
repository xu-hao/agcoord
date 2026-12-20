"""Behavioral contract for the unpacked copies of repository images: ``agc image``."""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
from types import SimpleNamespace
from typing import Iterator

import pytest

from agcoord import cli, image_store

from conftest import HANG_GUARD, caller_environment, write_broker_config

#: Stands in for Docker. ``images/KEY`` holds one image, where KEY is the first 24 digits of its
#: content ID and the tag of every reference to it; ``remote/KEY`` holds one only a pull can get.
#: A step named in ``broken`` fails and takes one line of that file with it. While ``gate`` exists,
#: an export stops halfway, says so in ``halfway``, and goes on once ``gate`` is written to.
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
build) cat "$here/images/$(sed 's/^FROM //' "$4")/id" ;;
tag) ;;
pull) mv "$here/remote/${2##*:}" "$here/images/" ;;
image) cat "$here/images/${3##*:}/inspect.json" ;;
create) printf '%.24s' "$6" >"$here/containers/$3" ;;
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


class Host:
    """One repository, the stand-in container tool, and the state directory of the store."""

    def __init__(self, root: Path) -> None:
        self.tool = root / "container-tool"
        for name in ("images", "remote", "containers"):
            (self.tool / name).mkdir(parents=True)
        (self.tool / "broken").touch()
        (self.tool / "docker").write_text(TOOL, encoding="utf-8")
        (self.tool / "docker").chmod(0o755)
        self.state = root / "state"
        self.store = self.state / "images"
        self.checkout = root / "checkout"
        (self.checkout / ".agcoord").mkdir(parents=True)
        subprocess.run(["git", "init", "-q", str(self.checkout)], check=True)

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

    def start(self, program: list[str], arguments: list[str]) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, *program, *arguments],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
            env=caller_environment(),
        )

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
            output, errors = holder.communicate(timeout=HANG_GUARD)
            assert holder.returncode == 0, output + errors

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
    yield selected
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
    write_broker_config(host.state, image_store_limit=2 * size)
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
        write_broker_config(host.state, image_store_limit=2 * size)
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
            write_broker_config(host.state, image_store_limit=limit)
        capfd.readouterr()
        assert cli.main(host.prepare_arguments()) == 125
        line = incident(capfd.readouterr().err)
        assert "step room failed on attempt 3 of 3" in line and reason in line
        assert host.copies() == [kept]
    assert (host.calls("create"), host.calls("export")) == (1, 1)


def test_an_image_larger_than_its_tool_reported_is_not_kept(host: Host, clock: Clock, capfd):
    host.image("a", size=0)
    write_broker_config(host.state, image_store_limit=4096)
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
        }
    }
    assert cli.main(text) == 0
    header, row = capsys.readouterr().out.splitlines()
    assert header.split() == ["IMAGE", "SIZE", "LAST", "USED", "IN", "USE"]
    assert row.split()[0] == image_id[:12] and "1970-01-02T00:00:00+00:00" in row
    assert row.endswith("yes")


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
