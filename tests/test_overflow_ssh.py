"""Behavior of the SSH overflow executor against a test-owned destination.

The destination is a fake ``ssh`` that runs the remote command line in a local shell, with
a fake container tool that records every invocation.  The executor itself runs as the real
``python -m agcoord.overflow_ssh`` subprocess the broker would start.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time

import pytest

import agcoord
from agcoord.overflow_image import ExecutorError


FAKE_SSH = """\
#!@PYTHON@
# Fake ssh: skip "-o VALUE" options, note a "-R" forward, then run the remote command line
# in a local shell.  The destination shares this machine, so a forward only records where the
# destination's loopback port leads.
import os, sys
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
arguments = sys.argv[1:]
forward = None
while arguments and arguments[0] in ("-o", "-R"):
    if arguments[0] == "-R":
        forward = arguments[1]
    arguments = arguments[2:]
destination, command = arguments[0], arguments[1]
with open(state / "destinations", "a", encoding="utf-8") as log:
    log.write(destination + "\\n")
if (state / "ssh-fails").exists():
    raise SystemExit(255)
if forward is not None:
    if (state / "forward-refused").exists():
        sys.stderr.write("Warning: remote port forwarding failed for listen port 1\\n")
        raise SystemExit(255)
    os.environ["FAKE_FORWARD"] = forward
os.environ["FAKE_REMOTE"] = "1"
os.execvp("sh", ["sh", "-c", command])
"""

FAKE_DOCKER = """\
#!@PYTHON@
# Fake container tool.  Locally it saves an image whose layers a test chose; on the
# destination, which this tool also plays, it keeps a layer store and pulls an image from the
# registry the forward leads to, fetching only the layers it lacks.
import hashlib, io, json, os, ssl, sys, tarfile, time, urllib.error, urllib.request
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
argv = sys.argv[1:]
remote = os.environ.get("FAKE_REMOTE") == "1"
# Management is unavailable in this general-purpose double; dedicated helper tests
# execute the complete protocol against fake host counters and systemd commands.
if remote and '--entrypoint=/bin/busybox' in argv:
    with open(state / 'management.log', 'a') as log:
        log.write(json.dumps(argv) + '\\n')
    if (state / 'prepare-ok').exists():
        action = argv[argv.index('agcoord-memory') + 1] if 'agcoord-memory' in argv else ''
        if action == 'prepare':
            print('{"prepared":true}')
            raise SystemExit(0)
        if action == 'remove' and (state / 'run-blocks').exists():
            raise SystemExit(1)
        raise SystemExit(0)
    if 'prepare' in argv: print('{"prepared":false}')
    raise SystemExit(1)
with open(state / "docker.log", "a", encoding="utf-8") as log:
    log.write(json.dumps({"remote": remote, "argv": argv}) + "\\n")


def load(name, default):
    path = state / name
    return json.loads(path.read_text()) if path.exists() else default


def store(name, value):
    temporary = state / (name + ".tmp")
    temporary.write_text(json.dumps(value))
    temporary.replace(state / name)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def save(output, image):
    layers = load("layers.json", {})
    contents = [text.encode() for text in layers.get(image, layers.get("*", ["layer"]))]
    legacy = (state / "save-legacy").exists()
    config = json.dumps(
        {
            "architecture": "amd64",
            "os": "linux",
            "rootfs": {"type": "layers", "diff_ids": ["sha256:" + digest(c) for c in contents]},
        }
    ).encode()
    entries = {}
    if legacy:
        config_name = digest(config) + ".json"
        layer_names = [digest(c)[:16] + "/layer.tar" for c in contents]
    else:
        config_name = "blobs/sha256/" + digest(config)
        layer_names = ["blobs/sha256/" + digest(c) for c in contents]
    entries[config_name] = config
    entries.update(zip(layer_names, contents))
    manifest = [{"Config": config_name, "RepoTags": [image], "Layers": layer_names}]
    entries["manifest.json"] = json.dumps(manifest).encode()
    with tarfile.open(output, "w") as archive:
        for name, data in entries.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


# A loopback registry is insecure to every runtime: its certificate is not verified.
UNVERIFIED = ssl.create_default_context()
UNVERIFIED.check_hostname = False
UNVERIFIED.verify_mode = ssl.CERT_NONE


def fetch(url):
    # Docker's containerd image store speaks only HTTPS to a loopback registry and says so when
    # the registry answers plain HTTP; its classic image store then falls back to plain HTTP.
    try:
        with urllib.request.urlopen("https://" + url, context=UNVERIFIED) as response:
            return response.read()
    except (ssl.SSLError, urllib.error.URLError, ConnectionError) as error:
        if not (state / "classic-store").exists():
            sys.stderr.write(
                "Error response from daemon: failed to do request: tls: first record does not "
                f"look like a TLS handshake ({error})\\n"
            )
            raise SystemExit(1)
    with urllib.request.urlopen("http://" + url) as response:
        return response.read()


def pull(source):
    host, _, rest = source.partition("/")
    repository, _, tag = rest.rpartition(":")
    forward = os.environ["FAKE_FORWARD"].split(":")
    assert forward[1] == host.rpartition(":")[2], (forward, source)
    base = f"127.0.0.1:{forward[3]}/v2/{repository}/"
    (state / "pull-started").touch()
    deadline = time.monotonic() + 20
    while (state / "pull-blocks").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    if (state / "pull-refused").exists():
        sys.stderr.write("Error response from daemon: pull access denied\\n")
        raise SystemExit(1)
    failures = int((state / "pull-failures").read_text()) if (state / "pull-failures").exists() else 0
    if failures:
        (state / "pull-failures").write_text(str(failures - 1))
    manifest = json.loads(fetch(base + "manifests/" + tag))
    present = set(load("remote-layers.json", []))
    wanted = [manifest["config"]] + manifest["layers"]
    for descriptor in wanted:
        if descriptor["digest"] in present:
            continue
        data = fetch(base + "blobs/" + descriptor["digest"])
        if "sha256:" + digest(data) != descriptor["digest"] or len(data) != descriptor["size"]:
            sys.stderr.write("Error: the registry served a blob that does not match\\n")
            raise SystemExit(1)
        present.add(descriptor["digest"])
        store("remote-layers.json", sorted(present))
        if descriptor is manifest["config"]:
            continue
        with open(state / "pulled.log", "a", encoding="utf-8") as log:
            log.write(json.dumps({"digest": descriptor["digest"], "bytes": len(data)}) + "\\n")
        if failures:
            sys.stderr.write("error pulling image: connection reset by peer\\n")
            raise SystemExit(1)
    images = load("images.json", {})
    images[source] = [layer["digest"] for layer in manifest["layers"]]
    store("images.json", images)


if remote and argv[:2] == ["image", "inspect"]:
    raise SystemExit(
        0 if argv[2] in load("images.json", {}) or (state / "remote-has-toolchain").exists() else 1
    )
if remote and argv[0] == "pull":
    pull(argv[-1])
elif remote and argv[0] == "tag":
    images = load("images.json", {})
    images[argv[2]] = images[argv[1]]
    store("images.json", images)
elif remote and argv[0] == "rmi" and argv[1] != "-f":
    images = load("images.json", {})
    images.pop(argv[1], None)
    store("images.json", images)
elif remote and argv[:2] == ["rm", "-f"] and (state / "prepare-ok").exists():
    (state / "run-blocks").unlink(missing_ok=True)
elif not remote and argv[0] == "tag":
    # This machine's own images: each tag and the image it names.
    images = load("local-images.json", {})
    images[argv[2]] = argv[1]
    store("local-images.json", images)
elif not remote and argv[:2] == ["image", "ls"]:
    for tag in sorted(load("local-images.json", {})):
        print(tag)
elif not remote and argv[0] == "rmi":
    images = load("local-images.json", {})
    for tag in argv[1:]:
        images.pop(tag, None)
    store("local-images.json", images)
elif argv[0] == "save":
    save(argv[2], argv[3])
elif argv[0] == "build" and argv[-1] == "-":
    (state / "context.tar").write_bytes(sys.stdin.buffer.read())
    deadline = time.monotonic() + 20
    while remote and (state / "build-blocks").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    print("sha256:" + "cd" * 32)
elif argv[0] == "build":
    identifier = (state / "build-id").read_text() if (state / "build-id").exists() else "ab" * 32
    print("sha256:" + identifier)
elif argv[0] == "run":
    if (state / "image-path").exists():
        image = next(i for i, arg in enumerate(argv) if arg.startswith("agcoord-run:"))
        environment = {"PATH": (state / "image-path").read_text()}
        for option in argv[:image]:
            if option.startswith("--env="):
                name, value = option[6:].split("=", 1)
                environment[name] = value
        os.execve(argv[image + 1], argv[image + 1:], environment)
    (state / "run-started").touch()
    print("remote output", flush=True)
    deadline = time.monotonic() + 20
    while (state / "run-blocks").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    status = state / "run-status"
    raise SystemExit(int(status.read_text()) if status.exists() else 0)
"""

MEMORY = 2 * 1024**3
CONTRACT = {
    "jobs": {"backend": None, "kind": "generic", "mode": "admission-only", "unit": "admission-unit"},
    "cpu": {"backend": "cgroup-v2", "kind": "cpu", "mode": "required", "unit": "logical-cpu"},
    "memory": {"backend": "cgroup-v2", "kind": "memory", "mode": "required", "unit": "bytes"},
}
RESOURCES = {"jobs": 1, "cpu": 2, "memory": MEMORY}
RUN_ID = "check-0123456789ab"
#: The name of one executor's attempt at the run: the run ID and a token of its own.
ATTEMPT = re.compile(rf"{RUN_ID}-[0-9a-f]{{8}}")


class Destination:
    def __init__(self, tmp_path: Path) -> None:
        self.state = tmp_path / "state"
        self.state.mkdir()
        self.bin = tmp_path / "bin"
        self.bin.mkdir()
        # Where the executor keeps its transfer locks and the image it saves, so a test
        # never shares them with another test or with this machine's own placements.
        self.scratch = tmp_path / "scratch"
        self.scratch.mkdir()
        # The state directory the broker gives its executors, owned by the test.
        self.broker_state = tmp_path / "broker-state"
        self.broker_state.mkdir(mode=0o700)
        for name, body in (
            ("ssh", FAKE_SSH),
            ("docker", FAKE_DOCKER),
        ):
            path = self.bin / name
            path.write_text(body.replace("@PYTHON@", sys.executable), encoding="utf-8")
            path.chmod(0o755)
        # A fake SSH executes its command locally. Every host-management command
        # must therefore also be test-owned, including for ordinary cleanup probes.
        for name in ("sudo", "systemctl", "busctl", "systemd-run"):
            path = self.bin / name
            path.write_text("#!/bin/sh\nexit 1\n")
            path.chmod(0o755)
        self.repository = tmp_path / "repository"
        self.repository.mkdir()
        self._git("init", "-q", "-b", "main")
        self._git("config", "user.name", "AGCoord test")
        self._git("config", "user.email", "agcoord@example.invalid")
        (self.repository / ".agcoord").mkdir()
        (self.repository / ".agcoord" / "Dockerfile").write_text("FROM scratch\n")
        (self.repository / ".agcoord" / "overflow.json").write_text(
            json.dumps({"dockerfile": ".agcoord/Dockerfile"})
        )
        (self.repository / ".gitignore").write_text("secret.env\n")
        (self.repository / "tracked.txt").write_text("tracked\n")
        self._git("add", ".")
        self._git("commit", "-q", "-m", "initial")
        (self.repository / "untracked.txt").write_text("working state\n")
        (self.repository / "secret.env").write_text("TOKEN=never-leaves\n")

    def _git(self, *arguments: str) -> None:
        subprocess.run(["git", "-C", str(self.repository), *arguments], check=True)

    def environment(self, **overrides: str) -> dict[str, str]:
        environment = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "HOME": os.environ.get("HOME", "/"),
            # The executor subprocess must import the package under test, and reports its
            # stages to a stand-in that accepts them.
            "PYTHONPATH": os.pathsep.join(
                [
                    str(Path(__file__).resolve().parent / "stage_stand_in"),
                    str(Path(agcoord.__file__).resolve().parents[1]),
                ]
            ),
            "FAKE_STATE": str(self.state),
            "TMPDIR": str(self.scratch),
            "AGCOORD_STATE_DIR": str(self.broker_state),
            "AGCOORD_RUN_ID": RUN_ID,
            "AGCOORD_OVERFLOW_POOL": "workstation",
            "AGCOORD_OVERFLOW_MAX_RUNTIME": "60",
            "AGCOORD_OVERFLOW_MAX_START_WAIT": "60",
            "AGCOORD_OVERFLOW_RESOURCES": json.dumps(RESOURCES),
            "AGCOORD_OVERFLOW_CONTRACT": json.dumps(CONTRACT),
        }
        environment.update(overrides)
        if environment.get('AGCOORD_OVERFLOW_READING') or os.environ.get('AGCOORD_OVERFLOW_READING'):
            environment['AGCOORD_OVERFLOW_PREPARATION'] = str(self.state/'preparation')
        return environment

    def start(
        self, *command: str, options: tuple[str, ...] = (), **overrides: str
    ) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [
                sys.executable,
                "-m",
                "agcoord.overflow_ssh",
                *options,
                "--ssh-option",
                "Port=2222",
                "builder@workstation",
                "--",
                *command,
            ],
            cwd=self.repository,
            env=self.environment(**overrides),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def run(
        self, *command: str, options: tuple[str, ...] = (), **overrides: str
    ) -> subprocess.CompletedProcess[str]:
        process = self.start(*command, options=options, **overrides)
        stdout, stderr = process.communicate(timeout=30)
        return subprocess.CompletedProcess(process.args, process.returncode, stdout, stderr)

    def calls(self, *, remote: bool) -> list[list[str]]:
        path = self.state / "docker.log"
        if not path.exists():
            return []
        records = [json.loads(line) for line in path.read_text().splitlines()]
        return [record["argv"] for record in records if record["remote"] is remote]

    def wait_until(self, condition, what: str) -> None:
        deadline = time.monotonic() + 15
        while not condition():
            assert time.monotonic() < deadline, f"never saw {what}"
            time.sleep(0.02)

    def pulled(self) -> list[dict]:
        path = self.state / "pulled.log"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def wait_for_call(self, verb: str) -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if any(call[0] == verb for call in self.calls(remote=True)):
                return
            time.sleep(0.02)
        pytest.fail(f"the destination never received {verb}")


@pytest.fixture
def destination(tmp_path: Path) -> Destination:
    return Destination(tmp_path)


def test_the_command_runs_in_a_container_sized_to_the_claim(destination: Destination):
    completed = destination.run("python", "-m", "pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "remote output\n"
    assert set(destination.state.joinpath("destinations").read_text().split()) == {
        "builder@workstation"
    }
    toolchain = "agcoord-toolchain:" + ("ab" * 32)[:24]
    # The toolchain is built here from the repository's Dockerfile and sent once.
    local = destination.calls(remote=False)
    assert local[0][:2] == ["build", "-q"]
    assert local[0][-1] == str(destination.repository / ".agcoord")
    (save,) = [call for call in local if call[0] == "save"]
    assert save[:2] == ["save", "-o"] and save[-1] == toolchain
    # The destination fetches it from a registry this machine serves through the SSH
    # connection, under a loopback name it drops once the image has its own.
    remote_calls = destination.calls(remote=True)
    (pull,) = [call for call in remote_calls if call[0] == "pull"]
    assert re.fullmatch(r"127\.0\.0\.1:\d+/agcoord-transfer:image", pull[-1])
    assert ["tag", pull[-1], toolchain] in remote_calls
    assert ["rmi", pull[-1]] in remote_calls

    # The source is one copied layer on that toolchain: the working state without ignored
    # files, so a local secret never reaches the destination.
    stream = io.BytesIO(destination.state.joinpath("context.tar").read_bytes())
    with tarfile.open(fileobj=stream) as context:
        names = set(context.getnames())
        dockerfile = context.extractfile("Dockerfile").read().decode()
        assert context.extractfile("workspace/untracked.txt").read() == b"working state\n"
    assert dockerfile == f"FROM {toolchain}\nCOPY workspace /workspace\nWORKDIR /workspace\n"
    assert {"workspace/tracked.txt", "workspace/untracked.txt"} <= names
    assert "workspace/.agcoord/overflow.json" in names
    assert not any("secret.env" in name for name in names)

    remote = destination.calls(remote=True)
    (run,) = [call for call in remote if call[0] == "run"]
    # The container and its image are named after this attempt at the run: the run ID and a
    # token of the attempt's own.
    attempt = run[2].removeprefix("--name=agcoord-")
    assert ATTEMPT.fullmatch(attempt), run[2]
    assert run == [
        "run",
        "--rm",
        f"--name=agcoord-{attempt}",
        "--security-opt=no-new-privileges",
        "--cpus=2",
        f"--memory={MEMORY}",
        f"--memory-swap={MEMORY}",
        f"agcoord-run:{attempt}",
        "/bin/sh",
        "-c",
        'umask 0077 && export PYTEST_XDIST_AUTO_NUM_WORKERS="${PYTEST_XDIST_AUTO_NUM_WORKERS:-2}"'
        ' && exec 2>&1 && exec "$@"',
        "agcoord",
        "python",
        "-m",
        "pytest",
        "-q",
    ]
    # Nothing of the job is left on the destination.
    assert ["rm", "-f", f"agcoord-{attempt}"] in remote
    assert ["rmi", "-f", f"agcoord-run:{attempt}"] in remote


def test_only_the_current_toolchain_stays_on_this_machine_and_its_build_cache_is_capped(
    destination: Destination,
):
    assert destination.run("true").returncode == 0
    destination.state.joinpath("build-id").write_text("ef" * 32)

    completed = destination.run("true")

    assert completed.returncode == 0, completed.stderr
    # Once the destination holds the new toolchain, the one it superseded leaves this machine.
    local_images = json.loads(destination.state.joinpath("local-images.json").read_text())
    assert set(local_images) == {"agcoord-toolchain:" + ("ef" * 32)[:24]}
    # Each build is followed by a trim of the local build cache to the default 20 GiB.
    prunes = [call for call in destination.calls(remote=False) if call[:2] == ["builder", "prune"]]
    assert prunes == 2 * [["builder", "prune", "--force", f"--max-used-space={20 * 1024**3}"]]


def test_a_toolchain_that_never_reached_the_destination_leaves_this_machine(
    destination: Destination,
):
    assert destination.run("true").returncode == 0
    destination.state.joinpath("build-id").write_text("ef" * 32)
    destination.state.joinpath("forward-refused").touch()

    completed = destination.run("true")

    assert completed.returncode == 123, completed.stderr
    # The new toolchain is current for nothing, so only the one the destination holds stays.
    local_images = json.loads(destination.state.joinpath("local-images.json").read_text())
    assert set(local_images) == {"agcoord-toolchain:" + ("ab" * 32)[:24]}


def test_a_toolchain_the_destination_already_holds_is_not_sent_again(destination: Destination):
    destination.state.joinpath("remote-has-toolchain").touch()

    completed = destination.run("true")

    assert completed.returncode == 0, completed.stderr
    assert not any(call[0] == "save" for call in destination.calls(remote=False))
    assert not any(call[0] == "pull" for call in destination.calls(remote=True))


@pytest.mark.parametrize("executable", [True, False, None])
def test_scratch_mount_and_environment_reach_ssh(destination: Destination, executable):
    binding = {"backend": "cgroup-v2", "kind": "tmpfs", "mode": "required", "unit": "bytes"}
    if executable is not None:
        binding["exec"] = executable
    completed = destination.run(
        "true",
        options=("--env=CI", "--env=TMPDIR", "--env=TMP", "--env=TEMP"),
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "scratch": 1024}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps({**CONTRACT, "scratch": binding}),
        CI="1", TMPDIR="/host/scratch", TMP="/host/tmp", TEMP="/host/temp",
    )

    assert completed.returncode == 0, completed.stderr
    (run,) = [call for call in destination.calls(remote=True) if call[0] == "run"]
    assert f"--tmpfs=/tmp:rw,{('exec,' if executable else '')}size=1024" in run
    for name in ("TMPDIR", "TMP", "TEMP"):
        assert f"--env={name}=/tmp" in run
        assert len([arg for arg in run if arg.startswith(f"--env={name}=")]) == 1
    assert "--env=CI=1" in run


def test_a_declared_gate_environment_limits_what_the_container_receives(
    destination: Destination,
):
    options = ("--env=CI", "--env=CHECK_MODE", "--env=GATE_MODE")
    submitter = {"CI": "1", "CHECK_MODE": "strict", "GATE_MODE": "a", "GATE_ONLY_DECLARED": "x"}

    def passed(**placement: str) -> list[str]:
        completed = destination.run("true", options=options, **submitter, **placement)
        assert completed.returncode == 0, completed.stderr
        run = [call for call in destination.calls(remote=True) if call[0] == "run"][-1]
        return sorted(argument for argument in run if argument.startswith("--env="))

    # Without a declaration the pool's names decide alone.
    assert passed() == ["--env=CHECK_MODE=strict", "--env=CI=1", "--env=GATE_MODE=a"]
    # With one, a name must be both passed by the pool and declared by the repository.
    assert passed(
        AGCOORD_OVERFLOW_GATE_ENVIRONMENT='["GATE_MODE", "GATE_ONLY_DECLARED"]'
    ) == ["--env=GATE_MODE=a"]
    assert passed(AGCOORD_OVERFLOW_GATE_ENVIRONMENT="[]") == []

    refused = destination.run(
        "true", options=options, **submitter, AGCOORD_OVERFLOW_GATE_ENVIRONMENT="GATE_MODE"
    )
    assert refused.returncode != 0
    assert "AGCOORD_OVERFLOW_GATE_ENVIRONMENT is not a list of names" in refused.stderr
    assert len([call for call in destination.calls(remote=True) if call[0] == "run"]) == 3


def test_the_command_exit_status_is_the_executor_exit_status(destination: Destination):
    destination.state.joinpath("run-status").write_text("3")

    assert destination.run("false").returncode == 3


def test_an_unreachable_destination_before_start_is_reported_as_not_started(
    destination: Destination,
):
    destination.state.joinpath("ssh-fails").touch()

    completed = destination.run("true")

    assert completed.returncode == 123
    assert "SSH" in completed.stderr
    assert not any(call[0] == "run" for call in destination.calls(remote=True))


def test_a_lost_connection_after_the_container_starts_is_no_verdict(
    destination: Destination,
):
    destination.state.joinpath("run-status").write_text("255")

    completed = destination.run("true")

    assert completed.returncode == 125
    assert "SSH connection failed" in completed.stderr
    assert any(call[0] == "run" for call in destination.calls(remote=True))


def test_a_required_claim_a_container_cannot_enforce_is_refused_before_anything_runs(
    destination: Destination,
):
    contract = dict(CONTRACT)
    contract["disk"] = {
        "backend": "project-quota",
        "kind": "storage",
        "mode": "required",
        "unit": "bytes",
    }

    completed = destination.run(
        "true",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "disk": 1024}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract),
    )

    assert completed.returncode == 125
    assert "disk" in completed.stderr
    assert destination.calls(remote=False) == []
    assert destination.calls(remote=True) == []


def test_it_refuses_to_run_outside_a_broker_placement(destination: Destination):
    environment = destination.environment()
    del environment["AGCOORD_OVERFLOW_CONTRACT"]

    completed = subprocess.run(
        # The public spelling: the executor is a subcommand of the one agc command.
        [sys.executable, "-m", "agcoord", "overflow-ssh", "builder@workstation", "--", "true"],
        cwd=destination.repository,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 125
    assert "started by the broker" in completed.stderr
    assert destination.calls(remote=True) == []


def test_stopping_the_executor_removes_the_remote_container(destination: Destination):
    destination.state.joinpath("run-blocks").touch()
    process = destination.start("sleep", "600")
    try:
        deadline = time.monotonic() + 10
        while not destination.state.joinpath("run-started").exists():
            assert time.monotonic() < deadline, "the container never started"
            assert process.poll() is None, process.stderr.read()
            time.sleep(0.02)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        destination.wait_for_call("rm")
        remote = destination.calls(remote=True)
        (run,) = [call for call in remote if call[0] == "run"]
        assert ["rm", "-f", run[2].removeprefix("--name=")] in remote
    finally:
        # Let the fake container the stopped executor left behind finish.
        destination.state.joinpath("run-blocks").unlink()
        if process.poll() is None:
            process.kill()
        process.communicate()


def test_a_configured_build_context_is_passed_to_the_toolchain_build(destination: Destination):
    (destination.repository / ".agcoord" / "overflow.json").write_text(
        json.dumps({"dockerfile": ".agcoord/Dockerfile", "context": "."}),
        encoding="utf-8",
    )

    completed = destination.run("true")

    assert completed.returncode == 0, completed.stderr
    local = destination.calls(remote=False)
    assert local[0] == [
        "build",
        "-q",
        "-f",
        str(destination.repository / ".agcoord" / "Dockerfile"),
        str(destination.repository.resolve()),
    ]


@pytest.mark.parametrize(
    ("options", "overrides", "expect_privileged"),
    [
        ((), {}, False),
        ((), {"AGCOORD_OVERFLOW_PRIVILEGED": "0"}, False),
        ((), {"AGCOORD_OVERFLOW_PRIVILEGED": "1"}, True),
        (("--privileged",), {}, True),
        (("--privileged",), {"AGCOORD_OVERFLOW_PRIVILEGED": "0"}, True),
    ],
)
def test_privileged_placement_or_flag_adds_privileged_to_remote_container_run(
    tmp_path: Path,
    options: tuple[str, ...],
    overrides: dict[str, str],
    expect_privileged: bool,
):
    destination = Destination(tmp_path)
    completed = destination.run("true", options=options, **overrides)

    assert completed.returncode == 0, completed.stderr
    (run_call,) = [call for call in destination.calls(remote=True) if call[0] == "run"]
    image_index = run_call.index(f"agcoord-run:{run_call[2].removeprefix('--name=agcoord-')}")
    run_flags = run_call[1:image_index]
    if expect_privileged:
        assert "--privileged" in run_flags
        assert run_flags.count("--privileged") == 1
    else:
        assert "--privileged" not in run_flags


def _run_in_process(
    destination: Destination, monkeypatch: pytest.MonkeyPatch, refuse_running: int
) -> tuple[int, list[str]]:
    """Run the executor's ``main`` here with a stand-in for the broker's stage callback."""
    from agcoord import overflow_ssh

    reports: list[str] = []
    refusals = [refuse_running]

    def recorder(stage: str, say) -> bool:
        reports.append(stage)
        if stage == "running" and refusals[0] > 0:
            refusals[0] -= 1
            return False
        return True

    monkeypatch.setattr(overflow_ssh, "report_stage", recorder)
    monkeypatch.setattr(overflow_ssh, "RUNNING_REPORT_PAUSE_SECONDS", 0.0)
    monkeypatch.delenv("AGCOORD_STATE_DIR", raising=False)
    for name, value in destination.environment().items():
        monkeypatch.setenv(name, value)
    monkeypatch.chdir(destination.repository)
    handlers = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGINT)}
    wakeup = signal.set_wakeup_fd(-1)
    signal.set_wakeup_fd(wakeup)
    try:
        status = overflow_ssh.main(
            ["--ssh-option", "Port=2222", "builder@workstation", "--", "true"]
        )
    finally:
        for number, handler in handlers.items():
            signal.signal(number, handler)
        signal.set_wakeup_fd(wakeup)
    return status, reports


def test_a_running_report_is_retried_before_the_container_starts(
    destination: Destination, monkeypatch: pytest.MonkeyPatch
):
    status, reports = _run_in_process(destination, monkeypatch, refuse_running=1)

    assert status == 0
    assert reports == ["image-pushed", "running", "running"]
    assert any(call[0] == "run" for call in destination.calls(remote=True))


def test_a_running_report_never_accepted_ends_as_not_started_without_running_anything(
    destination: Destination,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    from agcoord.overflow_ssh import RUNNING_REPORT_ATTEMPTS

    status, reports = _run_in_process(
        destination, monkeypatch, refuse_running=RUNNING_REPORT_ATTEMPTS
    )

    assert status == 123
    assert reports.count("running") == RUNNING_REPORT_ATTEMPTS
    assert "the broker did not accept that the job is running" in capsys.readouterr().err
    assert not any(call[0] == "run" for call in destination.calls(remote=True))


def test_a_requeued_attempt_never_shares_a_remote_name_with_the_attempt_before_it(
    destination: Destination,
):
    # The first attempt is stopped while the destination builds its image, before anything
    # ran, so it hands its cleanup to a detached process and the broker places the job
    # again under the same run ID without waiting for that cleanup.
    destination.state.joinpath("build-blocks").touch()
    first = destination.start("true")
    try:
        destination.wait_for_call("build")
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=10) == 123
    finally:
        destination.state.joinpath("build-blocks").unlink()
        if first.poll() is None:
            first.kill()
        first.communicate()

    def cleanup() -> list[list[str]]:
        return [
            call
            for call in destination.calls(remote=True)
            if call[0] in {"rm", "rmi"} and call[1] == "-f"
        ]

    destination.wait_until(lambda: len(cleanup()) == 2, "the first attempt's cleanup")
    first_cleanup = cleanup()

    second = destination.run("true")

    assert second.returncode == 0, second.stderr
    (run,) = [call for call in destination.calls(remote=True) if call[0] == "run"]
    attempt = run[2].removeprefix("--name=agcoord-")
    # What the first attempt's cleanup removes, whenever it arrives, is never the second
    # attempt's container or image.
    assert len(first_cleanup) == 2
    assert not {name for call in first_cleanup for name in call[2:]} & {
        f"agcoord-{attempt}",
        f"agcoord-run:{attempt}",
    }


FAKE_KEY = "FAKE-KEY-CONTENTS-THAT-NEVER-LEAVE-THE-DESTINATION"


def _destination_file(destination: Destination) -> Path:
    """A file kept on the destination, which here shares the test's file system."""
    kept = destination.state.parent / "kept"
    kept.mkdir(mode=0o700)
    path = kept / "cache-key.json"
    path.write_text(FAKE_KEY, encoding="utf-8")
    path.chmod(0o644)
    return path


@pytest.mark.parametrize("remote_runtime", ["docker", "podman"])
def test_a_destination_file_is_mounted_read_only_and_named_by_its_variable(
    destination: Destination, remote_runtime: str
):
    if remote_runtime != "docker":
        tool = destination.bin / remote_runtime
        tool.write_bytes((destination.bin / "docker").read_bytes())
        tool.chmod(0o755)
    key = _destination_file(destination)
    other = key.with_name("other.pem")
    other.write_text(FAKE_KEY, encoding="utf-8")

    completed = destination.run(
        "true",
        options=(
            f"--remote-runtime={remote_runtime}",
            "--env=CI",
            f"--destination-file=CACHE_KEY_FILE={key}",
            "--destination-file",
            f"OTHER_FILE={other}",
        ),
        CI="1",
    )

    assert completed.returncode == 0, completed.stderr
    (run,) = [call for call in destination.calls(remote=True) if call[0] == "run"]
    flags = run[: run.index(f"agcoord-run:{run[2].removeprefix('--name=agcoord-')}")]
    for name, path in (("CACHE_KEY_FILE", key), ("OTHER_FILE", other)):
        assert (
            f"--mount=type=bind,source={path},target=/run/agcoord/files/{name},readonly" in flags
        )
        assert [flag for flag in flags if flag.startswith(f"--env={name}=")] == [
            f"--env={name}=/run/agcoord/files/{name}"
        ]
    assert "--env=CI=1" in flags
    # The executor delivers the file by path alone: its contents are in nothing the
    # executor printed and in no command it gave the container tool.
    assert FAKE_KEY not in completed.stdout + completed.stderr
    assert FAKE_KEY not in destination.state.joinpath("docker.log").read_text()


@pytest.mark.parametrize("problem", ["missing", "directory", "unreadable"])
def test_a_destination_file_that_cannot_be_read_ends_not_started_before_any_build(
    destination: Destination, problem: str
):
    key = _destination_file(destination)
    if problem == "missing":
        key.unlink()
    elif problem == "directory":
        key.unlink()
        key.mkdir()
    else:
        if os.geteuid() == 0:
            pytest.skip("root reads a file whatever its mode")
        key.chmod(0o000)

    completed = destination.run("true", options=(f"--destination-file=CACHE_KEY_FILE={key}",))

    assert completed.returncode == 123, completed.stderr
    assert "CACHE_KEY_FILE" in completed.stderr
    assert str(key) in completed.stderr
    assert FAKE_KEY not in completed.stdout + completed.stderr
    # Nothing was built here or on the destination, and nothing ran.
    assert destination.calls(remote=False) == []
    assert destination.calls(remote=True) == []


def test_an_unreachable_destination_cannot_confirm_a_destination_file(destination: Destination):
    key = _destination_file(destination)
    destination.state.joinpath("ssh-fails").touch()

    completed = destination.run("true", options=(f"--destination-file=CACHE_KEY_FILE={key}",))

    assert completed.returncode == 123
    assert "SSH" in completed.stderr
    assert destination.calls(remote=False) == []
    assert destination.calls(remote=True) == []


@pytest.mark.parametrize(
    ("options", "reason"),
    [
        (("--destination-file=1KEY=/srv/keys/cache.json",), "environment variable name"),
        (("--destination-file=CACHE-KEY=/srv/keys/cache.json",), "environment variable name"),
        (("--destination-file==/srv/keys/cache.json",), "environment variable name"),
        (("--destination-file=/srv/keys/cache.json",), "NAME=PATH"),
        (("--destination-file=CACHE_KEY_FILE=keys/cache.json",), "absolute"),
        (("--destination-file=CACHE_KEY_FILE=",), "absolute"),
        (
            (
                "--destination-file=CACHE_KEY_FILE=/srv/keys/cache.json",
                "--destination-file=CACHE_KEY_FILE=/srv/keys/other.json",
            ),
            "more than once",
        ),
        (
            ("--env=CACHE_KEY_FILE", "--destination-file=CACHE_KEY_FILE=/srv/keys/cache.json"),
            "also passed with --env",
        ),
        (
            ("--destination-file=CACHE_KEY_FILE=/srv/keys/cache.json", "--env=CACHE_KEY_FILE"),
            "also passed with --env",
        ),
    ],
)
def test_an_invalid_duplicate_or_colliding_destination_file_is_refused(
    destination: Destination, options: tuple[str, ...], reason: str
):
    completed = destination.run("true", options=options, CACHE_KEY_FILE="/elsewhere")

    assert completed.returncode == 2, completed.stderr
    assert "--destination-file" in completed.stderr
    assert reason in completed.stderr
    assert destination.calls(remote=False) == []
    assert destination.calls(remote=True) == []
    assert not destination.state.joinpath("destinations").exists()


def _layer(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


def _set_image(destination: Destination, identifier: str, layers: list[str]) -> str:
    """Choose the toolchain the next executor builds and the layers it is made of."""
    destination.state.joinpath("build-id").write_text(identifier * 32)
    destination.state.joinpath("layers.json").write_text(json.dumps({"*": layers}))
    return "agcoord-toolchain:" + (identifier * 32)[:24]


def test_two_placements_needing_the_same_missing_image_cause_one_transfer(
    destination: Destination,
):
    toolchain = _set_image(destination, "ab", ["b" * 4000, "a" * 3000])
    destination.state.joinpath("pull-blocks").touch()
    first = destination.start("true")
    waiting: list[str] = []
    second = None
    readers = []
    try:
        destination.wait_until(
            destination.state.joinpath("pull-started").exists, "the first placement's transfer"
        )
        second = destination.start("true")

        def read(stream) -> None:
            for line in iter(stream.readline, ""):
                waiting.append(line)

        readers = [threading.Thread(target=read, args=(second.stderr,), daemon=True)]
        readers[0].start()
        destination.wait_until(
            lambda: any("to finish sending toolchain image" in line for line in waiting),
            "the second placement waiting for the first one's transfer",
        )
    finally:
        destination.state.joinpath("pull-blocks").unlink(missing_ok=True)
    first_output = first.communicate(timeout=30)
    assert second is not None
    assert second.wait(timeout=30) == 0, "".join(waiting)
    readers[0].join(timeout=10)

    assert first.returncode == 0, first_output[1]
    # One save, one pull, and each layer fetched once, however many placements needed it.
    assert [call[0] for call in destination.calls(remote=False) if call[0] == "save"] == ["save"]
    assert [call for call in destination.calls(remote=True) if call[0] == "pull"] != []
    assert len([call for call in destination.calls(remote=True) if call[0] == "pull"]) == 1
    assert [entry["bytes"] for entry in destination.pulled()] == [4000, 3000]
    # Both placements then ran their command on the destination.
    assert len([call for call in destination.calls(remote=True) if call[0] == "run"]) == 2
    assert toolchain in destination.state.joinpath("images.json").read_text()


def test_a_toolchain_sharing_layers_with_one_the_destination_holds_sends_only_the_new_one(
    destination: Destination,
):
    base, library, application, bumped = "b" * 60000, "l" * 40000, "a" * 30000, "t" * 20000
    _set_image(destination, "ab", [base, library, application])
    first = destination.run("true")
    assert first.returncode == 0, first.stderr
    assert [entry["bytes"] for entry in destination.pulled()] == [60000, 40000, 30000]
    assert "sent 3 of 3 layers" in first.stderr

    # A dependency bump: the same base and library layers under a new top layer.
    _set_image(destination, "cd", [base, library, bumped])
    second = destination.run("true")

    assert second.returncode == 0, second.stderr
    assert destination.pulled()[3:] == [{"digest": _layer(bumped), "bytes": 20000}]
    assert "sent 1 of 3 layers (20000 bytes)" in second.stderr


def test_a_destination_that_refuses_port_forwarding_is_refused_before_the_image_is_saved(
    destination: Destination,
):
    destination.state.joinpath("forward-refused").touch()

    completed = destination.run("true")

    assert completed.returncode == 123
    assert "AllowTcpForwarding" in completed.stderr
    assert not any(call[0] == "save" for call in destination.calls(remote=False))
    assert not any(call[0] in {"build", "run"} for call in destination.calls(remote=True))


@pytest.fixture
def in_process(destination: Destination, monkeypatch: pytest.MonkeyPatch):
    """Run the executor's own methods against the fake destination, with a clock the test owns."""
    monkeypatch.setenv("PATH", f"{destination.bin}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_STATE", str(destination.state))
    monkeypatch.setattr(tempfile, "tempdir", str(destination.scratch))
    from agcoord.overflow_ssh import SshExecutor

    pauses: list[float] = []

    def executor() -> SshExecutor:
        return SshExecutor(
            destination="builder@workstation",
            ssh_options=[],
            local_tool="docker",
            remote_tool="docker",
            passed_environment=[],
            lock_directory=destination.scratch / "locks",
            sleep=pauses.append,
        )

    return executor, pauses


def _attempts() -> int:
    from agcoord.overflow_ssh import TRANSFER_ATTEMPTS

    return TRANSFER_ATTEMPTS


def test_an_interrupted_transfer_is_retried_and_what_arrived_is_kept(
    destination: Destination, in_process
):
    executor, pauses = in_process
    toolchain = _set_image(destination, "ab", ["b" * 4000, "l" * 3000, "a" * 2000])
    # The connection drops once, after the first layer arrived.
    destination.state.joinpath("pull-failures").write_text("1")

    executor().ensure_toolchain(toolchain)

    pulls = [call for call in destination.calls(remote=True) if call[0] == "pull"]
    assert len(pulls) == 2
    assert len(pauses) == 1
    # The second attempt fetched what the first had not, not the layer it already had.
    assert [entry["bytes"] for entry in destination.pulled()] == [4000, 3000, 2000]
    assert toolchain in destination.state.joinpath("images.json").read_text()


def test_a_transfer_that_keeps_failing_ends_as_a_pre_start_failure_after_its_bound(
    destination: Destination, in_process
):
    executor, pauses = in_process
    toolchain = _set_image(destination, "ab", ["b" * 4000])
    destination.state.joinpath("pull-refused").touch()

    with pytest.raises(ExecutorError) as raised:
        executor().ensure_toolchain(toolchain)

    pulls = [call for call in destination.calls(remote=True) if call[0] == "pull"]
    assert len(pulls) == _attempts()
    assert len(pauses) == _attempts() - 1
    # The incident line the pool records names the image, the bound and the destination's error.
    message = str(raised.value)
    assert toolchain in message
    assert f"after {_attempts()} attempts" in message
    assert "pull access denied" in message


def test_a_machine_that_cannot_make_the_registry_certificate_ends_as_a_pre_start_failure(
    destination: Destination, in_process, monkeypatch: pytest.MonkeyPatch
):
    executor, _ = in_process
    toolchain = _set_image(destination, "ab", ["b" * 4000])
    monkeypatch.setattr("agcoord.overflow_registry.shutil.which", lambda _name: None)

    with pytest.raises(ExecutorError, match="openssl"):
        executor().ensure_toolchain(toolchain)

    assert not any(call[0] == "pull" for call in destination.calls(remote=True))


def test_a_destination_on_the_containerd_image_store_pulls_the_toolchain(
    destination: Destination, in_process
):
    # Its daemon speaks only HTTPS to a loopback registry and never falls back to HTTP
    # (the fake destination has no `classic-store` marker), which is the default on new Docker
    # installations.
    executor, pauses = in_process
    toolchain = _set_image(destination, "ab", ["b" * 4000, "a" * 3000])

    executor().ensure_toolchain(toolchain)

    assert pauses == []
    assert [entry["bytes"] for entry in destination.pulled()] == [4000, 3000]
    assert toolchain in destination.state.joinpath("images.json").read_text()


def test_memory_declaration_needs_no_destination_or_job():
    completed = subprocess.run([sys.executable, '-m', 'agcoord.overflow_ssh', '--describe-memory'], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout) == {'memory_readings':1}


def test_measurement_preparation_refuses_before_running(destination: Destination):
    completed = destination.run('true', AGCOORD_OVERFLOW_READING=str(destination.state / 'reading'), AGCOORD_OVERFLOW_ATTEMPT='attempt')
    assert completed.returncode == 123, completed.stderr
    assert not any(call[0] == 'run' for call in destination.calls(remote=True))
    reading = json.loads((destination.state / 'preparation').read_text())
    assert reading['attempt']=='attempt' and reading['unavailable'] is True
    assert reading['reason']


def test_released_client_executor_runs_submitted_claim(destination: Destination, tmp_path):
    """Optional compatibility proof against an unmodified installed release, no network."""
    from conftest import RunningCoordinator, write_broker_config, wait_for
    executable = os.environ.get('AGCOORD_RELEASED_EXECUTOR')
    if not executable:
        pytest.skip('set AGCOORD_RELEASED_EXECUTOR to the unmodified 0.17.1 agc')
    version = subprocess.run([executable, '--version'], capture_output=True, text=True, check=True)
    assert '0.17.1' in version.stdout
    state = tmp_path / 'owner'
    root = tmp_path / 'cgroup'
    root.mkdir()
    write_broker_config(state, cgroup_root=str(root), bindings={
        'cpu':{'backend':'cgroup-v2','kind':'cpu','mode':'required','unit':'logical-cpu'},
        'memory':{'backend':'cgroup-v2','kind':'memory','mode':'required','unit':'bytes'},
    }, overflow_pools=[{
        'name':'released', 'capacities':{'jobs':1,'cpu':4,'memory':16*1024**3}, 'wait_threshold':0,
        'max_runtime':60, 'executor':[executable,'overflow-ssh','builder@workstation'],
    }])
    running = RunningCoordinator(state, capacities={'jobs':1,'cpu':1,'memory':1024**3}, options=['--cgroup-fixture',str(root)])
    client = running.start()
    environment = destination.environment()
    # Only stage reporting is doubled; imports resolve to the installed wheel.
    environment['PYTHONPATH'] = str(Path(__file__).parent / 'stage_stand_in')
    for key in list(environment):
        if key.startswith('AGCOORD_'):
            del environment[key]
    def terminal_for(run_id):
        def terminal():
            row = client.status(run_id)
            return row if row['status'] in {'passed','failed','interrupted'} else None
        return wait_for(terminal, 'executor did not finish', timeout=60)
    try:
        # Establish three measured samples through normal admissions, never database edits.
        running.stop()
        config_path = state/'config.json'
        config = json.loads(config_path.read_text())
        seed = tmp_path/'agc'
        seed.write_text(f'''#!{sys.executable}
import json, os, pathlib, sys
if '--describe-memory' in sys.argv:
    print('{{"memory_readings":1}}'); raise SystemExit(0)
limit=json.loads(os.environ['AGCOORD_OVERFLOW_RESOURCES'])['memory']
pathlib.Path(os.environ['AGCOORD_OVERFLOW_READING']).write_text(json.dumps(dict(
    attempt=os.environ['AGCOORD_OVERFLOW_ATTEMPT'], limit=limit, peak=1073741824, oom_kill=0)))
''')
        seed.chmod(0o755)
        original_executor = config['overflow_pools'][0]['executor']
        config['overflow_pools'][0]['executor'] = [str(seed),'overflow-ssh']
        config_path.write_text(json.dumps(config))
        client = running.start()
        for index in range(3):
            warmup = client.submit(['cat'], checkout=str(destination.repository),
                label='measured compatibility history', resources={'cpu':2,'memory':8*1024**3},
                environment=environment, overflow=True, runtimes=['released'])
            assert terminal_for(warmup)['status'] == 'passed'
        running.stop()
        config['overflow_pools'][0]['executor'] = original_executor
        config_path.write_text(json.dumps(config))
        client = running.start()
        request = tmp_path/'released-request.json'
        request.write_text(json.dumps(dict(state=str(state), checkout=str(destination.repository), environment=environment)))
        released = subprocess.run([str(Path(executable).with_name('python')), '-I', '-c',
            "import agcoord,json,sys; from agcoord.queue import CoordinatorClient; "
            "assert agcoord.__version__ == '0.17.1'; a=json.load(open(sys.argv[1])); "
            "c=CoordinatorClient(state_dir=a['state'],autostart=False); "
            "print(c.submit(['cat'],checkout=a['checkout'],label='released submitter and executor',"
            "resources={'cpu':2,'memory':8589934592},environment=a['environment'],overflow=True,runtimes=['released']))",
            str(request)], capture_output=True, text=True, check=True)
        run_id = released.stdout.strip()
        row = terminal_for(run_id)
        assert row['learned_resources']['memory'] == 2*1024**3
        assert row['claim_basis']['memory']['samples'] >= 3
        # Both submission serialization and execution came from the installed wheel.
        assert row['status'] == 'passed', (row, (state/'logs'/f'{run_id}.log').read_text())
        runs = [call for call in destination.calls(remote=True) if call[0] == 'run']
        assert len(runs) == 1
        assert '--cpus=2' in runs[0]
        assert '--memory=8589934592' in runs[0]
        assert row['resources']['memory'] == 8*1024**3
        print(version.stdout.strip())
        print('Released 0.17.1 submitter and executor passed with three learned samples (2 GiB recommendation), --cpus=2 --memory=8589934592; stdin-reading command completed.')
        print((state/'logs'/f'{run_id}.log').read_text())
    finally:
        running.stop()


def test_unmeasured_ssh_uses_no_management_helper(destination: Destination):
    completed = destination.run('true', options=('--remote-runtime', 'docker'))
    assert completed.returncode == 0, completed.stderr
    assert not (destination.state/'management.log').exists()


def test_stopping_a_measured_ssh_executor_stops_and_removes_the_remote_container(
    destination: Destination,
):
    destination.state.joinpath("prepare-ok").touch()
    destination.state.joinpath("run-blocks").touch()
    process = destination.start(
        "sleep",
        "600",
        AGCOORD_OVERFLOW_READING=str(destination.state / "reading.json"),
        AGCOORD_OVERFLOW_ATTEMPT="measured-cancel",
    )
    try:
        deadline = time.monotonic() + 10
        while not destination.state.joinpath("run-started").exists():
            assert time.monotonic() < deadline, "the container never started"
            assert process.poll() is None, process.stderr.read()
            time.sleep(0.02)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        destination.wait_until(
            lambda: ["rmi", "-f", "agcoord-run:measured-cancel"] in destination.calls(remote=True),
            "remote job image cleanup",
        )
        remote = destination.calls(remote=True)
        (run,) = [call for call in remote if call[0] == "run"]
        container_name = next(arg.removeprefix("--name=") for arg in run if arg.startswith("--name="))
        assert ["rm", "-f", container_name] in remote
        assert ["rmi", "-f", "agcoord-run:measured-cancel"] in remote
    finally:
        destination.state.joinpath("run-blocks").unlink(missing_ok=True)
        if process.poll() is None:
            process.kill()
        process.communicate()


def test_a_job_whose_images_lock_cannot_be_opened_stops_before_it_builds(
    destination: Destination,
):
    # A directory in the lock file's place cannot be opened for writing, not even by root.
    lock = destination.broker_state / "overflow-images" / "images.lock"
    lock.mkdir(parents=True)

    completed = destination.run("true")

    # Not started, so the job keeps its place in the queue.
    assert completed.returncode == 123, completed.stderr
    assert f"cannot hold {lock}" in completed.stderr
    log = destination.state / "docker.log"
    calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    assert [call for call in calls if json.loads(call)["argv"][0] in ("build", "run")] == []
