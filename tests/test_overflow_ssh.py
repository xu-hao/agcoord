"""Behavior of the SSH overflow executor against a test-owned destination.

The destination is a fake ``ssh`` that runs the remote command line in a local shell, with
a fake container tool that records every invocation.  The executor itself runs as the real
``python -m agcoord.overflow_ssh`` subprocess the broker would start.
"""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import time

import pytest

import agcoord


FAKE_SSH = """\
#!/bin/sh
# Fake ssh: skip "-o VALUE" options and the destination, then run the remote command line.
while [ "$1" = -o ]; do shift 2; done
printf '%s\\n' "$1" >>"$FAKE_STATE/destinations"
shift
if [ -e "$FAKE_STATE/ssh-fails" ]; then
    exit 255
fi
FAKE_REMOTE=1 exec sh -c "$1"
"""

FAKE_DOCKER = """\
#!{python}
import json, os, sys, time
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
argv = sys.argv[1:]
remote = os.environ.get("FAKE_REMOTE") == "1"
with open(state / "docker.log", "a", encoding="utf-8") as log:
    log.write(json.dumps({{"remote": remote, "argv": argv}}) + "\\n")
if argv[:2] == ["image", "inspect"]:
    raise SystemExit(0 if (state / "remote-has-toolchain").exists() else 1)
if argv[0] == "save":
    sys.stdout.write("TOOLCHAIN-IMAGE-BYTES")
elif argv[0] == "load":
    (state / "loaded").write_bytes(sys.stdin.buffer.read())
    (state / "remote-has-toolchain").touch()
elif argv[0] == "build" and argv[-1] == "-":
    (state / "context.tar").write_bytes(sys.stdin.buffer.read())
    deadline = time.monotonic() + 20
    while remote and (state / "build-blocks").exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    print("sha256:" + "cd" * 32)
elif argv[0] == "build":
    print("sha256:" + "ab" * 32)
elif argv[0] == "run":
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
        for name, body in (
            ("ssh", FAKE_SSH),
            ("docker", FAKE_DOCKER.format(python=sys.executable)),
        ):
            path = self.bin / name
            path.write_text(body, encoding="utf-8")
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
            "AGCOORD_RUN_ID": RUN_ID,
            "AGCOORD_OVERFLOW_POOL": "workstation",
            "AGCOORD_OVERFLOW_MAX_RUNTIME": "60",
            "AGCOORD_OVERFLOW_MAX_START_WAIT": "60",
            "AGCOORD_OVERFLOW_RESOURCES": json.dumps(RESOURCES),
            "AGCOORD_OVERFLOW_CONTRACT": json.dumps(CONTRACT),
        }
        environment.update(overrides)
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
    assert ["save", toolchain] in local
    assert destination.state.joinpath("loaded").read_bytes() == b"TOOLCHAIN-IMAGE-BYTES"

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
        'umask 0077 && exec 2>&1 && exec "$@"',
        "agcoord",
        "python",
        "-m",
        "pytest",
        "-q",
    ]
    # Nothing of the job is left on the destination.
    assert ["rm", "-f", f"agcoord-{attempt}"] in remote
    assert ["rmi", "-f", f"agcoord-run:{attempt}"] in remote


def test_a_toolchain_the_destination_already_holds_is_not_sent_again(destination: Destination):
    destination.state.joinpath("remote-has-toolchain").touch()

    completed = destination.run("true")

    assert completed.returncode == 0, completed.stderr
    assert not any(call[0] == "save" for call in destination.calls(remote=False))
    assert not destination.state.joinpath("loaded").exists()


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
    destination.wait_for_call("rmi")
    first_cleanup = [call for call in destination.calls(remote=True) if call[0] in {"rm", "rmi"}]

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
