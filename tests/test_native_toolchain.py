"""The toolchain that compiles the native broker is a declared, content-addressed build input."""

from __future__ import annotations

import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
TOOLCHAIN = ROOT / "scripts/native-toolchain"
DECLARATION = ROOT / "native/build-toolchain.json"
RELEASE = runpy.run_path(str(ROOT / "scripts/verify-release-candidate"))

pytestmark = pytest.mark.skipif(shutil.which("jq") is None, reason="jq is unavailable")

# A stand-in for the container tool. It records every invocation and answers as a builder image
# with the configured toolchain would: the description probe prints four version lines, and
# "cargo build" leaves a broker that reports the build identity it was given.
FAKE_DOCKER = r'''
import json, os, sys
from pathlib import Path

here = Path(__file__).resolve().parent
state = json.loads((here / "docker.json").read_text())
arguments = sys.argv[1:]
with (here / "docker.log").open("a") as log:
    log.write(json.dumps(arguments) + "\n")

def save():
    (here / "docker.json").write_text(json.dumps(state))

if arguments[:2] == ["image", "inspect"]:
    sys.exit(0 if arguments[2] in state["present"] else 1)
if arguments[0] == "pull":
    if state["pull_failures"] > 0:
        state["pull_failures"] -= 1
        save()
        print("registry unavailable", file=sys.stderr)
        sys.exit(1)
    state["present"].append(arguments[1])
    save()
    sys.exit(0)
if arguments[0] != "run":
    sys.exit(64)
image = next(index for index, value in enumerate(arguments) if "@sha256:" in value)
if arguments[image] not in state["present"]:
    print("image is absent", file=sys.stderr)
    sys.exit(125)
options, command = arguments[1:image], arguments[image + 1:]
if command[0] == "sh":
    print(state["c_compiler_version"])
    print(state["musl_version"])
    print("rustc 1.94.1 (0000000 2026-01-01)")
    print("cargo 1.94.1 (0000000 2026-01-01)")
elif command[:2] == ["cargo", "build"]:
    values = [options[index + 1] for index, value in enumerate(options) if value == "--volume"]
    target = next(value.split(":")[0] for value in values if value.endswith(":/target"))
    variables = dict(
        options[index + 1].split("=", 1)
        for index, value in enumerate(options)
        if value == "--env" and "=" in options[index + 1]
    )
    identity = {
        "build": variables["AGCOORD_BUILD_ID"],
        "target": "x86_64-unknown-linux-musl",
        "protocol": 5,
        "implementation": "rust-native",
    }
    broker = Path(target) / "x86_64-unknown-linux-musl/release/agcoord-broker"
    broker.parent.mkdir(parents=True)
    broker.write_text("#!/bin/sh\nprintf '%s\\n' '" + json.dumps(identity) + "'\n")
    broker.chmod(0o755)
    image_identity = {
        "name": "agcoord-image",
        "build": variables["AGCOORD_BUILD_ID"],
        "target": "x86_64-unknown-linux-musl",
        "implementation": "rust-native",
    }
    image = Path(target) / "x86_64-unknown-linux-musl/release/agcoord-image"
    image.write_text("#!/bin/sh\nprintf '%s\\n' '" + json.dumps(image_identity) + "'\n")
    image.chmod(0o755)
'''


def _declaration() -> dict[str, str]:
    return json.loads(DECLARATION.read_text(encoding="utf-8"))


def _declared() -> dict[str, str]:
    declaration = _declaration()
    return {
        "builder_image": declaration["builder_image"],
        "c_compiler_version": declaration["c_compiler_version"],
        "musl_version": declaration["musl_version"],
    }


class Builder:
    """A machine whose container tool is the stand-in above."""

    def __init__(self, directory: Path, **state: object) -> None:
        self.directory = directory
        directory.mkdir()
        (directory / "fake_docker.py").write_text(FAKE_DOCKER)
        docker = directory / "docker"
        docker.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{directory}/fake_docker.py" "$@"\n')
        docker.chmod(0o755)
        declared = _declared()
        (directory / "docker.json").write_text(
            json.dumps(
                {
                    "present": [declared["builder_image"]],
                    "pull_failures": 0,
                    "c_compiler_version": declared["c_compiler_version"],
                    "musl_version": declared["musl_version"],
                    **state,
                }
            )
        )
        self.environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("AGCOORD_NATIVE_BUILDER_") and key != "SOURCE_DATE_EPOCH"
        }
        self.environment["PATH"] = f"{directory}:{self.environment['PATH']}"
        self.environment["AGCOORD_NATIVE_BUILDER_PULL_RETRY_DELAY"] = "0"

    def run(self, *command: str, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            list(command),
            cwd=ROOT,
            env=self.environment,
            input=stdin,
            text=True,
            capture_output=True,
            check=False,
        )

    def toolchain(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return self.run(str(TOOLCHAIN), *arguments)

    def calls(self, verb: str) -> list[list[str]]:
        log = self.directory / "docker.log"
        if not log.exists():
            return []
        calls = [json.loads(line) for line in log.read_text().splitlines()]
        return [call for call in calls if call[0] == verb]


def _check(stdin: str | None = None, path: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(TOOLCHAIN), "check", "-" if path is None else str(path)],
        input=stdin,
        text=True,
        capture_output=True,
        check=False,
    )


def _host_musl_compiler(directory: Path, *, version_line: str) -> Path:
    """A host musl-gcc that records being used, as an Ubuntu point update would leave it."""
    directory.mkdir()
    for name in ("musl-gcc", "x86_64-linux-musl-gcc"):
        compiler = directory / name
        compiler.write_text(
            "#!/bin/sh\n"
            f'printf used >"{directory}/used"\n'
            f"printf '%s\\n' '{version_line}'\n"
            f"printf 'Reading specs from {directory}/musl-gcc.specs\\n' >&2\n"
        )
        compiler.chmod(0o755)
    return directory


def test_a_host_compiler_point_update_neither_refuses_nor_enters_the_build(tmp_path: Path):
    # An ordinary package upgrade moved a maintainer host's compiler one point release past the
    # declared one, and the build refused that host. The build now takes its compiler from the
    # declared image, so the host's compiler is never consulted.
    builder = Builder(tmp_path / "builder")
    host = _host_musl_compiler(
        tmp_path / "host",
        version_line="x86_64-linux-gnu-gcc (Ubuntu 13.3.0-6ubuntu2~24.04.2) 13.3.0",
    )
    builder.environment["PATH"] = f"{host}:{builder.environment['PATH']}"
    builder.environment["CARGO_TARGET_DIR"] = str(tmp_path / "target")

    completed = builder.run(str(ROOT / "scripts/build-native-broker"), str(tmp_path / "dist"))

    assert completed.returncode == 0, completed.stderr
    assert not (host / "used").exists()
    name = "agcoord-broker-x86_64-unknown-linux-musl"
    provenance = tmp_path / "dist" / f"{name}.provenance.json"
    assert {
        key: value
        for key, value in json.loads(provenance.read_text()).items()
        if key in _declared()
    } == _declared()
    assert _check(path=provenance).returncode == 0
    RELEASE["_declared_c_toolchain"](provenance)


def test_the_broker_is_compiled_without_network_in_the_image_the_declaration_names(tmp_path: Path):
    builder = Builder(tmp_path / "builder")
    builder.environment["CARGO_TARGET_DIR"] = str(tmp_path / "target")

    completed = builder.run(str(ROOT / "scripts/build-native-broker"), str(tmp_path / "dist"))

    assert completed.returncode == 0, completed.stderr
    runs = builder.calls("run")
    image = _declared()["builder_image"]
    assert all(image in call for call in runs)
    (compile_call,) = [call for call in runs if call[call.index(image) + 1 :][:2] == ["cargo", "build"]]
    options = compile_call[: compile_call.index(image)]
    assert options[options.index("--network") + 1] == "none"
    assert f"{ROOT}:/usr/src/agcoord:ro" in options
    assert builder.calls("pull") == []


def test_describe_reports_the_toolchain_the_declared_builder_image_carries(tmp_path: Path):
    builder = Builder(
        tmp_path / "builder", c_compiler_version="gcc (Test 1.0) 1.0", musl_version="9.9.9"
    )

    completed = builder.toolchain("describe")

    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout) == {
        "builder_image": _declared()["builder_image"],
        "c_compiler_version": "gcc (Test 1.0) 1.0",
        "musl_version": "9.9.9",
        "rustc": "rustc 1.94.1 (0000000 2026-01-01)",
        "cargo": "cargo 1.94.1 (0000000 2026-01-01)",
    }


def test_an_absent_builder_image_is_pulled_by_its_declared_digest(tmp_path: Path):
    builder = Builder(tmp_path / "builder", present=[])

    completed = builder.toolchain("describe")

    assert completed.returncode == 0, completed.stderr
    assert builder.calls("pull") == [["pull", _declared()["builder_image"]]]


def test_a_mirror_serves_the_declared_digest_from_another_repository(tmp_path: Path):
    builder = Builder(tmp_path / "builder", present=[])
    builder.environment["AGCOORD_NATIVE_BUILDER_MIRROR"] = "mirror.example/library/rust"
    digest = _declared()["builder_image"].split("@")[1]

    completed = builder.toolchain("describe")

    assert completed.returncode == 0, completed.stderr
    mirrored = f"mirror.example/library/rust@{digest}"
    assert builder.calls("pull") == [["pull", mirrored]]
    assert all(mirrored in call for call in builder.calls("run"))
    # The record names the declared image: the digest, not the registry, identifies the bytes.
    assert json.loads(completed.stdout)["builder_image"] == _declared()["builder_image"]


def test_a_failed_pull_is_retried(tmp_path: Path):
    builder = Builder(tmp_path / "builder", present=[], pull_failures=2)

    completed = builder.toolchain("describe")

    assert completed.returncode == 0, completed.stderr
    assert len(builder.calls("pull")) == 3


def test_a_registry_that_stays_unavailable_ends_the_build_and_names_the_mirror_setting(
    tmp_path: Path,
):
    builder = Builder(tmp_path / "builder", present=[], pull_failures=99)
    builder.environment["AGCOORD_NATIVE_BUILDER_PULL_ATTEMPTS"] = "2"
    builder.environment["CARGO_TARGET_DIR"] = str(tmp_path / "target")

    completed = builder.run(str(ROOT / "scripts/build-native-broker"), str(tmp_path / "dist"))

    assert completed.returncode != 0
    assert "after 2 attempts" in completed.stderr
    assert "AGCOORD_NATIVE_BUILDER_MIRROR" in completed.stderr
    assert len(builder.calls("pull")) == 2
    assert builder.calls("run") == []
    assert not (tmp_path / "dist").exists()


def test_build_refuses_an_image_that_does_not_carry_the_declared_toolchain_before_compiling(
    tmp_path: Path,
):
    builder = Builder(
        tmp_path / "builder", c_compiler_version="gcc (Alpine 99.0.0) 99.0.0", musl_version="1.2.5"
    )
    builder.environment["CARGO_TARGET_DIR"] = str(tmp_path / "target")

    completed = builder.run(str(ROOT / "scripts/build-native-broker"), str(tmp_path / "dist"))

    assert completed.returncode == 2, completed.stderr
    assert "declared in native/build-toolchain.json" in completed.stderr
    assert not (tmp_path / "dist").exists()
    assert not any("cargo" in call for call in builder.calls("run"))


def test_check_accepts_exactly_the_declared_toolchain():
    completed = _check(stdin=json.dumps(_declared()))

    assert completed.returncode == 0, completed.stderr


def test_check_refuses_the_runner_image_toolchain_that_changed_the_tagged_broker():
    # The v0.7.4 tag workflow ran on a newer runner image whose compiler and musl differed from
    # the pull-request build of the same source, and produced different broker bytes.
    drifted = {
        **_declared(),
        "c_compiler_version": "x86_64-linux-gnu-gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0",
        "musl_version": "0.0.0",
    }

    completed = _check(stdin=json.dumps(drifted))

    assert completed.returncode == 1
    assert "c_compiler_version: declared" in completed.stderr
    assert "musl_version: declared" in completed.stderr


def test_check_refuses_a_broker_built_outside_the_declared_image(tmp_path: Path):
    # Equal version strings do not make a host compiler the declared one.
    provenance = tmp_path / "agcoord-broker.provenance.json"
    recorded = _declared()
    del recorded["builder_image"]
    provenance.write_text(json.dumps(recorded))

    completed = _check(path=provenance)

    assert completed.returncode == 1
    assert "builder_image: declared" in completed.stderr


def test_check_refuses_provenance_that_does_not_record_the_musl_version(tmp_path: Path):
    provenance = tmp_path / "agcoord-broker.provenance.json"
    recorded = _declared()
    del recorded["musl_version"]
    provenance.write_text(json.dumps(recorded))

    completed = _check(path=provenance)

    assert completed.returncode == 1
    assert "musl_version: declared" in completed.stderr


def test_release_verifier_refuses_a_broker_built_with_an_undeclared_toolchain(tmp_path: Path):
    provenance = tmp_path / "agcoord-broker.provenance.json"
    provenance.write_text(json.dumps({**_declared(), "musl_version": "0.0.0"}))

    with pytest.raises(RELEASE["CandidateError"], match="native/build-toolchain.json"):
        RELEASE["_declared_c_toolchain"](provenance)

    provenance.write_text(json.dumps(_declared()))
    RELEASE["_declared_c_toolchain"](provenance)


def test_the_toolchain_declaration_is_part_of_the_native_source_identity(tmp_path: Path):
    copy = tmp_path / "source"
    for relative in (
        "Cargo.lock",
        "Cargo.toml",
        "LICENSE",
        "rust-toolchain.toml",
        "native/BWRAP_LICENSE",
        "native/THIRD_PARTY_LICENSES.tsv",
        "native/build-toolchain.json",
        "native/bwrap-source.json",
    ):
        (copy / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / relative, copy / relative)
    shutil.copytree(ROOT / "native/agcoord-broker/src", copy / "native/agcoord-broker/src")
    shutil.copy2(ROOT / "native/agcoord-broker/Cargo.toml", copy / "native/agcoord-broker/Cargo.toml")
    shutil.copytree(ROOT / "native/patches", copy / "native/patches")
    (copy / "scripts").mkdir()
    for script in (ROOT / "scripts").glob("*native*"):
        shutil.copy2(script, copy / "scripts" / script.name)

    def source_id() -> str:
        return subprocess.run(
            [str(copy / "scripts/native-source-id")],
            text=True,
            capture_output=True,
            check=True,
        ).stdout.strip()

    before = source_id()
    declaration = json.loads((copy / "native/build-toolchain.json").read_text(encoding="utf-8"))
    declaration["builder_image"] = declaration["builder_image"][:-1] + "0"
    (copy / "native/build-toolchain.json").write_text(json.dumps(declaration))

    assert source_id() != before
