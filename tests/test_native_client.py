"""Behavioral selection and mixed-generation refusals for the native client boundary."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
from types import SimpleNamespace

import pytest

from agcoord import __version__
from agcoord.config import (
    DEFAULT_NATIVE_BROKER_PATH,
    BrokerConfigError,
    NativeBrokerConfig,
    parse_broker_config,
)
from agcoord.native_client import (
    NativeBrokerCommand,
    NativeBrokerIdentity,
    MAX_SOCKET_FRAME_BYTES,
    NativeClientError,
)
from agcoord.queue import (
    NATIVE_IMPLEMENTATION,
    NATIVE_PROTOCOL,
    CoordinatorClient,
    CoordinatorError,
)

from conftest import HANG_GUARD, native_broker_executable, write_broker_config



def _identity_executable(
    path: Path,
    *,
    version: str = __version__,
    build: str = "development",
    target: str = "x86_64-unknown-linux-gnu",
) -> Path:
    identity = json.dumps(
        {
            "name": "agcoord-broker",
            "version": version,
            "protocol": 5,
            "implementation": "rust-native",
            "build": build,
            "target": target,
            "sqlite": "3.51.1",
        },
        separators=(",", ":"),
    )
    # A client now asks the broker about the spool before it does anything else, so a stub
    # that only answers `identity` would fail selection tests for the wrong reason. This
    # answers `inspect` the way a real broker answers for a state directory with no spool.
    refusal = json.dumps(
        {
            "code": "broker-state-missing",
            "message": "coordinator database does not exist",
        },
        separators=(",", ":"),
    )
    path.write_text(
        "#!/bin/sh\n"
        "if [ \"$1\" = identity ] && [ \"$2\" = --json ]; then\n"
        f"  printf '%s\\n' '{identity}'\n"
        "  exit 0\n"
        "fi\n"
        "if [ \"$1\" = inspect ]; then\n"
        f"  printf '%s\\n' '{refusal}' >&2\n"
        "  exit 1\n"
        "fi\n"
        "exit 97\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def test_native_broker_configuration_is_strict_and_defaults_to_host_package():
    default = parse_broker_config("{}")
    assert default.native_broker == NativeBrokerConfig(
        path=DEFAULT_NATIVE_BROKER_PATH,
        allow_development=False,
        managed_service=False,
    )

    selected = parse_broker_config(
        json.dumps(
            {
                "native_broker": {
                    "path": "/opt/agcoord/agcoord-broker",
                    "allow_development": True,
                    "managed_service": True,
                }
            }
        )
    )
    assert selected.native_broker == NativeBrokerConfig(
        path="/opt/agcoord/agcoord-broker",
        allow_development=True,
        managed_service=True,
    )

    for invalid in (
        {"native_broker": {}},
        {"native_broker": {"path": "relative"}},
        {"native_broker": {"path": "/bin/true", "allow_development": 1}},
        {"native_broker": {"path": "/bin/true", "managed_service": 1}},
        {"native_broker": {"path": "/bin/true", "fallback": "python"}},
    ):
        with pytest.raises(BrokerConfigError, match="native_broker"):
            parse_broker_config(json.dumps(invalid))

    assert parse_broker_config(json.dumps({})).land_gate_reuse_max_age is None
    assert parse_broker_config(
        json.dumps({"land_gate_reuse_max_age": 0})
    ).land_gate_reuse_max_age == 0
    for invalid in (-1, "3600", True, float("inf")):
        with pytest.raises(BrokerConfigError, match="land_gate_reuse_max_age"):
            parse_broker_config(json.dumps({"land_gate_reuse_max_age": invalid}))

    assert parse_broker_config(json.dumps({})).stop_grace is None
    assert parse_broker_config(json.dumps({"stop_grace": 0})).stop_grace == 0
    assert parse_broker_config(json.dumps({"stop_grace": 900})).stop_grace == 900
    for invalid in (-1, "600", True, float("inf")):
        with pytest.raises(BrokerConfigError, match="stop_grace"):
            parse_broker_config(json.dumps({"stop_grace": invalid}))

    assert parse_broker_config(json.dumps({})).preempt_after is None
    assert parse_broker_config(json.dumps({"preempt_after": 0})).preempt_after == 0
    assert parse_broker_config(json.dumps({"preempt_after": 300})).preempt_after == 300
    for invalid in (-1, "300", True, float("inf")):
        with pytest.raises(BrokerConfigError, match="preempt_after"):
            parse_broker_config(json.dumps({"preempt_after": invalid}))

    assert parse_broker_config(json.dumps({})).reserve_after is None
    assert parse_broker_config(json.dumps({"reserve_after": 0})).reserve_after == 0
    assert parse_broker_config(json.dumps({"reserve_after": 900})).reserve_after == 900
    for invalid in (-1, "900", True, float("inf")):
        with pytest.raises(BrokerConfigError, match="reserve_after"):
            parse_broker_config(json.dumps({"reserve_after": invalid}))

    assert parse_broker_config(json.dumps({})).max_runtime == {}
    limits = {"run": 1, "gate": 2_147_483_647}
    assert parse_broker_config(json.dumps({"max_runtime": limits})).max_runtime == limits
    for invalid in (
        3600, [1], {"land": 1}, {"run": 0}, {"run": -1}, {"gate": 1.5}, {"gate": "1h"},
        {"run": True}, {"run": None}, {"gate": 2_147_483_648},
    ):
        with pytest.raises(BrokerConfigError, match="max_runtime"):
            parse_broker_config(json.dumps({"max_runtime": invalid}))

    with pytest.raises(BrokerConfigError, match="gate_path"):
        parse_broker_config(json.dumps({"gate_path": "/bin"}))

    assert parse_broker_config(json.dumps({})).land_max_batch_size == 8
    assert parse_broker_config(json.dumps({"land_max_batch_size": None})).land_max_batch_size is None
    assert parse_broker_config(json.dumps({"land_max_batch_size": 1})).land_max_batch_size == 1
    assert parse_broker_config(json.dumps({"land_max_batch_size": 8})).land_max_batch_size == 8
    assert parse_broker_config(json.dumps({"land_max_batch_size": 2048})).land_max_batch_size == 2048
    assert (
        parse_broker_config(json.dumps({"land_max_batch_size": (1 << 63) - 1})).land_max_batch_size
        == (1 << 63) - 1
    )
    for invalid in (0, -2, 1 << 63, 2.5, "8", "unlimited", True, False):
        with pytest.raises(BrokerConfigError, match="land_max_batch_size"):
            parse_broker_config(json.dumps({"land_max_batch_size": invalid}))


def test_explicit_development_selection_rejects_mutable_symlinked_and_wrong_target_binaries(
    tmp_path: Path,
):
    executable = _identity_executable(tmp_path / "broker")
    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=True)
    )
    assert selected.path == executable
    assert selected.identity.build == "development"

    executable.chmod(0o775)
    with pytest.raises(NativeClientError, match="group- or world-writable"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(executable), allow_development=True)
        )
    executable.chmod(0o755)

    symlink = tmp_path / "broker-link"
    symlink.symlink_to(executable)
    with pytest.raises(NativeClientError, match="symlink"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(symlink), allow_development=True)
        )

    wrong_target = _identity_executable(
        tmp_path / "wrong-target",
        target="aarch64-unknown-linux-gnu",
    )
    with pytest.raises(NativeClientError, match="target is unsupported"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(wrong_target), allow_development=True)
        )

    wrong_version = _identity_executable(tmp_path / "wrong-version", version="99.0.0")
    with pytest.raises(NativeClientError, match="version is unsupported"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(wrong_version), allow_development=True)
        )


def test_selection_admits_this_release_line_and_refuses_the_previous_one(tmp_path: Path):
    # The client and broker ship at the same version, so the line the client admits is its own
    # major.minor, whatever that is: a release that moves the version moves the line with it.
    # Every patch level of the line is admitted, older and newer than the client's own, so a
    # patch release's client and broker each work with the other's previous patch.
    # That holds for each released patch below the client's own, not only the first.
    major, minor, patch = (int(part) for part in __version__.split("."))
    released = [f"{major}.{minor}.{older}" for older in range(patch + 1)]
    assert __version__ in released
    for version in (*released, f"{major}.{minor}.{patch + 1}", f"{major}.{minor}.99"):
        current = _identity_executable(tmp_path / f"current-{version}", version=version)
        selected = NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(current), allow_development=True)
        )
        assert selected.identity.version == version

    other_lines = [f"{major}.{minor + 1}.0", f"{major + 1}.{minor}.0"]
    if minor > 0:
        other_lines.append(f"{major}.{minor - 1}.9")
    for version in other_lines:
        other = _identity_executable(tmp_path / f"other-{version}", version=version)
        with pytest.raises(NativeClientError, match="version is unsupported"):
            NativeBrokerCommand.select(
                NativeBrokerConfig(path=str(other), allow_development=True)
            )


def test_host_maintenance_selection_admits_the_outgoing_broker_line(tmp_path: Path):
    outgoing = _identity_executable(tmp_path / "outgoing", version="0.5.2")
    config = NativeBrokerConfig(path=str(outgoing), allow_development=True)

    with pytest.raises(NativeClientError, match="version is unsupported"):
        NativeBrokerCommand.select(config)

    maintenance = NativeBrokerCommand.select_for_host_maintenance(config)
    assert maintenance.identity.version == "0.5.2"
    assert maintenance.identity.protocol == NATIVE_PROTOCOL
    assert maintenance.identity.implementation == NATIVE_IMPLEMENTATION


def test_host_maintenance_selection_keeps_every_other_trust_boundary(tmp_path: Path):
    wrong_target = _identity_executable(
        tmp_path / "wrong-target",
        version="0.3.2",
        target="aarch64-unknown-linux-gnu",
    )
    with pytest.raises(NativeClientError, match="target is unsupported"):
        NativeBrokerCommand.select_for_host_maintenance(
            NativeBrokerConfig(path=str(wrong_target), allow_development=True)
        )

    unversioned = _identity_executable(tmp_path / "unversioned", version="not-a-version")
    with pytest.raises(NativeClientError, match="version is unsupported"):
        NativeBrokerCommand.select_for_host_maintenance(
            NativeBrokerConfig(path=str(unversioned), allow_development=True)
        )

    development = _identity_executable(tmp_path / "development", version="0.3.2")
    with pytest.raises(
        NativeClientError,
        match="released with|carries no native-host pin|development build",
    ):
        NativeBrokerCommand.select_for_host_maintenance(
            NativeBrokerConfig(path=str(development), allow_development=False)
        )

def test_release_policy_rejects_a_user_owned_development_binary(tmp_path: Path):
    executable = _identity_executable(tmp_path / "broker")
    with pytest.raises(
        NativeClientError,
        match="released with|carries no native-host pin|development build",
    ):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(executable), allow_development=False)
        )


def _release_executable(path: Path, *, marker: Path | None = None) -> Path:
    """A user-owned fake that reports a release identity and records every execution."""
    identity = json.dumps(
        {
            "name": "agcoord-broker",
            "version": __version__,
            "protocol": 5,
            "implementation": "rust-native",
            "build": "sha256:" + "b" * 64,
            "target": "x86_64-unknown-linux-musl",
            "sqlite": "3.51.1",
        },
        separators=(",", ":"),
    )
    record = f": > '{marker}'\n" if marker is not None else ""
    path.write_text(
        "#!/bin/sh\n"
        f"{record}"
        "if [ \"$1\" = identity ] && [ \"$2\" = --json ]; then\n"
        f"  printf '%s\\n' '{identity}'\n"
        "  exit 0\n"
        "fi\n"
        "exit 97\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def _pin(monkeypatch, tmp_path: Path, digest: str | None, *, version: str = __version__) -> None:
    from agcoord import native_host

    pin = tmp_path / "native_host_pin.json"
    pin.write_text(
        json.dumps({"format": 1, "version": version, "broker_sha256": digest}),
        encoding="utf-8",
    )
    monkeypatch.setattr(native_host, "PIN_PATH", pin)


def test_user_owned_release_broker_is_selected_when_it_matches_the_client_pin(
    monkeypatch,
    tmp_path: Path,
):
    executable = _release_executable(tmp_path / "agcoord-broker")
    _pin(monkeypatch, tmp_path, hashlib.sha256(executable.read_bytes()).hexdigest())

    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=False)
    )

    assert selected.path == executable
    assert selected.identity.build.startswith("sha256:")
    assert selected.identity.version == __version__


def test_user_owned_broker_that_differs_from_the_pin_is_refused_before_it_runs(
    monkeypatch,
    tmp_path: Path,
):
    marker = tmp_path / "executed"
    executable = _release_executable(tmp_path / "agcoord-broker", marker=marker)
    _pin(monkeypatch, tmp_path, "c" * 64)

    with pytest.raises(NativeClientError) as refused:
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(executable), allow_development=False)
        )

    assert refused.value.code == "native-broker-pin-mismatch"
    message = str(refused.value)
    assert f"{executable} is not the broker this agc {__version__} client was released with" in message
    assert "pinned " + "c" * 64 in message
    assert "agc host install --user" in message
    assert "allow_development" in message
    assert not marker.exists()


def test_user_owned_release_broker_needs_a_pinned_client(monkeypatch, tmp_path: Path):
    marker = tmp_path / "executed"
    executable = _release_executable(tmp_path / "agcoord-broker", marker=marker)
    _pin(monkeypatch, tmp_path, "c" * 64, version="0.0.0")

    with pytest.raises(NativeClientError) as refused:
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(executable), allow_development=False)
        )

    assert refused.value.code == "native-broker-unpinned-client"
    assert "carries no native-host pin" in str(refused.value)
    assert "allow_development" in str(refused.value)
    assert not marker.exists()


def test_a_pinned_user_owned_file_still_passes_every_other_check(monkeypatch, tmp_path: Path):
    executable = _release_executable(tmp_path / "agcoord-broker")
    _pin(monkeypatch, tmp_path, hashlib.sha256(executable.read_bytes()).hexdigest())

    executable.chmod(0o775)
    with pytest.raises(NativeClientError, match="group- or world-writable"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(executable), allow_development=False)
        )
    executable.chmod(0o755)

    symlink = tmp_path / "broker-link"
    symlink.symlink_to(executable)
    with pytest.raises(NativeClientError, match="symlink"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(path=str(symlink), allow_development=False)
        )


def _mock_admitted_release(
    monkeypatch: pytest.MonkeyPatch,
    *,
    executable: Path | None = None,
    proc_overrides: dict[Path, str] | None = None,
    callback_stdout: bytes | None = None,
    callback_returncode: int = 0,
    callback_stderr: bytes = b"",
) -> tuple[NativeBrokerConfig, list[list[str]]]:
    selected = Path(DEFAULT_NATIVE_BROKER_PATH) if executable is None else executable
    details = SimpleNamespace(st_mode=stat.S_IFREG | 0o755, st_uid=65534)
    identity = json.dumps(
        {
            "name": "agcoord-broker",
            "version": __version__,
            "protocol": 5,
            "implementation": "rust-native",
            "build": f"sha256:{'a' * 64}",
            "target": "x86_64-unknown-linux-musl",
            "sqlite": "3.53.2",
        },
        separators=(",", ":"),
    ).encode()
    callback = callback_stdout
    if callback is None:
        callback = json.dumps(
            {
                "ready": True,
                "profile": "agcoord-broker-client",
                "user_namespace_denied": True,
            },
            separators=(",", ":"),
        ).encode()
    proc = {
        Path("/proc/self/uid_map"): "1000 1000 1\n",
        Path("/proc/self/gid_map"): "1000 1000 1\n",
        Path("/proc/self/setgroups"): "deny\n",
        Path("/proc/sys/kernel/overflowuid"): "65534\n",
    }
    proc.update(proc_overrides or {})
    calls: list[list[str]] = []

    monkeypatch.setattr(Path, "lstat", lambda _path: details)
    monkeypatch.setattr(Path, "read_text", lambda path, **_kwargs: proc[path])
    monkeypatch.setattr("agcoord.native_client.os.access", lambda *_args: True)
    monkeypatch.setattr("agcoord.native_client.os.geteuid", lambda: 1000)
    monkeypatch.setattr("agcoord.native_client.os.getegid", lambda: 1000)

    def fake_run(arguments, **_kwargs):
        calls.append(list(arguments))
        if arguments == [str(selected), "identity", "--json"]:
            return subprocess.CompletedProcess(arguments, 0, identity, b"")
        if arguments == [str(selected), "host-client-preflight"]:
            return subprocess.CompletedProcess(
                arguments,
                callback_returncode,
                callback,
                callback_stderr,
            )
        raise AssertionError(f"unexpected native command: {arguments!r}")

    monkeypatch.setattr("agcoord.native_client.subprocess.run", fake_run)
    return (
        NativeBrokerConfig(
            path=str(selected),
            allow_development=False,
            managed_service=True,
        ),
        calls,
    )


def test_admitted_callback_attests_the_fixed_release_when_host_root_is_unmapped(
    monkeypatch: pytest.MonkeyPatch,
):
    executable = Path(DEFAULT_NATIVE_BROKER_PATH)
    configured, calls = _mock_admitted_release(monkeypatch)

    with pytest.raises(NativeClientError, match="owned by root"):
        NativeBrokerCommand.select(configured)

    selected = NativeBrokerCommand.select_for_admitted_callback(configured)
    assert selected.path == executable
    assert selected.identity.build == f"sha256:{'a' * 64}"
    assert calls == [
        [str(executable), "host-client-preflight"],
        [str(executable), "identity", "--json"],
    ]


def test_admitted_callback_never_trusts_an_arbitrary_overflow_owned_path(
    monkeypatch: pytest.MonkeyPatch,
):
    configured, calls = _mock_admitted_release(
        monkeypatch,
        executable=Path("/opt/agcoord/untrusted-broker"),
    )

    with pytest.raises(NativeClientError, match="owned by root"):
        NativeBrokerCommand.select_for_admitted_callback(configured)
    assert calls == []


@pytest.mark.parametrize(
    ("proc_path", "value"),
    [
        (Path("/proc/self/uid_map"), "1000 0 1\n"),
        (Path("/proc/self/gid_map"), "1000 0 1\n"),
        (Path("/proc/self/setgroups"), "allow\n"),
        (Path("/proc/sys/kernel/overflowuid"), "65533\n"),
    ],
)
def test_admitted_callback_rejects_every_inexact_namespace_marker(
    monkeypatch: pytest.MonkeyPatch,
    proc_path: Path,
    value: str,
):
    configured, calls = _mock_admitted_release(
        monkeypatch,
        proc_overrides={proc_path: value},
    )

    with pytest.raises(NativeClientError, match="owned by root"):
        NativeBrokerCommand.select_for_admitted_callback(configured)
    assert calls == []


@pytest.mark.parametrize(
    ("returncode", "stdout", "stderr", "message"),
    [
        (0, b'{"ready":true}', b"", "incompatible JSON shape"),
        (
            1,
            b"",
            b'{"code":"host-client-profile-mismatch","message":"wrong profile"}\n',
            "was refused.*host-client-profile-mismatch",
        ),
    ],
)
def test_admitted_callback_fails_closed_when_native_attestation_is_not_exact(
    monkeypatch: pytest.MonkeyPatch,
    returncode: int,
    stdout: bytes,
    stderr: bytes,
    message: str,
):
    configured, calls = _mock_admitted_release(
        monkeypatch,
        callback_stdout=stdout,
        callback_returncode=returncode,
        callback_stderr=stderr,
    )

    with pytest.raises(NativeClientError, match=message):
        NativeBrokerCommand.select_for_admitted_callback(configured)
    assert calls == [
        [DEFAULT_NATIVE_BROKER_PATH, "host-client-preflight"],
    ]


@pytest.fixture
def managed_host_callback_boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Exercise managed-host selection with a test-owned executable and broker peer."""
    executable = _release_executable(tmp_path / "agcoord-broker")
    real_lstat = Path.lstat

    def root_owned_executable_lstat(path: Path):
        details = real_lstat(path)
        if path != executable:
            return details
        fields = list(details)
        fields[4] = 0  # st_uid; retain the executable's real file type and mode.
        return os.stat_result(fields)

    monkeypatch.setattr(Path, "lstat", root_owned_executable_lstat)

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "native_broker": {
                    "path": str(executable),
                    "allow_development": False,
                    "managed_service": True,
                }
            }
        ),
        encoding="utf-8",
    )
    run_id = "check-placed"
    identity = NativeBrokerIdentity(
        name="agcoord-broker",
        version=__version__,
        protocol=NATIVE_PROTOCOL,
        implementation=NATIVE_IMPLEMENTATION,
        build=f"sha256:{'a' * 64}",
        target="x86_64-unknown-linux-musl",
        sqlite="3.53.2",
    )
    owner = {
        "phase": "serving",
        "protocol": NATIVE_PROTOCOL,
        "pid": 4100,
        "capacities": {"jobs": 1},
        "resource_bindings": {},
        "resource_capabilities": {},
        "implementation": NATIVE_IMPLEMENTATION,
        "version": identity.version,
        "build": identity.build,
    }
    calls: list[tuple[str, tuple[str, ...]]] = []

    # The selector still checks the executable's real type, mode, and access rights.
    # Only its reported UID, identity, and protocol responses stand in for a host broker.
    monkeypatch.setattr("agcoord.native_client._read_identity", lambda _path, **_kwargs: identity)

    def invoke(command_self, command, *, state_dir, arguments=()):
        assert command_self.path == executable
        assert Path(state_dir) == state_dir_path
        calls.append((command, tuple(arguments)))
        if command == "inspect":
            return {"protocol": NATIVE_PROTOCOL, "owner": owner, "maintenance": None}
        if command == "overflow-stage":
            arguments_by_name = dict(zip(arguments[::2], arguments[1::2], strict=True))
            assert arguments_by_name["--run-id"] == run_id
            assert arguments_by_name["--owner-pid"] == str(os.getpid())
            assert arguments_by_name["--owner-start-token"]
            return {
                "run_id": run_id,
                "stage": arguments_by_name["--stage"],
                "at": "2026-01-01T00:00:00Z",
            }
        raise AssertionError(f"unexpected broker command: {command}")

    state_dir_path = state_dir.resolve()
    monkeypatch.setattr(NativeBrokerCommand, "invoke", invoke)
    monkeypatch.setenv("AGCOORD_RUN_ID", run_id)
    monkeypatch.setenv("AGCOORD_STATE_DIR", str(state_dir_path))
    return state_dir_path, run_id, calls


def test_overflow_stages_use_the_managed_host_broker_selector(managed_host_callback_boundary):
    from agcoord.overflow_image import report_stage

    state_dir, _run_id, calls = managed_host_callback_boundary
    client = CoordinatorClient(state_dir=state_dir, autostart=False)
    for stage in ("image-pushed", "submitted", "scheduled", "running"):
        assert client.report_overflow_stage(stage) == "2026-01-01T00:00:00Z"

    messages: list[str] = []
    assert report_stage("running", messages.append)
    assert report_stage("submitted", messages.append, shape="n2d-standard-8")
    assert messages == []
    assert [command for command, _arguments in calls] == [
        "inspect", "overflow-stage", "inspect", "overflow-stage",
        "inspect", "overflow-stage", "inspect", "overflow-stage",
        "inspect", "overflow-stage", "inspect", "overflow-stage",
    ]
    last_command, last_args = calls[-1]
    assert last_command == "overflow-stage"
    assert ("--shape", "n2d-standard-8") in zip(last_args[::2], last_args[1::2], strict=True)


def test_overflow_stage_does_not_start_a_missing_broker(
    managed_host_callback_boundary,
    monkeypatch: pytest.MonkeyPatch,
):
    state_dir, _run_id, _calls = managed_host_callback_boundary
    monkeypatch.setattr(
        NativeBrokerCommand,
        "invoke",
        lambda _self, command, **_kwargs: {
            "protocol": NATIVE_PROTOCOL, "owner": None, "maintenance": None,
        } if command == "inspect" else pytest.fail(f"unexpected command: {command}"),
    )
    client = CoordinatorClient(state_dir=state_dir, autostart=True, connect_timeout=0.01)
    monkeypatch.setattr(
        client, "_start_broker", lambda: pytest.fail("stage reporting started a broker")
    )
    with pytest.raises(CoordinatorError, match="no gate broker owns"):
        client.report_overflow_stage("running")


def test_overflow_stage_does_not_restart_a_draining_broker(
    managed_host_callback_boundary,
    monkeypatch: pytest.MonkeyPatch,
):
    state_dir, _run_id, _calls = managed_host_callback_boundary
    maintenance = {
        "state": "draining",
        "drain_id": "drain-0123456789ab",
        "reason": "test maintenance",
        "started_at": "2026-01-01T00:00:00Z",
        "protocol": NATIVE_PROTOCOL,
        "live": 1,
        "broker_pid": None,
    }
    monkeypatch.setattr(
        NativeBrokerCommand,
        "invoke",
        lambda _self, command, **_kwargs: {
            "protocol": NATIVE_PROTOCOL, "owner": None, "maintenance": maintenance,
        } if command == "inspect" else pytest.fail(f"unexpected command: {command}"),
    )
    client = CoordinatorClient(state_dir=state_dir, autostart=True)
    monkeypatch.setattr(
        client, "_start_broker", lambda: pytest.fail("stage reporting restarted a broker")
    )
    with pytest.raises(CoordinatorError, match="coordinator is draining") as refused:
        client.report_overflow_stage("running")
    assert refused.value.code == "broker-draining"


@pytest.mark.parametrize("operation", ["verify", "lease", "land", "status"])
def test_managed_host_still_rejects_restricted_admitted_callbacks(
    managed_host_callback_boundary,
    operation: str,
):
    state_dir, run_id, calls = managed_host_callback_boundary
    client = CoordinatorClient(state_dir=state_dir, autostart=False)
    with pytest.raises(
        CoordinatorError,
        match="native broker admitted callbacks require the fixed installed release",
    ):
        if operation == "verify":
            client.verify_admission(
                run_id, kind="land", checkout=str(state_dir), head_sha="a" * 40,
                worker_pid=os.getpid(),
            )
        elif operation == "lease":
            client.acquire_child_cpu_lease(1)
        elif operation == "land":
            client.report_land_result(run_id, exit_status=0, worker_pid=os.getpid())
        else:
            client.admitted_run_status(run_id)
    assert calls == []


def test_client_routes_only_exact_admitted_status_through_the_callback_selector(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    from agcoord import queue

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "native_broker": {
                    "path": DEFAULT_NATIVE_BROKER_PATH,
                    "allow_development": False,
                    "managed_service": True,
                }
            }
        ),
        encoding="utf-8",
    )
    run_id = "land-callback"
    build = f"sha256:{'a' * 64}"
    identity = NativeBrokerIdentity(
        name="agcoord-broker",
        version=__version__,
        protocol=NATIVE_PROTOCOL,
        implementation=NATIVE_IMPLEMENTATION,
        build=build,
        target="x86_64-unknown-linux-musl",
        sqlite="3.53.2",
    )
    callback_calls: list[tuple[str, tuple[str, ...]]] = []

    class CallbackCommand:
        def __init__(self):
            self.identity = identity

        def invoke(self, command, *, state_dir, arguments=()):
            assert Path(state_dir) == state_dir_path
            callback_calls.append((command, tuple(arguments)))
            return {"run_id": run_id, "status": "running"}

    state_dir_path = state_dir.resolve()
    owner = {
        "phase": "serving",
        "protocol": NATIVE_PROTOCOL,
        "pid": 4100,
        "capacities": {"jobs": 1},
        "resource_bindings": {},
        "resource_capabilities": {},
        "implementation": NATIVE_IMPLEMENTATION,
        "version": identity.version,
        "build": identity.build,
    }
    monkeypatch.setattr(
        CoordinatorClient,
        "_inspect",
        lambda _self, **_kwargs: {"protocol": NATIVE_PROTOCOL, "owner": owner, "maintenance": None},
    )

    def refuse_ordinary_selection(_cls, _configured):
        raise NativeClientError("ordinary native selection was refused")

    monkeypatch.setattr(
        NativeBrokerCommand,
        "select",
        classmethod(refuse_ordinary_selection),
    )
    monkeypatch.setattr(
        NativeBrokerCommand,
        "select_for_admitted_callback",
        classmethod(lambda _cls, _configured: CallbackCommand()),
    )
    monkeypatch.setenv("AGCOORD_RUN_ID", run_id)
    monkeypatch.setenv("AGCOORD_STATE_DIR", str(state_dir_path))
    client = CoordinatorClient(state_dir=state_dir_path, autostart=False)
    monkeypatch.setattr(client, "_maintenance_if_active", lambda: None)

    assert client.admitted_run_status(run_id) == {
        "run_id": run_id,
        "status": "running",
    }
    assert callback_calls == [("status", ("--run-id", run_id))]

    with pytest.raises(CoordinatorError, match="callback run does not match"):
        client.admitted_run_status("land-other")

    with pytest.raises(CoordinatorError, match="ordinary native selection was refused"):
        client.status(run_id)


def test_admitted_callback_never_autostarts_a_missing_broker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    from agcoord import queue

    state_dir = tmp_path / "state"
    monkeypatch.setenv("AGCOORD_RUN_ID", "land-callback")
    monkeypatch.setenv("AGCOORD_STATE_DIR", str(state_dir))
    monkeypatch.setattr(
        CoordinatorClient,
        "_inspect",
        lambda _self, **_kwargs: {"protocol": NATIVE_PROTOCOL, "owner": None, "maintenance": None},
    )
    client = CoordinatorClient(
        state_dir=state_dir,
        autostart=True,
        connect_timeout=0.01,
    )
    monkeypatch.setattr(
        client,
        "_start_broker",
        lambda: pytest.fail("an admitted callback attempted to start a broker"),
    )

    with pytest.raises(CoordinatorError, match="no gate broker owns.*callback"):
        client.admitted_run_status("land-callback")


def test_admitted_callback_inspects_spool_through_callback_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    from agcoord.queue import CoordinatorClient, CoordinatorError

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "native_broker": {
                    "path": str(tmp_path / "agcoord-broker"),
                    "allow_development": False,
                }
            }
        ),
        encoding="utf-8",
    )
    run_id = "check-callback"
    build = f"sha256:{'b' * 64}"
    identity = NativeBrokerIdentity(
        name="agcoord-broker",
        version=__version__,
        protocol=NATIVE_PROTOCOL,
        implementation=NATIVE_IMPLEMENTATION,
        build=build,
        target="x86_64-unknown-linux-musl",
        sqlite="3.53.2",
    )
    state_dir_path = state_dir.resolve()
    owner = {
        "phase": "serving",
        "protocol": NATIVE_PROTOCOL,
        "pid": 4200,
        "capacities": {"jobs": 1},
        "resource_bindings": {},
        "resource_capabilities": {},
        "implementation": NATIVE_IMPLEMENTATION,
        "version": identity.version,
        "build": identity.build,
    }
    callback_calls: list[tuple[str, tuple[str, ...]]] = []

    class CallbackCommand:
        def __init__(self):
            self.identity = identity

        def invoke(self, command, *, state_dir, arguments=()):
            assert Path(state_dir) == state_dir_path
            callback_calls.append((command, tuple(arguments)))
            if command == "inspect":
                return {"protocol": NATIVE_PROTOCOL, "owner": owner, "maintenance": None}
            if command == "status":
                return {"run_id": run_id, "status": "running"}
            raise AssertionError(f"unexpected callback command: {command}")

    monkeypatch.setattr(
        NativeBrokerCommand,
        "select",
        classmethod(
            lambda _cls, _configured: (_ for _ in ()).throw(
                NativeClientError("native broker executable must be owned by root")
            )
        ),
    )
    monkeypatch.setattr(
        NativeBrokerCommand,
        "select_for_admitted_callback",
        classmethod(lambda _cls, _configured: CallbackCommand()),
    )
    monkeypatch.setenv("AGCOORD_RUN_ID", run_id)
    monkeypatch.setenv("AGCOORD_STATE_DIR", str(state_dir_path))
    client = CoordinatorClient(state_dir=state_dir_path, autostart=False)

    assert client.admitted_run_status(run_id) == {"run_id": run_id, "status": "running"}
    assert callback_calls == [("inspect", ("--include-starting",)), ("status", ("--run-id", run_id))]
    with pytest.raises(CoordinatorError, match="must be owned by root"):
        client.status(run_id)


@pytest.mark.parametrize("operation", ["land", "merge"])
def test_native_publication_preserves_a_virtualenv_python_entry_point(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
):
    from agcoord import queue

    checkout = tmp_path / "repository"
    checkout.mkdir()
    subprocess.run(
        ["git", "init", "--initial-branch", "main", str(checkout)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(
        ["git", "-C", str(checkout), "config", "user.name", "AGCoord test"],
        check=True,
    )
    subprocess.run(
        [
            "git",
            "-C",
            str(checkout),
            "config",
            "user.email",
            "agcoord@example.invalid",
        ],
        check=True,
    )
    (checkout / "tracked.txt").write_text("tracked\n", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(checkout), "add", "tracked.txt"],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(checkout), "commit", "-m", "initial"],
        check=True,
        capture_output=True,
        text=True,
    )

    base_python = tmp_path / "base-python"
    base_python.write_text("base\n", encoding="utf-8")
    virtualenv_bin = tmp_path / "venv/bin"
    virtualenv_bin.mkdir(parents=True)
    virtualenv_python = virtualenv_bin / "python"
    virtualenv_python.symlink_to(base_python)
    monkeypatch.setattr(queue.sys, "executable", str(virtualenv_python))

    client = CoordinatorClient(state_dir=tmp_path / "state", autostart=False)
    owner = {"protocol": NATIVE_PROTOCOL, "capacities": {"jobs": 1}, "resource_bindings": {}}
    submitted: list[str] = []
    monkeypatch.setattr(client, "_ensure_broker", lambda **_kwargs: owner)

    def capture(command: str, arguments=()):
        assert command == "submit"
        submitted.extend(arguments)
        run_id = submitted[submitted.index("--run-id") + 1]
        return {"run_id": run_id}

    monkeypatch.setattr(client, "_native_invoke", capture)
    if operation == "land":
        monkeypatch.setattr("agcoord.github.verify_submission_head", lambda *args, **kwargs: None)
        client.submit_land(
            "github",
            123,
            ["/bin/true"],
            checkout=str(checkout),
            label="land python path",
            resources={"jobs": 1},
            environment={},
        )
        assert f"_AGCOORD_LAND_PYTHON={virtualenv_python}" in submitted
    else:
        client.submit_merge(
            "github",
            123,
            checkout=str(checkout),
            resources={"jobs": 1},
            environment={},
        )
        separator = submitted.index("--")
        assert submitted[separator + 1] == str(virtualenv_python)


def test_unsupported_platform_refusal_precedes_executable_discovery(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr("agcoord.native_client.platform.system", lambda: "Darwin")
    monkeypatch.setattr("agcoord.native_client.platform.machine", lambda: "arm64")
    with pytest.raises(NativeClientError, match="only Linux x86_64"):
        NativeBrokerCommand.select(
            NativeBrokerConfig(
                path="/does/not/exist/agcoord-broker",
                allow_development=False,
            )
        )


def _write_pre_native_spool(state_dir: Path, protocol: int) -> None:
    """Synthesise one idle spool at a retired protocol without a Python broker.

    The generation is the broker's answer now, so the state directory also selects the
    development broker this suite drives. A client that cannot select any broker never
    gets far enough to be told which release migrates the spool.
    """
    state_dir.mkdir(parents=True, exist_ok=True)
    write_broker_config(
        state_dir,
        native_broker={
            "path": str(native_broker_executable()),
            "allow_development": True,
        },
    )
    with sqlite3.connect(state_dir / "queue.sqlite3") as database:
        database.execute(
            "CREATE TABLE coordinator_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        database.execute(
            "INSERT INTO coordinator_meta(key, value) VALUES ('protocol', ?)",
            (str(protocol),),
        )
        database.commit()


@pytest.mark.parametrize("protocol", [1, 2, 3, 4])
def test_client_refuses_a_pre_native_spool_and_names_the_migrating_release(
    tmp_path: Path,
    protocol: int,
):
    state_dir = tmp_path / "state"
    _write_pre_native_spool(state_dir, protocol)

    with pytest.raises(CoordinatorError) as raised:
        CoordinatorClient(state_dir=state_dir, autostart=True).snapshot()

    message = str(raised.value)
    assert str(protocol) in message
    assert "0.5.2" in message
    assert "migrate" in message.lower()

    # The refusal never started or claimed a broker.
    owner_lock = state_dir / "broker.lock"
    assert not owner_lock.exists() or not owner_lock.read_text(encoding="utf-8")
    with sqlite3.connect(state_dir / "queue.sqlite3") as database:
        stored = database.execute(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'"
        ).fetchone()[0]
    assert stored == str(protocol)


def test_managed_native_autostart_uses_the_user_service_and_never_spawns_directly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    from agcoord import queue

    state_dir = tmp_path / "agcoord"
    executable = _identity_executable(tmp_path / "broker")
    state_dir.mkdir()
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "native_broker": {
                    "path": str(executable),
                    "allow_development": True,
                    "managed_service": True,
                }
            }
        ),
        encoding="utf-8",
    )
    calls: list[list[str]] = []

    def fake_run(arguments, **_kwargs):
        argv = list(arguments)
        if "inspect" in argv:
            # The client asks the broker about the spool before and while it starts one.
            # Answer exactly as a real broker answers for a state directory that holds no
            # spool, so this test keeps measuring how a broker is started, not how it is
            # read, and the poll for a new owner stays uncounted.
            return __import__("subprocess").CompletedProcess(
                argv,
                1,
                b"",
                json.dumps(
                    {
                        "code": "broker-state-missing",
                        "message": "coordinator database does not exist",
                    }
                ).encode("utf-8"),
            )
        calls.append(argv)
        return __import__("subprocess").CompletedProcess(argv, 0, b"", b"")

    def forbidden_spawn(*_args, **_kwargs):
        raise AssertionError("managed autostart spawned the broker directly")

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    monkeypatch.delenv("AGCOORD_STATE_DIR", raising=False)
    client = CoordinatorClient(
        autostart=True,
        connect_timeout=0.01,
    )
    client._native_command()
    monkeypatch.setattr(queue.subprocess, "run", fake_run)
    monkeypatch.setattr(queue.subprocess, "Popen", forbidden_spawn)
    with pytest.raises(CoordinatorError, match="did not start"):
        client.snapshot()
    assert calls == [["/usr/bin/systemctl", "--user", "start", "agcoord-broker.service"]]


def _socket_identity_executable(path: Path) -> Path:
    payload = {
        "name": "agcoord-broker",
        "version": __version__,
        "protocol": 5,
        "implementation": "rust-native",
        "build": "development",
        "target": "x86_64-unknown-linux-gnu",
        "sqlite": "3.51.1",
    }
    identity = json.dumps(payload, separators=(",", ":"))
    fallback_result = json.dumps({"source": "subprocess", "ok": True}, separators=(",", ":"))
    path.write_text(
        "#!/bin/sh\n"
        "if [ \"$1\" = identity ] && [ \"$2\" = --json ]; then\n"
        f"  printf '%s\\n' '{identity}'\n"
        "  exit 0\n"
        "fi\n"
        "if [ \"$1\" = snapshot ] || [ \"$1\" = status ]; then\n"
        f"  printf '%s\\n' '{fallback_result}'\n"
        "  exit 0\n"
        "fi\n"
        "exit 97\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def _serve_one_seqpacket_thread(sock_path: Path, responses: list[dict[str, object]]):
    import socket as pysocket
    import struct
    import threading

    server = pysocket.socket(pysocket.AF_UNIX, pysocket.SOCK_SEQPACKET)
    server.bind(str(sock_path))
    sock_path.chmod(0o600)
    server.listen(8)
    received: list[dict[str, object]] = []

    def run():
        try:
            for item in responses:
                conn, _ = server.accept()
                with conn:
                    buf = bytearray()
                    expected = None
                    while expected is None or len(buf) < 4 + expected:
                        chunk = conn.recv(65536)
                        if not chunk:
                            break
                        buf.extend(chunk)
                        if expected is None and len(buf) >= 4:
                            expected = struct.unpack(">I", buf[:4])[0]
                    received.append(json.loads(buf[4 : 4 + (expected or 0)].decode("utf-8")))
                    raw = json.dumps(item, separators=(",", ":")).encode("utf-8")
                    conn.sendall(struct.pack(">I", len(raw)) + raw)
        finally:
            server.close()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, received


def test_native_client_uses_owner_socket_and_preserves_refusal_and_fallback(tmp_path: Path):
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    sock_path = state_dir / "broker.sock"
    executable = _socket_identity_executable(tmp_path / "broker")
    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=True)
    )

    thread, received = _serve_one_seqpacket_thread(
        sock_path,
        [
            {"ok": True, "wire": 1, "result": {"source": "socket"}},
            {
                "ok": False,
                "wire": 1,
                "code": "broker-state-missing",
                "message": "refused from socket",
            },
            {
                "ok": False,
                "wire": 1,
                "code": "broker-wire-unsupported",
                "message": "unsupported wire",
            },
        ],
    )
    assert selected.invoke("status", state_dir=state_dir) == {"source": "socket"}
    with pytest.raises(NativeClientError, match="refused from socket") as refused:
        selected.invoke("status", state_dir=state_dir)
    assert refused.value.code == "broker-state-missing"
    # Unsupported wire version falls back cleanly to subprocess execution.
    assert selected.invoke("status", state_dir=state_dir) == {
        "source": "subprocess",
        "ok": True,
    }
    thread.join(timeout=2)
    assert [req["command"] for req in received] == ["status", "status", "status"]

    # Unreachable or absent socket falls back cleanly to subprocess execution.
    sock_path.unlink()
    assert selected.invoke("status", state_dir=state_dir) == {
        "source": "subprocess",
        "ok": True,
    }


@pytest.mark.parametrize("command", ["snapshot", "allocation-history"])
def test_native_client_reads_a_snapshot_of_any_size_from_the_spool_not_the_socket(
    tmp_path: Path, monkeypatch, command
):
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    queued = [{"run_id": f"check-{number}", "label": "x" * 2048} for number in range(1000)]
    document = tmp_path / "snapshot.json"
    document.write_text(json.dumps({"queued": queued}), encoding="utf-8")
    assert document.stat().st_size > MAX_SOCKET_FRAME_BYTES
    executable = _identity_executable(tmp_path / "broker")
    script = executable.read_text(encoding="utf-8")
    executable.write_text(
        script.replace("exit 97\n", f'[ "$1" = {command} ] && exec cat "{document}"\nexit 97\n'),
        encoding="utf-8",
    )
    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=True)
    )

    def stall_the_scheduler(*_args, **_kwargs):
        pytest.fail("a snapshot was asked of the broker's serving thread")

    monkeypatch.setattr(NativeBrokerCommand, "_socket_invoke", stall_the_scheduler)
    assert selected.invoke(command, state_dir=state_dir) == {"queued": queued}


def test_native_client_falls_back_when_socket_closes_before_reply_on_readonly_command(
    tmp_path: Path,
):
    import socket as pysocket
    import threading

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    sock_path = state_dir / "broker.sock"
    executable = _socket_identity_executable(tmp_path / "broker")
    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=True)
    )

    server = pysocket.socket(pysocket.AF_UNIX, pysocket.SOCK_SEQPACKET)
    server.bind(str(sock_path))
    sock_path.chmod(0o600)
    server.listen(8)

    def accept_and_reset():
        try:
            conn, _ = server.accept()
            conn.recv(65536)
            conn.close()
        finally:
            server.close()

    thread = threading.Thread(target=accept_and_reset, daemon=True)
    thread.start()
    try:
        assert selected.invoke("status", state_dir=state_dir) == {
            "source": "subprocess",
            "ok": True,
        }
    finally:
        thread.join(timeout=2)

    # Non-read-only commands do not blindly re-execute after the peer accepted their request.
    sock_path.unlink()
    server = pysocket.socket(pysocket.AF_UNIX, pysocket.SOCK_SEQPACKET)
    server.bind(str(sock_path))
    sock_path.chmod(0o600)
    server.listen(8)
    thread = threading.Thread(target=accept_and_reset, daemon=True)
    thread.start()
    try:
        with pytest.raises(NativeClientError, match="unexpected EOF"):
            selected.invoke("cancel", state_dir=state_dir, arguments=("--run-id", "run-1"))
    finally:
        thread.join(timeout=2)


def test_host_maintenance_drain_tolerates_pre_inspect_outgoing_broker(tmp_path: Path):
    from agcoord.queue import CoordinatorClient, CoordinatorError

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    identity = json.dumps(
        {
            "name": "agcoord-broker",
            "version": "0.9.5",
            "protocol": 5,
            "implementation": "rust-native",
            "build": "development",
            "target": "x86_64-unknown-linux-gnu",
            "sqlite": "3.53.2",
        },
        separators=(",", ":"),
    )
    drain_id_file = tmp_path / "drain_id.txt"
    broker = tmp_path / "outgoing-0.9.5-broker"
    broker.write_text(
        "#!/bin/sh\n"
        "cmd=\"$1\"; shift\n"
        "if [ \"$cmd\" = identity ]; then\n"
        f"  printf '%s\\n' '{identity}'\n"
        "  exit 0\n"
        "fi\n"
        "if [ \"$cmd\" = inspect ]; then\n"
        "  printf '{\"code\":\"broker-command-invalid\",\"message\":\"unknown command: inspect\"}\\n' >&2\n"
        "  exit 2\n"
        "fi\n"
        "if [ \"$cmd\" = drain ]; then\n"
        "  drain_id=''\n"
        "  while [ \"$#\" -gt 0 ]; do\n"
        "    if [ \"$1\" = --cancel-queued ]; then\n"
        "      printf '{\"code\":\"broker-command-invalid\",\"message\":\"unknown option: --cancel-queued\"}\\n' >&2\n"
        "      exit 2\n"
        "    fi\n"
        "    if [ \"$1\" = --drain-id ]; then drain_id=\"$2\"; shift 2; else shift; fi\n"
        "  done\n"
        f"  printf '%s' \"$drain_id\" > '{drain_id_file}'\n"
        "  printf '{\"protocol\":5,\"state\":\"draining\",\"drain_id\":\"%s\",\"reason\":\"upgrade\",\"started_at\":\"2026-11-20T00:00:00Z\",\"live\":1,\"broker_pid\":1234}\\n' \"$drain_id\"\n"
        "  exit 0\n"
        "fi\n"
        "if [ \"$cmd\" = drain-status ]; then\n"
        f"  drain_id=$(cat '{drain_id_file}')\n"
        "  printf '{\"protocol\":5,\"state\":\"drained\",\"drain_id\":\"%s\",\"reason\":\"upgrade\",\"started_at\":\"2026-11-20T00:00:00Z\",\"live\":0,\"broker_pid\":null}\\n' \"$drain_id\"\n"
        "  exit 0\n"
        "fi\n"
        "if [ \"$cmd\" = resume ]; then\n"
        f"  drain_id=$(cat '{drain_id_file}')\n"
        "  printf '{\"state\":\"open\",\"drain_id\":\"%s\",\"resumed\":true}\\n' \"$drain_id\"\n"
        "  exit 0\n"
        "fi\n"
        "exit 2\n",
        encoding="utf-8",
    )
    broker.chmod(0o755)
    (state_dir / "config.json").write_text(
        json.dumps({"native_broker": {"path": str(broker), "allow_development": True}}),
        encoding="utf-8",
    )

    maintenance = CoordinatorClient(
        state_dir=state_dir,
        autostart=False,
        host_maintenance=True,
    )
    with pytest.raises(CoordinatorError, match="rerun without --cancel-queued") as refused:
        maintenance.drain(cancel_queued=True)
    assert refused.value.code == "broker-cancel-queued-unsupported"
    assert not drain_id_file.exists()

    receipt = maintenance.drain(reason="native host upgrade to 0.10.0", wait=True, poll_interval=0.01)
    assert receipt["state"] == "drained"
    assert receipt["live"] == 0
    assert maintenance.drain_status()["drain_id"] == receipt["drain_id"]
    assert maintenance.resume(receipt["drain_id"]) == {
        "state": "open",
        "drain_id": receipt["drain_id"],
        "resumed": True,
    }

    # Ordinary (non-host-maintenance) clients still refuse an unsupported broker version.
    ordinary = CoordinatorClient(state_dir=state_dir, autostart=False, host_maintenance=False)
    with pytest.raises(CoordinatorError, match="version is unsupported"):
        ordinary.drain(wait=False)


def test_queue_cancelling_drain_can_return_more_ids_than_fit_in_one_socket_frame(
    monkeypatch, tmp_path: Path,
):
    ids = [f"check-{index:012x}" for index in range(60_000)]
    receipt = {"cancelled_queued_ids": ids, "cancelled_queued_count": len(ids)}
    (tmp_path / "receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
    executable = _identity_executable(tmp_path / "agcoord-broker")
    original = executable.read_text(encoding="utf-8")
    executable.write_text(
        original.replace(
            "exit 97\n",
            'if [ "$1" = drain ]; then exec cat "${0%/*}/receipt.json"; fi\nexit 97\n',
        ),
        encoding="utf-8",
    )
    selected = NativeBrokerCommand.select(
        NativeBrokerConfig(path=str(executable), allow_development=True)
    )

    def refuse_bounded_transport(*args, **kwargs):
        pytest.fail("queue-cancelling drain attempted the bounded socket transport")

    real_run = subprocess.run

    def run_without_timeout(arguments, **options):
        assert arguments[1] == "drain"
        assert options["timeout"] is None
        return real_run(arguments, **options)

    monkeypatch.setattr(NativeBrokerCommand, "_socket_invoke", refuse_bounded_transport)
    monkeypatch.setattr(subprocess, "run", run_without_timeout)
    assert selected.invoke("drain", state_dir=tmp_path, arguments=("--cancel-queued",)) == receipt


@pytest.mark.parametrize(
    ("reason", "fields", "accepted"),
    [
        (None, {}, True),  # old brokers omit cancellation_reason
        ("  maintenance  ", {"cancellation_reason": "maintenance"}, True),
        (None, {"status": "running"}, True),
        (None, {"status": "interrupted"}, True),
        (None, {"run_id": "check-other"}, False),
        (None, {"status": ["cancelled"]}, False),
        (None, {"status": "queued"}, False),
        (None, {"cancel_requested": 1}, False),
        (None, {"cancel_requested": False}, False),
        (None, {"cancellation_reason": True}, False),
        ("maintenance", {}, False),
        ("maintenance", {"cancellation_reason": None}, False),
        ("maintenance", {"cancellation_reason": "another reason"}, False),
    ],
)
def test_named_cancel_validates_the_returned_receipt(monkeypatch, tmp_path, reason, fields, accepted):
    client = CoordinatorClient(state_dir=tmp_path, autostart=False)
    receipt = {"run_id": "check-1", "status": "cancelled", "cancel_requested": True, **fields}
    monkeypatch.setattr(client, "_ensure_readable_spool", lambda: None)

    def invoke(command, arguments):
        expected = ("--run-id", "check-1")
        if reason is not None:
            expected += ("--reason", reason.strip())
        assert (command, arguments) == ("cancel", expected)
        return receipt

    monkeypatch.setattr(client, "_native_invoke", invoke)
    if accepted:
        assert client.cancel("check-1", reason=reason) == receipt
    else:
        with pytest.raises(CoordinatorError, match="invalid cancellation receipt"):
            client.cancel("check-1", reason=reason)


@pytest.mark.parametrize(
    ("fields", "accepted"),
    [
        ({}, True),
        ({"run_id": "check-other"}, False),
        ({"status": "running"}, False),
        ({"promoted_at": None}, False),
    ],
)
def test_promote_validates_the_returned_receipt(monkeypatch, tmp_path, fields, accepted):
    client = CoordinatorClient(state_dir=tmp_path, autostart=False)
    receipt = {"run_id": "check-1", "status": "queued", "promoted_at": "now", **fields}
    monkeypatch.setattr(client, "_ensure_readable_spool", lambda: None)
    monkeypatch.setattr(client, "_native_invoke", lambda command, arguments: receipt)
    if accepted:
        assert client.promote("check-1") == receipt
    else:
        with pytest.raises(CoordinatorError, match="invalid promotion receipt"):
            client.promote("check-1")


@pytest.mark.parametrize(
    ("answered", "reported"),
    [
        # What a broker without the command answers.
        ("broker-command-invalid", "broker-promotion-unsupported"),
        ("broker-run-not-queued", "broker-run-not-queued"),
    ],
)
def test_promote_names_a_broker_that_predates_it(monkeypatch, tmp_path, answered, reported):
    client = CoordinatorClient(state_dir=tmp_path, autostart=False)
    monkeypatch.setattr(client, "_ensure_readable_spool", lambda: None)

    def refuse(command, arguments):
        assert (command, arguments) == ("promote", ("--run-id", "check-1"))
        raise CoordinatorError("refused", code=answered)

    monkeypatch.setattr(client, "_native_invoke", refuse)
    with pytest.raises(CoordinatorError) as refused:
        client.promote("check-1")
    assert refused.value.code == reported


def test_client_reads_inspect_once_per_operation_and_once_across_multipage_read_log(
    tmp_path: Path,
):
    import socket as pysocket
    import struct
    import threading

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    executable = _socket_identity_executable(tmp_path / "broker")
    (state_dir / "config.json").write_text(
        json.dumps({"native_broker": {"path": str(executable), "allow_development": True}}),
        encoding="utf-8",
    )
    sock_path = state_dir / "broker.sock"
    server = pysocket.socket(pysocket.AF_UNIX, pysocket.SOCK_SEQPACKET)
    server.bind(str(sock_path))
    sock_path.chmod(0o600)
    server.listen(16)
    server.settimeout(5.0)

    owner = {
        "phase": "serving",
        "pid": 4321,
        "protocol": NATIVE_PROTOCOL,
        "implementation": NATIVE_IMPLEMENTATION,
        "version": __version__,
        "build": "development",
        "capacities": {"jobs": 2},
        "resource_bindings": {},
        "resource_capabilities": {},
    }
    full_log = "".join(f"page-{i}:{'x' * 65528}\n"[:65536] for i in range(4))
    received: list[str] = []
    stop = threading.Event()

    def serve():
        try:
            while not stop.is_set():
                try:
                    conn, _ = server.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                with conn:
                    buf = bytearray()
                    expected = None
                    while expected is None or len(buf) < 4 + expected:
                        chunk = conn.recv(65536)
                        if not chunk:
                            break
                        buf.extend(chunk)
                        if expected is None and len(buf) >= 4:
                            expected = struct.unpack(">I", buf[:4])[0]
                    if not buf:
                        continue
                    req = json.loads(buf[4 : 4 + (expected or 0)].decode("utf-8"))
                    cmd = req["command"]
                    args = req["arguments"]
                    received.append(cmd)
                    if cmd == "inspect":
                        res = {"protocol": NATIVE_PROTOCOL, "owner": owner, "maintenance": None}
                    elif cmd == "snapshot":
                        res = {"protocol": NATIVE_PROTOCOL, "active": [], "queued": [], "recent": []}
                    elif cmd == "status":
                        res = {"run_id": "check-1", "status": "passed"}
                    elif cmd == "cancel":
                        res = {"run_id": "check-1", "status": "cancelled", "cancel_requested": True}
                    elif cmd == "log":
                        offset = int(args[args.index("--offset") + 1])
                        limit = int(args[args.index("--limit") + 1])
                        piece = full_log[offset : offset + limit]
                        next_off = offset + len(piece)
                        res = {
                            "run_id": "check-1",
                            "offset": offset,
                            "next_offset": next_off,
                            "data": base64.b64encode(piece.encode()).decode(),
                            "text": piece,
                            "eof": next_off >= len(full_log),
                        }
                    else:
                        raise AssertionError(f"unexpected socket command {cmd}")
                    raw = json.dumps({"ok": True, "wire": 1, "result": res}, separators=(",", ":")).encode("utf-8")
                    for pos in range(0, 4 + len(raw), 32768):
                        frame = struct.pack(">I", len(raw)) + raw
                        conn.send(frame[pos : pos + 32768])
        finally:
            server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        client = CoordinatorClient(state_dir=state_dir, autostart=False)
        client.snapshot()
        assert received == ["inspect"]
        received.clear()

        client.status("check-1")
        assert received == ["inspect", "status"]
        received.clear()

        client.cancel("check-1")
        assert received == ["inspect", "cancel"]
        received.clear()

        client.log("check-1", offset=0)
        assert received == ["inspect", "log"]
        received.clear()

        whole = client.read_log("check-1", max_bytes=1024 * 1024)
        assert whole["text"] == full_log
        assert whole["truncated"] is False
        assert received == ["inspect", "log", "log", "log", "log"]
        received.clear()

        capped = client.read_log("check-1", max_bytes=128 * 1024)
        assert len(capped["text"]) == 128 * 1024
        assert capped["truncated"] is True
        assert received == ["inspect", "log", "log"]
    finally:
        stop.set()
        server.close()
        thread.join(timeout=2)


@pytest.mark.parametrize("different_identity", [False, True])
@pytest.mark.parametrize("spool_exists", [False, True])
@pytest.mark.parametrize("host_maintenance", [False, True])
def test_locked_starting_owner_is_identified_before_the_spool_exists(
    tmp_path, different_identity, spool_exists, host_maintenance,
):
    import fcntl
    from conftest import RunningCoordinator

    state = tmp_path / "starting"
    executable = native_broker_executable()
    write_broker_config(state, native_broker={"path": str(executable), "allow_development": True})
    if spool_exists:
        broker = RunningCoordinator(state, idle_timeout=None)
        try:
            broker.start()
        finally:
            broker.stop()
    identity = NativeBrokerCommand.select(NativeBrokerConfig(path=str(executable), allow_development=True)).identity
    token = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    with (state / "broker.lock").open("w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (state / "broker.owner").write_text(
            f"pid={os.getpid()}\nprocess_start_token={token}\nphase=starting\n"
            f"protocol=5\nimplementation=rust-native\nversion={identity.version}\n"
            f"build={'another-build' if different_identity else identity.build}\n"
            'capacities={"jobs":1}\nresource_bindings={}\nresource_capabilities={}\n'
        )
        lock.flush()
        client = CoordinatorClient(state_dir=state, autostart=False, host_maintenance=host_maintenance)
        with pytest.raises(CoordinatorError) as refused:
            client.ping()
        if different_identity:
            assert "does not match the selected executable: build" in str(refused.value)
        else:
            assert refused.value.code == "broker-starting"
            assert f"native broker {identity.version} ({identity.build}) is starting" in str(refused.value)
            assert "does not match" not in str(refused.value)


def test_lock_with_a_dead_owners_record_is_transient_not_a_mismatch(tmp_path):
    import fcntl

    state = tmp_path / "stale"
    executable = native_broker_executable()
    write_broker_config(state, native_broker={"path": str(executable), "allow_development": True})
    from conftest import RunningCoordinator
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
    finally:
        broker.stop()
    with (state / "broker.lock").open("w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (state / "broker.owner").write_text(
            'pid=2147483647\nprotocol=5\nimplementation=rust-native\nversion=old\nbuild=old\n'
            'capacities={"jobs":1}\nresource_bindings={}\nresource_capabilities={}\n'
        )
        lock.flush()
        with pytest.raises(CoordinatorError) as refused:
            CoordinatorClient(state_dir=state, autostart=False).ping()
        assert refused.value.code == "broker-owner-metadata-invalid"
        assert "does not match" not in str(refused.value)


def test_owner_lock_publishes_starting_identity_before_opening_spool(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    (state / "broker.owner").write_text("pid=2147483647\nversion=old\nbuild=old\n")
    result = subprocess.run(
        [str(native_broker_executable()), "serve", "--state-dir", str(state),
         "--capacity", "jobs=1", "--crash-after", "owner-lock"],
        capture_output=True, timeout=HANG_GUARD,
    )
    assert result.returncode == 86, result.stderr
    record = dict(line.split("=", 1) for line in (state / "broker.owner").read_text().splitlines())
    assert record["phase"] == "starting"
    assert record["version"] == __version__
    assert record["build"] != "old"
    assert record["process_start_token"]
    assert not (state / "queue.sqlite3").exists()


@pytest.mark.parametrize("command", ["snapshot", "submit"])
def test_clients_retry_expected_starting_owner_until_serving(tmp_path, monkeypatch, command):
    import fcntl
    from agcoord import queue
    from conftest import RunningCoordinator

    state = tmp_path / "state"
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
    finally:
        broker.stop()
    record = dict(line.split("=", 1) for line in (state / "broker.owner").read_text().splitlines())
    assert record["phase"] == "serving"
    record.update(
        pid=str(os.getpid()), phase="starting",
        process_start_token=Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19],
    )
    checkout = tmp_path / "checkout"
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)
    transitions = []
    clock = [0.0]
    with (state / "broker.lock").open("w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        def publish():
            temporary = state / "owner.tmp"
            temporary.write_text("".join(f"{key}={value}\n" for key, value in record.items()))
            temporary.replace(state / "broker.owner")
        publish()
        def serve(_interval):
            clock[0] += 1.0
            transitions.append("serving")
            record["phase"] = "serving"
            publish()
        from types import SimpleNamespace
        monkeypatch.setattr(queue, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=serve))
        # An unrelated standard-library wait must not publish readiness for this test.
        import time as standard_time
        standard_time.sleep(0)
        assert transitions == []
        client = CoordinatorClient(state_dir=state, autostart=False)
        if command == "snapshot":
            assert client.snapshot()["broker_pid"] == os.getpid()
        else:
            assert client.submit(["/bin/true"], checkout=str(checkout), label="after startup").startswith("check-")
        assert transitions == ["serving"]


def test_autostart_reports_an_owner_still_starting_at_the_deadline(tmp_path, monkeypatch):
    import fcntl
    from agcoord import queue

    state = tmp_path / "state"
    executable = native_broker_executable()
    config = NativeBrokerConfig(path=str(executable), allow_development=True)
    write_broker_config(state, native_broker={"path": config.path, "allow_development": True})
    identity = NativeBrokerCommand.select(config).identity
    token = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19]

    now = 0.0
    times_after_retry = iter((4.0, 5.0))

    def advance(_interval):
        nonlocal now
        now = next(times_after_retry)

    # Move only the client's clock, keeping the owner in its starting phase through both probes.
    monkeypatch.setattr(queue, "time", SimpleNamespace(monotonic=lambda: now, sleep=advance))
    with (state / "broker.lock").open("w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (state / "broker.owner").write_text(
            f"pid={os.getpid()}\nprocess_start_token={token}\nphase=starting\n"
            f"protocol=5\nimplementation=rust-native\nversion={identity.version}\n"
            f"build={identity.build}\n"
            'capacities={"jobs":1}\nresource_bindings={}\nresource_capabilities={}\n'
        )
        with pytest.raises(CoordinatorError, match="phase=starting") as refused:
            CoordinatorClient(state_dir=state)._wait_for_broker_start()
    assert refused.value.code == "broker-starting"
    assert now == 5.0


@pytest.mark.parametrize("new_record", [True, False])
def test_only_current_owner_records_are_accepted(
    tmp_path, new_record,
):
    import fcntl
    from conftest import RunningCoordinator

    state = tmp_path / "state"
    broker = RunningCoordinator(state, idle_timeout=None)
    try:
        broker.start()
    finally:
        broker.stop()
    record = dict(line.split("=", 1) for line in (state / "broker.owner").read_text().splitlines())
    record["pid"] = str(os.getpid())
    record.pop("phase")
    if new_record:
        record["process_start_token"] = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()[19]
    else:
        record.pop("process_start_token")
    with (state / "broker.lock").open("w+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (state / "broker.owner").write_text("".join(f"{key}={value}\n" for key, value in record.items()))
        client = CoordinatorClient(state_dir=state, autostart=False)
        with pytest.raises(CoordinatorError) as refused:
            client.ping()
        assert refused.value.code == "broker-owner-metadata-invalid"


def test_ping_budgets_identity_socket_fallback_and_subprocess(monkeypatch, tmp_path):
    from agcoord import native_client, queue
    executable = _identity_executable(tmp_path / "broker")
    state = tmp_path / "state"
    write_broker_config(state, native_broker={"path": str(executable), "allow_development": True})
    identity = NativeBrokerCommand.select(NativeBrokerConfig(path=str(executable), allow_development=True)).identity
    clock = [0.0]
    timeouts = []
    deadlines = []
    def run(arguments, **options):
        timeouts.append(options["timeout"])
        if arguments[1] == "identity":
            from dataclasses import asdict
            clock[0] += 0.4
            result = asdict(identity)
        else:
            assert arguments[1] == "inspect"
            result = {"protocol": 5, "owner": {
                "pid": os.getpid(), "protocol": 5, "implementation": NATIVE_IMPLEMENTATION,
                "version": identity.version, "build": identity.build, "phase": "serving",
                "capacities": {"jobs": 1}, "resource_bindings": {}, "resource_capabilities": {},
            }, "maintenance": None}
        return subprocess.CompletedProcess(arguments, 0, json.dumps(result).encode(), b"")
    def fallback(_self, _command, **options):
        deadlines.append(options["deadline"])
        clock[0] += 0.6
        return native_client._SOCKET_FALLBACK
    isolated = SimpleNamespace(monotonic=lambda: clock[0])
    monkeypatch.setattr(queue, "time", isolated)
    monkeypatch.setattr(native_client, "time", isolated)
    monkeypatch.setattr(native_client.subprocess, "run", run)
    monkeypatch.setattr(NativeBrokerCommand, "_socket_invoke", fallback)
    assert CoordinatorClient(state_dir=state, autostart=False).ping(timeout=2)["broker_pid"] == os.getpid()
    assert timeouts == pytest.approx([2.0, 1.0])
    assert deadlines == pytest.approx([2.0])


def test_snapshot_retries_owner_replacement_starting_after_preflight_inspect(
    monkeypatch, tmp_path
):
    from agcoord import queue

    state = tmp_path / "state"
    executable = native_broker_executable()
    write_broker_config(
        state,
        native_broker={"path": str(executable), "allow_development": True},
    )
    client = CoordinatorClient(state_dir=state, autostart=False)
    clock = [0.0]
    phase = ["outgoing-serving"]
    calls = []

    def fake_inspect_ready(*, admitted_callback=False):
        assert not admitted_callback
        calls.append(("inspect", phase[0]))
        if phase[0] == "outgoing-serving":
            # Outgoing owner served during preflight, then replacement took over in `starting`.
            phase[0] = "replacement-starting"
            return {"protocol": 5, "owner": {"pid": 111}, "maintenance": None}
        if phase[0] == "replacement-starting":
            raise CoordinatorError(
                "native broker is starting; phase=starting; retry shortly",
                code="broker-starting",
            )
        return {"protocol": 5, "owner": {"pid": 222}, "maintenance": None}

    def fake_native_invoke(command, arguments=(), *, timeout=None):
        assert command == "snapshot"
        calls.append(("snapshot", phase[0]))
        if phase[0] == "replacement-starting":
            raise CoordinatorError(
                "native broker is starting; phase=starting; retry shortly",
                code="broker-starting",
            )
        return {"broker_pid": 222, "active": [], "queued": [], "recent": []}

    def advance(_interval):
        clock[0] += 0.5
        if clock[0] >= 1.0:
            phase[0] = "replacement-serving"

    monkeypatch.setattr(
        queue,
        "time",
        SimpleNamespace(monotonic=lambda: clock[0], sleep=advance),
    )
    monkeypatch.setattr(client, "_inspect_ready", fake_inspect_ready)
    monkeypatch.setattr(client, "_native_invoke", fake_native_invoke)

    assert client.snapshot()["broker_pid"] == 222
    assert calls[0] == ("inspect", "outgoing-serving")
    assert calls[1] == ("snapshot", "replacement-starting")
    assert calls[-1] == ("snapshot", "replacement-serving")



@pytest.mark.parametrize("seconds", [0, 901, True, "300"])
def test_allocation_history_refuses_invalid_windows_before_invoking_broker(tmp_path, monkeypatch, seconds):
    client = CoordinatorClient(state_dir=tmp_path / "state", autostart=False)
    monkeypatch.setattr(client, "_native_invoke", lambda *_args: pytest.fail("invalid history window reached broker"))
    with pytest.raises(CoordinatorError, match="history seconds"):
        client.allocation_history(seconds=seconds)


def test_allocation_history_refuses_malformed_internal_records(tmp_path, monkeypatch):
    client = CoordinatorClient(state_dir=tmp_path / "state", autostart=False)
    monkeypatch.setattr(client, "_native_invoke", lambda *_args: {"samples": []})
    with pytest.raises(CoordinatorError, match="invalid allocation history"):
        client.allocation_history()
