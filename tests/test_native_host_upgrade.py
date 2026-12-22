"""Behavioral contract for the one-command native-host upgrade."""

from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile

import pytest

from agcoord import __version__
from agcoord.config import NativeBrokerConfig
from agcoord.native_client import NativeBrokerCommand, NativeClientError
from agcoord.queue import (
    CoordinatorClient as RealCoordinatorClient,
    CoordinatorError,
    RUN_ID_ENV,
    STATE_DIR_ENV,
)
from conftest import HANG_GUARD, RunningCoordinator, native_broker_executable, wait_for



@pytest.fixture(autouse=True)
def _unpinned_client(monkeypatch, tmp_path: Path) -> None:
    """Own the client's native-host pin so these tests are independent of the release pin.

    A release commit ships a real broker digest, and a pinned client digests the broker inside
    any bundle before staging. These tests exercise host operations with fake bundles and
    must behave the same way in a development checkout and in the release commit itself.
    """
    from agcoord import native_host

    pin = tmp_path / "native_host_pin.json"
    pin.write_text(
        json.dumps({"format": 1, "version": __version__, "broker_sha256": None}),
        encoding="utf-8",
    )
    monkeypatch.setattr(native_host, "PIN_PATH", pin)

_MAJOR, _MINOR, _PATCH = (
    int(part) for part in re.match(r"(\d+)\.(\d+)\.(\d+)", __version__).groups()
)
#: An older broker of the client's own release line: an upgrade within one line.
SAME_LINE = f"{_MAJOR}.{_MINOR}.{_PATCH - 1}" if _PATCH else f"{_MAJOR}.{_MINOR}.0-rc.1"
#: A broker of the release line before the client's: an upgrade across lines.
PREVIOUS_LINE = f"{_MAJOR}.{_MINOR - 1}.2" if _MINOR else f"{_MAJOR - 1}.9.2"
#: A broker of the release line after the client's: a downgrade across lines.
NEXT_LINE = f"{_MAJOR}.{_MINOR + 1}.0"
#: The drain an operator completed with the outgoing line's client before changing the client.
OUTGOING_DRAIN_ID = "drain-feedc0ffee01"
OUTGOING_RECOVERY_ID = "recovery-feedc0ffee02"
OUTGOING_PID = 4242

IDENTITY = {
    "name": "agcoord-broker",
    "version": __version__,
    "protocol": 5,
    "implementation": "rust-native",
    "build": "sha256:" + "a" * 64,
    "target": "x86_64-unknown-linux-musl",
    "sqlite": "3.53.2",
}


def _sidecar(path: Path) -> None:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_name(path.name + ".sha256").write_text(
        f"{digest}  {path.name}\n",
        encoding="ascii",
    )


def _strip_group_world_write(directory: Path) -> None:
    """Own a staged bundle's modes instead of inheriting the caller's umask.

    A bundle directory or asset left group-writable would be refused by the native-host
    verification exactly as a real tampered bundle is, so the fixture strips those bits.
    """
    directory.chmod(0o755)
    for entry in directory.iterdir():
        entry.chmod(entry.stat().st_mode & ~0o022)


def _release_bundle(
    tmp_path: Path,
    *,
    identity: dict[str, object] | None = None,
    files: dict[str, str] | None = None,
) -> Path:
    bundle = tmp_path / "release"
    bundle.mkdir()
    package = bundle / "agcoord-native-host-x86_64-linux.tar.gz"
    manifest = json.dumps(
        {
            "format": 1,
            "development": False,
            "identity": IDENTITY if identity is None else identity,
            "files": {} if files is None else files,
        },
        sort_keys=True,
    ).encode()
    with tarfile.open(package, "w:gz") as archive:
        member = tarfile.TarInfo(
            "./usr/share/doc/agcoord/native-host-manifest.json"
        )
        member.size = len(manifest)
        member.mode = 0o644
        archive.addfile(member, io.BytesIO(manifest))
    _sidecar(package)
    for name in (
        "check-native-host-package",
        "install-native-host",
        "test-native-host-enforcement",
    ):
        helper = bundle / name
        helper.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        helper.chmod(0o644)
        _sidecar(helper)
    _strip_group_world_write(bundle)
    return package


def test_a_staged_upgrade_bundle_is_owner_clean_regardless_of_umask(tmp_path: Path):
    """A fixture-staged upgrade bundle must pass the same mode checks as a real one.

    The client refuses a group- or world-writable bundle directory or asset, so the fixture
    stages one with owner-only write bits regardless of the caller's umask.
    """
    from agcoord import native_host

    previous = os.umask(0o002)
    try:
        package = _release_bundle(tmp_path)
    finally:
        os.umask(previous)
    bundle = package.parent
    offenders = [str(bundle)] if bundle.stat().st_mode & 0o022 else []
    offenders += [
        str(path.relative_to(bundle))
        for path in bundle.iterdir()
        if path.stat().st_mode & 0o022
    ]
    assert offenders == [], f"group- or world-writable bundle entries: {offenders}"
    selected, installer, probe = native_host._verified_bundle(package)
    assert selected == package


def _proof() -> dict[str, object]:
    return {
        "run_id": "check-native-host-proof",
        "status": "passed",
        "exit_status": 0,
        "resource_receipt": {
            "requested": {"jobs": 1, "cpu": 1},
            "applied": {"cpu": 1},
            "peak": {"cpu": 1},
            "events": [],
        },
    }


def _managed_state(state_dir: Path, *, existing_spool: bool) -> None:
    state_dir.mkdir(mode=0o700)
    state_dir.chmod(0o700)
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                "capacities": {"cpu": 8, "jobs": 8},
                "bindings": {
                    "cpu": {
                        "kind": "cpu",
                        "unit": "logical-cpu",
                        "mode": "required",
                        "backend": "cgroup-v2",
                    }
                },
                "cgroup_root": (
                    f"/sys/fs/cgroup/user.slice/user-{os.getuid()}.slice/"
                    f"user@{os.getuid()}.service/app.slice/agcoord-broker.service"
                ),
                "native_broker": {
                    "path": "/usr/libexec/agcoord/agcoord-broker",
                    "allow_development": False,
                    "managed_service": True,
                },
            }
        ),
        encoding="utf-8",
    )
    (state_dir / "config.json").chmod(0o600)
    if existing_spool:
        (state_dir / "queue.sqlite3").write_bytes(b"test-owned queue")
        (state_dir / "queue.sqlite3").chmod(0o600)


def _outgoing_broker(path: Path, *, version: str) -> Path:
    """Write one real executable that reports an outgoing protocol-5 identity."""
    identity = json.dumps(
        {
            "name": "agcoord-broker",
            "version": version,
            "protocol": 5,
            "implementation": "rust-native",
            "build": "development",
            "target": "x86_64-unknown-linux-gnu",
            "sqlite": "3.53.2",
        },
        separators=(",", ":"),
    )
    path.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = identity ] && [ "$2" = --json ]; then\n'
        f"  printf '%s\\n' '{identity}'\n"
        "  exit 0\n"
        "fi\n"
        "exit 97\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


class _SpoolClient(RealCoordinatorClient):
    """A real client of a test-owned spool that shows each drain status it reads."""

    observe = None

    def drain_status(self):
        receipt = super().drain_status()
        if self.observe is not None:
            self.observe(receipt)
        return receipt


def _install_fakes(
    monkeypatch,
    *,
    activation_status: int = 0,
    proof=None,
    drain_id: str = "drain-0123456789ab",
    installed_broker: Path | None = None,
    ownership_after: int = 0,
    starting: bool = False,
    active_version: str | None = None,
    unsupported_cancel_queued: bool = False,
    outgoing_drain: str | None = None,
    spool: Path | None = None,
    on_drain_wait=None,
    service_active: bool = True,
    failing: set[str] | None = None,
):
    """Stand in for the host's privileged commands, its outgoing broker, and the proof.

    ``outgoing_drain`` is the outgoing broker's maintenance before the upgrade starts:
    ``None`` while it is open, ``"draining"`` while accepted work remains, ``"drained"``
    once it yielded and exited, and ``"drained-owner-running"`` while it still runs after
    committing ``drained``; ``"recovering"`` is a guarded host recovery. Like the broker, a drain while a marker exists keeps that
    marker's ID. With ``spool``, drain, status, and resume go to a real broker's spool
    instead, and ``on_drain_wait`` sees each status the upgrade's drain reads while it waits.
    ``service_active`` is the managed service before the first command, and only an active
    service owns the spool. ``failing`` names the ``systemctl`` verbs that fail; a test may
    change it between two upgrades of the same host.
    """
    from agcoord import native_host

    timeline: list[tuple[str, object]] = []
    clients: list[object] = []
    real_run = subprocess.run
    probes = {"count": 0}
    state = {"activated": False, "service": service_active}
    failing = set() if failing is None else failing
    maintenance = (
        None
        if outgoing_drain is None
        else {
            "state": "drained" if outgoing_drain.startswith("drained") else outgoing_drain,
            "drain_id": (
                OUTGOING_RECOVERY_ID if outgoing_drain == "recovering" else OUTGOING_DRAIN_ID
            ),
            "reason": "maintenance",
            "started_at": "2026-09-02T16:00:00Z",
            "protocol": 5,
            "live": 2 if outgoing_drain == "draining" else 0,
            "broker_pid": None if outgoing_drain == "drained" else OUTGOING_PID,
        }
    )
    # Real executables the doubles leave alone: an outgoing broker's identity, and the
    # development broker that serves a real spool.
    real_executables = {
        str(path)
        for path in (
            installed_broker,
            native_broker_executable() if spool is not None else None,
        )
        if path is not None
    }
    monkeypatch.delenv(RUN_ID_ENV, raising=False)
    monkeypatch.delenv(STATE_DIR_ENV, raising=False)

    def fake_run(arguments, **options):
        command = [str(value) for value in arguments]
        if command[0] in real_executables:
            return real_run(arguments, **options)
        timeline.append(("command", command))
        assert options["check"] is False
        assert options["text"] is True
        if command[:2] == [str(native_host.INSTALLED_BROKER), "identity"]:
            if not state["activated"]:
                if active_version is not None:
                    active_identity = {**IDENTITY, "version": active_version}
                    return subprocess.CompletedProcess(
                        command, 0, json.dumps(active_identity), ""
                    )
                if installed_broker is not None:
                    return real_run([str(installed_broker), *command[1:]], **options)
                active_identity = {**IDENTITY, "version": SAME_LINE}
                return subprocess.CompletedProcess(
                    command, 0, json.dumps(active_identity), ""
                )
            return subprocess.CompletedProcess(command, 0, json.dumps(IDENTITY), "")
        if command[0] == str(native_host.SYSTEMCTL):
            verb = command[2]
            if verb in failing:
                return subprocess.CompletedProcess(command, 1, "", f"{verb} refused")
            if verb == "is-active" and not state["service"]:
                return subprocess.CompletedProcess(command, 3, "", "")
            if verb in {"start", "enable"}:
                state["service"] = True
            elif verb in {"stop", "disable"}:
                state["service"] = False
        if "activate" in command:
            if activation_status == 0:
                state["activated"] = True
            return subprocess.CompletedProcess(
                command,
                activation_status,
                "",
                "activation refused" if activation_status else "activated\n",
            )
        return subprocess.CompletedProcess(command, 0, "ok\n", "")

    class Client:
        def __init__(
            self,
            *,
            state_dir=None,
            checkout=None,
            autostart=True,
            host_maintenance=False,
        ):
            self.state_dir = state_dir
            self.checkout = checkout
            self.autostart = autostart
            self.host_maintenance = host_maintenance
            clients.append(self)

        def _spool(self, *, observe=None) -> RealCoordinatorClient:
            client = _SpoolClient(
                state_dir=spool,
                autostart=False,
                host_maintenance=self.host_maintenance,
            )
            client.observe = observe
            return client

        def drain_status(self):
            timeline.append(("drain-status", None))
            if spool is not None:
                return self._spool().drain_status()
            if maintenance is None:
                raise CoordinatorError(
                    "coordinator is not draining", code="broker-not-draining"
                )
            observed = dict(maintenance)
            if maintenance["state"] == "drained":
                # A drained owner exits once it has been seen still running.
                maintenance["broker_pid"] = None
            return observed

        def drain(self, *, reason, wait, cancel_queued):
            nonlocal maintenance
            request = {"reason": reason, "wait": wait}
            if cancel_queued:
                request["cancel_queued"] = True
            timeline.append(("drain", request))
            if spool is not None:
                return self._spool(observe=on_drain_wait).drain(
                    reason=reason, wait=wait, cancel_queued=cancel_queued
                )
            if cancel_queued and unsupported_cancel_queued:
                raise CoordinatorError(
                    "rerun without --cancel-queued to let queued work finish",
                    code="broker-cancel-queued-unsupported",
                )
            if installed_broker is not None:
                select = (
                    NativeBrokerCommand.select_for_host_maintenance
                    if self.host_maintenance
                    else NativeBrokerCommand.select
                )
                try:
                    command = select(
                        NativeBrokerConfig(
                            path=str(installed_broker),
                            allow_development=True,
                        )
                    )
                except NativeClientError as exc:
                    raise CoordinatorError(str(exc)) from exc
                timeline.append(("drain-selected", command.identity.version))
            if maintenance is not None:
                # The broker keeps the existing marker's ID; a wait returns once it is drained
                # and its owner has exited, when nothing is left queued to cancel.
                maintenance.update(state="drained", live=0, broker_pid=None)
                receipt = dict(maintenance)
                if cancel_queued:
                    receipt.update(cancelled_queued_ids=[], cancelled_queued_count=0)
                return receipt
            receipt = {
                "state": "drained",
                "drain_id": drain_id,
                "reason": reason,
                "started_at": "2026-09-02T17:00:00Z",
                "protocol": 5,
                "live": 0,
                "broker_pid": None,
            }
            maintenance = dict(receipt)
            if cancel_queued:
                receipt.update(cancelled_queued_ids=["check-queued"], cancelled_queued_count=1)
            return receipt

        def resume(self, drain_id):
            timeline.append(("resume", drain_id))
            if spool is not None:
                return self._spool().resume(drain_id)
            nonlocal maintenance
            assert maintenance is not None and maintenance["drain_id"] == drain_id
            maintenance = None
            return {"state": "open", "drain_id": drain_id, "resumed": True}

        def _owned(self) -> bool:
            return state["service"] and probes["count"] >= ownership_after

        def ping(self, *, timeout=None):
            probes["count"] += 1
            timeline.append(("ping", probes["count"]))
            if not self._owned():
                if starting:
                    raise CoordinatorError("native broker expected (expected-build) is starting; phase=starting", code="broker-starting")
                raise CoordinatorError(f"no gate broker owns {self.state_dir}")
            return {"protocol": 5}

        def submit(self, command, **metadata):
            if not self._owned():
                raise CoordinatorError(f"no gate broker owns {self.state_dir}")
            timeline.append(
                ("proof-submit", {"command": list(command), "metadata": metadata})
            )
            return "check-native-host-proof"

    def fake_wait(client, run_id):
        timeline.append(("proof-wait", run_id))
        return _proof() if proof is None else proof

    monkeypatch.setattr(native_host.subprocess, "run", fake_run)
    monkeypatch.setattr(native_host, "CoordinatorClient", Client)
    monkeypatch.setattr(native_host, "wait", fake_wait)
    return native_host, timeline, clients


def test_upgrade_stages_before_drain_and_proves_the_restarted_host(
    monkeypatch,
    tmp_path: Path,
):
    """Within one release line the single command drains, activates, and proves the host."""
    native_host, timeline, clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
    )

    installer = package.parent / "install-native-host"
    checker = package.parent / "check-native-host-package"
    probe = package.parent / "test-native-host-enforcement"
    assert timeline == [
        ("command", [str(checker), str(package)]),
        (
            "command",
            [str(native_host.INSTALLED_BROKER), "identity", "--json"],
        ),
        (
            "command",
            [str(native_host.SUDO), str(installer), "stage", str(package)],
        ),
        (
            "drain",
            {"reason": f"native host upgrade to {__version__}", "wait": True},
        ),
        ("command", [str(native_host.SUDO), "-v"]),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "stop", native_host.SERVICE],
        ),
        (
            "command",
            [
                str(native_host.SUDO),
                str(installer),
                "activate",
                str(state_dir),
                "--drain-id",
                "drain-0123456789ab",
            ],
        ),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "daemon-reload"],
        ),
        ("resume", "drain-0123456789ab"),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "start", native_host.SERVICE],
        ),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "is-active", "--quiet", native_host.SERVICE],
        ),
        (
            "command",
            [str(native_host.INSTALLED_BROKER), "identity", "--json"],
        ),
        ("ping", 1),
        (
            "proof-submit",
            {
                "command": [str(probe)],
                "metadata": {
                    "checkout": str(checkout),
                    "kind": "check",
                    "label": f"native host enforcement {__version__}",
                    "resources": {"cpu": 1},
                    "learned_claims": False,
                },
            },
        ),
        ("proof-wait", "check-native-host-proof"),
    ]
    assert all(client.autostart is False for client in clients)
    assert all(
        (package.parent / name).stat().st_mode & 0o777 == 0o755
        for name in (
            "check-native-host-package",
            "install-native-host",
            "test-native-host-enforcement",
        )
    )
    assert result == {
        "state": "complete",
        "operation": "upgrade",
        "version": __version__,
        "previous_version": SAME_LINE,
        "package": str(package),
        "drain_id": "drain-0123456789ab",
        "drain": {
            "state": "drained",
            "drain_id": "drain-0123456789ab",
            "reason": f"native host upgrade to {__version__}",
            "started_at": "2026-09-02T17:00:00Z",
            "protocol": 5,
            "live": 0,
            "broker_pid": None,
        },
        "resume": {
            "state": "open",
            "drain_id": "drain-0123456789ab",
            "resumed": True,
        },
        "service": "active",
        "identity": IDENTITY,
        "local_image_bwrap": False,
        "proof_run_id": "check-native-host-proof",
        "proof": _proof(),
    }


@pytest.mark.parametrize("supported", [True, False])
def test_upgrade_passes_cancel_queued_to_the_outgoing_broker(monkeypatch, tmp_path, supported):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch, unsupported_cancel_queued=not supported,
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    if supported:
        result = native_host.upgrade_native_host(package, state_dir=state_dir, cancel_queued=True)
        assert result["drain"]["cancelled_queued_ids"] == ["check-queued"]
        assert result["drain"]["cancelled_queued_count"] == 1
    else:
        with pytest.raises(CoordinatorError, match="rerun without --cancel-queued") as refused:
            native_host.upgrade_native_host(package, state_dir=state_dir, cancel_queued=True)
        assert refused.value.code == "native-host-upgrade-cancel-queued-unsupported"
        commands = [value for kind, value in timeline if kind == "command"]
        assert not any("stop" in command or "activate" in command for command in commands)
        assert not any(kind == "resume" for kind, _ in timeline)

    assert [value for kind, value in timeline if kind == "drain"] == [{
        "reason": f"native host upgrade {SAME_LINE} -> {__version__}",
        "wait": True,
        "cancel_queued": True,
    }]


def test_upgrade_drains_a_previous_minor_installed_broker(monkeypatch, tmp_path: Path):
    outgoing = _outgoing_broker(tmp_path / "outgoing-broker", version="0.4.1")
    native_host, timeline, clients = _install_fakes(
        monkeypatch,
        installed_broker=outgoing,
        outgoing_drain="drained",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
    )

    assert result["state"] == "complete"
    assert result["version"] == __version__
    assert ("drain-selected", "0.4.1") in timeline
    assert clients[0].host_maintenance is True
    assert clients[1].host_maintenance is False

def _upgrade_paths(native_host, monkeypatch, tmp_path: Path) -> tuple[Path, Path, Path]:
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    return package, state_dir, checkout


def _checks(native_host, package: Path) -> list[tuple[str, object]]:
    """What every upgrade does before it may refuse: validate the bundle, read the broker."""
    return [
        ("command", [str(package.parent / "check-native-host-package"), str(package)]),
        ("command", [str(native_host.INSTALLED_BROKER), "identity", "--json"]),
    ]


def _line(version: str) -> str:
    return ".".join(version.split(".")[:2])


RELEASE_LINE_CHANGES = pytest.mark.parametrize(
    ("active_version", "options", "verb"),
    [
        (PREVIOUS_LINE, {}, "upgrade"),
        (NEXT_LINE, {"allow_downgrade": True}, "downgrade"),
    ],
    ids=["upgrade", "downgrade"],
)


@RELEASE_LINE_CHANGES
@pytest.mark.parametrize("outgoing_drain", [None, "draining"], ids=["open", "draining"])
def test_a_release_line_change_refuses_before_staging_until_the_outgoing_drain_is_complete(
    monkeypatch, tmp_path: Path, active_version, options, verb, outgoing_drain
):
    """The client changes only after the outgoing broker drained: nothing of either line runs."""
    native_host, timeline, clients = _install_fakes(
        monkeypatch, active_version=active_version, outgoing_drain=outgoing_drain
    )
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    with pytest.raises(CoordinatorError) as refused:
        native_host.upgrade_native_host(
            package, state_dir=state_dir, checkout=checkout, **options
        )

    assert refused.value.code == "native-host-upgrade-drain-required"
    message = str(refused.value)
    observed = (
        "the outgoing broker is open"
        if outgoing_drain is None
        else f"the outgoing broker is still draining as {OUTGOING_DRAIN_ID}"
    )
    steps = [
        observed,
        "nothing was changed",
        f"1. run `agc drain` (or `agc drain --cancel-queued`) with an agc {_line(active_version)} client",
        "until it reports `drained`",
        f"2. {verb} the client to {__version__} with the installer it came from",
        "3. run `agc host upgrade` again, which continues from that drain",
    ]
    assert all(step in message for step in steps), message
    assert [message.index(step) for step in steps] == sorted(
        message.index(step) for step in steps
    )
    assert timeline == [*_checks(native_host, package), ("drain-status", None)]
    assert [client.host_maintenance for client in clients] == [True]


@RELEASE_LINE_CHANGES
@pytest.mark.parametrize("outgoing_drain", [None, "drained"], ids=["open", "drained"])
def test_a_release_line_change_refuses_cancel_queued_and_points_to_the_drain(
    monkeypatch, tmp_path: Path, active_version, options, verb, outgoing_drain
):
    """Queued work is cancelled by the drain before the client changes; by then none is queued."""
    native_host, timeline, clients = _install_fakes(
        monkeypatch, active_version=active_version, outgoing_drain=outgoing_drain
    )
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    with pytest.raises(CoordinatorError) as refused:
        native_host.upgrade_native_host(
            package, state_dir=state_dir, checkout=checkout, cancel_queued=True, **options
        )

    assert refused.value.code == "native-host-upgrade-cancel-queued-release-line"
    message = str(refused.value)
    assert f"from {active_version} to {__version__}" in message
    assert (
        f"run `agc drain --cancel-queued` with an agc {_line(active_version)} client" in message
    ), message
    assert "without --cancel-queued" in message
    assert "nothing was changed" in message
    assert timeline == _checks(native_host, package)
    assert clients == []


@pytest.mark.parametrize("outgoing_drain", ["drained", "drained-owner-running"])
def test_a_release_line_change_continues_from_the_completed_drain_under_its_id(
    monkeypatch, tmp_path: Path, outgoing_drain
):
    """Step 3 checks the drain first, then stages, activates, and resumes that same drain."""
    native_host, timeline, clients = _install_fakes(
        monkeypatch, active_version=PREVIOUS_LINE, outgoing_drain=outgoing_drain
    )
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
        progress=lambda line: timeline.append(("progress", line)),
    )

    installer = package.parent / "install-native-host"
    assert timeline[:12] == [
        *_checks(native_host, package),
        ("drain-status", None),
        ("progress", f"AGCoord: upgrading {PREVIOUS_LINE} -> {__version__}"),
        ("command", [str(native_host.SUDO), str(installer), "stage", str(package)]),
        ("drain", {"reason": f"native host upgrade to {__version__}", "wait": True}),
        ("command", [str(native_host.SUDO), "-v"]),
        ("command", [str(native_host.SYSTEMCTL), "--user", "stop", native_host.SERVICE]),
        (
            "command",
            [
                str(native_host.SUDO),
                str(installer),
                "activate",
                str(state_dir),
                "--drain-id",
                OUTGOING_DRAIN_ID,
            ],
        ),
        ("command", [str(native_host.SYSTEMCTL), "--user", "daemon-reload"]),
        ("resume", OUTGOING_DRAIN_ID),
        ("command", [str(native_host.SYSTEMCTL), "--user", "start", native_host.SERVICE]),
    ]
    assert result["state"] == "complete"
    assert result["previous_version"] == PREVIOUS_LINE
    assert result["drain_id"] == OUTGOING_DRAIN_ID
    assert result["drain"] == {
        "state": "drained",
        "drain_id": OUTGOING_DRAIN_ID,
        "reason": "maintenance",
        "started_at": "2026-09-02T16:00:00Z",
        "protocol": 5,
        "live": 0,
        "broker_pid": None,
    }
    assert [client.host_maintenance for client in clients] == [True, False, False]


def test_a_release_line_change_refuses_a_real_open_outgoing_broker_and_leaves_it_open(
    monkeypatch, tmp_path: Path
):
    spool = tmp_path / "spool"
    outgoing = RunningCoordinator(spool, capacities={"jobs": 1}, idle_timeout=None)
    try:
        operator = outgoing.start()
        native_host, timeline, _clients = _install_fakes(
            monkeypatch, active_version=PREVIOUS_LINE, spool=spool
        )
        package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

        with pytest.raises(CoordinatorError) as refused:
            native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)

        assert refused.value.code == "native-host-upgrade-drain-required"
        assert "the outgoing broker is open" in str(refused.value)
        assert timeline == [*_checks(native_host, package), ("drain-status", None)]
        with pytest.raises(CoordinatorError) as still_open:
            operator.drain_status()
        assert still_open.value.code == "broker-not-draining"
        assert outgoing.is_running()
    finally:
        outgoing.stop()


@pytest.mark.parametrize("owner", ["still-running", "exited"])
def test_a_release_line_change_continues_from_a_real_brokers_completed_drain(
    monkeypatch, tmp_path: Path, owner
):
    """The outgoing broker keeps the drain the operator completed, and the upgrade activates
    and resumes exactly that drain: after the broker exited, or while the broker, having
    committed ``drained``, still waits for a process left in its cgroup before it exits."""
    spool = tmp_path / "spool"
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    left = subprocess.Popen(["sleep", "600"], stdin=subprocess.DEVNULL)
    (cgroup / "cgroup.procs").write_text(f"{left.pid}\n", encoding="utf-8")
    outgoing = RunningCoordinator(
        spool,
        capacities={"jobs": 1},
        idle_timeout=None,
        options=["--cleanup-grace", "600", "--cleanup-cgroup", str(cgroup)],
    )

    def release_left_process() -> None:
        if left.poll() is None:
            left.kill()
        left.wait(timeout=HANG_GUARD)

    waited: list[dict[str, object]] = []

    def on_drain_wait(receipt: dict[str, object]) -> None:
        waited.append(receipt)
        release_left_process()

    try:
        operator = outgoing.start()
        drain_id = operator.drain(reason="before the client changes", wait=False)["drain_id"]
        completed = wait_for(
            lambda: (status := operator.drain_status())["state"] == "drained" and status,
            "the outgoing broker never committed drained",
            timeout=HANG_GUARD,
        )
        assert completed["drain_id"] == drain_id
        assert completed["broker_pid"] == outgoing.pid
        if owner == "exited":
            release_left_process()
            assert outgoing.wait(timeout=HANG_GUARD) == 0
        native_host, timeline, _clients = _install_fakes(
            monkeypatch,
            active_version=PREVIOUS_LINE,
            spool=spool,
            on_drain_wait=on_drain_wait,
        )
        package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

        result = native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)

        assert result["state"] == "complete"
        assert result["drain_id"] == drain_id
        assert result["drain"]["reason"] == "before the client changes"
        assert result["drain"]["broker_pid"] is None
        if owner == "still-running":
            # The upgrade's drain waited for the drained broker to exit before stopping it.
            assert waited[0]["broker_pid"] == completed["broker_pid"]
            assert all(
                (receipt["state"], receipt["drain_id"]) == ("drained", drain_id)
                for receipt in waited
            )
            assert outgoing.wait(timeout=HANG_GUARD) == 0
        else:
            assert waited == []
        installer = package.parent / "install-native-host"
        assert (
            "command",
            [str(native_host.SUDO), str(installer), "activate", str(state_dir), "--drain-id", drain_id],
        ) in timeline
        assert ("resume", drain_id) in timeline
        with pytest.raises(CoordinatorError) as reopened:
            operator.drain_status()
        assert reopened.value.code == "broker-not-draining"
    finally:
        release_left_process()
        outgoing.stop()


def test_upgrade_waits_for_spool_ownership_after_starting_the_service(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, clients = _install_fakes(monkeypatch, ownership_after=2)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
    )

    assert result["state"] == "complete"
    assert result["proof_run_id"] == "check-native-host-proof"
    probes = [entry for entry in timeline if entry[0] == "ping"]
    assert len(probes) == 2
    assert timeline.index(("ping", 2)) < next(
        index for index, entry in enumerate(timeline) if entry[0] == "proof-submit"
    )

def test_activation_failure_leaves_the_exact_drain_and_service_stopped(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        activation_status=1,
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-upgrade-incomplete"
    assert "drain-0123456789ab" in str(raised.value)
    assert "service remains stopped" in str(raised.value)
    assert "coordinator remains drained" in str(raised.value)
    commands = [value for kind, value in timeline if kind == "command"]
    assert any("activate" in command for command in commands)
    assert not any("daemon-reload" in command for command in commands)
    assert not any("start" in command for command in commands)
    assert not any(kind == "resume" for kind, _value in timeline)
    assert not any(kind == "proof-submit" for kind, _value in timeline)


def test_invalid_helper_sidecar_refuses_before_privilege_or_drain(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (package.parent / "install-native-host.sha256").write_text(
        f"{'0' * 64}  install-native-host\n",
        encoding="ascii",
    )

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-bundle-invalid"
    assert "checksum" in str(raised.value)
    assert timeline == []


def test_upgrade_refuses_from_an_admitted_job_before_touching_the_bundle(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    monkeypatch.setenv(RUN_ID_ENV, "check-parent")

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(package, checkout=tmp_path)

    assert raised.value.code == "native-host-upgrade-nested"
    assert timeline == []


def test_managed_host_operations_refuse_an_ambient_state_override_before_work(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    monkeypatch.setenv(STATE_DIR_ENV, str(tmp_path / "alternate-state"))

    with pytest.raises(CoordinatorError) as raised:
        native_host.install_native_host(package, checkout=tmp_path)

    assert raised.value.code == "native-host-state-invalid"
    assert "AGCOORD_STATE_DIR" in str(raised.value)
    assert timeline == []


def test_install_prepares_a_fresh_greedy_capacity_and_activates_without_a_drain(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    monkeypatch.setattr(native_host, "_cpu_capacity", lambda: 6)
    monkeypatch.setattr(native_host, "_memory_capacity", lambda **_options: 16 * 1024**3)
    monkeypatch.setattr(native_host, "_delegated_controllers", lambda _root: {"cpu", "memory"})

    result = native_host.install_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
    )

    installer = package.parent / "install-native-host"
    checker = package.parent / "check-native-host-package"
    probe = package.parent / "test-native-host-enforcement"
    assert timeline == [
        ("command", [str(checker), str(package)]),
        (
            "command",
            [str(native_host.SUDO), str(installer), "stage", str(package)],
        ),
        ("command", [str(native_host.SUDO), "-v"]),
        (
            "command",
            [
                str(native_host.SUDO),
                str(installer),
                "activate",
                str(state_dir),
            ],
        ),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "daemon-reload"],
        ),
        (
            "command",
            [
                str(native_host.SYSTEMCTL),
                "--user",
                "enable",
                "--now",
                native_host.SERVICE,
            ],
        ),
        (
            "command",
            [str(native_host.SYSTEMCTL), "--user", "is-active", "--quiet", native_host.SERVICE],
        ),
        (
            "command",
            [str(native_host.INSTALLED_BROKER), "identity", "--json"],
        ),
        ("ping", 1),
        (
            "proof-submit",
            {
                "command": [str(probe)],
                "metadata": {
                    "checkout": str(checkout),
                    "kind": "check",
                    "label": f"native host enforcement {__version__}",
                    "resources": {"cpu": 1},
                    "learned_claims": False,
                },
            },
        ),
        ("proof-wait", "check-native-host-proof"),
    ]
    assert all(client.autostart is False for client in clients)
    assert not any(kind in {"drain", "resume"} for kind, _value in timeline)
    configuration = json.loads((state_dir / "config.json").read_text())
    assert configuration["capacities"] == {"cpu": 6, "jobs": 6, "memory": 16 * 1024**3}
    assert configuration["bindings"]["memory"] == {
        "kind": "memory",
        "unit": "bytes",
        "mode": "required",
        "backend": "cgroup-v2",
    }
    assert configuration["bindings"]["cpu"] == {
        "kind": "cpu",
        "unit": "logical-cpu",
        "mode": "required",
        "backend": "cgroup-v2",
    }
    assert configuration["native_broker"] == {
        "path": "/usr/libexec/agcoord/agcoord-broker",
        "allow_development": False,
        "managed_service": True,
    }
    assert state_dir.stat().st_mode & 0o777 == 0o700
    assert (state_dir / "config.json").stat().st_mode & 0o777 == 0o600
    assert result == {
        "state": "complete",
        "operation": "install",
        "version": __version__,
        "package": str(package),
        "service": "active",
        "identity": IDENTITY,
        "local_image_bwrap": False,
        "proof_run_id": "check-native-host-proof",
        "proof": _proof(),
    }


def test_same_version_upgrade_can_toggle_local_image_bwrap_without_short_circuiting(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch, active_version=__version__)
    marker = tmp_path / "active-local-image-bwrap"
    installed_bwrap = tmp_path / "agcoord-image-bwrap"
    monkeypatch.setattr(native_host, "ACTIVE_IMAGE_BWRAP_MARKER", marker)
    monkeypatch.setattr(native_host, "INSTALLED_IMAGE_BWRAP", installed_bwrap)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    package = _release_bundle(tmp_path)

    unchanged = native_host.upgrade_native_host(
        package, state_dir=state_dir, checkout=checkout
    )
    assert unchanged["state"] == "unchanged"
    assert unchanged["local_image_bwrap"] is False

    enabled = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
        enable_local_image_bwrap=True,
    )
    assert enabled["state"] == "complete"
    assert enabled["local_image_bwrap"] is True
    commands = [value for kind, value in timeline if kind == "command"]
    assert any("--enable-local-image-bwrap" in cmd for cmd in commands if "activate" in cmd)

    # Active host now has opt-in enabled; toggling back off proceeds instead of returning unchanged.
    marker.write_text("enabled\n", encoding="utf-8")
    installed_bwrap.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    disabled = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
        enable_local_image_bwrap=False,
    )
    assert disabled["state"] == "complete"
    assert disabled["local_image_bwrap"] is False
    commands = [value for kind, value in timeline if kind == "command"]
    assert any("--disable-local-image-bwrap" in cmd for cmd in commands if "activate" in cmd)


def test_host_cli_rejects_enable_local_image_bwrap_with_user_mode(
    tmp_path: Path, capsys
):
    from agcoord import cli

    exit_code = cli.main(
        [
            "--state-dir",
            str(tmp_path / "state"),
            "host",
            "install",
            "--user",
            "--enable-local-image-bwrap",
        ]
    )
    assert exit_code != 0
    assert "--user" in capsys.readouterr().err


def test_upgrade_proof_failure_reports_the_exact_open_restarted_state(
    monkeypatch,
    tmp_path: Path,
):
    failed_proof = _proof()
    failed_proof["status"] = "failed"
    failed_proof["exit_status"] = 1
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        proof=failed_proof,
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-upgrade-incomplete"
    assert "drain-0123456789ab" in str(raised.value)
    assert "coordinator is open" in str(raised.value)
    assert "service was started but verification failed" in str(raised.value)
    assert any(kind == "proof-wait" for kind, _value in timeline)


def test_install_proof_failure_stops_the_unproved_fresh_service(
    monkeypatch,
    tmp_path: Path,
):
    failed_proof = _proof()
    failed_proof["status"] = "failed"
    failed_proof["exit_status"] = 1
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        proof=failed_proof,
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    with pytest.raises(CoordinatorError) as raised:
        native_host.install_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-install-incomplete"
    assert "unproved service was disabled and stopped" in str(raised.value)
    assert timeline[-1] == (
        "command",
        [
            str(native_host.SYSTEMCTL),
            "--user",
            "disable",
            "--now",
            native_host.SERVICE,
        ],
    )


def test_install_preserves_a_safe_existing_multi_resource_configuration(
    monkeypatch,
    tmp_path: Path,
):
    native_host, _timeline, _clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=False)
    config = state_dir / "config.json"
    document = json.loads(config.read_text(encoding="utf-8"))
    document["capacities"].update(
        {
            "memory": 32 * 1024**3,
            "ramdisk": 8 * 1024**3,
            "disk": 200 * 1024**3,
        }
    )
    config.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    config.chmod(0o600)
    original = config.read_bytes()
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    result = native_host.install_native_host(
        package,
        state_dir=state_dir,
        checkout=tmp_path,
    )

    assert result["state"] == "complete"
    assert config.read_bytes() == original


def test_upgrade_refuses_a_malformed_drain_receipt_before_stopping_the_service(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        drain_id="not-a-drain-id",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-upgrade-drain-invalid"
    commands = [value for kind, value in timeline if kind == "command"]
    assert not any("stop" in command for command in commands)
    assert not any("activate" in command for command in commands)


def test_client_and_host_versions_must_match_before_privilege_or_drain(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch)
    mismatched_identity = {**IDENTITY, "version": "0.3.999"}
    package = _release_bundle(tmp_path, identity=mismatched_identity)

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(package, checkout=tmp_path)

    assert raised.value.code == "native-host-version-mismatch"
    assert "matching client first" in str(raised.value)
    assert timeline == [
        (
            "command",
            [str(package.parent / "check-native-host-package"), str(package)],
        )
    ]


def test_install_refuses_an_existing_queue_before_privileged_host_changes(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(monkeypatch)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    with pytest.raises(CoordinatorError) as raised:
        native_host.install_native_host(
            package,
            state_dir=state_dir,
            checkout=tmp_path,
        )

    assert raised.value.code == "native-host-state-invalid"
    assert "agc host upgrade" in str(raised.value)
    assert timeline == [
        (
            "command",
            [str(package.parent / "check-native-host-package"), str(package)],
        )
    ]


@pytest.mark.parametrize("operation", ["install", "upgrade"])
def test_install_and_upgrade_outside_git_repository_prepare_real_proof_submission(
    monkeypatch,
    tmp_path: Path,
    operation,
):
    from agcoord.queue import CoordinatorClient as RealCoordinatorClient

    real_run = subprocess.run
    native_host, _timeline, _clients = _install_fakes(monkeypatch)
    fake_run = native_host.subprocess.run

    def run_allowing_git(arguments, **options):
        command = [str(value) for value in arguments]
        if command[:1] == ["git"]:
            return real_run(arguments, **options)
        return fake_run(arguments, **options)

    monkeypatch.setattr(native_host.subprocess, "run", run_allowing_git)
    fake_client_cls = native_host.CoordinatorClient
    proof_submissions: list[tuple[Path, str, str]] = []

    class ValidatingClient(fake_client_cls):
        def submit(self, command, **metadata):
            prepared = RealCoordinatorClient._prepare_submission(
                self,
                checkout=metadata["checkout"],
                repository=metadata.get("repository"),
                branch=metadata.get("branch"),
                head_sha=metadata.get("head_sha"),
                caller_pid=metadata.get("caller_pid"),
                environment=metadata.get("environment"),
                exact_head=False,
            )
            proof_submissions.append(
                (Path(prepared.identity.checkout), prepared.identity.repository, prepared.branch)
            )
            assert Path(prepared.identity.checkout).is_dir()
            return super().submit(command, **metadata)

    monkeypatch.setattr(native_host, "CoordinatorClient", ValidatingClient)
    original_wait = native_host.wait

    def wait_checking_checkout_alive(client, run_id):
        assert proof_submissions[-1][0].is_dir()
        return original_wait(client, run_id)

    monkeypatch.setattr(native_host, "wait", wait_checking_checkout_alive)
    package = _release_bundle(tmp_path)
    non_git_home = tmp_path / "home"
    non_git_home.mkdir()
    monkeypatch.chdir(non_git_home)

    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=operation == "upgrade")
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    run = getattr(native_host, f"{operation}_native_host")
    assert run(package, state_dir=state_dir)["state"] == "complete"

    assert len(proof_submissions) == 1
    for temporary_checkout, repository_name, branch_name in proof_submissions:
        assert temporary_checkout != non_git_home
        assert repository_name == "agcoord-native-host-proof"
        assert branch_name == "main"
        assert not temporary_checkout.exists()


def test_upgrade_exits_without_draining_when_active_broker_matches_client_release(
    monkeypatch,
    tmp_path: Path,
):
    from agcoord import cli

    native_host, timeline, clients = _install_fakes(
        monkeypatch,
        active_version=__version__,
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    output = io.StringIO()
    exit_code = cli.run(
        cli.build_parser().parse_args(
            ["--state-dir", str(state_dir), "host", "upgrade", str(package)]
        ),
        out=output,
    )

    assert exit_code == 0
    lines = output.getvalue().splitlines()
    assert len(lines) == 2
    assert __version__ in lines[0]
    assert f"already at {__version__}" in lines[1]
    assert all(client.autostart is False for client in clients)
    assert not any(kind in {"drain", "resume", "proof-submit"} for kind, _value in timeline)
    assert _changes(native_host, timeline) == []


def _changes(native_host, timeline) -> list[list[str]]:
    """The commands that change the host: every ``sudo`` and every ``systemctl`` but a query."""
    return [
        value
        for kind, value in timeline
        if kind == "command"
        and (
            value[0] == str(native_host.SUDO)
            or (value[0] == str(native_host.SYSTEMCTL) and value[2] != "is-active")
        )
    ]


def _service(native_host, *verbs: str) -> list[list[str]]:
    return [
        [str(native_host.SYSTEMCTL), "--user", verb]
        + ([] if verb == "daemon-reload" else [native_host.SERVICE])
        for verb in verbs
    ]


@pytest.mark.parametrize("bwrap", [None, True])
def test_retry_finishes_an_upgrade_that_stopped_between_activation_and_resume(
    monkeypatch, tmp_path: Path, bwrap
):
    """The retry resumes the retained drain, starts and proves the host, without ``sudo``."""
    failing = {"daemon-reload"}
    native_host, timeline, clients = _install_fakes(monkeypatch, failing=failing)
    installed_bwrap = tmp_path / "agcoord-image-bwrap"
    monkeypatch.setattr(native_host, "INSTALLED_IMAGE_BWRAP", installed_bwrap)
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)
    options = {
        "state_dir": state_dir,
        "checkout": checkout,
        "enable_local_image_bwrap": bwrap,
    }

    with pytest.raises(CoordinatorError) as interrupted:
        native_host.upgrade_native_host(package, **options)
    assert interrupted.value.code == "native-host-upgrade-incomplete"
    assert "coordinator remains drained; service remains stopped" in str(interrupted.value)
    if bwrap:
        installed_bwrap.write_text("activated\n", encoding="utf-8")

    # The cause persists: the retry fails again rather than claiming nothing is left to do.
    with pytest.raises(CoordinatorError) as repeated:
        native_host.upgrade_native_host(package, **options)
    assert repeated.value.code == "native-host-upgrade-incomplete"
    assert "drain-0123456789ab" in str(repeated.value)
    assert "coordinator remains drained; service remains stopped" in str(repeated.value)

    failing.clear()
    timeline.clear()
    result = native_host.upgrade_native_host(package, **options)

    assert result["state"] == "complete"
    assert result["version"] == result["previous_version"] == __version__
    assert result["drain_id"] == "drain-0123456789ab"
    assert result["drain"]["state"] == "drained"
    assert result["resume"] == {
        "state": "open",
        "drain_id": "drain-0123456789ab",
        "resumed": True,
    }
    assert result["service"] == "active"
    assert result["identity"] == IDENTITY
    assert result["local_image_bwrap"] is bool(bwrap)
    assert result["proof_run_id"] == "check-native-host-proof"
    assert result["proof"] == _proof()
    assert _changes(native_host, timeline) == _service(native_host, "daemon-reload", "start")
    kinds = [kind for kind, _value in timeline]
    assert "drain" not in kinds
    start = ("command", *_service(native_host, "start"))
    assert timeline.index(("resume", "drain-0123456789ab")) < timeline.index(start)
    assert timeline.index(start) < kinds.index("proof-submit") < kinds.index("proof-wait")
    assert all(client.autostart is False for client in clients)

    # Once finished, the same command has nothing left to do.
    assert native_host.upgrade_native_host(package, **options)["state"] == "unchanged"


def test_retry_finishes_an_upgrade_that_stopped_after_resume(monkeypatch, tmp_path: Path):
    failing = {"start"}
    native_host, timeline, _clients = _install_fakes(monkeypatch, failing=failing)
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    for _attempt in range(2):
        with pytest.raises(CoordinatorError) as interrupted:
            native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)
        assert interrupted.value.code == "native-host-upgrade-incomplete"
        assert "coordinator is open; service remains stopped" in str(interrupted.value)

    failing.clear()
    timeline.clear()
    result = native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)

    assert result["state"] == "complete"
    assert "drain_id" not in result
    assert "resume" not in result
    assert result["proof"] == _proof()
    assert _changes(native_host, timeline) == _service(native_host, "daemon-reload", "start")
    assert not any(kind in {"drain", "resume"} for kind, _value in timeline)


def test_an_active_service_that_does_not_serve_the_spool_is_not_unchanged(
    monkeypatch, tmp_path: Path
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch, active_version=__version__, ownership_after=3
    )
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    result = native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)

    assert result["state"] == "complete"
    assert ("proof-wait", "check-native-host-proof") in timeline


@pytest.mark.parametrize(
    ("guard", "code", "guidance"),
    [
        ("recovering", "host-recovery-required", "agc host recover"),
        ("draining", "native-host-upgrade-drain-incomplete", "2 queued or running jobs"),
        (
            "drained-owner-running",
            "native-host-upgrade-drain-incomplete",
            f"process {OUTGOING_PID}",
        ),
    ],
)
@pytest.mark.parametrize("service_active", [True, False])
def test_same_release_upgrade_refuses_an_unfinished_guard_without_changing_the_host(
    monkeypatch, tmp_path: Path, guard, code, guidance, service_active
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        active_version=__version__,
        outgoing_drain=guard,
        service_active=service_active,
    )
    package, state_dir, checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

    with pytest.raises(CoordinatorError) as refused:
        native_host.upgrade_native_host(package, state_dir=state_dir, checkout=checkout)

    assert refused.value.code == code
    assert guidance in str(refused.value)
    expected_id = OUTGOING_RECOVERY_ID if guard == "recovering" else OUTGOING_DRAIN_ID
    assert expected_id in str(refused.value)
    assert _changes(native_host, timeline) == []
    assert not any(
        kind in {"drain", "resume", "proof-submit"} for kind, _value in timeline
    )


def test_retry_reopens_a_real_drained_spool_under_its_exact_id(
    monkeypatch, tmp_path: Path, capsys
):
    """The public command resumes the drain a real broker completed and says what it did."""
    from agcoord import cli

    spool = tmp_path / "spool"
    outgoing = RunningCoordinator(spool, capacities={"jobs": 1}, idle_timeout=None)
    try:
        operator = outgoing.start()
        drain_id = operator.drain(reason="interrupted upgrade", wait=True)["drain_id"]
        assert outgoing.wait(timeout=HANG_GUARD) == 0
        native_host, _timeline, _clients = _install_fakes(
            monkeypatch, active_version=__version__, spool=spool, service_active=False
        )
        package, state_dir, _checkout = _upgrade_paths(native_host, monkeypatch, tmp_path)

        assert cli.main(["--state-dir", str(state_dir), "host", "upgrade", str(package)]) == 0

        output = capsys.readouterr().out
        assert "nothing to upgrade" not in output
        assert f"finished the interrupted activation of native host {__version__}" in output
        assert f"resumed {drain_id}" in output
        with pytest.raises(CoordinatorError) as reopened:
            operator.drain_status()
        assert reopened.value.code == "broker-not-draining"
    finally:
        outgoing.stop()


@pytest.mark.parametrize("partial", ["file", "identity"])
def test_retry_reactivates_when_the_installed_files_are_not_all_from_the_package(
    monkeypatch, tmp_path: Path, partial
):
    """An activation that stopped partway through is redone, not finished without its files."""
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        active_version=__version__,
        outgoing_drain="drained",
        service_active=False,
    )
    installed = tmp_path / "agcoord-image"
    installed.write_bytes(b"previous release")
    expected = b"this release" if partial == "file" else b"previous release"
    identity = {**IDENTITY, "build": "sha256:" + "b" * 64} if partial == "identity" else IDENTITY
    package = _release_bundle(
        tmp_path,
        identity=identity,
        files={str(installed): hashlib.sha256(expected).hexdigest()},
    )
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    if partial == "identity":
        # The double installs IDENTITY, so its activation of another build is caught afterwards.
        with pytest.raises(CoordinatorError, match="does not match the selected package"):
            native_host.upgrade_native_host(package, state_dir=state_dir, checkout=tmp_path)
    else:
        result = native_host.upgrade_native_host(
            package, state_dir=state_dir, checkout=tmp_path
        )
        assert result["state"] == "complete"
        assert result["drain_id"] == OUTGOING_DRAIN_ID

    activated = [value for value in _changes(native_host, timeline) if "activate" in value]
    assert len(activated) == 1
    assert activated[0][-2:] == ["--drain-id", OUTGOING_DRAIN_ID]


@pytest.mark.parametrize("opted_in", [False, True])
@pytest.mark.parametrize("stale", [None, "image", "profile", "nested-bwrap"])
def test_retry_checks_the_files_the_local_image_bwrap_state_installs(
    monkeypatch, tmp_path: Path, opted_in, stale
):
    """Each opt-in state is complete with its own profile and entrypoints, and only those."""
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        active_version=__version__,
        outgoing_drain="drained",
        service_active=False,
    )
    profile = tmp_path / "installed-profile"
    monkeypatch.setattr(native_host, "PACKAGED_PROFILE", str(profile))
    image = Path(native_host.PACKAGED_IMAGE)
    nested = Path(native_host.PACKAGED_NESTED_BWRAP)

    def digest(content: bytes) -> str:
        return hashlib.sha256(content).hexdigest()

    package = _release_bundle(
        tmp_path,
        files={
            str(image): digest(b"image"),
            str(nested): digest(b"bwrap"),
            str(profile): digest(b"base profile"),
            native_host.PACKAGED_BWRAP_PROFILE: digest(b"opt-in profile"),
        },
    )
    nested.parent.mkdir(parents=True)
    image.write_bytes(b"image")
    profile.write_bytes(b"opt-in profile" if opted_in else b"base profile")
    if opted_in:
        nested.write_bytes(b"bwrap")
        native_host.INSTALLED_IMAGE_BWRAP.write_bytes(b"image")
    if stale is not None:
        {"image": image, "profile": profile, "nested-bwrap": nested}[stale].write_bytes(b"old")
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    result = native_host.upgrade_native_host(package, state_dir=state_dir, checkout=tmp_path)

    assert result["state"] == "complete"
    assert result["local_image_bwrap"] is opted_in
    # Without the opt-in a nested bwrap is not part of the installation, so it proves nothing.
    reactivates = stale is not None and (opted_in or stale != "nested-bwrap")
    activated = any("activate" in value for value in _changes(native_host, timeline))
    assert activated is reactivates


def test_upgrade_refuses_older_client_before_draining_without_allow_downgrade(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, clients = _install_fakes(
        monkeypatch,
        active_version="99.0.0",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=checkout,
        )

    assert raised.value.code == "native-host-upgrade-downgrade-refused"
    message = str(raised.value)
    assert "99.0.0" in message
    assert __version__ in message
    assert "rollback" in message.lower()
    assert "--allow-downgrade" in message
    assert clients == []
    assert not any(kind == "drain" for kind, _value in timeline)
    commands = [value for kind, value in timeline if kind == "command"]
    assert not any("stage" in command for command in commands)
    assert not any("activate" in command for command in commands)


def test_upgrade_allows_older_client_when_allow_downgrade_is_passed(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        active_version="99.0.0",
        outgoing_drain="drained",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
        allow_downgrade=True,
        progress=lambda line: timeline.append(("progress", line)),
    )

    assert result["state"] == "complete"
    assert result["version"] == __version__
    assert result["previous_version"] == "99.0.0"
    progress_index = timeline.index(
        ("progress", f"AGCoord: downgrading 99.0.0 -> {__version__}")
    )
    stage_index = next(
        index
        for index, (kind, value) in enumerate(timeline)
        if kind == "command" and "stage" in value
    )
    drain_index = next(
        index for index, (kind, _value) in enumerate(timeline) if kind == "drain"
    )
    assert progress_index < stage_index < drain_index


def test_upgrade_prints_upgrading_transition_before_draining_for_newer_client(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, _clients = _install_fakes(
        monkeypatch,
        active_version="0.1.0",
        outgoing_drain="drained",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    result = native_host.upgrade_native_host(
        package,
        state_dir=state_dir,
        checkout=checkout,
        progress=lambda line: timeline.append(("progress", line)),
    )

    assert result["state"] == "complete"
    assert result["version"] == __version__
    assert result["previous_version"] == "0.1.0"
    progress_index = timeline.index(
        ("progress", f"AGCoord: upgrading 0.1.0 -> {__version__}")
    )
    stage_index = next(
        index
        for index, (kind, value) in enumerate(timeline)
        if kind == "command" and "stage" in value
    )
    drain_index = next(
        index for index, (kind, _value) in enumerate(timeline) if kind == "drain"
    )
    assert progress_index < stage_index < drain_index


def test_upgrade_refuses_unparseable_active_version_before_draining(
    monkeypatch,
    tmp_path: Path,
):
    native_host, timeline, clients = _install_fakes(
        monkeypatch,
        active_version="not-a-version",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    checkout = tmp_path / "checkout"
    checkout.mkdir()

    with pytest.raises(CoordinatorError) as raised:
        native_host.upgrade_native_host(
            package,
            state_dir=state_dir,
            checkout=checkout,
            allow_downgrade=True,
        )

    assert raised.value.code == "native-host-upgrade-version-invalid"
    assert "not-a-version" in str(raised.value)
    assert clients == []
    assert not any(kind == "drain" for kind, _value in timeline)
    commands = [value for kind, value in timeline if kind == "command"]
    assert not any("stage" in command for command in commands)


def test_version_comparison_covers_pep440_semver_and_rejects_unparseable():
    from packaging.version import Version

    from agcoord import native_host

    ordered_pep440 = [
        "0.9.9",
        "0.10.0",
        "0.10.9",
        "0.10.10",
        "0.11.0.dev0",
        "0.11.0.dev1",
        "0.11.0a1.dev0",
        "0.11.0a1",
        "0.11.0a1.post1.dev0",
        "0.11.0a1.post1",
        "0.11.0b1",
        "0.11.0rc1",
        "0.11.0",
        "0.11.0+abc",
        "0.11.0+1",
        "0.11.0.post1.dev0",
        "0.11.0.post1",
        "0.11.1",
        "1.0.0",
        "1!0.1.0",
    ]
    for index, left in enumerate(ordered_pep440):
        for other_index, right in enumerate(ordered_pep440):
            expected = (
                -1
                if Version(left) < Version(right)
                else (1 if Version(left) > Version(right) else 0)
            )
            assert native_host.compare_versions(left, right) == expected, (
                f"mismatch for {left} vs {right}"
            )

    assert native_host.compare_versions("0.11", "0.11.0") == 0
    assert native_host.compare_versions("0.11.1a1", "0.11.1-alpha.1") == 0
    assert native_host.compare_versions("0.11.1-alpha", "0.11.1-alpha.1") < 0
    assert native_host.compare_versions("0.11.1-alpha.1", "0.11.1-alpha.beta") < 0
    assert native_host.compare_versions("0.11.1-alpha.beta", "0.11.1-beta") < 0
    assert native_host.compare_versions("0.11.1-nightly.1", "0.11.1") < 0
    assert native_host.compare_versions("0.11.1-0.3.7", "0.11.1-alpha") < 0

    for invalid in ("", "   ", "not-a-version", "1.2.x", "0.11.1+bad!", "v"):
        with pytest.raises(ValueError):
            native_host.compare_versions(invalid, "0.11.1")


def test_upgrade_cli_older_client_exits_nonzero_with_client_banner_and_rollback(
    monkeypatch,
    tmp_path: Path,
    capsys,
):
    import sys

    from agcoord import cli

    native_host, timeline, clients = _install_fakes(
        monkeypatch,
        active_version="99.0.0",
    )
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())

    fake_agc = tmp_path / "old-env" / "bin" / "agc"
    fake_agc.parent.mkdir(parents=True)
    fake_agc.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", [str(fake_agc)])

    exit_code = cli.main(["--state-dir", str(state_dir), "host", "upgrade", str(package)])
    captured = capsys.readouterr()

    assert exit_code == 2
    assert captured.out.splitlines() == [
        f"AGCoord: using agc {__version__} ({fake_agc.resolve()})"
    ]
    assert "99.0.0" in captured.err
    assert __version__ in captured.err
    assert "rollback" in captured.err.lower()
    assert "--allow-downgrade" in captured.err
    assert clients == []
    assert not any(kind == "drain" for kind, _value in timeline)

    json_exit = cli.main(
        ["--json", "--state-dir", str(state_dir), "host", "upgrade", str(package)]
    )
    json_captured = capsys.readouterr()
    assert json_exit == 2
    assert json_captured.out == ""
    err_payload = json.loads(json_captured.err)
    assert err_payload["code"] == "native-host-upgrade-downgrade-refused"
    assert "99.0.0" in err_payload["message"]
    assert __version__ in err_payload["message"]


def test_upgrade_waits_past_ownership_timeout_for_expected_starting_broker(monkeypatch, tmp_path):
    native_host, timeline, _ = _install_fakes(monkeypatch, ownership_after=3, starting=True)
    package = _release_bundle(tmp_path)
    state_dir = tmp_path / "state"
    _managed_state(state_dir, existing_spool=True)
    monkeypatch.setattr(native_host, "MANAGED_STATE_DIR", state_dir.resolve())
    clock = [0.0]
    def poll(_interval):
        clock[0] += native_host.OWNERSHIP_TIMEOUT + 1
    from types import SimpleNamespace
    monkeypatch.setattr(native_host, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=poll))
    result = native_host.upgrade_native_host(package, state_dir=state_dir, checkout=tmp_path)
    assert result["state"] == "complete"
    assert result["proof_run_id"] == "check-native-host-proof"
    assert ("ping", 3) in timeline
    assert timeline.index(("ping", 3)) < next(i for i, e in enumerate(timeline) if e[0] == "proof-submit")


def test_starting_host_has_a_bounded_phase_named_incident(monkeypatch, tmp_path):
    native_host, timeline, clients = _install_fakes(monkeypatch, ownership_after=100, starting=True)
    clock = [0.0]
    def poll(_interval):
        clock[0] += 601.0
    from types import SimpleNamespace
    monkeypatch.setattr(native_host, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=poll))
    client = native_host.CoordinatorClient(state_dir=tmp_path)
    with pytest.raises(CoordinatorError) as refused:
        native_host._await_spool_ownership(client, operation="upgrade", state_dir=tmp_path)
    assert refused.value.code == "native-host-upgrade-verification-failed"
    assert "phase=starting" in str(refused.value)
    assert "600s" in str(refused.value)


@pytest.mark.parametrize("starting", [False, True])
@pytest.mark.parametrize("slow_success", [False, True])
def test_ownership_deadline_rejects_late_success_on_every_path(monkeypatch, tmp_path, starting, slow_success):
    from types import SimpleNamespace
    from agcoord import native_host
    clock = [0.0]
    probes = []
    bound = native_host.STARTUP_TIMEOUT if starting else native_host.OWNERSHIP_TIMEOUT
    def ping(**_options):
        probes.append(clock[0])
        if len(probes) == 1 and (starting or not slow_success):
            raise CoordinatorError("not ready", code="broker-starting" if starting else None)
        clock[0] = bound + 1
        return {"protocol": 5}
    def poll(_interval):
        if not slow_success:
            clock[0] = bound + 1
    monkeypatch.setattr(native_host, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=poll))
    with pytest.raises(CoordinatorError, match=f"within {bound:.0f}s"):
        native_host._await_spool_ownership(SimpleNamespace(ping=ping), operation="upgrade", state_dir=tmp_path)
    if not slow_success:
        assert len(probes) == 1


def test_ownership_probe_receives_remaining_transport_budget(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from agcoord import native_host
    clock = [0.0]
    budgets = []
    def ping(**options):
        budgets.append(options.get("timeout"))
        if len(budgets) == 1:
            clock[0] = 29.0
            raise CoordinatorError("not ready")
        return {"protocol": 5}
    monkeypatch.setattr(native_host, "time", SimpleNamespace(
        monotonic=lambda: clock[0], sleep=lambda interval: clock.__setitem__(0, clock[0] + interval),
    ))
    native_host._await_spool_ownership(SimpleNamespace(ping=ping), operation="upgrade", state_dir=tmp_path)
    assert budgets == pytest.approx([30.0, 0.9])
