"""Behavioral tests for the release-only Ubuntu 24.04 real-host upgrade gate."""

from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import runpy
import stat
import subprocess
import threading
import tomllib
from typing import Any, Iterator
import urllib.error
import zipfile

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/verify-release-upgrade"
GATE = runpy.run_path(str(SCRIPT))
UpgradeGateError = GATE["UpgradeGateError"]
ConcurrentUpgradePoller = GATE["ConcurrentUpgradePoller"]


def _candidate_wheel(
    path: Path,
    *,
    version: str = "0.19.0",
    pin_version: str | None = None,
    broker_sha256: str | None = "a" * 64,
) -> Path:
    dist_info = f"agcoord-{version}.dist-info"
    pin_doc = {
        "format": 1,
        "version": version if pin_version is None else pin_version,
        "broker_sha256": broker_sha256,
    }
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            f"{dist_info}/METADATA",
            f"Metadata-Version: 2.4\nName: agcoord\nVersion: {version}\n\n",
        )
        archive.writestr(
            "agcoord/native_host_pin.json",
            json.dumps(pin_doc),
        )
    return path


def test_script_is_executable_shipped_in_sdist_and_excluded_from_native_source_id():
    assert SCRIPT.is_file()
    # Coordinator gate trees check out under UMask=0077 (mode 0700), while git tracks 100755.
    assert stat.S_IMODE(SCRIPT.stat().st_mode) & 0o111
    if (ROOT / ".git").exists():
        ls_files = subprocess.run(
            ["git", "ls-files", "-s", "--", "scripts/verify-release-upgrade"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        assert ls_files.startswith("100755 "), ls_files
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    includes = set(pyproject["tool"]["flit"]["sdist"]["include"])
    assert "scripts/verify-release-upgrade" in includes
    # Release-gate orchestration changes must not perturb the reproducible native broker digest.
    assert "native" not in SCRIPT.name

    completed = subprocess.run(
        [str(SCRIPT), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    for flag in (
        "--python-dir",
        "--native-dir",
        "--host-dir",
        "--receipt",
        "--previous-version",
        "--require-pin",
        "--tag",
    ):
        assert flag in completed.stdout


def test_candidate_artifact_selectors_reject_symlinks_before_resolving(tmp_path: Path):
    python_dir = tmp_path / "python"
    python_dir.mkdir()
    real_wheel = _candidate_wheel(tmp_path / "real.whl", version="0.19.0")
    symlink_wheel = python_dir / "agcoord-0.19.0-py3-none-any.whl"
    symlink_wheel.symlink_to(real_wheel)
    with pytest.raises(UpgradeGateError, match="not a symlink"):
        GATE["_select_candidate_wheel"](python_dir)

    native_dir = tmp_path / "native"
    native_dir.mkdir()
    real_broker = tmp_path / "real-broker"
    real_broker.write_bytes(b"broker")
    symlink_broker = native_dir / GATE["NATIVE_BROKER_NAME"]
    symlink_broker.symlink_to(real_broker)
    with pytest.raises(UpgradeGateError, match="symlink"):
        GATE["_select_candidate_native_broker"](native_dir)


def test_previous_release_resolution_picks_latest_older_stable_and_skips_prereleases():
    releases = [
        {"tag_name": "v0.19.0", "draft": False, "prerelease": False},
        {"tag_name": "v0.19.0-rc.1", "draft": False, "prerelease": True},
        {"tag_name": "v0.18.10", "draft": True, "prerelease": False},
        {"tag_name": "v0.18.9", "draft": False, "prerelease": True},
        {"tag_name": "v0.18.2", "draft": False, "prerelease": False},
        {"tag_name": "v0.18.11", "draft": False, "prerelease": False},
        {"tag_name": "v0.17.1", "draft": False, "prerelease": False},
        {"tag_name": "notes-2026", "draft": False, "prerelease": False},
    ]

    # Multi-digit patch ordering picks 0.18.11 over 0.18.2 while skipping drafts, prereleases,
    # and the candidate's own tag if already present.
    assert (
        GATE["resolve_previous_version"]("0.19.0", releases=releases) == "0.18.11"
    )
    assert (
        GATE["resolve_previous_version"]("0.18.11", releases=releases) == "0.18.2"
    )
    assert (
        GATE["resolve_previous_version"]("0.18.2", releases=releases) == "0.17.1"
    )

    with pytest.raises(UpgradeGateError, match="no published stable GitHub Release"):
        GATE["resolve_previous_version"]("0.17.1", releases=releases)


def test_previous_release_resolution_validates_explicit_override():
    assert (
        GATE["resolve_previous_version"](
            "0.19.0",
            requested_previous="v0.18.0",
            releases=[],
        )
        == "0.18.0"
    )
    assert (
        GATE["resolve_previous_version"](
            "0.19.0",
            requested_previous="0.17.1",
            releases=[],
        )
        == "0.17.1"
    )

    for disallowed in ("0.19.0", "v0.19.0", "0.19.1", "0.20.0"):
        with pytest.raises(UpgradeGateError, match="not strictly older"):
            GATE["resolve_previous_version"](
                "0.19.0",
                requested_previous=disallowed,
                releases=[],
            )

    assert (
        GATE["resolve_previous_version"](
            "0.19.0",
            requested_previous="0.19.0",
            allow_same_or_newer=True,
            releases=[],
        )
        == "0.19.0"
    )

    for malformed in ("0.18.0-rc.1", "0.18", "latest", " 0.18.0", "   "):
        with pytest.raises(UpgradeGateError):
            GATE["resolve_previous_version"](
                "0.19.0",
                requested_previous=malformed,
                releases=[],
            )


def test_fetch_github_releases_retries_transient_http_errors_and_reports_incident(
    monkeypatch: pytest.MonkeyPatch,
):
    calls: list[dict[str, str]] = []
    outcomes: list[Any] = [
        urllib.error.HTTPError(
            url="https://api.github.com/repos/xu-hao/agcoord/releases",
            code=503,
            msg="Service Unavailable",
            hdrs=None,  # type: ignore[arg-type]
            fp=None,
        ),
        [{"tag_name": "v0.18.0", "draft": False, "prerelease": False}],
    ]

    class _FakeResponse:
        def __init__(self, payload: Any) -> None:
            self._raw = json.dumps(payload).encode("utf-8")

        def read(self) -> bytes:
            return self._raw

        def __enter__(self) -> "_FakeResponse":
            return self

        def __exit__(self, *exc: object) -> None:
            return None

    def fake_urlopen(request: urllib.request.Request, timeout: float = 30.0):
        calls.append({k.lower(): v for k, v in request.header_items()})
        item = outcomes.pop(0)
        if isinstance(item, Exception):
            raise item
        return _FakeResponse(item)

    monkeypatch.setattr(GATE["urllib"].request, "urlopen", fake_urlopen)

    fetched = GATE["fetch_github_releases"](
        "xu-hao/agcoord",
        token="test-token",
        attempts=3,
        retry_delay=0.0,
    )
    assert fetched == [{"tag_name": "v0.18.0", "draft": False, "prerelease": False}]
    assert len(calls) == 2
    assert calls[0]["authorization"] == "Bearer test-token"

    outcomes[:] = [
        urllib.error.URLError("temporary network outage"),
        urllib.error.URLError("temporary network outage"),
    ]
    with pytest.raises(
        UpgradeGateError, match="AGCoord: incident: cannot fetch published releases"
    ):
        GATE["fetch_github_releases"](
            "xu-hao/agcoord",
            token="test-token",
            attempts=2,
            retry_delay=0.0,
        )


def test_cross_line_and_within_line_upgrade_plans_and_execution_order(tmp_path: Path):
    digest = "b" * 64
    wheel_019 = _candidate_wheel(
        tmp_path / "agcoord-0.19.0-py3-none-any.whl",
        version="0.19.0",
        broker_sha256=digest,
    )
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    version_019, pin_019 = GATE["inspect_candidate_wheel"](wheel_019)
    assert version_019 == "0.19.0"

    cross_from_018 = GATE["plan_upgrade_sequence"](
        previous_version="0.18.0",
        candidate_version="0.19.0",
        wheel_path=wheel_019,
        package_path=package,
        built_broker_sha256=digest,
        wheel_pin=pin_019,
        require_pin=True,
    )
    assert cross_from_018.crosses_release_line is True
    assert cross_from_018.pre_drain_with_outgoing_client is True
    assert cross_from_018.install_previous_enable_bwrap is True
    assert cross_from_018.pin_mode == "pinned"
    assert cross_from_018.steps == (
        "drain-outgoing",
        "upgrade-client-wheel",
        "host-upgrade",
    )
    assert cross_from_018.host_install_args == (
        "--json",
        "host",
        "install",
        "--download",
        "--enable-local-image-bwrap",
    )
    assert cross_from_018.pre_drain_args == (
        "--json",
        "drain",
        "--reason",
        "release upgrade test",
    )
    assert cross_from_018.host_upgrade_args == (
        "--json",
        "host",
        "upgrade",
        str(package),
        "--enable-local-image-bwrap",
    )

    cross_from_017 = GATE["plan_upgrade_sequence"](
        previous_version="0.17.1",
        candidate_version="0.19.0",
        wheel_path=wheel_019,
        package_path=package,
        built_broker_sha256=digest,
        wheel_pin=pin_019,
        require_pin=True,
    )
    assert cross_from_017.install_previous_enable_bwrap is False
    assert cross_from_017.host_install_args == (
        "--json",
        "host",
        "install",
        "--download",
    )

    events: list[tuple[str, Any]] = []

    @contextmanager
    def record_pause() -> Iterator[None]:
        events.append(("pause-cli-poller", True))
        try:
            yield
        finally:
            events.append(("pause-cli-poller", False))

    result_cross = GATE["execute_upgrade_plan"](
        cross_from_018,
        run_old_agc=lambda args: (
            events.append(("old-agc", tuple(args)))
            or {"state": "drained", "live": 0, "drain_id": "drain-0123456789ab"}
        ),
        install_candidate_wheel=lambda whl, mode: events.append(
            ("install-wheel", (whl, mode))
        ),
        run_new_agc=lambda args: (
            events.append(("new-agc", tuple(args)))
            or {"state": "complete", "drain_id": "drain-0123456789ab"}
        ),
        pause_cli_poller=record_pause,
    )
    assert result_cross["steps"] == [
        "drain-outgoing",
        "upgrade-client-wheel",
        "host-upgrade",
    ]
    assert events == [
        ("old-agc", ("--json", "drain", "--reason", "release upgrade test")),
        ("pause-cli-poller", True),
        ("install-wheel", (wheel_019, "pinned")),
        ("pause-cli-poller", False),
        (
            "new-agc",
            ("--json", "host", "upgrade", str(package), "--enable-local-image-bwrap"),
        ),
    ]

    # Within one release line (0.18.0 -> 0.18.1), client wheel upgrades first without pre-drain.
    wheel_0181 = _candidate_wheel(
        tmp_path / "agcoord-0.18.1-py3-none-any.whl",
        version="0.18.1",
        broker_sha256=digest,
    )
    _, pin_0181 = GATE["inspect_candidate_wheel"](wheel_0181)
    within_line = GATE["plan_upgrade_sequence"](
        previous_version="0.18.0",
        candidate_version="0.18.1",
        wheel_path=wheel_0181,
        package_path=package,
        built_broker_sha256=digest,
        wheel_pin=pin_0181,
        require_pin=True,
    )
    assert within_line.crosses_release_line is False
    assert within_line.pre_drain_with_outgoing_client is False
    assert within_line.steps == ("upgrade-client-wheel", "host-upgrade")

    events.clear()
    result_within = GATE["execute_upgrade_plan"](
        within_line,
        run_old_agc=lambda args: pytest.fail(
            f"within-line upgrade >= 0.18.0 must not pre-drain with old client: {args}"
        ),
        install_candidate_wheel=lambda whl, mode: events.append(
            ("install-wheel", (whl, mode))
        ),
        run_new_agc=lambda args: (
            events.append(("new-agc", tuple(args)))
            or {"state": "complete", "drain_id": "drain-abcdef012345"}
        ),
        pause_cli_poller=record_pause,
    )
    assert result_within["steps"] == ["upgrade-client-wheel", "host-upgrade"]
    assert events == [
        ("pause-cli-poller", True),
        ("install-wheel", (wheel_0181, "pinned")),
        ("pause-cli-poller", False),
        (
            "new-agc",
            ("--json", "host", "upgrade", str(package), "--enable-local-image-bwrap"),
        ),
    ]


def test_pin_enforcement_requires_exact_pin_on_tags_and_supports_untagged_dispatch(
    tmp_path: Path,
):
    built_digest = "c" * 64
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    unpinned_wheel = _candidate_wheel(
        tmp_path / "agcoord-0.19.0-py3-none-any.whl",
        version="0.19.0",
        pin_version="0.18.0",
        broker_sha256="d" * 64,
    )
    _, unpinned_doc = GATE["inspect_candidate_wheel"](unpinned_wheel)

    # Tagged releases (and workflow_dispatch require_pin=true) fail closed on pin mismatch.
    with pytest.raises(UpgradeGateError, match="tagged release candidate wheel"):
        GATE["plan_upgrade_sequence"](
            previous_version="0.18.0",
            candidate_version="0.19.0",
            wheel_path=unpinned_wheel,
            package_path=package,
            built_broker_sha256=built_digest,
            wheel_pin=unpinned_doc,
            require_pin=True,
        )

    # Untagged workflow_dispatch (require_pin=false) supplies --broker-sha256 <built_digest>.
    untagged_plan = GATE["plan_upgrade_sequence"](
        previous_version="0.18.0",
        candidate_version="0.19.0",
        wheel_path=unpinned_wheel,
        package_path=package,
        built_broker_sha256=built_digest,
        wheel_pin=unpinned_doc,
        require_pin=False,
    )
    assert untagged_plan.pin_mode == "supplied-sha256"
    assert untagged_plan.host_upgrade_args == (
        "--json",
        "host",
        "upgrade",
        str(package),
        "--enable-local-image-bwrap",
        "--broker-sha256",
        built_digest,
    )

    # Untagged workflow_dispatch on post-release main (same version, changed native source)
    # clears the stale venv pin and supplies the built broker digest.
    stale_same_ver_pin = {"format": 1, "version": "0.18.0", "broker_sha256": "e" * 64}
    with pytest.raises(UpgradeGateError, match="tagged release candidate wheel"):
        GATE["resolve_pin_mode"](
            candidate_version="0.18.0",
            built_broker_sha256=built_digest,
            wheel_pin=stale_same_ver_pin,
            require_pin=True,
        )
    assert (
        GATE["resolve_pin_mode"](
            candidate_version="0.18.0",
            built_broker_sha256=built_digest,
            wheel_pin=stale_same_ver_pin,
            require_pin=False,
        )
        == "untagged-unpin-and-supplied-sha256"
    )


@pytest.mark.parametrize(
    ("phase", "stderr", "expected_kind"),
    [
        (
            "cutover",
            '{"code":"broker-schema-invalid","message":"table runs_v2 already exists"}',
            "fatal",
        ),
        (
            "cutover",
            '{"code":"broker-database-busy","message":"coordinator database is busy"}',
            "fatal",
        ),
        (
            "cutover",
            '{"code":"broker-probe-timeout","message":"native broker probe deadline expired"}',
            "fatal",
        ),
        (
            "cutover",
            '{"code":"broker-not-running","message":"coordinator database operation failed: table runs_v2 already exists"}',
            "fatal",
        ),
        (
            "cutover",
            "error: coordinator database operation failed: SQLITE_BUSY: database is locked",
            "fatal",
        ),
        (
            "cutover",
            "error: duplicate column name: local_image_id",
            "fatal",
        ),
        (
            "cutover",
            "Traceback (most recent call last):\n  File 'x.py', line 1\nRuntimeError: boom",
            "fatal",
        ),
        (
            "cutover",
            "thread 'main' panicked at native/agcoord-broker/src/store.rs:100: assertion failed",
            "fatal",
        ),
        (
            "cutover",
            '{"code":"broker-owner-metadata-invalid","message":"owner lock record has no live process; retry ownership inspection"}',
            "transient-owner-metadata",
        ),
        (
            "cutover",
            '{"code":"broker-owner-metadata-invalid","message":"owner lock record belongs to an earlier process; retry ownership inspection"}',
            "transient-owner-metadata",
        ),
        (
            "cutover",
            '{"code":"broker-owner-metadata-invalid","message":"live owner metadata contains an invalid line"}',
            "fatal",
        ),
        (
            "post-upgrade",
            '{"code":"broker-owner-metadata-invalid","message":"owner lock record has no live process; retry ownership inspection"}',
            "fatal",
        ),
        (
            "cutover",
            '{"code":"broker-starting","message":"native broker 0.19.0 (sha256:aaa) is starting; phase=starting; retry shortly"}',
            "transient",
        ),
        (
            "post-upgrade",
            '{"code":"broker-starting","message":"native broker 0.19.0 (sha256:aaa) is starting; phase=starting; retry shortly"}',
            "unexpected",
        ),
        (
            "cutover",
            '{"code":"broker-not-running","message":"no gate broker owns /tmp/test-state/agcoord"}',
            "transient",
        ),
        (
            "cutover",
            '{"code":"broker-owner-mismatch","message":"live native broker owner does not match the selected executable"}',
            "transient",
        ),
        (
            "cutover",
            "error: native broker version is unsupported by this client: 0.18.0",
            "transient",
        ),
        (
            "cutover",
            "error: managed native broker service agcoord-broker.service is not running",
            "transient",
        ),
        (
            "cutover",
            "error: completely unrecognized failure mode",
            "unexpected",
        ),
    ],
)
def test_poller_error_classifier_separates_database_races_from_cutover_states(
    phase: str,
    stderr: str,
    expected_kind: str,
):
    kind, _detail = GATE["classify_poller_failure"](
        source="agcoord-broker-inspect",
        returncode=2,
        stdout="",
        stderr=stderr,
        phase=phase,
    )
    assert kind == expected_kind


def test_poller_default_timeout_exceeds_sqlite_busy_and_client_retry_windows():
    assert GATE["DEFAULT_POLLER_COMMAND_TIMEOUT"] >= 20.0


def test_concurrent_poller_tolerates_cutover_transients_and_requires_post_upgrade_successes(
    tmp_path: Path,
):
    stage = {"mode": "pre"}
    cutover_responses = [
        subprocess.CompletedProcess(
            ["inspect"],
            2,
            "",
            '{"code":"broker-owner-metadata-invalid","message":"owner lock record has no live process; retry ownership inspection"}',
        ),
        subprocess.CompletedProcess(
            ["agc"],
            2,
            "",
            "error: native broker version is unsupported by this client: 0.18.0\n",
        ),
        subprocess.CompletedProcess(
            ["inspect"],
            2,
            "",
            '{"code":"broker-starting","message":"native broker is starting; phase=starting"}',
        ),
    ]
    commands_seen: list[list[str]] = []

    def clean_runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands_seen.append(list(command))
        if stage["mode"] == "cutover" and cutover_responses:
            return cutover_responses.pop(0)
        return subprocess.CompletedProcess(command, 0, '{"ok":true}', "")

    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        phase="pre-upgrade",
        runner=clean_runner,
    )
    poller.start()
    try:
        poller.wait_for_polls(4, timeout=5.0)
        poller.set_phase("cutover")
        stage["mode"] = "cutover"
        before_cutover = poller.total_polls
        poller.wait_for_polls(before_cutover + 4, timeout=5.0)
        with poller.pause_cli():
            before = poller.total_polls
            poller.wait_for_polls(before + 2, timeout=5.0)
        stage["mode"] = "post"
        poller.set_phase("post-upgrade")
        poller.wait_for_post_upgrade_successes(2, timeout=5.0)
    finally:
        poller.stop()

    report = poller.assert_clean(require_post_upgrade=True)
    assert report["fatal_error_count"] == 0
    assert report["unexpected_error_count"] == 0
    assert report["post_upgrade_failure_count"] == 0
    assert report["post_upgrade_successes"]["agcoord-broker-inspect"] >= 2
    assert report["post_upgrade_successes"]["agc-list"] >= 2
    assert sum(report["transient_counts"].values()) == 3
    assert any(cmd[1] == "snapshot" for cmd in commands_seen)


def test_poller_stop_raises_if_worker_thread_remains_alive(tmp_path: Path):
    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        command_timeout=0.1,
    )

    class _StuckThread:
        def join(self, timeout: float | None = None) -> None:
            return None

        def is_alive(self) -> bool:
            return True

    poller._thread = _StuckThread()  # type: ignore[assignment]
    with pytest.raises(UpgradeGateError, match="did not exit within"):
        poller.stop()


def test_concurrent_poller_fails_on_timeout_expired_and_preserves_output(tmp_path: Path):
    def timeout_runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(
            cmd=command,
            timeout=kwargs["timeout"],
            output="partial stdout before lock timeout",
            stderr="sqlite write lock held past busy_timeout",
        )

    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        command_timeout=0.5,
        phase="cutover",
        runner=timeout_runner,
    )
    poller.start()
    try:
        with pytest.raises(UpgradeGateError, match="command-timeout"):
            poller.wait_for_polls(2, timeout=5.0)
    finally:
        poller.stop()

    summary = poller.summary()
    assert summary["fatal_error_count"] >= 1
    first = summary["fatal_errors"][0]
    assert first["returncode"] == 124
    assert "partial stdout before lock timeout" in first["stdout"]
    assert "sqlite write lock held past busy_timeout" in first["stderr"]
    with pytest.raises(UpgradeGateError, match="command-timeout"):
        poller.assert_clean(require_post_upgrade=False)


def test_concurrent_poller_fails_when_only_transients_follow_pre_upgrade_success(
    tmp_path: Path,
):
    phase_box = {"mode": "pre"}

    def stuck_cutover_runner(
        command: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        if phase_box["mode"] == "pre":
            return subprocess.CompletedProcess(command, 0, '{"ok":true}', "")
        return subprocess.CompletedProcess(
            command,
            2,
            "",
            '{"code":"broker-starting","message":"native broker is starting; phase=starting"}',
        )

    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        phase="pre-upgrade",
        runner=stuck_cutover_runner,
    )
    poller.start()
    try:
        poller.wait_for_polls(2, timeout=5.0)
        phase_box["mode"] = "cutover"
        poller.set_phase("cutover")
        poller.wait_for_polls(6, timeout=5.0)
    finally:
        poller.stop()

    # Pre-upgrade polls succeeded, but zero post-upgrade successes were recorded.
    with pytest.raises(UpgradeGateError, match="post-upgrade successes"):
        poller.assert_clean(require_post_upgrade=True)


def test_concurrent_poller_caps_persistent_owner_metadata_invalid_and_wal_races(
    tmp_path: Path,
):
    now = {"t": 0.0}

    def metadata_stuck_runner(
        command: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        now["t"] += 2.0
        return subprocess.CompletedProcess(
            command,
            2,
            "",
            '{"code":"broker-owner-metadata-invalid","message":"owner lock record has no live process; retry ownership inspection"}',
        )

    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        phase="cutover",
        max_owner_metadata_consecutive=20,
        max_owner_metadata_seconds=3.0,
        runner=metadata_stuck_runner,
        clock=lambda: now["t"],
    )
    poller.start()
    try:
        with pytest.raises(UpgradeGateError, match="exceeded cutover cap"):
            poller.wait_for_polls(6, timeout=5.0)
    finally:
        poller.stop()

    # Also verify a #641 concurrent WAL schema-migration race fails closed immediately.
    race_responses = [
        subprocess.CompletedProcess(["inspect"], 0, '{"owner":null}', ""),
        subprocess.CompletedProcess(
            ["agc"],
            2,
            "",
            '{"code":"broker-schema-invalid","message":"coordinator database operation failed: table runs_new already exists"}',
        ),
    ]

    def race_runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if race_responses:
            return race_responses.pop(0)
        return subprocess.CompletedProcess(command, 0, '{"ok":true}', "")

    failing_poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        phase="cutover",
        runner=race_runner,
    )
    failing_poller.start()
    try:
        with pytest.raises(UpgradeGateError, match="fatal/database failure"):
            failing_poller.wait_for_polls(4, timeout=5.0)
    finally:
        failing_poller.stop()


def test_pause_cli_waits_for_in_flight_agc_list_poll_to_finish(tmp_path: Path):
    cli_entered = threading.Event()
    release_cli = threading.Event()
    pause_acquired = threading.Event()

    def blocking_cli_runner(
        command: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        if Path(command[0]).name == "agc":
            cli_entered.set()
            assert release_cli.wait(timeout=5.0)
        return subprocess.CompletedProcess(command, 0, '{"ok":true}', "")

    poller = ConcurrentUpgradePoller(
        agc_path=tmp_path / "venv/bin/agc",
        broker_path=tmp_path / "agcoord-broker",
        state_dir=tmp_path / "state",
        client_env={"PATH": "/usr/bin:/bin"},
        interval=0.005,
        phase="cutover",
        runner=blocking_cli_runner,
    )
    poller.start()
    try:
        assert cli_entered.wait(timeout=5.0)

        def enter_pause() -> None:
            with poller.pause_cli():
                pause_acquired.set()

        pauser = threading.Thread(target=enter_pause)
        pauser.start()
        # While agc list is still running, pause_cli() must NOT enter its body.
        assert not pause_acquired.wait(timeout=0.08)
        release_cli.set()
        assert pause_acquired.wait(timeout=5.0)
        pauser.join(timeout=5.0)
        assert not pauser.is_alive()
    finally:
        release_cli.set()
        poller.stop()


def test_run_upgrade_gate_refuses_non_disposable_or_nested_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv("AGCOORD_CI_DISPOSABLE_HOST", raising=False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    with pytest.raises(UpgradeGateError, match="AGCOORD_CI_DISPOSABLE_HOST=1"):
        GATE["run_upgrade_gate"](
            python_dir=tmp_path,
            native_dir=tmp_path,
            host_dir=tmp_path,
            receipt_path=tmp_path / "receipt.json",
            python=Path("/usr/bin/python3"),
        )

    monkeypatch.setenv("AGCOORD_CI_DISPOSABLE_HOST", "1")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("AGCOORD_RUN_ID", "check-nested123456")
    with pytest.raises(UpgradeGateError, match="outside admitted jobs"):
        GATE["run_upgrade_gate"](
            python_dir=tmp_path,
            native_dir=tmp_path,
            host_dir=tmp_path,
            receipt_path=tmp_path / "receipt.json",
            python=Path("/usr/bin/python3"),
        )


def test_workflow_separation_keeps_upgrade_gate_release_only():
    ci_raw = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    release_raw = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")

    ci_doc = yaml.safe_load(ci_raw)
    release_doc = yaml.safe_load(release_raw)

    # PyYAML parses bare YAML 1.1 `on:` key as boolean True unless quoted.
    ci_on = ci_doc.get("on") or ci_doc.get(True)
    release_on = release_doc.get("on") or release_doc.get(True)

    # Ordinary PR/push CI must never run the release upgrade gate.
    assert "native-host-upgrade" not in ci_doc["jobs"]
    assert "verify-release-upgrade" not in ci_raw
    assert "workflow_dispatch" not in ci_on

    # Release workflow runs on v* tags and workflow_dispatch with optional inputs.
    assert release_on["push"]["tags"] == ["v*"]
    assert "workflow_dispatch" in release_on
    dispatch_inputs = release_on["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["previous_version"]["required"] is False
    assert dispatch_inputs["previous_version"]["type"] == "string"
    assert dispatch_inputs["require_pin"]["required"] is False
    assert dispatch_inputs["require_pin"]["default"] is False
    assert dispatch_inputs["require_pin"]["type"] == "boolean"

    upgrade_job = release_doc["jobs"]["native-host-upgrade"]
    assert upgrade_job["name"] == "native-host-upgrade (ubuntu-24.04)"
    assert upgrade_job["runs-on"] == "ubuntu-24.04"
    assert upgrade_job["timeout-minutes"] == 20
    assert set(upgrade_job["needs"]) == {"native-broker", "verify"}
    assert "--require-pin" in release_raw

    # release-candidate must depend on native-host-upgrade so a failed upgrade blocks release assembly.
    candidate_job = release_doc["jobs"]["release-candidate"]
    assert set(candidate_job["needs"]) == {
        "native-broker",
        "verify",
        "native-host-upgrade",
    }
