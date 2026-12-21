"""Public artifact-boundary tests for the native 0.4 release candidate."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import re
import runpy
import stat
import subprocess
import sys
import tarfile
import zipfile

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/verify-release-candidate"
RELEASE = runpy.run_path(str(SCRIPT))
CandidateError = RELEASE["CandidateError"]


def test_cli_preserves_the_supplied_virtualenv_interpreter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    base_python = tmp_path / "base-python"
    base_python.write_text("base\n", encoding="utf-8")
    virtualenv_bin = tmp_path / "release-venv/bin"
    virtualenv_bin.mkdir(parents=True)
    virtualenv_python = virtualenv_bin / "python"
    virtualenv_python.symlink_to(base_python)
    observed: dict[str, Path] = {}

    def fake_verify_candidate(
        python_dir: Path,
        native_dir: Path,
        host_dir: Path,
        output: Path,
        python: Path,
        tag: str | None,
    ) -> dict[str, str]:
        observed["python"] = python
        return {"version": "0.3.0"}

    monkeypatch.setitem(
        RELEASE["main"].__globals__, "verify_candidate", fake_verify_candidate
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT),
            "--python-dir",
            str(tmp_path / "python"),
            "--native-dir",
            str(tmp_path / "native"),
            "--host-dir",
            str(tmp_path / "host"),
            "--output-dir",
            str(tmp_path / "output"),
            "--python",
            str(virtualenv_python),
        ],
    )

    assert RELEASE["main"]() == 0
    assert observed["python"] == virtualenv_python

def test_release_sources_declare_one_stable_version_and_ship_the_gate():
    versions = RELEASE["source_versions"]()
    assert len(versions) == 3
    assert len(set(versions)) == 1
    assert RELEASE["VERSION_PATTERN"].fullmatch(versions[0])
    assert SCRIPT.stat().st_mode & 0o111
    manifest = (ROOT / "MANIFEST.in").read_text(encoding="utf-8")
    assert "include scripts/verify-release-candidate" in manifest
    assert "include scripts/*native*" in manifest
    assert "include plugin.json" in manifest
    assert "recursive-include skills *.md" in manifest

    help_result = subprocess.run(
        [SCRIPT, "--help"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert help_result.returncode == 0, help_result.stderr
    assert "--python-dir" in help_result.stdout
    assert "--native-dir" in help_result.stdout
    assert "--host-dir" in help_result.stdout
    assert "--output-dir" in help_result.stdout


def test_fresh_release_candidate_jobs_fetch_locked_rust_dependencies():
    for workflow_name in ("ci.yml", "release.yml"):
        workflow = (ROOT / ".github/workflows" / workflow_name).read_text(
            encoding="utf-8"
        )
        release_job = workflow.split("\n  release-candidate:\n", 1)[1]
        toolchain = release_job.index("./scripts/install-rust-toolchain")
        fetch = release_job.index("cargo fetch --locked")
        verify = release_job.index("./scripts/verify-release-candidate")

        assert toolchain < fetch < verify


def test_checksum_sidecar_binds_one_exact_basename(tmp_path: Path):
    sidecar = tmp_path / "artifact.sha256"
    digest = "a" * 64
    sidecar.write_text(f"{digest}  artifact\n", encoding="ascii")
    assert RELEASE["_sidecar"](sidecar, "artifact") == digest

    sidecar.write_text(f"{digest}  ../artifact\n", encoding="ascii")
    with pytest.raises(CandidateError, match="canonical"):
        RELEASE["_sidecar"](sidecar, "artifact")


def test_native_plugin_manifests_match_source_version_and_marketplaces():
    version = RELEASE["source_versions"]()[0]
    RELEASE["_plugin_sources"](version)
    for relative in ("plugin.json", ".claude-plugin/plugin.json", ".antigravity-plugin/plugin.json"):
        manifest = json.loads((ROOT / relative).read_text(encoding="utf-8"))
        assert manifest["name"] == "agcoord"
        assert manifest["version"] == version
    for relative in (".agents/plugins/marketplace.json", ".claude-plugin/marketplace.json"):
        marketplace = json.loads((ROOT / relative).read_text(encoding="utf-8"))
        assert any(item["name"] == "agcoord" for item in marketplace["plugins"])


def test_release_verifier_refuses_plugin_version_drift(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    for relative, manifest in (
        ("plugin.json", {"name": "agcoord", "version": "0.8.3"}),
        (".claude-plugin/plugin.json", {"name": "agcoord", "version": "0.9.0"}),
        (".antigravity-plugin/plugin.json", {"name": "agcoord", "version": "0.9.0"}),
        (".agents/plugins/marketplace.json", {"plugins": [{"name": "agcoord"}]}),
        (".claude-plugin/marketplace.json", {"plugins": [{"name": "agcoord"}]}),
    ):
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setitem(RELEASE["_plugin_sources"].__globals__, "ROOT", tmp_path)
    with pytest.raises(CandidateError, match="plugin manifest .* does not match agcoord 0.9.0"):
        RELEASE["_plugin_sources"]("0.9.0")


def _pin_inputs(tmp_path: Path, broker: bytes = b"reproducible broker\n"):
    tmp_path.mkdir(parents=True, exist_ok=True)
    artifact = tmp_path / "agcoord-broker-x86_64-unknown-linux-musl"
    artifact.write_bytes(broker)
    package = tmp_path / "agcoord-native-host-x86_64-linux.tar.gz"
    with tarfile.open(package, "w:gz") as archive:
        entry = tarfile.TarInfo("./usr/libexec/agcoord/agcoord-broker")
        entry.size = len(broker)
        entry.mode = 0o755
        archive.addfile(entry, io.BytesIO(broker))
    return artifact, package, hashlib.sha256(broker).hexdigest()


def _write_pin(path: Path, digest, *, version: str = "0.5.0") -> Path:
    path.write_text(
        json.dumps({"format": 1, "version": version, "broker_sha256": digest}),
        encoding="utf-8",
    )
    return path


def _redirect_pin(monkeypatch: pytest.MonkeyPatch, pin: Path) -> None:
    monkeypatch.setitem(RELEASE["_shipped_pin"].__globals__, "PIN_SOURCE", pin)


def test_a_release_must_pin_the_broker_its_clients_will_download(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    artifact, package, digest = _pin_inputs(tmp_path)
    pin = _write_pin(tmp_path / "native_host_pin.json", None)
    _redirect_pin(monkeypatch, pin)

    with pytest.raises(CandidateError, match="carries no broker digest"):
        RELEASE["_shipped_pin"](artifact, package, "0.5.0")

    _write_pin(pin, digest)
    assert RELEASE["_shipped_pin"](artifact, package, "0.5.0") == (
        digest,
        digest,
        "matched",
    )


def test_ci_release_candidate_reports_pin_status_without_requiring_match(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    artifact, package, digest = _pin_inputs(tmp_path)
    pin = _write_pin(tmp_path / "native_host_pin.json", None)
    _redirect_pin(monkeypatch, pin)
    assert RELEASE["_shipped_pin"](artifact, package, "0.5.0", require_match=False) == (
        None,
        digest,
        "unpinned",
    )

    _write_pin(pin, "b" * 64)
    assert RELEASE["_shipped_pin"](artifact, package, "0.5.0", require_match=False) == (
        "b" * 64,
        digest,
        "digest-mismatch",
    )

    _write_pin(pin, digest, version="0.4.9")
    assert RELEASE["_shipped_pin"](artifact, package, "0.5.0", require_match=False) == (
        digest,
        digest,
        "version-mismatch",
    )

    _, other_package, _ = _pin_inputs(tmp_path / "other", b"a different broker\n")
    with pytest.raises(CandidateError, match="host package broker"):
        RELEASE["_shipped_pin"](artifact, other_package, "0.5.0", require_match=False)


def test_cli_require_pin_forwards_flag_to_verify_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    calls: list[tuple[str | None, bool]] = []

    def fake_verify_candidate(
        python_dir: Path,
        native_dir: Path,
        host_dir: Path,
        output: Path,
        python: Path,
        tag: str | None,
        *,
        require_pin: bool = False,
    ) -> dict[str, str]:
        calls.append((tag, require_pin))
        return {"version": "0.5.0"}

    monkeypatch.setitem(
        RELEASE["main"].__globals__, "verify_candidate", fake_verify_candidate
    )
    base_args = [
        str(SCRIPT),
        "--python-dir",
        str(tmp_path / "python"),
        "--native-dir",
        str(tmp_path / "native"),
        "--host-dir",
        str(tmp_path / "host"),
        "--output-dir",
        str(tmp_path / "output"),
    ]
    monkeypatch.setattr(sys, "argv", base_args)
    assert RELEASE["main"]() == 0
    monkeypatch.setattr(sys, "argv", [*base_args, "--require-pin"])
    assert RELEASE["main"]() == 0
    monkeypatch.setattr(sys, "argv", [*base_args, "--tag", "v0.5.0"])
    assert RELEASE["main"]() == 0
    assert calls == [(None, False), (None, True), ("v0.5.0", False)]


def test_a_pin_that_names_another_broker_closes_the_release_gate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    artifact, package, _ = _pin_inputs(tmp_path)
    pin = _write_pin(tmp_path / "native_host_pin.json", "b" * 64)
    _redirect_pin(monkeypatch, pin)

    with pytest.raises(CandidateError, match="does not match the released broker"):
        RELEASE["_shipped_pin"](artifact, package, "0.5.0")

    _write_pin(pin, hashlib.sha256(b"reproducible broker\n").hexdigest(), version="0.4.9")
    with pytest.raises(CandidateError, match="does not name this release version"):
        RELEASE["_shipped_pin"](artifact, package, "0.5.0")


def test_a_host_package_carrying_another_broker_closes_the_release_gate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    artifact, _, digest = _pin_inputs(tmp_path)
    _, other_package, _ = _pin_inputs(tmp_path / "other", b"a different broker\n")
    _redirect_pin(monkeypatch, _write_pin(tmp_path / "native_host_pin.json", digest))

    with pytest.raises(CandidateError, match="host package broker"):
        RELEASE["_shipped_pin"](artifact, other_package, "0.5.0")


def test_release_artifact_modes_are_exact_not_umask_dependent(tmp_path: Path):
    artifact = tmp_path / "artifact"
    artifact.write_bytes(b"artifact")
    artifact.chmod(0o644)
    RELEASE["_require_mode"](artifact, 0o644)

    artifact.chmod(0o664)
    with pytest.raises(CandidateError, match="expected 0644"):
        RELEASE["_require_mode"](artifact, 0o644)


def _zip_bytes(
    archive: zipfile.ZipFile, name: str, data: bytes, mode: int
) -> None:
    info = zipfile.ZipInfo(name)
    file_type = stat.S_IFDIR if name.endswith("/") else stat.S_IFREG
    info.external_attr = (file_type | mode) << 16
    archive.writestr(info, data)


def _write_wheel(
    path: Path,
    *,
    legacy_console: bool = False,
    include_skill: bool = False,
    member_modes: dict[str, int] | None = None,
    directories: dict[str, int] | None = None,
) -> None:
    modes = member_modes or {}
    console = "agc = agcoord.cli:main\n"
    if legacy_console:
        console += "agcoord = agcoord.cli:main\n"
    with zipfile.ZipFile(path, "w") as archive:
        for name, mode in (directories or {}).items():
            _zip_bytes(archive, name, b"", mode)
        metadata_name = "agcoord-0.3.0.dist-info/METADATA"
        _zip_bytes(
            archive,
            metadata_name,
            b"Metadata-Version: 2.4\nName: agcoord\nVersion: 0.3.0\n\n",
            modes.get(metadata_name, 0o644),
        )
        entry_name = "agcoord-0.3.0.dist-info/entry_points.txt"
        _zip_bytes(
            archive,
            entry_name,
            (
                f"[console_scripts]\n{console}\n"
                "[pytest11]\nagcoord-xdist = agcoord.pytest_xdist\n"
            ).encode("utf-8"),
            modes.get(entry_name, 0o644),
        )
        source_root = ROOT / "src/agcoord"
        for source in sorted(source_root.rglob("*")):
            if source.is_file() and "__pycache__" not in source.parts:
                name = f"agcoord/{source.relative_to(source_root).as_posix()}"
                _zip_bytes(archive, name, source.read_bytes(), modes.get(name, 0o644))
        if include_skill:
            name = "agcoord/skills/agcoord/SKILL.md"
            _zip_bytes(archive, name, b"packaging error", modes.get(name, 0o644))


def test_wheel_contract_rejects_the_removed_console_name(tmp_path: Path):
    wheel = tmp_path / "agcoord-0.3.0-py3-none-any.whl"
    _write_wheel(wheel)
    RELEASE["_wheel_metadata"](wheel, "0.3.0")

    _write_wheel(wheel, legacy_console=True)
    with pytest.raises(CandidateError, match="console entry points"):
        RELEASE["_wheel_metadata"](wheel, "0.3.0")

    _write_wheel(wheel, include_skill=True)
    with pytest.raises(CandidateError, match="bundles top-level skills"):
        RELEASE["_wheel_metadata"](wheel, "0.3.0")


def test_wheel_contract_refuses_members_others_cannot_read_first(tmp_path: Path):
    wheel = tmp_path / "agcoord-0.3.0-py3-none-any.whl"
    _write_wheel(
        wheel,
        include_skill=True,
        directories={"agcoord/": 0o700},
        member_modes={"agcoord/__init__.py": 0o600},
    )
    expected = (
        "Files in agcoord-0.3.0-py3-none-any.whl that others cannot read: "
        "agcoord/ (0700), agcoord/__init__.py (0600)"
    )
    with pytest.raises(CandidateError, match=re.escape(expected)) as exc_info:
        RELEASE["_wheel_metadata"](wheel, "0.3.0")
    assert str(exc_info.value) == expected

    _write_wheel(wheel, member_modes={"agcoord-0.3.0.dist-info/METADATA": 0o640})
    expected = (
        "Files in agcoord-0.3.0-py3-none-any.whl that others cannot read: "
        "agcoord-0.3.0.dist-info/METADATA (0640)"
    )
    with pytest.raises(CandidateError, match=re.escape(expected)) as exc_info:
        RELEASE["_wheel_metadata"](wheel, "0.3.0")
    assert str(exc_info.value) == expected

    _write_wheel(wheel, directories={"agcoord/": 0o744})
    expected = (
        "Files in agcoord-0.3.0-py3-none-any.whl that others cannot read: "
        "agcoord/ (0744)"
    )
    with pytest.raises(CandidateError, match=re.escape(expected)) as exc_info:
        RELEASE["_wheel_metadata"](wheel, "0.3.0")
    assert str(exc_info.value) == expected


def _tar_file(archive: tarfile.TarFile, name: str, data: bytes, mode: int) -> None:
    member = tarfile.TarInfo(name)
    member.size = len(data)
    member.mode = mode
    archive.addfile(member, io.BytesIO(data))


def _tar_dir(archive: tarfile.TarFile, name: str, mode: int) -> None:
    member = tarfile.TarInfo(name)
    member.type = tarfile.DIRTYPE
    member.mode = mode
    archive.addfile(member)


def _write_sdist(
    path: Path,
    *,
    version: str,
    executable: bool = True,
    toolchain_declaration: bool = True,
    root_mode: int = 0o755,
    directories: dict[str, int] | None = None,
    member_modes: dict[str, int] | None = None,
) -> None:
    modes = member_modes or {}
    prefix = f"agcoord-{version}/"
    with tarfile.open(path, "w:gz") as archive:
        _tar_dir(archive, prefix.rstrip("/"), root_mode)
        for relative, mode in (directories or {}).items():
            _tar_dir(archive, f"{prefix}{relative}", mode)
        _tar_file(
            archive,
            f"{prefix}PKG-INFO",
            f"Metadata-Version: 2.4\nName: agcoord\nVersion: {version}\n\n".encode(),
            modes.get("PKG-INFO", 0o644),
        )
        _tar_file(
            archive,
            f"{prefix}docs/native_migration.md",
            (ROOT / "docs/native_migration.md").read_bytes(),
            modes.get("docs/native_migration.md", 0o644),
        )
        if toolchain_declaration:
            _tar_file(
                archive,
                f"{prefix}native/build-toolchain.json",
                (ROOT / "native/build-toolchain.json").read_bytes(),
                modes.get("native/build-toolchain.json", 0o644),
            )
        for script in ("verify-release-candidate",):
            relative = f"scripts/{script}"
            default_mode = 0o755 if executable else 0o644
            _tar_file(
                archive,
                f"{prefix}{relative}",
                (ROOT / relative).read_bytes(),
                modes.get(relative, default_mode),
            )
        for relative in (
            "plugin.json",
            ".agents/plugins/marketplace.json",
            ".claude-plugin/plugin.json",
            ".claude-plugin/marketplace.json",
            ".antigravity-plugin/plugin.json",
            "skills/agcoord/SKILL.md",
        ):
            contents = (ROOT / relative).read_bytes()
            _tar_file(archive, f"{prefix}{relative}", contents, modes.get(relative, 0o644))


def test_sdist_contract_requires_executable_release_procedures(tmp_path: Path):
    version = RELEASE["source_versions"]()[0]
    sdist = tmp_path / f"agcoord-{version}.tar.gz"
    _write_sdist(sdist, version=version)
    RELEASE["_sdist_metadata"](sdist, version)

    _write_sdist(sdist, version=version, executable=False)
    with pytest.raises(CandidateError, match="not executable"):
        RELEASE["_sdist_metadata"](sdist, version)


def test_sdist_contract_refuses_members_others_cannot_read_first(tmp_path: Path):
    version = RELEASE["source_versions"]()[0]
    sdist = tmp_path / f"agcoord-{version}.tar.gz"

    _write_sdist(
        sdist,
        version=version,
        toolchain_declaration=False,
        member_modes={"PKG-INFO": 0o600},
    )
    expected = (
        f"Files in {sdist.name} that others cannot read: "
        f"agcoord-{version}/PKG-INFO (0600)"
    )
    with pytest.raises(CandidateError, match=re.escape(expected)) as exc_info:
        RELEASE["_sdist_metadata"](sdist, version)
    assert str(exc_info.value) == expected

    _write_sdist(
        sdist,
        version=version,
        root_mode=0o700,
        directories={"docs": 0o744, "scripts": 0o711},
        member_modes={"docs/native_migration.md": 0o640},
    )
    expected = (
        f"Files in {sdist.name} that others cannot read: "
        f"agcoord-{version} (0700), "
        f"agcoord-{version}/docs (0744), "
        f"agcoord-{version}/scripts (0711), "
        f"agcoord-{version}/docs/native_migration.md (0640)"
    )
    with pytest.raises(CandidateError, match=re.escape(expected)) as exc_info:
        RELEASE["_sdist_metadata"](sdist, version)
    assert str(exc_info.value) == expected


def test_sdist_must_carry_the_declared_native_build_toolchain(tmp_path: Path):
    # The declaration is a native source-identity input; an sdist without it cannot rebuild the
    # pinned broker.
    version = RELEASE["source_versions"]()[0]
    sdist = tmp_path / f"agcoord-{version}.tar.gz"
    _write_sdist(sdist, version=version, toolchain_declaration=False)
    with pytest.raises(CandidateError, match="native/build-toolchain.json"):
        RELEASE["_sdist_metadata"](sdist, version)


def test_assembled_bundle_has_one_complete_aggregate_checksum_set(tmp_path: Path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    sources = []
    for name, content in (
        (RELEASE["HOST_NAME"], b"host"),
        ("agcoord-0.3.0.tar.gz", b"sdist"),
        ("agcoord-0.3.0-py3-none-any.whl", b"wheel"),
    ):
        path = inputs / name
        path.write_bytes(content)
        sources.append(path)
    identity = {
        "name": "agcoord-broker",
        "version": "0.3.0",
        "protocol": 5,
        "implementation": "rust-native",
        "build": "sha256:" + "0" * 64,
        "target": RELEASE["TARGET"],
        "sqlite": "3.53.2",
    }
    output = tmp_path / "release"
    manifest_path = RELEASE["_assemble"](
        output,
        sources,
        "0.3.0",
        identity,
        {"identity": identity},
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["version"] == "0.3.0"
    assert manifest["compatibility"]["protocol"] == 5
    checksums = (output / "SHA256SUMS").read_text(encoding="ascii").splitlines()
    assert len(checksums) == len(sources) + 1
    assert {line.split("  ", 1)[1] for line in checksums} == {
        *(source.name for source in sources),
        "release-manifest.json",
    }
    assert "SHA256SUMS" not in {line.split("  ", 1)[1] for line in checksums}

    with pytest.raises(CandidateError, match="already exists"):
        RELEASE["_assemble"](
            output,
            sources,
            "0.3.0",
            identity,
            {"identity": identity},
        )
