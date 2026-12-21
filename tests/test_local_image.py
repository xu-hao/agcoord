"""Behavioral tests for `agc run --local-image` (#627)."""

from __future__ import annotations

import base64
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import time

import pytest

from agcoord import cli, image_store, local_image, tui
from agcoord.queue import CoordinatorClient, CoordinatorError, wait
from conftest import RunningCoordinator, wait_for, write_broker_config

IMAGE_ID = "ab" * 32
GIT = shutil.which("git") or "git"


def _git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        [GIT, "-C", str(repo), *args],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def _init_repo(path: Path, overflow_config: dict | None = None) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", "main")
    _git(path, "config", "user.name", "AGCoord test")
    _git(path, "config", "user.email", "agcoord@example.invalid")
    (path / "tracked.txt").write_text("hello\n", encoding="utf-8")
    if overflow_config is not None:
        (path / ".agcoord").mkdir(exist_ok=True)
        (path / ".agcoord/overflow.json").write_text(
            json.dumps(overflow_config), encoding="utf-8"
        )
    _git(path, "add", ".")
    _git(path, "commit", "-m", "initial")
    return path


def _shared_libraries(binary: Path) -> list[Path]:
    """Return absolute shared-library paths needed by ``binary`` via ldd."""
    completed = subprocess.run(
        ["ldd", str(binary)],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return []
    libs: list[Path] = []
    for line in completed.stdout.splitlines():
        parts = line.strip().split()
        for token in parts:
            if token.startswith("/") and Path(token).is_file():
                libs.append(Path(token))
                break
    return libs


def _build_minimal_rootfs_tar(
    dest: Path,
    *,
    uid: int = 1000,
    gid: int = 1000,
    user_name: str = "builder",
    home: str = "/home/builder",
) -> None:
    """Create a real runnable rootfs tar using busybox (or /bin/sh) and its shared libs."""
    busybox = shutil.which("busybox")
    shell_bin = Path(busybox) if busybox else Path("/bin/sh")
    assert shell_bin.is_file(), "need busybox or /bin/sh to build test rootfs"

    added_dirs: set[str] = set()
    added_files: set[str] = set()

    def add_dir(archive: tarfile.TarFile, rel: str, mode: int = 0o755) -> None:
        rel = rel.strip("/")
        if not rel or rel in added_dirs:
            return
        parent = str(Path(rel).parent)
        if parent not in ("", "."):
            add_dir(archive, parent)
        info = tarfile.TarInfo(rel)
        info.type = tarfile.DIRTYPE
        info.mode = mode
        archive.addfile(info)
        added_dirs.add(rel)

    def add_bytes(archive: tarfile.TarFile, rel: str, data: bytes, mode: int = 0o644) -> None:
        rel = rel.lstrip("/")
        if rel in added_files:
            return
        parent = str(Path(rel).parent)
        if parent not in ("", "."):
            add_dir(archive, parent)
        info = tarfile.TarInfo(rel)
        info.size = len(data)
        info.mode = mode
        archive.addfile(info, io.BytesIO(data))
        added_files.add(rel)

    def add_symlink(archive: tarfile.TarFile, rel: str, target: str) -> None:
        rel = rel.lstrip("/")
        if rel in added_files:
            return
        parent = str(Path(rel).parent)
        if parent not in ("", "."):
            add_dir(archive, parent)
        info = tarfile.TarInfo(rel)
        info.type = tarfile.SYMTYPE
        info.linkname = target
        info.mode = 0o777
        archive.addfile(info)
        added_files.add(rel)

    def add_host_file(archive: tarfile.TarFile, host_path: Path, rel: str) -> None:
        resolved = host_path.resolve()
        data = resolved.read_bytes()
        mode = 0o755 if os.access(resolved, os.X_OK) else 0o644
        add_bytes(archive, rel, data, mode=mode)

    with tarfile.open(dest, "w") as archive:
        for d in ("bin", "usr/bin", "etc", "tmp", "workspace", "proc", "dev", "sys", home.lstrip("/")):
            add_dir(archive, d)

        if busybox:
            add_host_file(archive, shell_bin, "bin/busybox")
            for lib in _shared_libraries(shell_bin):
                add_host_file(archive, lib, str(lib).lstrip("/"))
            for applet in (
                "sh", "env", "id", "pwd", "ls", "cat", "touch", "sleep", "mkdir",
                "rm", "cp", "dd", "head", "tr", "true", "false", "echo", "printf",
                "grep", "sort", "wc", "test", "[",
            ):
                add_symlink(archive, f"bin/{applet}", "busybox")
        else:
            for tool_name in ("sh", "env", "id", "pwd", "ls", "cat", "touch", "sleep", "mkdir", "rm", "dd", "true", "false"):
                found = shutil.which(tool_name)
                if found:
                    p = Path(found)
                    add_host_file(archive, p, f"bin/{tool_name}")
                    for lib in _shared_libraries(p):
                        add_host_file(archive, lib, str(lib).lstrip("/"))

        # Provide a custom tool in /image/bin to prove PATH comes from the image.
        add_bytes(
            archive,
            "image/bin/imgtool",
            b"#!/bin/sh\necho imgtool-1.2.3\n",
            mode=0o755,
        )
        add_bytes(
            archive,
            "etc/passwd",
            (
                f"root:x:0:0:root:/root:/bin/sh\n"
                f"{user_name}:x:{uid}:{gid}:{user_name}:{home}:/bin/sh\n"
            ).encode("utf-8"),
            mode=0o644,
        )
        add_bytes(
            archive,
            "etc/group",
            f"root:x:0:\n{user_name}:x:{gid}:\n".encode("utf-8"),
            mode=0o644,
        )
        add_bytes(archive, "etc/resolv.conf", b"", mode=0o644)
        add_bytes(archive, "etc/hosts", b"", mode=0o644)


FAKE_DOCKER = """#!/bin/sh
here=$(dirname "$0")
printf '%s\\n' "$1" >>"$here/calls"
case "$1" in
image)
    cat "$here/image.json"
    ;;
create)
    exit 0
    ;;
rm)
    exit 0
    ;;
export)
    if [ -e "$here/fail-export" ]; then
        echo "simulated export failure" >&2
        exit 1
    fi
    cat "$here/rootfs.tar"
    ;;
*)
    exit 0
    ;;
esac
"""


def _make_fake_docker(
    root: Path,
    *,
    image_id: str = IMAGE_ID,
    env: list[str] | None = None,
    user: str = "builder",
    working_dir: str = "/",
    fail_export: bool = False,
) -> Path:
    tool_dir = root / "fake-docker"
    tool_dir.mkdir(parents=True, exist_ok=True)
    docker = tool_dir / "docker"
    docker.write_text(FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    _build_minimal_rootfs_tar(tool_dir / "rootfs.tar")
    image_doc = [
        {
            "Id": f"sha256:{image_id}",
            "Size": (tool_dir / "rootfs.tar").stat().st_size,
            "Config": {
                "Env": env if env is not None else ["PATH=/image/bin:/bin", "FROM_IMAGE=yes"],
                "User": user,
                "WorkingDir": working_dir,
            },
        }
    ]
    (tool_dir / "image.json").write_text(json.dumps(image_doc), encoding="utf-8")
    if fail_export:
        (tool_dir / "fail-export").write_text("1\n", encoding="utf-8")
    return tool_dir


def _bwrap_available() -> bool:
    if not os.access(local_image.BWRAP, os.X_OK):
        return False
    probe = subprocess.run(
        [local_image.BWRAP, "--unshare-user", "--ro-bind", "/", "/", "--", "/bin/true"],
        capture_output=True,
        text=True,
        check=False,
    )
    return probe.returncode == 0


def _start_scratch_broker(
    tmp_path: Path,
    *,
    capacities: dict[str, int] | None = None,
) -> tuple[RunningCoordinator, CoordinatorClient, Path, Path]:
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    state.mkdir(parents=True)
    write_broker_config(
        state,
        bindings={
            "disk": {
                "backend": "project-quota",
                "kind": "storage",
                "mode": "required",
                "unit": "bytes",
            },
            "disk_inodes": {
                "backend": "project-quota",
                "kind": "inodes",
                "mode": "required",
                "unit": "inodes",
            },
        },
    )
    running = RunningCoordinator(
        state,
        capacities=capacities
        or {"jobs": 2, "cpu": 2, "disk": 64 * 1024 * 1024, "disk_inodes": 4096},
        options=["--project-quota-fixture", str(fixture), "--local-userns", "available"],
    )
    client = running.start()
    return running, client, state, fixture


def _log_text(client: CoordinatorClient, run_id: str) -> str:
    return base64.b64decode(client.log(run_id)["data"]).decode("utf-8", errors="replace")


def _submit_env(tool_dir: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        "PATH": f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "HOME": "/submitter/home/should/not/leak",
        "SUBMITTER_SECRET": "do-not-expose",
    }
    if extra:
        env.update(extra)
    return env


def test_local_image_refuses_missing_scratch_and_invalid_declaration(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        # 1. Missing .agcoord/overflow.json
        no_decl = _init_repo(tmp_path / "no-decl")
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(no_decl),
                label="missing declaration",
                resources={"cpu": 1, "disk": 1024 * 1024, "disk_inodes": 64},
                local_image=True,
            )
        assert exc_info.value.code == "image-declaration-invalid"

        # 2. Invalid .agcoord/overflow.json
        bad_decl = _init_repo(tmp_path / "bad-decl", overflow_config={"bogus": 1})
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(bad_decl),
                label="invalid declaration",
                resources={"cpu": 1, "disk": 1024 * 1024, "disk_inodes": 64},
                local_image=True,
            )
        assert exc_info.value.code == "image-declaration-invalid"

        # 3. Missing scratch claim clearly names what to claim
        valid_repo = _init_repo(tmp_path / "valid", overflow_config={"image": "toolchain:test"})
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(valid_repo),
                label="missing scratch",
                resources={"cpu": 1},
                local_image=True,
            )
        assert exc_info.value.code == "local-image-scratch-required"
        assert "--resource disk=<bytes>" in str(exc_info.value)
    finally:
        running.stop()


def test_local_image_refuses_broker_without_local_image_support(tmp_path: Path, monkeypatch):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        original_ensure = client._ensure_broker

        def older_owner(*args, **kwargs):
            owner = dict(original_ensure(*args, **kwargs))
            owner.pop("local_image", None)
            return owner

        monkeypatch.setattr(client, "_ensure_broker", older_owner)
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(repo),
                label="older broker refusal",
                resources={"cpu": 1, "disk": 1024 * 1024, "disk_inodes": 64},
                local_image=True,
            )
        assert exc_info.value.code == "broker-local-image-unsupported"
        assert "upgrade the broker" in str(exc_info.value)
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_process_contract_hides_git_and_matches_container(tmp_path: Path):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        probe_script = (
            "printf 'UID=%s\\nGID=%s\\nPWD=%s\\nUMASK=%s\\nPATH=%s\\nHOME=%s\\n"
            "FROM_IMAGE=%s\\nTMPDIR=%s\\nTMP=%s\\nTEMP=%s\\nSECRET=%s\\nTOOL=%s\\n' "
            "\"$(id -u)\" \"$(id -g)\" \"$(pwd)\" \"$(umask)\" \"$PATH\" \"$HOME\" "
            "\"$FROM_IMAGE\" \"$TMPDIR\" \"$TMP\" \"$TEMP\" \"${SUBMITTER_SECRET:-unset}\" "
            "\"$(imgtool)\" && "
            "env | grep '^AGCOORD_' || echo NO_AGCOORD_ENV; "
            "grep '^NoNewPrivs:' /proc/self/status; "
            "test -z \"$(ls -A /workspace/.git)\" && echo GIT_HIDDEN; "
            "(touch /readonly-check 2>/dev/null && echo ROOT_WRITABLE || echo ROOT_RO); "
            "touch /tmp/scratch-ok && echo TMP_OK; "
            "touch /workspace/ws-ok && echo WS_OK; "
            f"test ! -e {state}/broker.sock && echo NO_SOCKET"
        )
        run_id = client.submit(
            ["/bin/sh", "-c", probe_script],
            checkout=str(repo),
            label="local image contract check",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "passed", log
        assert final["exit_status"] == 0, log
        assert final["local_image"] is True
        assert final["local_image_id"] == IMAGE_ID
        assert "UID=1000\n" in log
        assert "GID=1000\n" in log
        assert "PWD=/workspace\n" in log
        assert "UMASK=0077\n" in log
        assert "PATH=/image/bin:/bin\n" in log
        assert "HOME=/home/builder\n" in log
        assert "FROM_IMAGE=yes\n" in log
        assert "TMPDIR=/tmp\n" in log
        assert "TMP=/tmp\n" in log
        assert "TEMP=/tmp\n" in log
        assert "SECRET=unset\n" in log
        assert "TOOL=imgtool-1.2.3\n" in log
        assert "NO_AGCOORD_ENV\n" in log
        assert "NoNewPrivs:\t1\n" in log
        assert "GIT_HIDDEN\n" in log
        assert "ROOT_RO\n" in log
        assert "TMP_OK\n" in log
        assert "WS_OK\n" in log
        assert "NO_SOCKET\n" in log
        assert (repo / "ws-ok").is_file()

        # Worktree with .git as a regular file also hides .git cleanly.
        worktree = tmp_path / "wt"
        _git(repo, "worktree", "add", str(worktree), "-b", "wt-branch")
        assert (worktree / ".git").is_file()
        wt_run = client.submit(
            ["/bin/sh", "-c", "test ! -s /workspace/.git && echo WT_GIT_EMPTY"],
            checkout=str(worktree),
            label="worktree git file hidden",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        wt_final = wait(client, wt_run)
        wt_log = _log_text(client, wt_run)
        assert wt_final["status"] == "passed", wt_log
        assert "WT_GIT_EMPTY\n" in wt_log

        # Optional live container parity check when a real Docker daemon is reachable.
        docker_bin = shutil.which("docker")
        if docker_bin and subprocess.run(
            [docker_bin, "info"], capture_output=True, check=False
        ).returncode == 0:
            ctx = tmp_path / "docker-parity"
            ctx.mkdir()
            shutil.copyfile(tool_dir / "rootfs.tar", ctx / "rootfs.tar")
            (ctx / "Dockerfile").write_text(
                "FROM scratch\n"
                "ADD rootfs.tar /\n"
                "ENV PATH=/image/bin:/bin FROM_IMAGE=yes\n"
                "USER builder\n"
                "WORKDIR /workspace\n",
                encoding="utf-8",
            )
            tag = f"agcoord-test-parity-{os.getpid()}"
            build = subprocess.run(
                [docker_bin, "build", "-q", "-t", tag, str(ctx)],
                capture_output=True,
                text=True,
                check=False,
            )
            assert build.returncode == 0, build.stderr
            try:
                parity_cmd = (
                    "printf 'UID=%s\\nGID=%s\\nPWD=%s\\nUMASK=%s\\nPATH=%s\\nHOME=%s\\n"
                    "FROM_IMAGE=%s\\nTMPDIR=%s\\nTMP=%s\\nTEMP=%s\\nTOOL=%s\\n' "
                    "\"$(id -u)\" \"$(id -g)\" \"$(pwd)\" \"$(umask)\" \"$PATH\" \"$HOME\" "
                    "\"$FROM_IMAGE\" \"$TMPDIR\" \"$TMP\" \"$TEMP\" \"$(imgtool)\""
                )
                container = subprocess.run(
                    [
                        docker_bin, "run", "--rm", "--network=none",
                        "--security-opt=no-new-privileges",
                        "--tmpfs", "/tmp:rw,size=8m",
                        "-e", "TMPDIR=/tmp", "-e", "TMP=/tmp", "-e", "TEMP=/tmp",
                        tag,
                        "/bin/sh", "-c", f"umask 0077 && {parity_cmd}",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                local_run = client.submit(
                    ["/bin/sh", "-c", parity_cmd],
                    checkout=str(repo),
                    label="local image parity output",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    environment=_submit_env(tool_dir),
                    local_image=True,
                )
                local_final = wait(client, local_run)
                assert local_final["status"] == "passed"
                assert _log_text(client, local_run) == container.stdout
            finally:
                subprocess.run([docker_bin, "rmi", "-f", tag], capture_output=True, check=False)
    finally:
        running.stop()


def test_local_image_unavailable_reports_incident_and_never_runs_natively(tmp_path: Path):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path, fail_export=True)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:broken"})
        marker = repo / "ran-natively"
        run_id = client.submit(
            ["/bin/sh", "-c", f"touch {marker}"],
            checkout=str(repo),
            label="broken image export",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "failed", log
        assert final["exit_status"] == 125
        assert final["failure_reason"] == "local-image-unavailable"
        assert final["local_image"] is True
        assert final["local_image_id"] is None
        assert "attempt 3 of 3 failed" in log
        assert "AGCoord: incident:" in log
        assert "step export" in log
        assert not marker.exists(), "command must never fall back to native execution"
        # Broker stderr/journal must also contain the incident line naming the step.
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" in broker_log
        assert run_id in broker_log
        assert "step export" in broker_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_job_own_exit_125_inside_image_is_not_local_image_unavailable(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        run_id = client.submit(
            ["/bin/sh", "-c", "exit 125"],
            checkout=str(repo),
            label="command exits 125",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        assert final["status"] == "failed"
        assert final["exit_status"] == 125
        assert final["failure_reason"] is None
        assert final["local_image"] is True
        assert final["local_image_id"] == IMAGE_ID
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_cancellation_cleans_up_processes_scratch_and_in_use(tmp_path: Path):
    running, client, state, fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        pidfile = repo / "child.pid"
        run_id = client.submit(
            [
                "/bin/sh",
                "-c",
                "touch /tmp/cancel-scratch && sleep 60 & echo $! > /workspace/child.pid; wait",
            ],
            checkout=str(repo),
            label="cancellable local image job",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        wait_for(lambda: pidfile.exists() and pidfile.read_text().strip(), "child did not start")
        # While running, the image copy must be marked in-use.
        store = image_store.ImageStore(state, limit=None, say=lambda _m: None)
        copies = store.published()
        assert len(copies) == 1
        assert copies[0].image_id == IMAGE_ID
        assert copies[0].processes, "running local-image job must mark image in-use"

        client.cancel(run_id, reason="stop test")
        final = wait(client, run_id)
        assert final["status"] == "cancelled"

        # Wait briefly for process exit and verify no process or scratch remains.
        child_pid = int(pidfile.read_text().strip())
        def child_gone() -> bool:
            try:
                os.kill(child_pid, 0)
                return False
            except ProcessLookupError:
                return True
        wait_for(child_gone, "sandboxed child survived cancellation")

        # Image is no longer marked in-use.
        copies_after = store.published()
        assert copies_after[0].processes == []

        # No scratch directory left behind in the project-quota fixture.
        scratch_root = fixture / "scratch"
        if scratch_root.exists():
            assert list(scratch_root.iterdir()) == []
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_show_json_and_tui_surface_native_vs_local_image_and_image_id(tmp_path: Path):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})

        native_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label="native check",
            resources={"cpu": 1},
        )
        native_row = wait(client, native_id)
        assert native_row["local_image"] is False
        assert native_row["local_image_id"] is None

        image_run_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label="image check",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        image_row = wait(client, image_run_id)
        assert image_row["local_image"] is True
        assert image_row["local_image_id"] == IMAGE_ID

        # agc show text output
        native_show = cli._format_run_show(native_row)
        assert "Execution: native" in native_show
        image_show = cli._format_run_show(image_row)
        assert f"Execution: local image · Image: {IMAGE_ID}" in image_show

        # agc --json show via CLI
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.main(["--state-dir", str(state), "--json", "show", image_run_id])
        assert rc == 0
        parsed = json.loads(out.getvalue())
        assert parsed["local_image"] is True
        assert parsed["local_image_id"] == IMAGE_ID

        # TUI compact detail (must remain 10 lines) and modal detail
        native_detail = tui._detail(native_row)
        assert len(native_detail.splitlines()) == 10
        assert "execution: native" in native_detail
        image_detail = tui._detail(image_row)
        assert len(image_detail.splitlines()) == 10
        assert f"execution: local image ({IMAGE_ID[:12]})" in image_detail

        native_modal = tui._modal_detail(native_row)
        assert "Execution: native" in native_modal
        image_modal = tui._modal_detail(image_row)
        assert f"Execution: local image ({IMAGE_ID})" in image_modal
        assert f"Image: {IMAGE_ID}" in image_modal
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_cli_flag_and_enforced_claims_receipt(tmp_path: Path):
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    cgroup_root = tmp_path / "cgroup"
    state.mkdir(parents=True)
    cgroup_root.mkdir()
    write_broker_config(
        state,
        cgroup_root=str(cgroup_root),
        bindings={
            "cpu": {"backend": "cgroup-v2", "kind": "cpu", "mode": "required", "unit": "logical-cpu"},
            "memory": {"backend": "cgroup-v2", "kind": "memory", "mode": "required", "unit": "bytes"},
            "pids": {"backend": "cgroup-v2", "kind": "processes", "mode": "required", "unit": "processes"},
            "disk": {"backend": "project-quota", "kind": "storage", "mode": "required", "unit": "bytes"},
            "disk_inodes": {"backend": "project-quota", "kind": "inodes", "mode": "required", "unit": "inodes"},
        },
    )
    running = RunningCoordinator(
        state,
        capacities={
            "jobs": 2,
            "cpu": 2,
            "memory": 256 * 1024 * 1024,
            "pids": 64,
            "disk": 64 * 1024 * 1024,
            "disk_inodes": 4096,
        },
        options=[
            "--cgroup-fixture", str(cgroup_root),
            "--project-quota-fixture", str(fixture),
        ],
    )
    client = running.start()
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        old_path = os.environ.get("PATH", "")
        os.environ["PATH"] = f"{tool_dir}:{old_path}"
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = cli.main(
                    [
                        "--state-dir", str(state),
                        "--json",
                        "run",
                        "--checkout", str(repo),
                        "--label", "cli local image enforced claims",
                        "--local-image",
                        "--no-learned-claims",
                        "--resource", "cpu=1",
                        "--resource", f"memory={64 * 1024 * 1024}",
                        "--resource", "pids=32",
                        "--resource", f"disk={8 * 1024 * 1024}",
                        "--resource", "disk_inodes=256",
                        "--",
                        "/bin/sh", "-c", "imgtool",
                    ]
                )
        finally:
            os.environ["PATH"] = old_path
        assert rc == 0, out.getvalue()
        row = json.loads(out.getvalue())
        assert row["status"] == "passed"
        assert row["local_image"] is True
        assert row["local_image_id"] == IMAGE_ID
        receipt = row["resource_receipt"]
        for name in ("cpu", "memory", "pids", "disk", "disk_inodes"):
            assert name in receipt["applied"], receipt
        assert "imgtool-1.2.3" in _log_text(client, row["run_id"])
    finally:
        running.stop()


def test_enter_step_failure_unknown_user_reports_local_image_unavailable(tmp_path: Path):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path, user="nonexistent-user")
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:bad-user"})
        marker = repo / "should-not-run"
        run_id = client.submit(
            ["/bin/sh", "-c", f"touch {marker}"],
            checkout=str(repo),
            label="unknown image user",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "failed", log
        assert final["exit_status"] == 125
        assert final["failure_reason"] == "local-image-unavailable"
        assert "AGCoord: incident:" in log
        assert "step enter" in log
        assert not marker.exists()
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" in broker_log
        assert "step enter" in broker_log
    finally:
        running.stop()


def test_ensure_mount_points_confines_symlinks_and_replaces_resolv_conf_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.chdir(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    # Malicious etc symlink pointing outside rootfs must never touch `outside`.
    (rootfs / "etc").symlink_to(outside)
    # Dangling symlink at workspace must be replaced with a real directory.
    (rootfs / "workspace").symlink_to("/nonexistent/outside/workspace")

    image_store._ensure_mount_points(rootfs)
    assert list(outside.iterdir()) == [], "mount-point setup must never follow symlinks outside rootfs"
    assert image_store._has_mount_points(rootfs)
    assert not (rootfs / "etc").is_symlink() and (rootfs / "etc").is_dir()
    assert not (rootfs / "workspace").is_symlink() and (rootfs / "workspace").is_dir()

    # Ubuntu/Debian/systemd-style dangling symlink at etc/resolv.conf must become a regular file.
    (rootfs / "etc/resolv.conf").unlink()
    (rootfs / "etc/resolv.conf").symlink_to("../run/systemd/resolve/stub-resolv.conf")
    assert not image_store._has_mount_points(rootfs)
    image_store._ensure_mount_points(rootfs)
    assert image_store._has_mount_points(rootfs)
    assert not (rootfs / "etc/resolv.conf").is_symlink() and (rootfs / "etc/resolv.conf").is_file()


def test_image_user_confines_symlinks_and_handles_malformed_passwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.chdir(tmp_path)
    rootfs = tmp_path / "rootfs"
    (rootfs / "etc").mkdir(parents=True)
    (rootfs / "usr/lib").mkdir(parents=True)
    # Absolute symlink inside image resolves inside rootfs, never to host /etc/passwd.
    (rootfs / "usr/lib/passwd").write_text("wolfi:x:2000:2000::/home/wolfi:/bin/sh\n", encoding="utf-8")
    (rootfs / "etc/passwd").symlink_to("/usr/lib/passwd")
    assert local_image.image_user(rootfs, "wolfi") == (2000, 2000, "/home/wolfi")

    # Escaping relative symlink is clamped inside rootfs and never reads a file outside rootfs.
    (tmp_path / "outside_passwd").write_text(
        "escaped:x:0:0:escaped:/root:/bin/sh\n", encoding="utf-8"
    )
    (rootfs / "etc/passwd").unlink()
    (rootfs / "etc/passwd").symlink_to("../../outside_passwd")
    with pytest.raises(image_store.StepFailed) as exc_info:
        local_image.image_user(rootfs, "escaped")
    assert exc_info.value.step == "enter"

    # Malformed non-integer UID raises StepFailed("enter"), never uncaught ValueError.
    (rootfs / "etc/passwd").unlink()
    (rootfs / "etc/passwd").write_text("broken:x:notanint:1000::/home/broken:/bin/sh\n", encoding="utf-8")
    with pytest.raises(image_store.StepFailed) as exc_info:
        local_image.image_user(rootfs, "broken")
    assert exc_info.value.step == "enter"


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_bwrap_enter_failure_retries_three_times_and_reports_local_image_unavailable(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        # Nonexistent WorkingDir causes bwrap itself to fail --chdir before starting the command.
        tool_dir = _make_fake_docker(tmp_path, working_dir="/nonexistent-workdir-for-test")
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:bad-chdir"})
        marker = repo / "never-ran"
        run_id = client.submit(
            ["/bin/sh", "-c", f"touch {marker}"],
            checkout=str(repo),
            label="bwrap chdir failure retries",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "failed", log
        assert final["exit_status"] == 125
        assert final["failure_reason"] == "local-image-unavailable"
        assert "attempt 3 of 3 failed" in log
        assert "AGCoord: incident:" in log
        assert "step enter" in log
        assert not marker.exists()
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" in broker_log
        assert run_id in broker_log
        assert "step enter" in broker_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_state_dir_inside_checkout_is_masked_from_sandbox(tmp_path: Path):
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
    fixture = repo / ".agc-fixture"
    state = fixture / "state"
    state.mkdir(parents=True)
    write_broker_config(
        state,
        bindings={
            "disk": {
                "backend": "project-quota",
                "kind": "storage",
                "mode": "required",
                "unit": "bytes",
            },
            "disk_inodes": {
                "backend": "project-quota",
                "kind": "inodes",
                "mode": "required",
                "unit": "inodes",
            },
        },
    )
    running = RunningCoordinator(
        state,
        capacities={"jobs": 1, "cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
        options=["--project-quota-fixture", str(fixture)],
    )
    client = running.start()
    try:
        tool_dir = _make_fake_docker(tmp_path)
        run_id = client.submit(
            ["/bin/sh", "-c", "test ! -e /workspace/.agc-fixture/state/broker.sock && echo MASKED_OK"],
            checkout=str(repo),
            label="state dir masked inside checkout",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "passed", log
        assert "MASKED_OK\n" in log
    finally:
        running.stop()


def test_local_image_refuses_overflow_and_missing_userns_capability(tmp_path: Path):
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    state.mkdir(parents=True)
    write_broker_config(
        state,
        bindings={
            "disk": {
                "backend": "project-quota",
                "kind": "storage",
                "mode": "required",
                "unit": "bytes",
            },
            "disk_inodes": {
                "backend": "project-quota",
                "kind": "inodes",
                "mode": "required",
                "unit": "inodes",
            },
        },
    )
    running = RunningCoordinator(
        state,
        capacities={"jobs": 1, "cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
        options=["--project-quota-fixture", str(fixture), "--local-userns", "unavailable"],
    )
    client = running.start()
    try:
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(repo),
                label="conflicts with overflow",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                overflow=True,
                local_image=True,
            )
        assert exc_info.value.code == "local-image-placement-conflict"

        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(repo),
                label="no userns capability",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                local_image=True,
            )
        assert exc_info.value.code == "local-image-userns-unavailable"
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_tmpfs_binding_and_limits_stop_sandboxed_jobs(tmp_path: Path):
    state = tmp_path / "state"
    cgroup_root = tmp_path / "cgroup"
    state.mkdir()
    cgroup_root.mkdir()
    write_broker_config(
        state,
        cgroup_root=str(cgroup_root),
        bindings={
            "cpu": {"backend": "cgroup-v2", "kind": "cpu", "mode": "required", "unit": "logical-cpu"},
            "memory": {"backend": "cgroup-v2", "kind": "memory", "mode": "required", "unit": "bytes"},
            "pids": {"backend": "cgroup-v2", "kind": "processes", "mode": "required", "unit": "processes"},
            "tmpfs": {"backend": "cgroup-v2", "kind": "tmpfs", "mode": "required", "unit": "bytes"},
            "tmpfs_inodes": {"backend": "cgroup-v2", "kind": "inodes", "mode": "required", "unit": "inodes"},
        },
    )
    running = RunningCoordinator(
        state,
        capacities={
            "jobs": 2,
            "cpu": 2,
            "memory": 256 * 1024 * 1024,
            "pids": 64,
            "tmpfs": 64 * 1024 * 1024,
            "tmpfs_inodes": 4096,
        },
        options=["--cgroup-fixture", str(cgroup_root)],
    )
    client = running.start()
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        claims = {
            "cpu": 1,
            "memory": 64 * 1024 * 1024,
            "pids": 32,
            "tmpfs": 16 * 1024 * 1024,
            "tmpfs_inodes": 256,
        }

        # 1. tmpfs + tmpfs_inodes + memory scratch binding runs cleanly through supervise_tmpfs.
        ok_id = client.submit(
            ["/bin/sh", "-c", "echo ok > /tmp/probe && cat /tmp/probe"],
            checkout=str(repo),
            label="tmpfs local image check",
            resources=claims,
            environment=_submit_env(tool_dir),
            learned_claims=False,
            local_image=True,
        )
        ok_row = wait(client, ok_id)
        assert ok_row["status"] == "passed", _log_text(client, ok_id)
        assert ok_row["local_image"] is True
        assert ok_row["local_image_id"] == IMAGE_ID
        for name in claims:
            assert name in ok_row["resource_receipt"]["applied"]

        # 2. Scratch write limit stops a sandboxed job writing to /tmp.
        scratch_id = client.submit(
            ["/bin/sh", "-c", "ulimit -f 1 && dd if=/dev/zero of=/tmp/big bs=4096 count=8"],
            checkout=str(repo),
            label="scratch limit stops sandboxed job",
            resources=claims,
            environment=_submit_env(tool_dir),
            learned_claims=False,
            local_image=True,
        )
        scratch_row = wait(client, scratch_id)
        assert scratch_row["status"] == "failed"
        assert scratch_row["exit_status"] != 0
        assert scratch_row["failure_reason"] is None

        # 3. Memory OOM (memory.oom.group = 1) killing the whole worker process group
        # stops the sandboxed job as exit 137 / memory-oom (never 125 / local-image-unavailable).
        started_file = repo / "oom-started"
        oom_id = client.submit(
            ["/bin/sh", "-c", "touch /workspace/oom-started && sleep 60"],
            checkout=str(repo),
            label="memory oom on sandboxed job",
            resources=claims,
            environment=_submit_env(tool_dir),
            learned_claims=False,
            local_image=True,
        )

        wait_for(
            lambda: started_file.exists() and client.status(oom_id).get("local_image_id") == IMAGE_ID,
            "sandboxed job did not start before OOM group kill",
        )

        def find_leaf() -> Path | None:
            for max_file in cgroup_root.rglob("memory.max"):
                if max_file.read_text(encoding="utf-8").strip() == str(claims["memory"]):
                    return max_file.parent
            return None

        leaf_dir = wait_for(find_leaf, "cgroup leaf for local-image job did not appear")
        (leaf_dir / "memory.events").write_text("oom 1\noom_kill 1\n", encoding="utf-8")
        # Verify the cgroup leaf received memory.max and pids.max controls for this sandboxed job.
        assert (leaf_dir / "memory.max").read_text(encoding="utf-8").strip() == str(claims["memory"])
        assert (leaf_dir / "pids.max").read_text(encoding="utf-8").strip() == str(claims["pids"])
        worker_pid = client.status(oom_id)["worker_pid"]
        assert isinstance(worker_pid, int) and worker_pid > 0
        os.killpg(worker_pid, signal.SIGKILL)
        oom_row = wait(client, oom_id)
        assert oom_row["status"] == "failed"
        assert oom_row["exit_status"] == 137
        assert oom_row["failure_reason"] == "memory-oom"
        assert oom_row["local_image_id"] == IMAGE_ID
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert oom_id not in broker_log, f"unexpected incident for OOM job: {broker_log}"

        # 4. Process limit (ulimit -u / fork exhaustion) stops a sandboxed job cleanly.
        proc_id = client.submit(
            ["/bin/sh", "-c", "ulimit -u 1 && (imgtool & wait)"],
            checkout=str(repo),
            label="process limit stops sandboxed job",
            resources=claims,
            environment=_submit_env(tool_dir),
            learned_claims=False,
            local_image=True,
        )
        proc_row = wait(client, proc_id)
        assert proc_row["status"] == "failed"
        assert proc_row["exit_status"] != 0
        assert proc_row["failure_reason"] is None
    finally:
        running.stop()


def test_overflow_visibility_and_tui_compact_width_for_long_pool_name():
    row = {
        "run_id": "check-overflow01",
        "status": "passed",
        "kind": "check",
        "phase": "complete",
        "pool": "very-long-overflow-pool-name-example",
        "local_image": False,
        "local_image_id": None,
        "label": "overflowed run",
        "agent": "agent-1",
        "repository": "repo",
        "repository_id": "repo-1",
        "worktree_id": "wt-1",
        "branch": "main",
        "head_sha": None,
        "gate_run_id": None,
        "publication": None,
        "resources": {"cpu": 1},
        "claim_identity": None,
        "submitted_resources": {"cpu": 1},
        "learned_resources": {},
        "claim_basis": {},
        "claim_learning": False,
        "memory_retry": False,
        "memory_retry_receipt": None,
        "resource_contract": {},
        "resource_receipt": {},
        "blocked_by": [],
        "allowed_runtimes": None,
        "required_capabilities": [],
        "attempts": 1,
        "preempted_by": None,
        "gate_exit_status": None,
        "exit_status": 0,
        "failure_reason": None,
        "checkout": "/workspace",
        "caller_pid": 123,
        "worker_pid": 456,
        "log_bytes": 10,
        "created_at": "2026-12-21T00:00:00+00:00",
        "started_at": "2026-12-21T00:00:01+00:00",
        "finished_at": "2026-12-21T00:00:02+00:00",
        "cancel_requested": False,
        "cancellation_reason": None,
        "command": ["true"],
        "barrier": False,
        "overflow_stages": {},
    }
    show_text = cli._format_run_show(row)
    assert "Execution: overflow (very-long-overflow-pool-name-example)" in show_text
    detail_lines = tui._detail(row).splitlines()
    assert len(detail_lines) == 10
    assert len(detail_lines[8]) <= 78, detail_lines[8]
    assert "execution: overflow" in detail_lines[8]
    modal = tui._modal_detail(row)
    assert "Execution: overflow (very-long-overflow-pool-name-example)" in modal


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_missing_and_non_executable_command_inside_image_exit_127_and_126_without_incident(
    tmp_path: Path,
):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        non_exec = repo / "not-exec.sh"
        non_exec.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
        non_exec.chmod(0o644)

        # 1. Missing absolute command -> exit 127, no retries, no incident.
        missing_abs = client.submit(
            ["/nonexistent-cmd-for-test"],
            checkout=str(repo),
            label="missing absolute command",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_abs = wait(client, missing_abs)
        log_abs = _log_text(client, missing_abs)
        assert row_abs["status"] == "failed", log_abs
        assert row_abs["exit_status"] == 127
        assert row_abs["failure_reason"] is None
        assert row_abs["local_image_id"] == IMAGE_ID
        assert "attempt 2 of 3" not in log_abs
        assert "AGCoord: incident:" not in log_abs

        # 2. Missing PATH command -> exit 127, no retries, no incident.
        missing_path = client.submit(
            ["no-such-tool-in-path"],
            checkout=str(repo),
            label="missing PATH command",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_path = wait(client, missing_path)
        log_path = _log_text(client, missing_path)
        assert row_path["status"] == "failed", log_path
        assert row_path["exit_status"] == 127
        assert row_path["failure_reason"] is None
        assert row_path["local_image_id"] == IMAGE_ID
        assert "attempt 2 of 3" not in log_path
        assert "AGCoord: incident:" not in log_path

        # 3. Non-executable file in /workspace -> exit 126, no retries, no incident.
        not_exec_run = client.submit(
            ["./not-exec.sh"],
            checkout=str(repo),
            label="non-executable command",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_ne = wait(client, not_exec_run)
        log_ne = _log_text(client, not_exec_run)
        assert row_ne["status"] == "failed", log_ne
        assert row_ne["exit_status"] == 126
        assert row_ne["failure_reason"] is None
        assert row_ne["local_image_id"] == IMAGE_ID
        assert "attempt 2 of 3" not in log_ne
        assert "AGCoord: incident:" not in log_ne

        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" not in broker_log
    finally:
        running.stop()


