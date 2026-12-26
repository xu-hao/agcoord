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
import stat
import subprocess
import sys
import tarfile
import time

import pytest

from agcoord import cli, image_store, local_image, tui
from agcoord.queue import CoordinatorClient, CoordinatorError, wait
from conftest import RunningCoordinator, native_broker_executable, wait_for, write_broker_config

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


_PTY_PROBE_SCRIPT = (
    "import os, pty, select, stat, sys, termios, tty\n"
    "host_dev = int(sys.argv[1])\n"
    "assert os.readlink('/dev/ptmx') == 'pts/ptmx', os.readlink('/dev/ptmx')\n"
    "assert os.path.realpath('/dev/ptmx') == '/dev/pts/ptmx', os.path.realpath('/dev/ptmx')\n"
    "pts_st = os.stat('/dev/pts')\n"
    "assert pts_st.st_dev != host_dev, f'container /dev/pts matches host st_dev {host_dev}'\n"
    "assert sorted(os.listdir('/dev/pts')) == ['ptmx'], os.listdir('/dev/pts')\n"
    "master, slave = pty.openpty()\n"
    "try:\n"
    "    slave_path = os.ttyname(slave)\n"
    "    assert slave_path.startswith('/dev/pts/'), slave_path\n"
    "    slave_st = os.stat(slave_path)\n"
    "    assert slave_st.st_dev == pts_st.st_dev, (slave_st.st_dev, pts_st.st_dev)\n"
    "    assert slave_st.st_dev != host_dev\n"
    "    tty.setraw(slave)\n"
    "    os.write(master, b'pty-master-to-slave')\n"
    "    assert select.select([slave], [], [], 5.0)[0] == [slave]\n"
    "    assert os.read(slave, 64) == b'pty-master-to-slave'\n"
    "    os.write(slave, b'pty-slave-to-master')\n"
    "    assert select.select([master], [], [], 5.0)[0] == [master]\n"
    "    assert os.read(master, 64) == b'pty-slave-to-master'\n"
    "finally:\n"
    "    os.close(master)\n"
    "    os.close(slave)\n"
    "assert sorted(os.listdir('/dev/pts')) == ['ptmx'], os.listdir('/dev/pts')\n"
    "print('PTY_OK')\n"
)


def _minimal_python_files() -> tuple[Path, list[Path]]:
    """Return ``(python_binary, files_to_stage)`` for running ``python -S -I`` PTY probes."""
    base_exe = Path(getattr(sys, "_base_executable", sys.executable) or sys.executable).resolve()
    probe = subprocess.run(
        [
            str(base_exe),
            "-S",
            "-I",
            "-c",
            (
                "import os, pty, select, stat, sys, termios, tty; "
                "print('\\n'.join(sorted({"
                "getattr(m, '__file__', '') for m in sys.modules.values() "
                "if getattr(m, '__file__', None)"
                "})))"
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    files: set[Path] = {base_exe}
    for lib in _shared_libraries(base_exe):
        files.add(lib)
    for line in probe.stdout.splitlines():
        if not line:
            continue
        mod_path = Path(line)
        if mod_path.is_file():
            files.add(mod_path)
            if mod_path.suffix == ".so":
                for lib in _shared_libraries(mod_path):
                    files.add(lib)
    return base_exe, sorted(files)


def _build_minimal_rootfs_tar(
    dest: Path,
    *,
    uid: int = 1000,
    gid: int = 1000,
    user_name: str = "builder",
    home: str = "/home/builder",
    include_python: bool = False,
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
        for d in (
            "bin",
            "usr/bin",
            "etc",
            "tmp",
            "var/tmp",
            "workspace",
            "proc",
            "dev",
            "sys",
            "run",
            home.lstrip("/"),
        ):
            add_dir(archive, d)

        if busybox:
            add_host_file(archive, shell_bin, "bin/busybox")
            for lib in _shared_libraries(shell_bin):
                add_host_file(archive, lib, str(lib).lstrip("/"))
            for applet in (
                "sh", "env", "id", "pwd", "ls", "cat", "touch", "sleep", "mkdir",
                "rm", "cp", "mv", "dd", "head", "tr", "true", "false", "echo", "printf",
                "grep", "sort", "wc", "test", "[",
            ):
                add_symlink(archive, f"bin/{applet}", "busybox")
        else:
            for tool_name in ("sh", "env", "id", "pwd", "ls", "cat", "touch", "sleep", "mkdir", "rm", "mv", "dd", "true", "false"):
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
        if include_python:
            _py_bin, py_files = _minimal_python_files()
            for host_file in py_files:
                add_host_file(archive, host_file, str(host_file).lstrip("/"))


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
    if [ -e "$here/fail-export-run" ] && [ "${AGCOORD_RUN_ID:-}" = "$(cat "$here/fail-export-run")" ]; then
        echo "simulated export failure for $AGCOORD_RUN_ID" >&2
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
    include_python: bool = False,
) -> Path:
    tool_dir = root / "fake-docker"
    tool_dir.mkdir(parents=True, exist_ok=True)
    docker = tool_dir / "docker"
    docker.write_text(FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    _build_minimal_rootfs_tar(tool_dir / "rootfs.tar", include_python=include_python)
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
    overflow_pools: list[dict] | None = None,
) -> tuple[RunningCoordinator, CoordinatorClient, Path, Path]:
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    state.mkdir(parents=True)
    write_broker_config(
        state,
        **({} if overflow_pools is None else {"overflow_pools": overflow_pools}),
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
        image_bin = str(native_broker_executable().with_name("agcoord-image"))
        runner_kind, _ = local_image._select_sandbox_runner(
            use_bwrap=False, image_bin=image_bin, host_managed=False
        )
        if runner_kind == "agcoord-image":
            assert "ROOT_WRITABLE\n" in log
        else:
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


def test_local_image_refuses_overflow_only_runtime_and_missing_userns_capability(tmp_path: Path):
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
        overflow_pools=[
            {
                "name": "pool-a",
                "capacities": {"jobs": 1, "cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
                "executor": ["/bin/true"],
                "wait_threshold": 0,
                "max_start_wait": 30,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(
        state,
        capacities={"jobs": 1, "cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
        options=["--project-quota-fixture", str(fixture), "--local-userns", "unavailable"],
    )
    client = running.start()
    try:
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        for kind in ("check", "full"):
            with pytest.raises(CoordinatorError) as exc_info:
                client.submit(
                    ["/bin/true"],
                    kind=kind,
                    checkout=str(repo),
                    label="conflicts with overflow-only runtime",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    runtimes=["pool-a"],
                    local_image=True,
                )
            assert exc_info.value.code == "local-image-placement-conflict"

            with pytest.raises(CoordinatorError) as exc_info:
                client.submit(
                    ["/bin/true"],
                    kind=kind,
                    checkout=str(repo),
                    label="no userns capability",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    local_image=True,
                )
            assert exc_info.value.code == "local-image-userns-unavailable"

        with pytest.raises(CoordinatorError) as exc_info:
            client.submit_land(
                "github",
                1,
                ["/bin/true"],
                checkout=str(repo),
                label="land conflicts with overflow-only runtime",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                runtimes=["pool-a"],
                local_image=True,
            )
        assert exc_info.value.code == "local-image-placement-conflict"

        with pytest.raises(CoordinatorError) as exc_info:
            client.submit_land(
                "github",
                1,
                ["/bin/true"],
                checkout=str(repo),
                label="land no userns capability",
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


# ---------------------------------------------------------------------------
# Step 3 (#628): agcoord.toml local_image, [run] environment, full/land gates,
# image-aware batching, bisection, and --reuse-full image ID checks.
# ---------------------------------------------------------------------------

IMAGE_V1 = "11" * 32
IMAGE_V2 = "22" * 32


def _make_dockerfile_aware_fake_docker(
    root: Path,
    *,
    variants: dict[str, tuple[str, list[str]]],
    default_tag_variant: str = "v1",
    fail_build_after: dict[str, int] | None = None,
) -> Path:
    """Fake docker supporting `build -f`, `tag`, `image inspect`, `create`, `export`, `rm`.

    ``variants`` maps marker names (e.g. ``"v1"``, ``"v2"``) to ``(image_id_64hex, env_list)``.
    The active tag variant can be switched at any time by writing to ``<tool_dir>/active-tag``.
    ``fail_build_after`` optionally maps a marker name to the number of successful builds
    allowed before subsequent builds for that marker fail.
    """
    tool_dir = root / "fake-docker-multi"
    tool_dir.mkdir(parents=True, exist_ok=True)
    _build_minimal_rootfs_tar(tool_dir / "rootfs.tar")
    rootfs_size = (tool_dir / "rootfs.tar").stat().st_size
    (tool_dir / "variants.json").write_text(
        json.dumps(
            {
                name: {
                    "id": img_id,
                    "size": rootfs_size,
                    "env": env_list,
                }
                for name, (img_id, env_list) in variants.items()
            }
        ),
        encoding="utf-8",
    )
    (tool_dir / "fail-build-after.json").write_text(
        json.dumps(fail_build_after or {}),
        encoding="utf-8",
    )
    (tool_dir / "active-tag").write_text(default_tag_variant, encoding="utf-8")
    (tool_dir / "tags.json").write_text("{}", encoding="utf-8")
    docker = tool_dir / "docker"
    docker.write_text(
        f"""#!{sys.executable}
import fcntl
import json
from pathlib import Path
import sys

HERE = Path({str(tool_dir)!r})
VARIANTS = json.loads((HERE / "variants.json").read_text(encoding="utf-8"))
FAIL_BUILD_AFTER = json.loads((HERE / "fail-build-after.json").read_text(encoding="utf-8"))
BY_ID = {{entry["id"]: entry for entry in VARIANTS.values()}}
TAGS_FILE = HERE / "tags.json"
ACTIVE_TAG_FILE = HERE / "active-tag"

args = sys.argv[1:]
if not args:
    raise SystemExit(1)

cmd = args[0]
if cmd == "build":
    dockerfile = None
    for idx, tok in enumerate(args):
        if tok == "-f" and idx + 1 < len(args):
            dockerfile = Path(args[idx + 1])
            break
    text = dockerfile.read_text(encoding="utf-8") if dockerfile and dockerfile.is_file() else ""
    if "FAIL_BUILD" in text:
        print("simulated dockerfile build failure", file=sys.stderr)
        raise SystemExit(1)
    selected = None
    for marker, entry in VARIANTS.items():
        if marker in text:
            limit = FAIL_BUILD_AFTER.get(marker)
            if limit is not None:
                count_file = HERE / f"builds-{{marker}}"
                seen = int(count_file.read_text(encoding="utf-8")) if count_file.exists() else 0
                count_file.write_text(str(seen + 1), encoding="utf-8")
                if seen >= limit:
                    print(f"simulated build failure for {{marker}}", file=sys.stderr)
                    raise SystemExit(1)
            selected = entry
            break
    if selected is None:
        selected = next(iter(VARIANTS.values()))
    print(f"sha256:{{selected['id']}}")
elif cmd == "tag":
    img_id = args[1].removeprefix("sha256:")
    ref = args[2]
    with TAGS_FILE.open("r+", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        mapping = json.load(handle)
        mapping[ref] = img_id
        handle.seek(0)
        handle.truncate()
        json.dump(mapping, handle)
elif cmd == "image" and len(args) >= 3 and args[1] == "inspect":
    ref = args[2]
    with TAGS_FILE.open("r", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_SH)
        mapping = json.load(handle)
    if ref in mapping and mapping[ref] in BY_ID:
        entry = BY_ID[mapping[ref]]
    elif ref.removeprefix("sha256:") in BY_ID:
        entry = BY_ID[ref.removeprefix("sha256:")]
    else:
        active = ACTIVE_TAG_FILE.read_text(encoding="utf-8").strip()
        entry = VARIANTS[active]
    print(json.dumps([{{
        "Id": f"sha256:{{entry['id']}}",
        "Size": entry["size"],
        "Config": {{
            "Env": entry["env"],
            "User": "builder",
            "WorkingDir": "/",
        }},
    }}]))
elif cmd == "create":
    pass
elif cmd == "rm":
    pass
elif cmd == "export":
    if (HERE / "fail-export").exists():
        print("simulated export failure", file=sys.stderr)
        raise SystemExit(1)
    sys.stdout.buffer.write((HERE / "rootfs.tar").read_bytes())
""",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    return tool_dir


def _setup_local_image_prs(
    tmp_path: Path,
    specs: list[dict[str, object]],
    *,
    base_files: dict[str, str] | None = None,
):
    """Create a bare origin remote with base files, PR branches, worktrees, and fake gh."""
    from test_land_batch import _install_stateful_gh

    tmp_path.mkdir(parents=True, exist_ok=True)
    remote = tmp_path / "origin.git"
    subprocess.run([GIT, "init", "--bare", str(remote)], check=True, capture_output=True, text=True)

    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-b", "main")
    _git(seed, "config", "user.name", "AGCoord test")
    _git(seed, "config", "user.email", "agcoord@example.invalid")
    all_base = {"base.txt": "base\n", **(base_files or {})}
    for rel, content in all_base.items():
        target = seed / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        _git(seed, "add", rel)
    _git(seed, "commit", "-m", "initial")
    _git(seed, "remote", "add", "origin", str(remote))
    _git(seed, "push", "-u", "origin", "main")

    pr_state: dict[str, dict[str, object]] = {}
    checkouts: dict[int, Path] = {}
    for spec in specs:
        pr_number = int(spec["pr"])
        branch = str(spec["branch"])
        wt = tmp_path / f"wt-pr-{pr_number}"
        subprocess.run(
            [GIT, "clone", "--branch", "main", str(remote), str(wt)],
            check=True,
            capture_output=True,
            text=True,
        )
        _git(wt, "config", "user.name", "AGCoord test")
        _git(wt, "config", "user.email", "agcoord@example.invalid")
        _git(wt, "switch", "-c", branch)
        files: dict[str, str] = dict(spec["files"])  # type: ignore[arg-type]
        for rel, content in files.items():
            target = wt / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
            _git(wt, "add", rel)
        _git(wt, "commit", "-m", f"PR #{pr_number}")
        head_sha = _git(wt, "rev-parse", "HEAD")
        _git(wt, "push", "-u", "origin", branch)
        checkouts[pr_number] = wt
        pr_state[str(pr_number)] = {
            "number": pr_number,
            "state": "OPEN",
            "isDraft": False,
            "baseRefName": "main",
            "headRefName": branch,
            "headRefOid": head_sha,
            "isCrossRepository": False,
            "title": f"PR #{pr_number}",
            "headRepositoryOwner": {"login": "pytest"},
        }
    state_file = tmp_path / "pr-state.json"
    state_file.write_text(json.dumps(pr_state, indent=2), encoding="utf-8")
    gh_bin = _install_stateful_gh(tmp_path, remote, state_file, tmp_path / "gh.jsonl")
    return remote, state_file, checkouts, gh_bin


def _land_env(
    gh_bin: Path,
    tool_dir: Path,
    tmp_path: Path,
    *,
    tag: str = "s1",
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    from conftest import ROOT, caller_environment

    env = caller_environment()
    fake_bin = tmp_path / f"fake-bin-{tag}"
    fake_bin.mkdir(parents=True, exist_ok=True)
    env["PATH"] = os.pathsep.join([str(gh_bin), str(tool_dir), str(fake_bin), env["PATH"]])
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, (str(ROOT / "src"), env.get("PYTHONPATH")))
    )
    home_dir = tmp_path / f"home-{tag}"
    home_dir.mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(home_dir)
    env["PWD"] = str(tmp_path / f"pwd-{tag}")
    env["VIRTUAL_ENV"] = str(tmp_path / f"venv-{tag}")
    if extra:
        env.update(extra)
    return env


def test_full_and_land_local_image_refusals(tmp_path: Path, monkeypatch):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        # 1. Missing/invalid .agcoord/overflow.json refused for full and land.
        no_decl = _init_repo(tmp_path / "no-decl")
        bad_decl = _init_repo(tmp_path / "bad-decl", overflow_config={"bogus": 1})
        for repo in (no_decl, bad_decl):
            with pytest.raises(CoordinatorError) as exc_info:
                client.submit(
                    ["/bin/true"],
                    kind="full",
                    checkout=str(repo),
                    label="full invalid decl",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    local_image=True,
                )
            assert exc_info.value.code == "image-declaration-invalid"
            with pytest.raises(CoordinatorError) as exc_info:
                client.submit_land(
                    "github",
                    1,
                    ["/bin/true"],
                    checkout=str(repo),
                    label="land invalid decl",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    local_image=True,
                )
            assert exc_info.value.code == "image-declaration-invalid"

        # 2. Missing scratch claim refused for full and land.
        valid_repo = _init_repo(tmp_path / "valid", overflow_config={"image": "toolchain:test"})
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                kind="full",
                checkout=str(valid_repo),
                label="full missing scratch",
                resources={"cpu": 1},
                local_image=True,
            )
        assert exc_info.value.code == "local-image-scratch-required"
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit_land(
                "github",
                1,
                ["/bin/true"],
                checkout=str(valid_repo),
                label="land missing scratch",
                resources={"cpu": 1},
                local_image=True,
            )
        assert exc_info.value.code == "local-image-scratch-required"

        # 3. Older broker without local_image=1 refused for full and land.
        original_ensure = client._ensure_broker

        def older_owner(*args, **kwargs):
            owner = dict(original_ensure(*args, **kwargs))
            owner.pop("local_image", None)
            return owner

        monkeypatch.setattr(client, "_ensure_broker", older_owner)
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                kind="full",
                checkout=str(valid_repo),
                label="full older broker",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                local_image=True,
            )
        assert exc_info.value.code == "broker-local-image-unsupported"
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit_land(
                "github",
                1,
                ["/bin/true"],
                checkout=str(valid_repo),
                label="land older broker",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                local_image=True,
            )
        assert exc_info.value.code == "broker-local-image-unsupported"
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_run_local_image_environment_and_no_local_image_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        (repo / "agcoord.toml").write_text(
            '[run]\n'
            'local_image = true\n'
            'no_overflow = true\n'
            'environment = ["CI", "PATH", "HOME", "AGCOORD_CUSTOM"]\n'
            '[run.resources]\n'
            'cpu = { default = 1 }\n'
            'disk = { type = "bytes", default = "8M" }\n'
            'disk_inodes = { default = 256 }\n',
            encoding="utf-8",
        )
        _git(repo, "add", "agcoord.toml")
        _git(repo, "commit", "-m", "add agcoord.toml")

        submitter_home = tmp_path / "submitter-home"
        submitter_home.mkdir()
        monkeypatch.setenv("PATH", f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}")
        monkeypatch.setenv("HOME", str(submitter_home))
        monkeypatch.setenv("CI", "true-from-submitter")
        monkeypatch.setenv("SUBMITTER_SECRET", "hidden-secret")
        monkeypatch.setenv("AGCOORD_CUSTOM", "must-not-leak")

        probe = (
            "printf 'CI=%s\\nPATH=%s\\nHOME=%s\\nSECRET=%s\\nCUSTOM=%s\\n' "
            '"${CI:-unset}" "$PATH" "$HOME" "${SUBMITTER_SECRET:-unset}" '
            '"${AGCOORD_CUSTOM:-unset}"'
        )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "run",
                    "--checkout", str(repo),
                    "--label", "agcoord.toml run local_image env",
                    "--",
                    "/bin/sh", "-c", probe,
                ]
            )
        assert rc == 0, out.getvalue()
        row = json.loads(out.getvalue())
        log = _log_text(client, row["run_id"])
        assert row["status"] == "passed", log
        assert row["local_image"] is True
        assert row["local_image_id"] == IMAGE_ID
        assert "CI=true-from-submitter\n" in log
        assert "PATH=/image/bin:/bin\n" in log
        assert "HOME=/home/builder\n" in log
        assert "SECRET=unset\n" in log
        assert "CUSTOM=unset\n" in log

        # --no-local-image overrides agcoord.toml and runs natively.
        out_native = io.StringIO()
        with contextlib.redirect_stdout(out_native):
            rc_native = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "run",
                    "--checkout", str(repo),
                    "--label", "override no-local-image",
                    "--no-local-image",
                    "--",
                    "/bin/sh", "-c", probe,
                ]
            )
        assert rc_native == 0, out_native.getvalue()
        native_row = json.loads(out_native.getvalue())
        native_log = _log_text(client, native_row["run_id"])
        assert native_row["status"] == "passed", native_log
        assert native_row["local_image"] is False
        assert native_row["local_image_id"] is None
        assert "Execution: native" in cli._format_run_show(native_row)
        assert "SECRET=hidden-secret\n" in native_log
        assert f"HOME={submitter_home}\n" in native_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_is_independent_of_no_overflow_and_overflows_when_busy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    state.mkdir(parents=True)
    fake_pool_exec = tmp_path / "fake-pool-executor"
    fake_pool_exec.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "from agcoord.overflow_image import report_stage\n"
        "report_stage('running', lambda _m: None)\n"
        "print('RAN_IN_OVERFLOW_POOL', flush=True)\n",
        encoding="utf-8",
    )
    fake_pool_exec.chmod(0o755)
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
        overflow_pools=[
            {
                "name": "remote-pool",
                "capacities": {
                    "jobs": 2,
                    "cpu": 1,
                    "disk": 32 * 1024 * 1024,
                    "disk_inodes": 1024,
                },
                "executor": [str(fake_pool_exec)],
                "wait_threshold": 0,
                "max_start_wait": 30,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(
        state,
        capacities={"jobs": 1, "cpu": 1, "disk": 32 * 1024 * 1024, "disk_inodes": 1024},
        options=["--project-quota-fixture", str(fixture), "--local-userns", "available"],
    )
    client = running.start()
    try:
        from conftest import ROOT

        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        (repo / "agcoord.toml").write_text(
            '[run]\n'
            'local_image = true\n'
            '[run.resources]\n'
            'cpu = { default = 1 }\n'
            'disk = { type = "bytes", default = "8M" }\n'
            'disk_inodes = { default = 256 }\n',
            encoding="utf-8",
        )
        _git(repo, "add", "agcoord.toml")
        _git(repo, "commit", "-m", "local_image without no_overflow")

        # Hold the single local slot busy.
        hold_started = tmp_path / "hold-started"
        hold_release = tmp_path / "hold-release"
        hold_id = client.submit(
            [
                sys.executable,
                "-c",
                "from pathlib import Path; import sys, time\n"
                "Path(sys.argv[1]).touch()\n"
                "while not Path(sys.argv[2]).exists():\n"
                "    time.sleep(0.02)\n",
                str(hold_started),
                str(hold_release),
            ],
            checkout=str(repo),
            label="hold local cpu",
            resources={"cpu": 1},
            overflow=False,
            preempt=False,
        )
        wait_for(hold_started.exists, "hold job did not start")

        monkeypatch.setenv("PATH", f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}")
        monkeypatch.setenv("PYTHONPATH", str(ROOT / "src"))

        # Submit with [run] local_image = true (and NO no_overflow = true): must overflow.
        out_overflow = io.StringIO()
        with contextlib.redirect_stdout(out_overflow):
            rc_ov = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "run",
                    "--checkout", str(repo),
                    "--label", "overflow while local busy",
                    "--",
                    "/bin/sh", "-c", "imgtool",
                ]
            )
        assert rc_ov == 0, out_overflow.getvalue()
        ov_row = json.loads(out_overflow.getvalue())
        assert ov_row["status"] == "passed"
        assert ov_row["pool"] == "remote-pool"
        assert ov_row["local_image"] is False
        assert ov_row["local_image_id"] is None
        assert "Execution: overflow (remote-pool)" in cli._format_run_show(ov_row)
        assert "RAN_IN_OVERFLOW_POOL" in _log_text(client, ov_row["run_id"])

        # Release local hold; the exact same command now runs locally in the image.
        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"

        out_local = io.StringIO()
        with contextlib.redirect_stdout(out_local):
            rc_loc = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "run",
                    "--checkout", str(repo),
                    "--label", "runs locally in image when idle",
                    "--",
                    "/bin/sh", "-c", "imgtool",
                ]
            )
        assert rc_loc == 0, out_local.getvalue()
        loc_row = json.loads(out_local.getvalue())
        assert loc_row["status"] == "passed"
        assert loc_row["pool"] is None
        assert loc_row["local_image"] is True
        assert loc_row["local_image_id"] == IMAGE_ID
        assert f"Execution: local image · Image: {IMAGE_ID}" in cli._format_run_show(loc_row)
        assert "imgtool-1.2.3" in _log_text(client, loc_row["run_id"])
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_full_gate_runs_in_local_image_and_supports_no_local_image_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    running, client, state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        probe = (
            "printf 'KEPT=%s\\nDROPPED=%s\\nPATH=%s\\nHOME=%s\\nLEAK=%s\\nTOOL=%s\\n' "
            '"${GATE_KEPT:-unset}" "${GATE_DROPPED:-unset}" "$PATH" "$HOME" '
            '"${AGCOORD_LEAK:-unset}" "$(imgtool 2>/dev/null || echo no-imgtool)" && '
            '(if [ -d /workspace/.git ]; then test -z "$(ls -A /workspace/.git)"; else test ! -s /workspace/.git; fi && echo GIT_HIDDEN || echo GIT_VISIBLE)'
        )
        (repo / "agcoord.toml").write_text(
            f"[gate]\n"
            f"command = {json.dumps(['/bin/sh', '-c', probe])}\n"
            f"local_image = true\n"
            f"no_overflow = true\n"
            f'environment = ["GATE_KEPT", "HOME", "PATH", "AGCOORD_LEAK"]\n'
            f"[gate.resources]\n"
            f"cpu = 1\n"
            f'disk = "8M"\n'
            f"disk_inodes = 256\n",
            encoding="utf-8",
        )
        _git(repo, "add", "agcoord.toml")
        _git(repo, "commit", "-m", "configure local-image full gate")

        submitter_home = tmp_path / "submitter-home"
        submitter_home.mkdir()
        monkeypatch.setenv("PATH", f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}")
        monkeypatch.setenv("HOME", str(submitter_home))
        monkeypatch.setenv("GATE_KEPT", "yes-kept")
        monkeypatch.setenv("GATE_DROPPED", "no-dropped")
        monkeypatch.setenv("AGCOORD_LEAK", "must-not-leak")

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "full",
                    "--checkout", str(repo),
                    "--label", "local image full gate",
                ]
            )
        assert rc == 0, out.getvalue()
        row = json.loads(out.getvalue())
        log = _log_text(client, row["run_id"])
        assert row["status"] == "passed", log
        assert row["local_image"] is True
        assert row["local_image_id"] == IMAGE_ID
        assert "KEPT=yes-kept\n" in log
        assert "DROPPED=unset\n" in log
        assert "PATH=/image/bin:/bin\n" in log
        assert "HOME=/home/builder\n" in log
        assert "LEAK=unset\n" in log
        assert "TOOL=imgtool-1.2.3\n" in log
        assert "GIT_HIDDEN\n" in log

        # --no-local-image runs the same full gate natively.
        out_native = io.StringIO()
        with contextlib.redirect_stdout(out_native):
            rc_native = cli.main(
                [
                    "--state-dir", str(state),
                    "--json",
                    "full",
                    "--checkout", str(repo),
                    "--label", "native full gate override",
                    "--no-local-image",
                ]
            )
        assert rc_native == 0, out_native.getvalue()
        native_row = json.loads(out_native.getvalue())
        native_log = _log_text(client, native_row["run_id"])
        assert native_row["status"] == "passed", native_log
        assert native_row["local_image"] is False
        assert native_row["local_image_id"] is None
        assert "KEPT=yes-kept\n" in native_log
        assert f"HOME={submitter_home}\n" in native_log
        assert "TOOL=no-imgtool\n" in native_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
@pytest.mark.parametrize(
    "declared_env",
    [["GATE_MODE", "HOME", "PATH"], None],
    ids=["declared-with-path-and-home", "undeclared-image-gate"],
)
def test_local_image_lands_batch_across_different_path_pwd_virtualenv_and_home(
    tmp_path: Path, declared_env
):
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"one.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"two.txt": "2\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:test"}),
            },
        )
        gate_script = (
            "printf 'GATE_RUN PATH=%s HOME=%s MODE=%s VENV=%s NOISE=%s TOOL=%s\\n' "
            '"$PATH" "$HOME" "${GATE_MODE:-unset}" "${VIRTUAL_ENV:-unset}" '
            '"${NOISE:-unset}" "$(imgtool)" && '
            "ls -1 /workspace | sort | tr '\\n' ',' && echo '' && "
            "env | grep '^_*AGCOORD_'"
        )
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "batch-img")
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}

        run_ids = {}
        for pr in (1, 2):
            env = _land_env(
                gh_bin,
                tool_dir,
                tmp_path,
                tag=f"pr{pr}",
                extra={"GATE_MODE": "shared", "NOISE": f"submitter-{pr}"},
            )
            run_ids[pr] = client.submit_land(
                "github",
                pr,
                ["/bin/sh", "-c", gate_script],
                checkout=str(checkouts[pr]),
                label=f"local-image land #{pr}",
                resources=claims,
                environment=env,
                overflow=False,
                gate_environment=declared_env,
                local_image=True,
            )

        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        rows = {pr: wait(client, rid) for pr, rid in run_ids.items()}
        leader_log = _log_text(client, run_ids[1])

        for pr, row in rows.items():
            assert row["status"] == "passed", f"PR #{pr}: {row}\n{_log_text(client, run_ids[pr])}"
            assert row["local_image"] is True
            assert row["local_image_id"] == IMAGE_ID
            assert row["batch"] is not None, f"PR #{pr} did not batch"
            assert row["batch"]["leader_run_id"] == run_ids[1]
            assert [m["run_id"] for m in row["batch"]["members"]] == [run_ids[1], run_ids[2]]

        assert leader_log.count("GATE_RUN ") == 1, leader_log
        expected_mode = "shared" if declared_env else "unset"
        assert (
            f"GATE_RUN PATH=/image/bin:/bin HOME=/home/builder MODE={expected_mode} "
            "VENV=unset NOISE=unset TOOL=imgtool-1.2.3\n"
        ) in leader_log
        assert [line for line in leader_log.splitlines() if "AGCOORD_" in line] == [
            "AGCOORD_BATCH_ATTRIBUTION_FILE=/run/agcoord/batch-attribution.json"
        ]
        main_files = set(
            subprocess.run(
                [GIT, "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.split()
        )
        assert {"base.txt", "one.txt", "two.txt"} <= main_files
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_lands_with_different_declared_env_and_native_vs_image_never_batch(
    tmp_path: Path,
):
    from test_batch_screening import pause
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"p1.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"p2.txt": "2\n"}},
                {"pr": 3, "branch": "feat/p3", "files": {"p3.txt": "3\n"}},
                {"pr": 4, "branch": "feat/p4", "files": {"p4.txt": "4\n"}},
                {"pr": 5, "branch": "feat/p5", "files": {"p5.txt": "5\n"}},
                {"pr": 6, "branch": "feat/p6", "files": {"p6.txt": "6\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:test"}),
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        gate = ["/bin/sh", "-c", "echo MODE=${GATE_MODE:-unset}"]

        # 1. Native leader (PR #1) + local-image follower (PR #2) NEVER batch.
        with pause(tmp_path, "native-leader") as (pause_code, entered_native):
            _earn_batches_of_four(client, checkouts[1])
            hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "mix1")
            env_shared = _land_env(gh_bin, tool_dir, tmp_path, tag="mix", extra={"GATE_MODE": "same"})
            r1 = client.submit_land(
                "github", 1, [sys.executable, "-u", "-c", pause_code],
                checkout=str(checkouts[1]), label="native leader",
                resources=claims, environment=env_shared, overflow=False,
                gate_environment=["GATE_MODE"], local_image=False,
            )
            r2 = client.submit_land(
                "github", 2, gate,
                checkout=str(checkouts[2]), label="image follower",
                resources=claims, environment=env_shared, overflow=False,
                gate_environment=["GATE_MODE"], local_image=True,
            )
            hold_release.touch()
            assert wait(client, hold_id)["status"] == "passed"
            entered_native()
            wait_for(
                lambda: client.status(r2).get("not_batched") is not None,
                "waiting image land did not record not_batched reason",
            )
            assert client.status(r2)["not_batched"] == "execution mode differs (local image vs native)"
        res1 = wait(client, r1)
        res2 = wait(client, r2)
        assert res1["status"] == "passed" and res1["local_image"] is False and res1["batch"] is None
        assert res2["status"] == "passed" and res2["local_image"] is True and res2["local_image_id"] == IMAGE_ID and res2["batch"] is None

        # 2. Local-image leader (PR #3) + native follower (PR #4) NEVER batch.
        hold_id2, hold_release2 = _submit_hold(client, tmp_path, checkouts[3], "mix2")
        r3 = client.submit_land(
            "github", 3, gate,
            checkout=str(checkouts[3]), label="image leader",
            resources=claims, environment=env_shared, overflow=False,
            gate_environment=["GATE_MODE"], local_image=True,
        )
        r4 = client.submit_land(
            "github", 4, gate,
            checkout=str(checkouts[4]), label="native follower",
            resources=claims, environment=env_shared, overflow=False,
            gate_environment=["GATE_MODE"], local_image=False,
        )
        hold_release2.touch()
        assert wait(client, hold_id2)["status"] == "passed"
        res3 = wait(client, r3)
        res4 = wait(client, r4)
        assert res3["status"] == "passed" and res3["local_image"] is True and res3["local_image_id"] == IMAGE_ID and res3["batch"] is None
        assert res4["status"] == "passed" and res4["local_image"] is False and res4["batch"] is None

        # 3. Two local-image lands with DIFFERENT declared [gate] environment values NEVER batch.
        hold_id3, hold_release3 = _submit_hold(client, tmp_path, checkouts[5], "diff-env")
        r5 = client.submit_land(
            "github", 5, gate,
            checkout=str(checkouts[5]), label="image mode a",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="m5", extra={"GATE_MODE": "alpha"}),
            overflow=False, gate_environment=["GATE_MODE"], local_image=True,
        )
        r6 = client.submit_land(
            "github", 6, gate,
            checkout=str(checkouts[6]), label="image mode b",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="m6", extra={"GATE_MODE": "beta"}),
            overflow=False, gate_environment=["GATE_MODE"], local_image=True,
        )
        hold_release3.touch()
        assert wait(client, hold_id3)["status"] == "passed"
        res5 = wait(client, r5)
        res6 = wait(client, r6)
        assert res5["status"] == "passed" and res5["batch"] is None
        assert res6["status"] == "passed" and res6["batch"] is None
        assert "MODE=alpha\n" in _log_text(client, r5)
        assert "MODE=beta\n" in _log_text(client, r6)
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_batch_editing_dockerfile_and_bisection_resolve_image_from_gated_tree(
    tmp_path: Path,
):
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_dockerfile_aware_fake_docker(
            tmp_path,
            variants={
                "TOOLCHAIN_V2": (IMAGE_V2, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v2"]),
                "TOOLCHAIN_V1": (IMAGE_V1, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v1"]),
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}

        # Part A: Clean batch where PR #1 (leader, v1 worktree) + PR #2 (edits Dockerfile to v2)
        # runs in IMAGE_V2 resolved from the merged tree being gated.
        remote_a, _, checkouts_a, gh_a = _setup_local_image_prs(
            tmp_path / "repo-a",
            [
                {"pr": 1, "branch": "feat/app", "files": {"app.txt": "hello\n"}},
                {
                    "pr": 2,
                    "branch": "feat/dockerfile-v2",
                    "files": {".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V2\n"},
                },
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"dockerfile": ".agcoord/Dockerfile"}),
                ".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V1\n",
            },
        )
        gate_a = ["/bin/sh", "-c", 'echo "GATED_IN=$TOOLCHAIN_VER" && test "$TOOLCHAIN_VER" = "v2"']
        hold_a_dir = tmp_path / "hold-a"
        hold_a_dir.mkdir()
        _earn_batches_of_four(client, checkouts_a[1])
        hold_a, release_a = _submit_hold(client, hold_a_dir, checkouts_a[1], "df-batch")
        r1 = client.submit_land(
            "github", 1, gate_a,
            checkout=str(checkouts_a[1]), label="app pr (leader)",
            resources=claims, environment=_land_env(gh_a, tool_dir, tmp_path, tag="a1"),
            overflow=False, gate_environment=[], local_image=True,
        )
        r2 = client.submit_land(
            "github", 2, gate_a,
            checkout=str(checkouts_a[2]), label="dockerfile v2 pr (follower)",
            resources=claims, environment=_land_env(gh_a, tool_dir, tmp_path, tag="a2"),
            overflow=False, gate_environment=[], local_image=True,
        )
        release_a.touch()
        assert wait(client, hold_a)["status"] == "passed"
        row1 = wait(client, r1)
        row2 = wait(client, r2)
        assert row1["status"] == "passed", _log_text(client, r1)
        assert row2["status"] == "passed", _log_text(client, r2)
        assert row1["batch"]["leader_run_id"] == r1
        assert row2["batch"]["leader_run_id"] == r1
        assert row1["local_image_id"] == IMAGE_V2
        assert row2["local_image_id"] == IMAGE_V2
        assert "GATED_IN=v2\n" in _log_text(client, r1)
        assert _log_text(client, r1).count("GATED_IN=") == 1

        # Part B: Bisection runs every slice inside the image resolved from THAT slice's tree!
        # PR #10 keeps v1 and passes; PR #11 switches Dockerfile to v2 AND adds broken.txt.
        remote_b, _, checkouts_b, gh_b = _setup_local_image_prs(
            tmp_path / "repo-b",
            [
                {"pr": 10, "branch": "feat/good", "files": {"good.txt": "ok\n"}},
                {
                    "pr": 11,
                    "branch": "feat/broken-v2",
                    "files": {
                        ".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V2\n",
                        "broken.txt": "boom\n",
                    },
                },
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"dockerfile": ".agcoord/Dockerfile"}),
                ".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V1\n",
            },
        )
        gate_b = [
            "/bin/sh",
            "-c",
            'echo "SLICE_VER=$TOOLCHAIN_VER HAS_BROKEN=$(test -f /workspace/broken.txt && echo yes || echo no)" && '
            'test ! -f /workspace/broken.txt',
        ]
        hold_b_dir = tmp_path / "hold-b"
        hold_b_dir.mkdir()
        _earn_batches_of_four(client, checkouts_b[10])
        hold_b, release_b = _submit_hold(client, hold_b_dir, checkouts_b[10], "df-bisect")
        r10 = client.submit_land(
            "github", 10, gate_b,
            checkout=str(checkouts_b[10]), label="good v1 pr",
            resources=claims, environment=_land_env(gh_b, tool_dir, tmp_path, tag="b10"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        r11 = client.submit_land(
            "github", 11, gate_b,
            checkout=str(checkouts_b[11]), label="broken v2 pr",
            resources=claims, environment=_land_env(gh_b, tool_dir, tmp_path, tag="b11"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        release_b.touch()
        assert wait(client, hold_b)["status"] == "passed"
        row10 = wait(client, r10)
        row11 = wait(client, r11)
        log10 = _log_text(client, r10)
        assert row10["status"] == "passed", log10
        assert row10["local_image_id"] == IMAGE_V1
        assert row11["status"] == "failed", _log_text(client, r11)
        assert row11["failure_reason"] == "gate-failed"
        assert row11["local_image_id"] == IMAGE_V2
        # Step 1 (batch [10, 11]): v2 with broken.txt -> fails -> bisects
        # Step 2 (left [10]): v1 without broken.txt -> passes & publishes
        # Step 3 (right [11]): v2 with broken.txt -> fails
        slice_lines = [line for line in log10.splitlines() if line.startswith("SLICE_VER=")]
        assert slice_lines == [
            "SLICE_VER=v2 HAS_BROKEN=yes",
            "SLICE_VER=v1 HAS_BROKEN=no",
            "SLICE_VER=v2 HAS_BROKEN=yes",
        ], log10
        main_b_files = set(
            subprocess.run(
                [GIT, "-C", str(remote_b), "ls-tree", "--name-only", "refs/heads/main"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.split()
        )
        assert "good.txt" in main_b_files
        assert "broken.txt" not in main_b_files
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_reuse_full_checks_image_id_mode_and_declared_environment(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_dockerfile_aware_fake_docker(
            tmp_path,
            variants={
                "v1": (IMAGE_V1, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v1"]),
                "v2": (IMAGE_V2, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v2"]),
            },
            default_tag_variant="v1",
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        _remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/reuse-hit", "files": {"p1.txt": "1\n"}},
                {"pr": 2, "branch": "feat/reuse-img-change", "files": {"p2.txt": "2\n"}},
                {"pr": 3, "branch": "feat/reuse-mode-mismatch", "files": {"p3.txt": "3\n"}},
                {"pr": 4, "branch": "feat/reuse-native-to-img", "files": {"p4.txt": "4\n"}},
                {"pr": 5, "branch": "feat/reuse-env-mismatch", "files": {"p5.txt": "5\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:moving"}),
            },
        )
        gate = ["/bin/sh", "-c", 'echo "RAN VER=${TOOLCHAIN_VER:-native} MODE=${GATE_MODE:-unset}"']

        # 1. Reuse HIT: same head, same image ID (v1), same declared env, DIFFERENT PATH/PWD/VENV/HOME.
        full1 = client.submit(
            gate, kind="full", checkout=str(checkouts[1]), label="full v1",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="f1", extra={"GATE_MODE": "strict"}),
            overflow=False, gate_environment=["GATE_MODE", "PATH", "HOME"], local_image=True,
        )
        full1_row = wait(client, full1)
        assert full1_row["status"] == "passed"
        assert full1_row["local_image_id"] == IMAGE_V1

        land1 = client.submit_land(
            "github", 1, gate, checkout=str(checkouts[1]), label="land reuse hit",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="l1-other-shell", extra={"GATE_MODE": "strict"}),
            overflow=False, gate_environment=["GATE_MODE", "PATH", "HOME"],
            reuse_full=True, local_image=True,
        )
        land1_row = wait(client, land1)
        land1_log = _log_text(client, land1)
        assert land1_row["status"] == "passed", land1_log
        assert land1_row["gate_run_id"] == full1
        assert land1_row["local_image"] is True
        assert land1_row["local_image_id"] == IMAGE_V1
        assert "RAN VER=" not in land1_log

        # 2. Reuse MISS when image ID changes from v1 to v2 on the SAME commit!
        # Rebase/reset PR #2 on top of current main first so preflight doesn't change its head.
        _git(checkouts[2], "fetch", "origin", "main")
        _git(checkouts[2], "merge", "--no-ff", "-m", "sync main", "origin/main")
        _git(checkouts[2], "push", "origin", "feat/reuse-img-change")

        full2 = client.submit(
            gate, kind="full", checkout=str(checkouts[2]), label="full v1 before image update",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="f2", extra={"GATE_MODE": "strict"}),
            overflow=False, gate_environment=["GATE_MODE"], local_image=True,
        )
        assert wait(client, full2)["local_image_id"] == IMAGE_V1

        # Now the moving tag resolves to IMAGE_V2!
        (tool_dir / "active-tag").write_text("v2", encoding="utf-8")
        land2 = client.submit_land(
            "github", 2, gate, checkout=str(checkouts[2]), label="land after image changed to v2",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="l2", extra={"GATE_MODE": "strict"}),
            overflow=False, gate_environment=["GATE_MODE"],
            reuse_full=True, local_image=True,
        )
        land2_row = wait(client, land2)
        land2_log = _log_text(client, land2)
        assert land2_row["status"] == "passed", land2_log
        assert land2_row["gate_run_id"] is None, "must not reuse receipt from a different image ID"
        assert land2_row["local_image_id"] == IMAGE_V2
        assert "RAN VER=v2 MODE=strict\n" in land2_log

        # 3. Reuse MISS: local-image full -> native land (--no-local-image).
        _git(checkouts[3], "fetch", "origin", "main")
        _git(checkouts[3], "merge", "--no-ff", "-m", "sync main", "origin/main")
        _git(checkouts[3], "push", "origin", "feat/reuse-mode-mismatch")
        env3 = _land_env(gh_bin, tool_dir, tmp_path, tag="m3", extra={"GATE_MODE": "strict"})
        full3 = client.submit(
            gate, kind="full", checkout=str(checkouts[3]), label="image full",
            resources=claims, environment=env3, overflow=False,
            gate_environment=["GATE_MODE"], local_image=True,
        )
        assert wait(client, full3)["status"] == "passed"
        land3 = client.submit_land(
            "github", 3, gate, checkout=str(checkouts[3]), label="native land no reuse",
            resources=claims, environment=env3, overflow=False,
            gate_environment=["GATE_MODE"], reuse_full=True, local_image=False,
        )
        land3_row = wait(client, land3)
        assert land3_row["status"] == "passed"
        assert land3_row["gate_run_id"] is None
        assert land3_row["local_image"] is False
        assert "RAN VER=native MODE=strict\n" in _log_text(client, land3)

        # 4. Reuse MISS: native full -> local-image land.
        _git(checkouts[4], "fetch", "origin", "main")
        _git(checkouts[4], "merge", "--no-ff", "-m", "sync main", "origin/main")
        _git(checkouts[4], "push", "origin", "feat/reuse-native-to-img")
        env4 = _land_env(gh_bin, tool_dir, tmp_path, tag="m4", extra={"GATE_MODE": "strict"})
        full4 = client.submit(
            gate, kind="full", checkout=str(checkouts[4]), label="native full",
            resources=claims, environment=env4, overflow=False,
            gate_environment=["GATE_MODE"], local_image=False,
        )
        assert wait(client, full4)["status"] == "passed"
        land4 = client.submit_land(
            "github", 4, gate, checkout=str(checkouts[4]), label="image land no reuse of native full",
            resources=claims, environment=env4, overflow=False,
            gate_environment=["GATE_MODE"], reuse_full=True, local_image=True,
        )
        land4_row = wait(client, land4)
        assert land4_row["status"] == "passed"
        assert land4_row["gate_run_id"] is None
        assert land4_row["local_image_id"] == IMAGE_V2
        assert "RAN VER=v2 MODE=strict\n" in _log_text(client, land4)

        # 5. Reuse MISS: local-image full with different declared [gate] environment value.
        _git(checkouts[5], "fetch", "origin", "main")
        _git(checkouts[5], "merge", "--no-ff", "-m", "sync main", "origin/main")
        _git(checkouts[5], "push", "origin", "feat/reuse-env-mismatch")
        full5 = client.submit(
            gate, kind="full", checkout=str(checkouts[5]), label="image full lenient",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="f5", extra={"GATE_MODE": "lenient"}),
            overflow=False, gate_environment=["GATE_MODE"], local_image=True,
        )
        assert wait(client, full5)["status"] == "passed"
        land5 = client.submit_land(
            "github", 5, gate, checkout=str(checkouts[5]), label="image land strict",
            resources=claims,
            environment=_land_env(gh_bin, tool_dir, tmp_path, tag="l5", extra={"GATE_MODE": "strict"}),
            overflow=False, gate_environment=["GATE_MODE"], reuse_full=True, local_image=True,
        )
        land5_row = wait(client, land5)
        assert land5_row["status"] == "passed"
        assert land5_row["gate_run_id"] is None
        assert "RAN VER=v2 MODE=strict\n" in _log_text(client, land5)
    finally:
        running.stop()


def test_local_image_land_preflight_failure_and_unavailable_image_classification(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path, fail_export=True)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/stale", "files": {"stale.txt": "1\n"}},
                {"pr": 2, "branch": "feat/broken-img", "files": {"broken.txt": "2\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:broken"}),
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}

        # 1. Preflight failure (stale-main with synchronize_target=False) is NOT misclassified
        # as local-image-unavailable.
        # Advance main on origin so PR #1 is stale.
        adv = tmp_path / "advance-main"
        subprocess.run(
            [GIT, "clone", "--branch", "main", str(remote), str(adv)],
            check=True,
            capture_output=True,
            text=True,
        )
        _git(adv, "config", "user.name", "AGCoord test")
        _git(adv, "config", "user.email", "agcoord@example.invalid")
        (adv / "moved.txt").write_text("moved\n", encoding="utf-8")
        _git(adv, "add", "moved.txt")
        _git(adv, "commit", "-m", "advance main")
        _git(adv, "push", "origin", "main")

        from agcoord.merge import EXIT_STALE_MAIN

        r1 = client.submit_land(
            "github", 1, ["/bin/true"],
            checkout=str(checkouts[1]), label="stale land in local_image mode",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="p1"),
            synchronize_target=False, overflow=False, gate_environment=[], local_image=True,
        )
        row1 = wait(client, r1)
        assert row1["status"] == "failed", _log_text(client, r1)
        assert row1["exit_status"] == EXIT_STALE_MAIN
        assert row1["failure_reason"] == "stale-main"

        # 2. Image export failure during gating ends failed / exit 125 / local-image-unavailable
        # without ever running natively or publishing.
        marker = tmp_path / "must-not-run-natively"
        r2 = client.submit_land(
            "github", 2, ["/bin/sh", "-c", f"touch {marker}"],
            checkout=str(checkouts[2]), label="broken image land",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="p2"),
            overflow=False, gate_environment=[], local_image=True,
        )
        row2 = wait(client, r2)
        log2 = _log_text(client, r2)
        assert row2["status"] == "failed", log2
        assert row2["exit_status"] == 125
        assert row2["failure_reason"] == "local-image-unavailable"
        assert "AGCoord: incident:" in log2
        assert not marker.exists()
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" in broker_log
        assert r2 in broker_log
        main_files = set(
            subprocess.run(
                [GIT, "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.split()
        )
        assert "broken.txt" not in main_files
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_entered_gate_exit_125_bisects_leader_and_follower_slices_as_gate_failed(tmp_path: Path):
    """A real gate exiting 125 inside an entered image must bisect and end gate-failed, not local-image-unavailable."""
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"p1.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"p2.txt": "2\n"}},
                {"pr": 3, "branch": "feat/p3", "files": {"p3.txt": "3\n"}},
                {"pr": 4, "branch": "feat/p4-exit125", "files": {"exit125.txt": "boom\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:test"}),
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        gate = ["/bin/sh", "-c", "test ! -f /workspace/exit125.txt || exit 125"]
        hold_dir = tmp_path / "hold"
        hold_dir.mkdir()
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, hold_dir, checkouts[1], "exit125")

        # 4-PR batch with deductive_bisect=False exercises:
        # 1. [1, 2, 3, 4] (leader-containing) exits 125 -> bisects 2 + 2 (does NOT abort batch)
        # 2. [1, 2] passes -> publishes PR #1 and PR #2 (leader_outcome becomes (0, 0))
        # 3. [3, 4] (follower-only pair!) exits 125 -> bisects 1 + 1 (does NOT mark local-image-unavailable)
        # 4. [3] passes -> publishes PR #3
        # 5. [4] (follower-only singleton!) exits 125 -> fails as gate-failed, NOT local-image-unavailable
        run_ids = {}
        for pr in (1, 2, 3, 4):
            run_ids[pr] = client.submit_land(
                "github",
                pr,
                gate,
                checkout=str(checkouts[pr]),
                label=f"exit-125 bisect pr #{pr}",
                resources=claims,
                environment=_land_env(gh_bin, tool_dir, tmp_path, tag=f"e125-{pr}"),
                overflow=False,
                gate_environment=[],
                deductive_bisect=False,
                local_image=True,
            )
        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        rows = {pr: wait(client, rid) for pr, rid in run_ids.items()}

        for pr in (1, 2, 3):
            assert rows[pr]["status"] == "passed", f"PR #{pr}: {rows[pr]}\n{_log_text(client, run_ids[pr])}"
            assert rows[pr]["local_image"] is True
            assert rows[pr]["local_image_id"] == IMAGE_ID
        assert rows[4]["status"] == "failed"
        assert rows[4]["exit_status"] == 125
        assert rows[4]["failure_reason"] == "gate-failed"
        assert rows[4]["local_image"] is True
        assert rows[4]["local_image_id"] == IMAGE_ID
        step_outcomes = [step["outcome"] for step in rows[1]["batch"]["steps"]]
        assert step_outcomes == ["bisected", "published", "bisected", "published", "gate-failed"]
        main_files = set(
            subprocess.run(
                [GIT, "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.split()
        )
        assert {"p1.txt", "p2.txt", "p3.txt"} <= main_files
        assert "exit125.txt" not in main_files
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" not in broker_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_follower_local_image_unavailable_keeps_image_id_none_and_logs_incident(tmp_path: Path):
    """After leader succeeds in IMAGE_V1, a follower failing build keeps local_image_id=None and logs an incident."""
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_dockerfile_aware_fake_docker(
            tmp_path,
            variants={
                "TOOLCHAIN_V2": (IMAGE_V2, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v2"]),
                "TOOLCHAIN_V1": (IMAGE_V1, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v1"]),
            },
            fail_build_after={"TOOLCHAIN_V2": 1},
        )
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/leader-v1", "files": {"leader.txt": "ok\n"}},
                {
                    "pr": 2,
                    "branch": "feat/follower-v2-breaks",
                    "files": {
                        ".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V2\n",
                        "broken.txt": "fail-batch\n",
                    },
                },
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"dockerfile": ".agcoord/Dockerfile"}),
                ".agcoord/Dockerfile": "FROM scratch\n# TOOLCHAIN_V1\n",
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        # Step 1 ([1, 2]): enters IMAGE_V2, fails due to broken.txt -> bisects.
        # Step 2 ([1]): enters IMAGE_V1, passes and publishes PR #1.
        # Step 3 ([2]): second TOOLCHAIN_V2 build fails during `build` BEFORE obtaining any image ID,
        #               so follower ends local-image-unavailable with local_image_id=None.
        gate = ["/bin/sh", "-c", "test ! -f /workspace/broken.txt"]
        hold_dir = tmp_path / "hold"
        hold_dir.mkdir()
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, hold_dir, checkouts[1], "f-unavail")

        r1 = client.submit_land(
            "github", 1, gate,
            checkout=str(checkouts[1]), label="leader v1 passes",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="fu1"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        r2 = client.submit_land(
            "github", 2, gate,
            checkout=str(checkouts[2]), label="follower v2 build fails",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="fu2"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        row1 = wait(client, r1)
        row2 = wait(client, r2)

        assert row1["status"] == "passed", _log_text(client, r1)
        assert row1["local_image"] is True
        assert row1["local_image_id"] == IMAGE_V1

        assert row2["status"] == "failed", _log_text(client, r2)
        assert row2["exit_status"] == 125
        assert row2["failure_reason"] == "local-image-unavailable"
        assert row2["local_image"] is True
        assert row2["local_image_id"] is None, (
            f"follower that failed before image ID must not inherit leader's image ID: {row2}"
        )
        broker_log = running.stderr_path.read_text(encoding="utf-8", errors="replace")
        assert "AGCoord: incident:" in broker_log
        assert r2 in broker_log
        assert "step build" in broker_log
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_batch_member_reuse_full_checks_image_id(tmp_path: Path):
    """In a bisected batch, reuse_batch_member_gate reuses only when the follower's image ID matches."""
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_dockerfile_aware_fake_docker(
            tmp_path,
            variants={
                "v1": (IMAGE_V1, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v1"]),
                "v2": (IMAGE_V2, ["PATH=/image/bin:/bin", "TOOLCHAIN_VER=v2"]),
            },
            default_tag_variant="v1",
        )
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/bad-leader-1", "files": {"bad.txt": "boom\n"}},
                {"pr": 2, "branch": "feat/good-follower-hit", "files": {"hit.txt": "ok\n"}},
                {"pr": 3, "branch": "feat/bad-leader-2", "files": {"bad.txt": "boom\n"}},
                {"pr": 4, "branch": "feat/good-follower-miss", "files": {"miss.txt": "ok\n"}},
            ],
            base_files={
                ".agcoord/overflow.json": json.dumps({"image": "toolchain:moving"}),
            },
        )
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        gate = [
            "/bin/sh",
            "-c",
            'echo "MEMBER_GATE VER=$TOOLCHAIN_VER BAD=$(test -f /workspace/bad.txt && echo yes || echo no)" && '
            "test ! -f /workspace/bad.txt",
        ]

        # Subcase A: Follower PR #2 has a matching full receipt in IMAGE_V1 -> batch-member reuse HIT!
        full2 = client.submit(
            gate, kind="full", checkout=str(checkouts[2]), label="full pr2 v1",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-f2"),
            overflow=False, gate_environment=[], local_image=True,
        )
        assert wait(client, full2)["local_image_id"] == IMAGE_V1

        hold_a = tmp_path / "hold-a"
        hold_a.mkdir()
        _earn_batches_of_four(client, checkouts[1])
        hid_a, hrel_a = _submit_hold(client, hold_a, checkouts[1], "bm-a")
        r1 = client.submit_land(
            "github", 1, gate, checkout=str(checkouts[1]), label="bad leader 1",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-l1"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        r2 = client.submit_land(
            "github", 2, gate, checkout=str(checkouts[2]), label="follower reuse hit",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-l2"),
            overflow=False, gate_environment=[], reuse_full=True, deductive_bisect=False,
            local_image=True,
        )
        hrel_a.touch()
        assert wait(client, hid_a)["status"] == "passed"
        row1 = wait(client, r1)
        row2 = wait(client, r2)
        assert row1["status"] == "failed" and row1["failure_reason"] == "gate-failed"
        assert row2["status"] == "passed", _log_text(client, r2)
        assert row2["gate_run_id"] == full2
        assert row2["local_image_id"] == IMAGE_V1
        # PR #2's solo step reused full2 without running the gate a third time!
        reused_steps = [
            step for step in row2["batch"]["steps"] if step.get("gate_reused_from") == full2
        ]
        assert len(reused_steps) == 1

        # Subcase B: Follower PR #4 has a full receipt in IMAGE_V1, then image updates to IMAGE_V2
        # -> batch-member reuse MISS, runs gate in IMAGE_V2 and publishes with IMAGE_V2!
        for pr, br in ((3, "feat/bad-leader-2"), (4, "feat/good-follower-miss")):
            _git(checkouts[pr], "fetch", "origin", "main")
            _git(checkouts[pr], "merge", "--no-ff", "-m", "sync main", "origin/main")
            _git(checkouts[pr], "push", "origin", br)
        full4 = client.submit(
            gate, kind="full", checkout=str(checkouts[4]), label="full pr4 v1",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-f4"),
            overflow=False, gate_environment=[], local_image=True,
        )
        assert wait(client, full4)["local_image_id"] == IMAGE_V1

        (tool_dir / "active-tag").write_text("v2", encoding="utf-8")
        hold_b = tmp_path / "hold-b"
        hold_b.mkdir()
        _earn_batches_of_four(client, checkouts[3])
        hid_b, hrel_b = _submit_hold(client, hold_b, checkouts[3], "bm-b")
        r3 = client.submit_land(
            "github", 3, gate, checkout=str(checkouts[3]), label="bad leader 2",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-l3"),
            overflow=False, gate_environment=[], deductive_bisect=False, local_image=True,
        )
        r4 = client.submit_land(
            "github", 4, gate, checkout=str(checkouts[4]), label="follower reuse miss v2",
            resources=claims, environment=_land_env(gh_bin, tool_dir, tmp_path, tag="bm-l4"),
            overflow=False, gate_environment=[], reuse_full=True, deductive_bisect=False,
            local_image=True,
        )
        hrel_b.touch()
        assert wait(client, hid_b)["status"] == "passed"
        row3 = wait(client, r3)
        row4 = wait(client, r4)
        assert row3["status"] == "failed" and row3["failure_reason"] == "gate-failed"
        assert row4["status"] == "passed", _log_text(client, r4)
        assert row4["gate_run_id"] is None, "batch member must not reuse receipt from old image ID"
        assert row4["local_image_id"] == IMAGE_V2
        assert "MEMBER_GATE VER=v2 BAD=no\n" in _log_text(client, r4)
    finally:
        running.stop()


# --- Step 4 (#629): zero-claim queueing during repository image preparation ---

GATED_FAKE_DOCKER = """#!/bin/sh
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
    if [ -e "$here/export-gate" ]; then
        printf '%s\\n' "$$" > "$here/export-started"
        while [ ! -e "$here/export-release" ]; do
            sleep 0.02
        done
    fi
    if [ -e "$here/fail-export" ]; then
        echo "simulated export failure" >&2
        exit 1
    fi
    if [ -e "$here/fail-export-run" ] && [ "${AGCOORD_RUN_ID:-}" = "$(cat "$here/fail-export-run")" ]; then
        echo "simulated export failure for $AGCOORD_RUN_ID" >&2
        exit 1
    fi
    cat "$here/rootfs.tar"
    ;;
*)
    exit 0
    ;;
esac
"""


def _make_gated_fake_docker(
    root: Path,
    *,
    name: str = "fake-docker",
    image_id: str = IMAGE_ID,
    gate_export: bool = False,
    fail_export: bool = False,
) -> Path:
    tool_dir = root / name
    tool_dir.mkdir(parents=True, exist_ok=True)
    docker = tool_dir / "docker"
    docker.write_text(GATED_FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    _build_minimal_rootfs_tar(tool_dir / "rootfs.tar")
    image_doc = [
        {
            "Id": f"sha256:{image_id}",
            "Size": (tool_dir / "rootfs.tar").stat().st_size,
            "Config": {
                "Env": ["PATH=/image/bin:/bin", "FROM_IMAGE=yes"],
                "User": "builder",
                "WorkingDir": "/",
            },
        }
    ]
    (tool_dir / "image.json").write_text(json.dumps(image_doc), encoding="utf-8")
    if gate_export:
        (tool_dir / "export-gate").write_text("1\n", encoding="utf-8")
    if fail_export:
        (tool_dir / "fail-export").write_text("1\n", encoding="utf-8")
    return tool_dir


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_prepare_queues_second_job_without_claims_and_reports_in_cli_json_and_tui(
    tmp_path: Path,
):
    running, client, state, _fixture = _start_scratch_broker(
        tmp_path,
        capacities={
            "jobs": 4,
            "cpu": 4,
            "disk": 64 * 1024 * 1024,
            "disk_inodes": 4096,
        },
    )
    tool_dir_a = _make_gated_fake_docker(
        tmp_path, name="fake-docker-a", image_id="aa" * 32, gate_export=True
    )
    tool_dir_b = _make_gated_fake_docker(
        tmp_path, name="fake-docker-b", image_id="bb" * 32, gate_export=False
    )
    repo_a = _init_repo(tmp_path / "repo-a", overflow_config={"image": "toolchain:a"})
    repo_b = _init_repo(tmp_path / "repo-b", overflow_config={"image": "toolchain:b"})
    claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
    try:
        # Pre-cache repo-b's image so repo-b can run without waiting on the store unpack lock
        # while repo-a's first job is paused mid-export.
        warm_b = client.submit(
            ["/bin/true"],
            checkout=str(repo_b),
            label="warm image b",
            resources=claims,
            environment=_submit_env(tool_dir_b),
            local_image=True,
        )
        assert wait(client, warm_b)["status"] == "passed"

        # First local-image job enters export and pauses before finishing preparation.
        first_id = client.submit(
            [
                "/bin/sh",
                "-c",
                "touch /workspace/cmd1-entered; while [ ! -e /workspace/cmd1-release ]; do sleep 0.02; done",
            ],
            checkout=str(repo_a),
            label="prepare image a",
            resources=claims,
            environment=_submit_env(tool_dir_a),
            local_image=True,
        )
        wait_for(lambda: (tool_dir_a / "export-started").exists(), "first job did not start export")

        # Second local-image job for the same repo stays queued holding zero claims.
        second_id = client.submit(
            [
                "/bin/sh",
                "-c",
                "touch /workspace/cmd2-entered; while [ ! -e /workspace/cmd2-release ]; do sleep 0.02; done",
            ],
            checkout=str(repo_a),
            label="queued behind image a",
            resources=claims,
            environment=_submit_env(tool_dir_a),
            local_image=True,
        )
        wait_for(
            lambda: client.status(second_id)["blocked_by"] == [f"local-image-prepare:{first_id}"],
            "second job did not report local-image-prepare blocker",
        )

        snap = client.snapshot()
        assert snap["allocations"]["jobs"] == 1
        assert snap["allocations"]["cpu"] == 1
        assert snap["allocations"]["disk"] == 8 * 1024 * 1024
        assert snap["allocations"]["disk_inodes"] == 256
        queued_row = next(r for r in snap["queued"] if r["run_id"] == second_id)
        assert queued_row["status"] == "queued"
        assert queued_row["blocked_by"] == [f"local-image-prepare:{first_id}"]

        # Verify CLI `agc list`, `agc show`, `--json`, and TUI visibility.
        list_buf = io.StringIO()
        with contextlib.redirect_stdout(list_buf):
            assert cli.main(["list", "--state-dir", str(state)]) == 0
        list_out = list_buf.getvalue()
        assert "queued (image prepare)" in list_out, list_out

        list_json_buf = io.StringIO()
        with contextlib.redirect_stdout(list_json_buf):
            assert cli.main(["list", "--json", "--state-dir", str(state)]) == 0
        list_json = json.loads(list_json_buf.getvalue())
        listed_second = next(r for r in list_json["queued"] if r["run_id"] == second_id)
        assert listed_second["blocked_by"] == [f"local-image-prepare:{first_id}"]

        show_buf = io.StringIO()
        with contextlib.redirect_stdout(show_buf):
            assert cli.main(["show", "--state-dir", str(state), second_id]) == 0
        show_out = show_buf.getvalue()
        assert "Status: queued (image prepare)" in show_out, show_out
        assert f"Blocked by: local-image-prepare:{first_id}" in show_out, show_out

        show_json_buf = io.StringIO()
        with contextlib.redirect_stdout(show_json_buf):
            assert cli.main(["show", "--json", "--state-dir", str(state), second_id]) == 0
        show_json = json.loads(show_json_buf.getvalue())
        assert show_json["status"] == "queued"
        assert show_json["blocked_by"] == [f"local-image-prepare:{first_id}"]

        assert tui._state_cell(queued_row).plain == "queued"
        detail_lines = tui._detail(queued_row).splitlines()
        assert len(detail_lines) == 10
        assert len(detail_lines[8]) <= 78, detail_lines[8]
        assert f"local-image-prepare:{first_id}" in detail_lines[2]
        modal = tui._modal_detail(queued_row)
        assert "Status: queued (image prepare)" in modal
        assert f"Blocked by: local-image-prepare:{first_id}" in modal

        # Unrelated native job in repo-a and local-image job in repo-b schedule immediately.
        native_a = client.submit(
            ["/bin/true"],
            checkout=str(repo_a),
            label="native repo-a",
            resources={"cpu": 1},
            local_image=False,
        )
        other_repo = client.submit(
            ["/bin/true"],
            checkout=str(repo_b),
            label="local-image repo-b",
            resources=claims,
            environment=_submit_env(tool_dir_b),
            local_image=True,
        )
        assert wait(client, native_a)["status"] == "passed"
        assert wait(client, other_repo)["status"] == "passed"
        assert client.status(second_id)["status"] == "queued"

        # Release export on first job while keeping first job's command running:
        # second job must start immediately and run concurrently with first!
        (tool_dir_a / "export-release").write_text("go\n", encoding="utf-8")
        wait_for(
            lambda: (repo_a / "cmd1-entered").exists() and (repo_a / "cmd2-entered").exists(),
            "second job did not start concurrently once first finished preparing",
        )
        assert client.status(first_id)["status"] == "running"
        assert client.status(second_id)["status"] == "running"

        (repo_a / "cmd1-release").write_text("done\n", encoding="utf-8")
        (repo_a / "cmd2-release").write_text("done\n", encoding="utf-8")
        assert wait(client, first_id)["status"] == "passed"
        assert wait(client, second_id)["status"] == "passed"
    finally:
        (tool_dir_a / "export-release").write_text("cleanup\n", encoding="utf-8")
        (repo_a / "cmd1-release").write_text("cleanup\n", encoding="utf-8")
        (repo_a / "cmd2-release").write_text("cleanup\n", encoding="utf-8")
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
@pytest.mark.parametrize("mode", ["unavailable", "cancel", "sigkill"])
def test_local_image_prepare_hold_clears_on_failure_cancellation_and_sigkill(
    tmp_path: Path, mode: str
):
    running, client, _state, _fixture = _start_scratch_broker(
        tmp_path,
        capacities={
            "jobs": 2,
            "cpu": 2,
            "disk": 64 * 1024 * 1024,
            "disk_inodes": 4096,
        },
    )
    tool_dir = _make_gated_fake_docker(
        tmp_path,
        name=f"fake-docker-{mode}",
        image_id="cc" * 32,
        gate_export=True,
        fail_export=False,
    )
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:c"})
    claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
    try:
        first_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label=f"first {mode}",
            resources=claims,
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        if mode == "unavailable":
            # Key the simulated failure to `first_id` only, so `second_id` succeeds on
            # attempt 1 with zero timing race against `first_id` exiting.
            (tool_dir / "fail-export-run").write_text(f"{first_id}\n", encoding="utf-8")
        wait_for(lambda: (tool_dir / "export-started").exists(), "first job did not start export")

        second_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label=f"second {mode}",
            resources=claims,
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        wait_for(
            lambda: client.status(second_id)["blocked_by"] == [f"local-image-prepare:{first_id}"],
            "second job did not wait on first job's preparation",
        )

        if mode == "unavailable":
            (tool_dir / "export-gate").unlink()
            (tool_dir / "export-release").write_text("fail\n", encoding="utf-8")
            first_row = wait(client, first_id)
            assert first_row["status"] == "failed"
            assert first_row["failure_reason"] == "local-image-unavailable"
        elif mode == "cancel":
            (tool_dir / "export-gate").unlink()
            client.cancel(first_id, reason="abort prepare")
            first_row = wait(client, first_id)
            assert first_row["status"] == "cancelled"
        elif mode == "sigkill":
            (tool_dir / "export-gate").unlink()
            worker_pid = client.status(first_id)["worker_pid"]
            assert isinstance(worker_pid, int) and worker_pid > 0
            os.kill(worker_pid, signal.SIGKILL)
            first_row = wait(client, first_id)
            assert first_row["status"] in {"failed", "interrupted"}

        second_row = wait(client, second_id)
        assert second_row["status"] == "passed", _log_text(client, second_id)
    finally:
        (tool_dir / "export-release").write_text("cleanup\n", encoding="utf-8")
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_prepare_does_not_block_overflow_to_available_pool(tmp_path: Path):
    fixture = tmp_path / "quota-fs"
    state = fixture / "state"
    state.mkdir(parents=True)
    fake_pool_exec = tmp_path / "fake-pool-executor"
    fake_pool_exec.write_text(
        f"#!{sys.executable}\n"
        "from agcoord.overflow_image import report_stage\n"
        "report_stage('running', lambda _m: None)\n"
        "print('OVERFLOWED_WHILE_LOCAL_PREPARED', flush=True)\n",
        encoding="utf-8",
    )
    fake_pool_exec.chmod(0o755)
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
        overflow_pools=[
            {
                "name": "remote-pool",
                "capacities": {
                    "jobs": 2,
                    "cpu": 2,
                    "disk": 32 * 1024 * 1024,
                    "disk_inodes": 1024,
                },
                "executor": [str(fake_pool_exec)],
                "wait_threshold": 0,
                "max_start_wait": 30,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(
        state,
        capacities={"jobs": 2, "cpu": 2, "disk": 32 * 1024 * 1024, "disk_inodes": 1024},
        options=["--project-quota-fixture", str(fixture), "--local-userns", "available"],
    )
    client = running.start()
    tool_dir = _make_gated_fake_docker(
        tmp_path, name="fake-docker-ovf", image_id="dd" * 32, gate_export=True
    )
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:d"})
    claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
    try:
        # First job prepares locally (with overflow disabled so it stays local).
        first_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label="local prepare",
            resources=claims,
            environment=_submit_env(tool_dir),
            overflow=False,
            local_image=True,
        )
        wait_for(lambda: (tool_dir / "export-started").exists(), "first job did not start export")

        # Second job has local_image=True and overflow=True: must overflow immediately
        # to remote-pool instead of waiting behind local image preparation!
        second_id = client.submit(
            ["/bin/true"],
            checkout=str(repo),
            label="overflow eligible",
            resources=claims,
            environment=_submit_env(tool_dir),
            overflow=True,
            local_image=True,
        )
        second_row = wait(client, second_id)
        assert second_row["status"] == "passed", _log_text(client, second_id)
        assert second_row["pool"] == "remote-pool"
        assert second_row["local_image"] is False
        assert "OVERFLOWED_WHILE_LOCAL_PREPARED" in _log_text(client, second_id)

        (tool_dir / "export-release").write_text("done\n", encoding="utf-8")
        assert wait(client, first_id)["status"] == "passed"
    finally:
        (tool_dir / "export-release").write_text("cleanup\n", encoding="utf-8")
        running.stop()


def test_local_image_runner_selection_and_agcoord_image_command(tmp_path: Path, monkeypatch):
    # Managed host path refuses --bwrap unless agcoord-image-bwrap exists and never falls back to /usr/bin/bwrap.
    managed_img = tmp_path / "agcoord-image"
    managed_img.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    managed_img.chmod(0o755)
    managed_bwrap = tmp_path / "agcoord-image-bwrap"
    monkeypatch.setattr(local_image, "IMAGE_ENTRY", str(managed_img))
    monkeypatch.setattr(local_image, "IMAGE_BWRAP_ENTRY", str(managed_bwrap))

    assert local_image._select_sandbox_runner(use_bwrap=False) == ("agcoord-image", str(managed_img))
    with pytest.raises(image_store.StepFailed, match="--enable-local-image-bwrap"):
        local_image._select_sandbox_runner(use_bwrap=True)

    managed_bwrap.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    managed_bwrap.chmod(0o755)
    assert local_image._select_sandbox_runner(use_bwrap=True) == ("agcoord-image", str(managed_bwrap))

    # _check_sandbox_command recognizes overlaid /usr/bin/bwrap only when has_nested_bwrap is True.
    rootfs = tmp_path / "rootfs"
    (rootfs / "workspace").mkdir(parents=True)
    ws = tmp_path / "ws"
    ws.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    rc, _err = local_image._check_sandbox_command(
        rootfs, ws, scratch, chdir="/workspace", path_env="/usr/bin:/bin",
        program="/usr/bin/bwrap", has_nested_bwrap=False,
    )
    assert rc == 127
    rc, err = local_image._check_sandbox_command(
        rootfs, ws, scratch, chdir="/workspace", path_env="/usr/bin:/bin",
        program="/usr/bin/bwrap", has_nested_bwrap=True,
    )
    assert (rc, err) == (None, None)

    cmd = local_image.agcoord_image_command(
        rootfs,
        {"user": "0", "environment": ["KEEP=yes", "AGCOORD_BAD=drop"], "working_directory": "/workspace"},
        workspace=ws,
        scratch=scratch,
        declared={"DECL": "1", "HOME": "/override-ignored"},
        command=["/bin/true"],
        use_bwrap=True,
    )
    assert cmd[0] == str(managed_img)
    assert "--bwrap" in cmd
    assert "--env" in cmd and "KEEP=yes" in cmd
    assert not any("AGCOORD_BAD" in part for part in cmd)


def _executable(path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return str(path)


def test_unmanaged_runner_never_uses_host_installed_entrypoints(tmp_path: Path, monkeypatch):
    # A host with both installed entrypoints, as after 'agc host upgrade --enable-local-image-bwrap'.
    _executable(Path(local_image.IMAGE_ENTRY))
    _executable(Path(local_image.IMAGE_BWRAP_ENTRY))
    bwrap = _executable(tmp_path / "bin" / "bwrap")
    monkeypatch.setattr(local_image, "BWRAP", bwrap)
    monkeypatch.delenv("AGCOORD_LOCAL_IMAGE_BIN", raising=False)

    assert local_image._select_sandbox_runner(use_bwrap=False, host_managed=False) == ("bwrap", bwrap)
    with pytest.raises(image_store.StepFailed, match="host-managed broker"):
        local_image._select_sandbox_runner(use_bwrap=True, host_managed=False)

    development = _executable(tmp_path / "dev" / "agcoord-image")
    _executable(tmp_path / "dev" / "agcoord-image-bwrap")
    monkeypatch.setattr(local_image, "_agcoord_image_can_enter", lambda _image_bin: True)
    assert local_image._select_sandbox_runner(
        use_bwrap=False, image_bin=development, host_managed=False
    ) == ("agcoord-image", development)
    # Even a development agcoord-image-bwrap would bind the host's nested-bwrap tree.
    with pytest.raises(image_store.StepFailed, match="host-managed broker"):
        local_image._select_sandbox_runner(use_bwrap=True, image_bin=development, host_managed=False)


def test_host_managed_runner_never_falls_back_from_installed_entrypoints(tmp_path: Path, monkeypatch):
    # Every unmanaged runtime is present; the host-installed entrypoints are not.
    bwrap = _executable(tmp_path / "bin" / "bwrap")
    development = _executable(tmp_path / "dev" / "agcoord-image")
    _executable(tmp_path / "dev" / "agcoord-image-bwrap")
    monkeypatch.setattr(local_image, "BWRAP", bwrap)
    monkeypatch.setattr(local_image, "_agcoord_image_can_enter", lambda _image_bin: True)
    monkeypatch.setenv("AGCOORD_LOCAL_IMAGE_BIN", development)

    for image_bin in (None, development):
        with pytest.raises(image_store.StepFailed, match="is not available or not executable"):
            local_image._select_sandbox_runner(use_bwrap=False, image_bin=image_bin)
        with pytest.raises(image_store.StepFailed, match="--enable-local-image-bwrap"):
            local_image._select_sandbox_runner(use_bwrap=True, image_bin=image_bin)


def test_local_image_cli_without_unmanaged_runs_only_installed_entrypoints(tmp_path: Path, monkeypatch):
    # Every unmanaged runtime records its use; the host-installed entrypoints are absent.
    used = tmp_path / "used"
    used.mkdir()

    def recording(name: str) -> str:
        path = tmp_path / "bin" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"#!/bin/sh\n: > '{used / name}'\nexit 0\n", encoding="utf-8")
        path.chmod(0o755)
        return str(path)

    monkeypatch.setenv("AGCOORD_LOCAL_IMAGE_BIN", recording("agcoord-image"))
    monkeypatch.setattr(local_image, "BWRAP", recording("bwrap"))
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("TMPDIR", str(scratch))
    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()

    class PreparedImageStore:
        def __init__(self, *_arguments, **_options):
            pass

        def prepare_once(self, *_arguments):
            return {"image": IMAGE_ID, "path": str(rootfs)}, {"user": "0", "environment": []}

    stages: list[dict] = []
    monkeypatch.setattr(local_image, "ImageStore", PreparedImageStore)
    monkeypatch.setattr(
        local_image, "_report_stage", lambda _state, stage, **fields: stages.append({"stage": stage, **fields})
    )
    monkeypatch.setattr(local_image.time, "sleep", lambda _seconds: None)
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    arguments = ["--run-id", "img-cli", "--state-dir", str(state), "--checkout", str(repo)]

    assert local_image.main([*arguments, "--", "/bin/true"]) == local_image.EXIT_UNAVAILABLE
    assert sorted(path.name for path in used.iterdir()) == []
    assert stages[-1]["stage"] == "unavailable"
    assert stages[-1]["step"] == "enter"
    assert local_image.IMAGE_ENTRY in stages[-1]["detail"]

    # The same invocation from an unmanaged broker reaches its own runtime instead.
    stages.clear()
    local_image.main([*arguments, "--unmanaged", "--", "/bin/true"])
    assert "agcoord-image" in {path.name for path in used.iterdir()}


def test_local_image_separates_bwrap_and_userns_capabilities(tmp_path: Path):
    fixture = tmp_path / "quota-fs"
    fixture.mkdir()
    pool_script = tmp_path / "pool-exec.sh"
    pool_script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    pool_script.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir(mode=0o700)

    (state / "config.json").write_text(
        json.dumps(
            {
                "capacities": {"jobs": 2, "cpu": 2, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
                "bindings": {
                    "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                    "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
                },
                "overflow_pools": [
                    {
                        "name": "priv-pool",
                        "capacities": {"jobs": 1, "cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
                        "executor": [str(pool_script)],
                        "max_runtime": 60,
                        "privileged": True,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (state / "config.json").chmod(0o600)
    running = RunningCoordinator(
        state,
        capacities={"jobs": 2, "cpu": 2, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
        options=[
            "--project-quota-fixture", str(fixture),
            "--local-userns", "available",
            "--local-bwrap", "available",
            "--local-image-bwrap", "unavailable",
        ],
    )
    client = running.start()
    try:
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        snap = client.snapshot()
        assert "bwrap" in snap["local_runtime"]["capabilities"]
        assert "userns" in snap["local_runtime"]["capabilities"]
        assert snap["local_image_capabilities"] == []
        assert snap["overflow_pools"][0]["capabilities"] == ["bwrap", "userns"]

        with pytest.raises(CoordinatorError, match="--enable-local-image-bwrap"):
            client.submit(
                ["/bin/true"],
                checkout=str(repo),
                label="bwrap no-overflow refusal",
                resources={"cpu": 1, "disk": 1024 * 1024, "disk_inodes": 64},
                overflow=False,
                require_capabilities=["bwrap"],
                local_image=True,
            )

        with pytest.raises(CoordinatorError, match="raw userns"):
            client.submit(
                ["/bin/true"],
                checkout=str(repo),
                label="userns no-overflow refusal",
                resources={"cpu": 1, "disk": 1024 * 1024, "disk_inodes": 64},
                overflow=False,
                require_capabilities=["userns"],
                local_image=True,
            )
    finally:
        running.stop()


def test_agcoord_image_overlay_and_vfs_immutability_direct(tmp_path: Path):
    image_bin = native_broker_executable().with_name("agcoord-image")
    if not image_bin.is_file() or not local_image._agcoord_image_can_enter(str(image_bin)):
        pytest.skip("uninstalled agcoord-image userns/overlayfs is restricted on this kernel")

    # Build minimal rootfs containing /bin/sh + core utils (copied cleanly for host testing).
    rootfs = tmp_path / "rootfs"
    for d in ("bin", "dev", "etc", "home/user", "opt", "proc", "sys", "tmp", "usr/bin", "usr/local/bin", "var/tmp", "workspace", "cache"):
        (rootfs / d).mkdir(parents=True, exist_ok=True)
    for host_bin in ("/bin/sh", "/usr/bin/true", "/bin/true", "/usr/bin/rm", "/bin/rm", "/usr/bin/cp", "/bin/cp", "/usr/bin/mv", "/bin/mv", "/usr/bin/touch", "/bin/touch", "/usr/bin/grep", "/bin/grep"):
        if os.path.exists(host_bin):
            dest = rootfs / host_bin.lstrip("/")
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(host_bin, dest)
            ldd = subprocess.run(["ldd", host_bin], capture_output=True, text=True, check=False)
            for line in ldd.stdout.splitlines():
                parts = line.split()
                for token in parts:
                    if token.startswith("/") and os.path.isfile(token):
                        lib_dest = rootfs / token.lstrip("/")
                        lib_dest.parent.mkdir(parents=True, exist_ok=True)
                        if not lib_dest.exists():
                            shutil.copy2(token, lib_dest)

    ws = tmp_path / "ws"
    (ws / ".git").mkdir(parents=True)
    (ws / ".git/HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    cache_dir = tmp_path / "cache-pip"
    cache_dir.mkdir()

    # Copy agcoord-image as agcoord-image-bwrap and build debug nested-bwrap fixture.
    bwrap_entry = tmp_path / "agcoord-image-bwrap"
    shutil.copyfile(image_bin, bwrap_entry)
    bwrap_entry.chmod(0o755)
    nested_dir = tmp_path / "nested-bwrap"
    (nested_dir / "usr/bin").mkdir(parents=True)
    dummy_bwrap = nested_dir / "usr/bin/bwrap"
    dummy_bwrap.write_text("#!/bin/sh\necho NESTED_BWRAP_OK\n", encoding="utf-8")
    dummy_bwrap.chmod(0o755)

    probe = subprocess.run(
        [
            str(bwrap_entry),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "0",
            "--gid", "0",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/user",
            "--cache", f"pip={cache_dir}",
            "--bwrap",
            "--nested-bwrap-dir", str(nested_dir),
            "--",
            "/bin/sh", "-c",
            (
                "set -eu; "
                "/usr/bin/bwrap | grep -qx NESTED_BWRAP_OK; "
                "grep -Eq '^CapEff:[[:space:]]*0000000000000000$' /proc/self/status; "
                "grep -Eq '^NoNewPrivs:[[:space:]]*1$' /proc/self/status; "
                "test -z \"$(ls -A /workspace/.git)\"; "
                "! touch /cache/forbidden 2>/dev/null; "
                "touch /cache/pip/ok; "
                "! rm /usr/bin/bwrap 2>/dev/null; "
                "! cp /bin/true /usr/bin/bwrap 2>/dev/null; "
                "! mv /usr/bin /usr/bin.old 2>/dev/null; "
                "! mv /usr /usr.old 2>/dev/null; "
                "touch /usr/local/bin/w $HOME/w /var/tmp/w /etc/w /opt/w /tmp/w /workspace/w"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert probe.returncode == 0, probe.stdout + probe.stderr


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_pty_allocation_and_isolation(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        py_bin, _ = _minimal_python_files()
        host_devpts_dev = os.stat("/dev/pts").st_dev
        tool_dir = _make_fake_docker(tmp_path, include_python=True)
        for name, cfg in (
            ("repo-rw", {"image": "toolchain:pty"}),
            ("repo-ro", {"image": "toolchain:pty", "read_only_rootfs": True}),
        ):
            repo = _init_repo(tmp_path / name, overflow_config=cfg)
            run_id = client.submit(
                [str(py_bin), "-S", "-I", "-c", _PTY_PROBE_SCRIPT, str(host_devpts_dev)],
                checkout=str(repo),
                label=f"local image pty isolation {name}",
                resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 512},
                environment=_submit_env(tool_dir),
                local_image=True,
            )
            final = wait(client, run_id)
            log = _log_text(client, run_id)
            assert final["status"] == "passed", log
            assert final["exit_status"] == 0, log
            assert "PTY_OK\n" in log
    finally:
        running.stop()


def test_agcoord_image_devpts_and_ptmx_direct(tmp_path: Path):
    image_bin = native_broker_executable().with_name("agcoord-image")
    if not image_bin.is_file() or not local_image._agcoord_image_can_enter(str(image_bin)):
        pytest.skip("uninstalled agcoord-image userns/overlayfs is restricted on this kernel")

    py_bin, py_files = _minimal_python_files()
    host_devpts_dev = os.stat("/dev/pts").st_dev

    rootfs = tmp_path / "rootfs"
    for d in ("bin", "dev", "etc", "proc", "sys", "tmp", "usr/bin", "workspace"):
        (rootfs / d).mkdir(parents=True, exist_ok=True)
    for host_file in py_files:
        dest = rootfs / str(host_file).lstrip("/")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(host_file, dest)

    ws = tmp_path / "ws"
    ws.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    bwrap_entry = tmp_path / "agcoord-image-bwrap"
    shutil.copyfile(image_bin, bwrap_entry)
    bwrap_entry.chmod(0o755)
    nested_dir = tmp_path / "nested-bwrap"
    (nested_dir / "usr/bin").mkdir(parents=True)
    dummy_bwrap = nested_dir / "usr/bin/bwrap"
    dummy_bwrap.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    dummy_bwrap.chmod(0o755)

    cases = [
        (image_bin, "1000", "1000", []),
        (image_bin, "0", "0", []),
        (bwrap_entry, "0", "0", ["--bwrap", "--nested-bwrap-dir", str(nested_dir)]),
        (image_bin, "1000", "1000", ["--read-only-rootfs"]),
        (bwrap_entry, "0", "0", ["--bwrap", "--read-only-rootfs", "--nested-bwrap-dir", str(nested_dir)]),
    ]
    for entry, uid, gid, extra in cases:
        probe = subprocess.run(
            [
                str(entry),
                "--rootfs", str(rootfs),
                "--workspace", str(ws),
                "--scratch", str(scratch),
                "--uid", uid,
                "--gid", gid,
                "--chdir", "/workspace",
                "--env", "PATH=/usr/bin:/bin",
                *extra,
                "--",
                str(py_bin), "-S", "-I", "-c", _PTY_PROBE_SCRIPT, str(host_devpts_dev),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert probe.returncode == 0, f"{entry.name} ({uid}:{gid}, {extra}): {probe.stdout}{probe.stderr}"
        assert "PTY_OK\n" in probe.stdout, probe.stdout


def test_read_only_rootfs_command_builders_and_broker_integration(tmp_path: Path):
    rootfs = tmp_path / "rootfs"
    for sub in ("bin", "dev", "etc", "home/existing", "proc", "sys", "tmp", "var/lib", "workspace"):
        (rootfs / sub).mkdir(parents=True, exist_ok=True)
    (rootfs / "var/run").symlink_to("/run")
    ws = tmp_path / "ws"
    ws.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    # agcoord_image_command omits --read-only-rootfs by default and emits it when enabled.
    cmd_default = local_image.agcoord_image_command(
        rootfs,
        {"user": "0", "environment": ["HOME=/home/existing"], "working_directory": "/workspace"},
        workspace=ws,
        scratch=scratch,
        declared={},
        command=["/bin/true"],
    )
    assert "--read-only-rootfs" not in cmd_default

    cmd_ro = local_image.agcoord_image_command(
        rootfs,
        {"user": "0", "environment": ["HOME=/home/existing"], "working_directory": "/workspace"},
        workspace=ws,
        scratch=scratch,
        declared={},
        command=["/bin/true"],
        use_bwrap=True,
        read_only_rootfs=True,
    )
    assert "--bwrap" in cmd_ro
    assert "--read-only-rootfs" in cmd_ro

    # Fallback sandbox_command preserves --ro-bind <rootfs> / and mounts writable /var/tmp and $HOME.
    bwrap_ro = local_image.sandbox_command(
        rootfs,
        {"user": "0", "environment": ["HOME=/home/existing"], "working_directory": "/workspace"},
        workspace=ws,
        scratch=scratch,
        declared={},
        command=["/bin/true"],
        read_only_rootfs=True,
    )
    ro_idx = bwrap_ro.index("--ro-bind")
    assert bwrap_ro[ro_idx : ro_idx + 3] == ["--ro-bind", str(rootfs), "/"]
    assert ["--perms", "0755", "--tmpfs", "/home/existing"] == [
        bwrap_ro[i + j]
        for i in range(len(bwrap_ro) - 3)
        if bwrap_ro[i : i + 4] == ["--perms", "0755", "--tmpfs", "/home/existing"]
        for j in range(4)
    ]
    # Reconstructs /var when var/tmp was absent from rootfs while keeping existing /var entries ro.
    assert "--tmpfs" in bwrap_ro and "/var" in bwrap_ro
    assert "/var/tmp" in bwrap_ro
    assert ["--remount-ro", "/var"] == [
        bwrap_ro[i + j]
        for i in range(len(bwrap_ro) - 1)
        if bwrap_ro[i : i + 2] == ["--remount-ro", "/var"]
        for j in range(2)
    ]

    # Excluded $HOME values (/, /tmp, /workspace, /var/tmp, /cache/x, /dev, /proc, /sys) do not add a HOME tmpfs.
    (rootfs / "var/tmp").mkdir(parents=True, exist_ok=True)
    for excluded_home in ("/", "/tmp", "/workspace", "/workspace/sub", "/var/tmp", "/cache/pip", "/dev", "/proc", "/sys"):
        bwrap_excl = local_image.sandbox_command(
            rootfs,
            {"user": "0", "environment": [f"HOME={excluded_home}"], "working_directory": "/workspace"},
            workspace=ws,
            scratch=scratch,
            declared={},
            command=["/bin/true"],
            read_only_rootfs=True,
        )
        tmpfs_targets = [
            bwrap_excl[i + 1] for i, tok in enumerate(bwrap_excl[:-1]) if tok == "--tmpfs"
        ]
        assert tmpfs_targets == ["/var/tmp"], (excluded_home, tmpfs_targets)

    # Symlink along $HOME in rootfs fails closed in sandbox_command too.
    outside = tmp_path / "outside"
    outside.mkdir()
    (rootfs / "home/escape").symlink_to(outside)
    with pytest.raises(image_store.StepFailed, match="symlink"):
        local_image.sandbox_command(
            rootfs,
            {"user": "0", "environment": ["HOME=/home/escape"], "working_directory": "/workspace"},
            workspace=ws,
            scratch=scratch,
            declared={},
            command=["/bin/true"],
            read_only_rootfs=True,
        )

    # Invalid non-boolean read_only_rootfs is refused at broker submission time.
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        bad_repo = _init_repo(
            tmp_path / "bad-ro-repo",
            overflow_config={"image": "toolchain:test", "read_only_rootfs": "yes"},
        )
        with pytest.raises(CoordinatorError) as exc_info:
            client.submit(
                ["/bin/true"],
                checkout=str(bad_repo),
                label="invalid read_only_rootfs string",
                resources={"cpu": 1, "disk": 4 * 1024 * 1024, "disk_inodes": 128},
                local_image=True,
            )
        assert exc_info.value.code == "image-declaration-invalid"

        if _bwrap_available():
            tool_dir = _make_fake_docker(tmp_path)
            ro_repo = _init_repo(
                tmp_path / "ro-repo",
                overflow_config={"image": "toolchain:test", "read_only_rootfs": True},
            )
            run_id = client.submit(
                [
                    "/bin/sh",
                    "-c",
                    (
                        "set -eu; "
                        "! touch /ro-denied 2>/dev/null; "
                        "! touch /etc/ro-denied 2>/dev/null; "
                        "touch /workspace/ws-ok /tmp/tmp-ok /var/tmp/vartmp-ok \"$HOME/home-ok\"; "
                        "test ! -e /tmp/vartmp-ok; "
                        "imgtool | grep -qx imgtool-1.2.3; "
                        "echo BROKER_RO_ROOTFS_OK"
                    ),
                ],
                checkout=str(ro_repo),
                label="broker read_only_rootfs e2e",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                environment=_submit_env(tool_dir),
                local_image=True,
            )
            final = wait(client, run_id)
            log = _log_text(client, run_id)
            assert final["status"] == "passed", log
            assert "BROKER_RO_ROOTFS_OK\n" in log
            assert (ro_repo / "ws-ok").is_file()

            # Behavioral regression matrix for unmanaged bwrap fallback (sandbox_command):
            # multi-level missing $HOME and /var/* overlap combinations executed against real /usr/bin/bwrap.
            bwrap_rootfs_base = tmp_path / "bwrap-matrix-base"
            bwrap_rootfs_base.mkdir()
            with tarfile.open(tool_dir / "rootfs.tar", "r") as archive:
                archive.extractall(
                    bwrap_rootfs_base,
                    **({"filter": "fully_trusted"} if hasattr(tarfile, "data_filter") else {}),
                )

            matrix = [
                # (case_name, has_var_tmp, extra_dirs, home_env, ro_check_path)
                ("multi-level-missing-home", True, (), "/home/org/team/builder", "/home/org"),
                ("home-var-lib-exists-vartmp-missing", False, ("var/lib",), "/var/lib", "/var"),
                ("home-var-lib-app-missing-vartmp-missing", False, ("var/lib",), "/var/lib/app", "/var/lib"),
                ("home-var-new-missing-vartmp-exists", True, (), "/var/new", "/var"),
                ("home-var-root-vartmp-missing", False, ("var",), "/var", None),
                ("home-var-root-vartmp-exists", True, (), "/var", None),
            ]
            for case_name, has_var_tmp, extra_dirs, home_env, ro_parent in matrix:
                case_root = tmp_path / f"bwrap-case-{case_name}"
                shutil.copytree(bwrap_rootfs_base, case_root, symlinks=True)
                if not has_var_tmp and (case_root / "var/tmp").exists():
                    shutil.rmtree(case_root / "var/tmp")
                for d in extra_dirs:
                    (case_root / d).mkdir(parents=True, exist_ok=True)
                    if d == "var/lib":
                        (case_root / "var/lib/kept.txt").write_text("kept\n", encoding="utf-8")
                case_ws = tmp_path / f"ws-{case_name}"
                case_ws.mkdir()
                case_scratch = tmp_path / f"scratch-{case_name}"
                case_scratch.mkdir()

                ro_parent_check = (
                    f"! touch '{ro_parent}/ro-denied' 2>/dev/null; "
                    if ro_parent is not None
                    else ""
                )
                kept_check = (
                    "test -f /var/lib/kept.txt; "
                    if case_name == "home-var-lib-app-missing-vartmp-missing"
                    else ""
                )
                argv = local_image.sandbox_command(
                    case_root,
                    {
                        "user": "0",
                        "environment": ["PATH=/image/bin:/bin", f"HOME={home_env}"],
                        "working_directory": "/workspace",
                    },
                    workspace=case_ws,
                    scratch=case_scratch,
                    declared={},
                    command=[
                        "/bin/sh",
                        "-c",
                        (
                            "set -eu; "
                            "! touch /ro-root-denied 2>/dev/null; "
                            f"{ro_parent_check}"
                            f"{kept_check}"
                            "echo home-ok > \"$HOME/home-writable\"; "
                            "echo vartmp-ok > /var/tmp/vartmp-writable; "
                            "test ! -e \"$HOME/vartmp-writable\"; "
                            "test ! -e /tmp/vartmp-writable"
                        ),
                    ],
                    read_only_rootfs=True,
                )
                completed = subprocess.run(argv, capture_output=True, text=True, check=False)
                assert completed.returncode == 0, f"{case_name}: {completed.stdout}{completed.stderr}"
    finally:
        running.stop()


_EROFS_PROBE_C = r"""
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static void expect_erofs(int rc, const char *op) {
    if (rc == 0) {
        fprintf(stderr, "expected EROFS for %s, but it succeeded\n", op);
        exit(1);
    }
    if (errno != EROFS) {
        fprintf(stderr, "expected EROFS (%d) for %s, got errno=%d (%s)\n",
                EROFS, op, errno, strerror(errno));
        exit(1);
    }
}

static void check_dir_erofs(const char *create_path, const char *existing_path, const char *rename_path) {
    errno = 0;
    expect_erofs(open(create_path, O_CREAT | O_WRONLY, 0644), create_path);
    errno = 0;
    expect_erofs(open(existing_path, O_WRONLY | O_TRUNC), existing_path);
    errno = 0;
    expect_erofs(unlink(existing_path), existing_path);
    errno = 0;
    expect_erofs(rename(existing_path, rename_path), rename_path);
}

int main(void) {
    check_dir_erofs("/root-new", "/root-sealed", "/root-renamed");
    check_dir_erofs("/opt/new", "/opt/sealed", "/opt/renamed");
    check_dir_erofs("/usr/local/new", "/usr/local/sealed", "/usr/local/renamed");
    check_dir_erofs("/etc/new", "/etc/sealed", "/etc/renamed");

    struct stat st;
    if (stat("/var/tmp", &st) != 0) {
        perror("stat /var/tmp");
        return 1;
    }
    if ((st.st_mode & 01777) != 01777) {
        fprintf(stderr, "expected /var/tmp mode 01777, got %04o\n", st.st_mode & 07777);
        return 1;
    }
    puts("EROFS_PROBE_OK");
    return 0;
}
"""


def test_agcoord_image_read_only_rootfs_direct(tmp_path: Path):
    image_bin = native_broker_executable().with_name("agcoord-image")
    if not image_bin.is_file() or not local_image._agcoord_image_can_enter(str(image_bin)):
        pytest.skip("uninstalled agcoord-image userns/overlayfs is restricted on this kernel")

    rootfs = tmp_path / "rootfs"
    # Intentionally omit var/tmp from rootfs initially so agcoord-image also proves creating /var/tmp
    # inside the overlay before locking /newroot read-only.
    for d in ("bin", "dev", "etc", "home/user/.config", "opt", "proc", "sys", "tmp", "usr/bin", "usr/local/bin", "workspace", "cache"):
        (rootfs / d).mkdir(parents=True, exist_ok=True)
    (rootfs / "home/user").chmod(0o750)

    def copy_with_libs(src: Path, dst: Path) -> None:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        ldd = subprocess.run(["ldd", str(src)], capture_output=True, text=True, check=False)
        for line in ldd.stdout.splitlines():
            for token in line.split():
                if token.startswith("/") and os.path.isfile(token):
                    lib_dest = rootfs / token.lstrip("/")
                    lib_dest.parent.mkdir(parents=True, exist_ok=True)
                    if not lib_dest.exists():
                        shutil.copy2(token, lib_dest)

    for host_bin in (
        "/bin/sh",
        "/usr/bin/true",
        "/bin/true",
        "/usr/bin/rm",
        "/bin/rm",
        "/usr/bin/cp",
        "/bin/cp",
        "/usr/bin/mv",
        "/bin/mv",
        "/usr/bin/touch",
        "/bin/touch",
        "/usr/bin/cat",
        "/bin/cat",
        "/usr/bin/grep",
        "/bin/grep",
        "/usr/bin/awk",
        "/usr/bin/stat",
        local_image.BWRAP,
    ):
        if os.path.exists(host_bin):
            if host_bin == local_image.BWRAP:
                for lib in _shared_libraries(Path(host_bin)):
                    lib_dest = rootfs / str(lib).lstrip("/")
                    lib_dest.parent.mkdir(parents=True, exist_ok=True)
                    if not lib_dest.exists():
                        shutil.copy2(lib, lib_dest)
            else:
                copy_with_libs(Path(host_bin), rootfs / host_bin.lstrip("/"))

    # Seed sealed files across /, /opt, /usr/local, and /etc plus image dotfiles in $HOME.
    for sealed in ("root-sealed", "opt/sealed", "usr/local/sealed", "etc/sealed"):
        (rootfs / sealed).write_text("immutable\n", encoding="utf-8")
    (rootfs / "usr/local/bin/local-tool").write_text(
        "#!/bin/sh\necho LOCAL_TOOL_EXEC_OK\n", encoding="utf-8"
    )
    (rootfs / "usr/local/bin/local-tool").chmod(0o755)
    original_profile = "export IMAGE_DOTFILE=from-dockerfile\n"
    (rootfs / "home/user/.profile").write_text(original_profile, encoding="utf-8")
    (rootfs / "home/user/.config/settings.ini").write_text("theme=dark\n", encoding="utf-8")

    compiler = shutil.which("cc") or shutil.which("gcc")
    has_c_probe = False
    if compiler is not None:
        c_src = tmp_path / "erofs_probe.c"
        c_bin = tmp_path / "erofs-probe"
        c_src.write_text(_EROFS_PROBE_C, encoding="utf-8")
        built = subprocess.run(
            [compiler, "-O2", "-Wall", "-Werror", str(c_src), "-o", str(c_bin)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert built.returncode == 0, built.stderr
        copy_with_libs(c_bin, rootfs / "usr/local/bin/erofs-probe")
        (rootfs / "usr/local/bin/erofs-probe").chmod(0o755)
        has_c_probe = True

    ws = tmp_path / "ws"
    (ws / ".git").mkdir(parents=True)
    (ws / ".git/HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    cache_dir = tmp_path / "cache-pip"
    cache_dir.mkdir()

    bwrap_entry = tmp_path / "agcoord-image-bwrap"
    shutil.copyfile(image_bin, bwrap_entry)
    bwrap_entry.chmod(0o755)
    nested_dir = tmp_path / "nested-bwrap"
    (nested_dir / "usr/bin").mkdir(parents=True)
    dummy_bwrap = nested_dir / "usr/bin/bwrap"
    dummy_bwrap.write_text("#!/bin/sh\necho NESTED_BWRAP_RO_OK\n", encoding="utf-8")
    dummy_bwrap.chmod(0o755)

    erofs_check = (
        "/usr/local/bin/erofs-probe; "
        if has_c_probe
        else (
            "for p in /root-new /opt/new /usr/local/new /etc/new; do "
            "  err=$(touch \"$p\" 2>&1 || true); "
            "  printf '%s' \"$err\" | grep -Fq 'Read-only file system'; "
            "done; "
            "for p in /root-sealed /opt/sealed /usr/local/sealed /etc/sealed; do "
            "  err=$(rm \"$p\" 2>&1 || true); "
            "  printf '%s' \"$err\" | grep -Fq 'Read-only file system'; "
            "  err=$(mv \"$p\" \"$p.ren\" 2>&1 || true); "
            "  printf '%s' \"$err\" | grep -Fq 'Read-only file system'; "
            "done; "
        )
    )

    ro_script = (
        "set -eu; "
        # 1. /proc/mounts reports / mounted ro, while writable mounts remain rw.
        "grep -E '^[^ ]+ / [^ ]+ (ro,|.*,ro,|.*,ro$)' /proc/mounts; "
        "for mp in /workspace /tmp /var/tmp /cache/pip /home/user; do "
        "  grep -E \"^[^ ]+ ${mp} [^ ]+ (rw,|.*,rw,|.*,rw$)\" /proc/mounts; "
        "done; "
        # 2. Executing binaries under /usr/local/bin and /bin succeeds (noexec=false) and EROFS holds.
        "/usr/local/bin/local-tool | grep -qx LOCAL_TOOL_EXEC_OK; "
        f"{erofs_check}"
        # 3. Writing to /workspace, /tmp, /var/tmp (distinct from /tmp), /cache/pip, /dev/shm, and $HOME succeeds.
        "echo ws > /workspace/ro-ws-ok; "
        "echo tmp > /tmp/ro-tmp-ok; "
        "echo vartmp > /var/tmp/ro-vartmp-only; "
        "test ! -e /tmp/ro-vartmp-only; "
        "echo cache > /cache/pip/ro-cache-ok; "
        "echo shm > /dev/shm/ro-shm-ok; "
        # 4. Pre-existing dotfiles in $HOME remain readable and modifiable via copy-up.
        "grep -qx 'export IMAGE_DOTFILE=from-dockerfile' \"$HOME/.profile\"; "
        "grep -qx 'theme=dark' \"$HOME/.config/settings.ini\"; "
        "printf 'export COPIED_UP=1\\n' >> \"$HOME/.profile\"; "
        "grep -qx 'export COPIED_UP=1' \"$HOME/.profile\"; "
        "echo created > \"$HOME/.new-file\"; "
    )

    # Exercise 1: plain agcoord-image --read-only-rootfs.
    plain_ro = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/user",
            "--cache", f"pip={cache_dir}",
            "--read-only-rootfs",
            "--",
            "/bin/sh", "-c", ro_script,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert plain_ro.returncode == 0, plain_ro.stdout + plain_ro.stderr
    assert (ws / "ro-ws-ok").read_text(encoding="utf-8") == "ws\n"
    assert (scratch / "ro-tmp-ok").read_text(encoding="utf-8") == "tmp\n"
    assert not (scratch / "ro-vartmp-only").exists()
    assert (cache_dir / "ro-cache-ok").read_text(encoding="utf-8") == "cache\n"
    # Unpacked lowerdir rootfs MUST NOT be mutated by copy-up writes in $HOME or mount setup!
    assert (rootfs / "home/user/.profile").read_text(encoding="utf-8") == original_profile
    assert not (rootfs / "home/user/.new-file").exists()
    assert not (rootfs / "var").exists()

    # Exercise 2: agcoord-image-bwrap --bwrap --read-only-rootfs keeps /usr, /usr/bin, /usr/bin/bwrap,
    # and /usr/local locked read-only while /usr/bin/bwrap executes cleanly.
    bwrap_ro = subprocess.run(
        [
            str(bwrap_entry),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/user",
            "--cache", f"pip={cache_dir}",
            "--bwrap",
            "--read-only-rootfs",
            "--nested-bwrap-dir", str(nested_dir),
            "--",
            "/bin/sh", "-c",
            (
                f"{ro_script}"
                "/usr/bin/bwrap | grep -qx NESTED_BWRAP_RO_OK; "
                "! rm /usr/bin/bwrap 2>/dev/null; "
                "! cp /bin/true /usr/bin/bwrap 2>/dev/null; "
                "! mv /usr/bin /usr/bin.old 2>/dev/null; "
                "! mv /usr /usr.old 2>/dev/null"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bwrap_ro.returncode == 0, bwrap_ro.stdout + bwrap_ro.stderr
    assert (rootfs / "home/user/.profile").read_text(encoding="utf-8") == original_profile

    # Exercise 2b: when real host /usr/bin/bwrap is present, verify nested bwrap inside --read-only-rootfs.
    if _bwrap_available():
        real_nested = tmp_path / "real-nested-bwrap"
        (real_nested / "usr/bin").mkdir(parents=True)
        shutil.copy2(local_image.BWRAP, real_nested / "usr/bin/bwrap")
        (real_nested / "usr/bin/bwrap").chmod(0o755)
        nested_real_probe = subprocess.run(
            [
                str(bwrap_entry),
                "--rootfs", str(rootfs),
                "--workspace", str(ws),
                "--scratch", str(scratch),
                "--uid", "1000",
                "--gid", "1000",
                "--chdir", "/workspace",
                "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
                "--env", "HOME=/home/user",
                "--bwrap",
                "--read-only-rootfs",
                "--nested-bwrap-dir", str(real_nested),
                "--",
                "/usr/bin/bwrap",
                "--unshare-user",
                "--ro-bind", "/", "/",
                "--dev", "/dev",
                "--proc", "/proc",
                "--",
                "/usr/local/bin/local-tool",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if nested_real_probe.returncode == 0:
            assert nested_real_probe.stdout.strip() == "LOCAL_TOOL_EXEC_OK"
        else:
            # Only a kernel/LSM nested-userns denial is acceptable here; any mount/exec failure fails the test.
            assert any(
                msg in nested_real_probe.stderr
                for msg in ("Operation not permitted", "Permission denied", "No space left on device", "uid_map")
            ), nested_real_probe.stdout + nested_real_probe.stderr

    # Exercise 3: $HOME absent from rootfs is created confined inside /newroot and mounted writable;
    # excluded $HOME=/ keeps / mounted ro.
    missing_home = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/nonexistent/freshuser",
            "--read-only-rootfs",
            "--",
            "/bin/sh", "-c",
            "set -eu; echo ok > \"$HOME/created\"; grep -E '^[^ ]+ / [^ ]+ (ro,|.*,ro,|.*,ro$)' /proc/mounts",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert missing_home.returncode == 0, missing_home.stdout + missing_home.stderr
    assert not (rootfs / "nonexistent").exists()

    root_home = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/",
            "--read-only-rootfs",
            "--",
            "/bin/sh", "-c",
            "set -eu; ! touch /still-ro 2>/dev/null; grep -E '^[^ ]+ / [^ ]+ (ro,|.*,ro,|.*,ro$)' /proc/mounts",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert root_home.returncode == 0, root_home.stdout + root_home.stderr

    # Exercise 4: symlink along $HOME in rootfs fails closed (exit 125) without following out of /newroot.
    outside_home = tmp_path / "outside-home"
    outside_home.mkdir()
    (rootfs / "home/symlinked").symlink_to(outside_home)
    sym_home = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/symlinked",
            "--read-only-rootfs",
            "--",
            "/bin/sh", "-c", "touch \"$HOME/escaped\"",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert sym_home.returncode == 125
    assert "symlink along HOME path refused" in sym_home.stderr
    assert list(outside_home.iterdir()) == []
    (rootfs / "home/symlinked").unlink()

    # Exercise 4b: regular file at $HOME in rootfs also fails closed (exit 125).
    (rootfs / "home/regular-file").write_text("not a dir\n", encoding="utf-8")
    file_home = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/regular-file",
            "--read-only-rootfs",
            "--",
            "/bin/sh", "-c", "touch \"$HOME/bad\"",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert file_home.returncode == 125
    assert "non-directory along HOME path refused" in file_home.stderr
    (rootfs / "home/regular-file").unlink()

    # Exercise 5: default (without --read-only-rootfs) preserves writable / overlayfs behavior.
    default_rw = subprocess.run(
        [
            str(image_bin),
            "--rootfs", str(rootfs),
            "--workspace", str(ws),
            "--scratch", str(scratch),
            "--uid", "1000",
            "--gid", "1000",
            "--chdir", "/workspace",
            "--env", "PATH=/usr/local/bin:/usr/bin:/bin",
            "--env", "HOME=/home/user",
            "--",
            "/bin/sh", "-c",
            (
                "set -eu; "
                "grep -E '^[^ ]+ / [^ ]+ (rw,|.*,rw,|.*,rw$)' /proc/mounts; "
                "touch /root-rw /opt/rw /usr/local/rw /etc/rw \"$HOME/rw\""
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert default_rw.returncode == 0, default_rw.stdout + default_rw.stderr
    assert not (rootfs / "root-rw").exists()


# ---------------------------------------------------------------------------
# #648: the batch attribution file of a multi-PR `agc land --local-image` gate.
# ---------------------------------------------------------------------------

#: Runs inside a sandbox: here, and in CI below the installed entrypoints and their AppArmor policy.
_ATTRIBUTION_PROBE = Path(__file__).with_name("sandbox_attribution_probe.py")


def _attribution_rootfs(tmp_path: Path) -> tuple[Path, dict[str, object]]:
    """Unpack a Python rootfs as the image store does, with entries of its own in ``/run``."""
    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    archive_path = tmp_path / "rootfs.tar"
    _build_minimal_rootfs_tar(archive_path, include_python=True)
    with tarfile.open(archive_path) as archive:
        archive.extractall(rootfs, filter="fully_trusted")
    (rootfs / "run/shipped").mkdir(parents=True)
    (rootfs / "run/shipped/file").write_text("shipped", encoding="utf-8")
    (rootfs / "run/shipped-link").symlink_to("shipped/file")
    image_store._ensure_mount_points(rootfs)
    record = {
        "user": "builder",
        "environment": ["PATH=/bin", "AGCOORD_STATE_DIR=/leak", "_AGCOORD_LEAK=1"],
        "working_directory": "/",
    }
    return rootfs, record


def _attribution_arguments(command: list[str]) -> list[str]:
    """Return the arguments that give a sandbox the attribution variable, option, or mount."""
    return [
        part
        for part in command
        if part.startswith(("AGCOORD_", "/run")) or part == "--batch-attribution-file"
    ]


@pytest.mark.parametrize("read_only_rootfs", [False, True], ids=["writable-root", "read-only-root"])
@pytest.mark.parametrize("runner", ["bwrap", "agcoord-image", "agcoord-image-bwrap"])
@pytest.mark.parametrize(
    "result_cache_key", [False, True], ids=["attribution-only", "with-result-cache-key"]
)
def test_sandbox_can_only_write_the_attribution_file_in_place(
    tmp_path: Path, runner: str, read_only_rootfs: bool, result_cache_key: bool
):
    rootfs, record = _attribution_rootfs(tmp_path)
    # Bubblewrap mounts the writable /var/tmp and $HOME of a read-only root on directories in it.
    for directory in ("var/tmp", "home/builder"):
        (rootfs / directory).mkdir(parents=True, exist_ok=True)
    workspace, scratch, attributions = (tmp_path / name for name in ("ws", "scratch", "attribution"))
    for directory in (workspace, scratch, attributions):
        directory.mkdir()
    receipt = attributions / "receipt.json"
    receipt.touch(mode=0o600)
    inode = receipt.stat().st_ino
    # With the workstation's result-cache key (#647), both files share /run/agcoord: the job
    # still writes only its receipt, and the key beside it stays read-only in every way.
    keys = tmp_path / "keys"
    keys.mkdir(mode=0o700)
    key = keys / "result-cache-client.json"
    key.write_text("probe-key\n", encoding="utf-8")
    key.chmod(0o600)
    key_inode = key.stat().st_ino
    py_bin, _ = _minimal_python_files()
    options = {
        "workspace": workspace,
        "scratch": scratch,
        "declared": {"AGCOORD_RUN_ID": "leak"},
        "command": [
            *(str(py_bin), "-S", "-I", "-c", _ATTRIBUTION_PROBE.read_text(encoding="utf-8")),
            *(["read-only-root"] if read_only_rootfs else []),
            *(["result-cache-key"] if result_cache_key else []),
        ],
        "batch_attribution_file": receipt,
        "result_cache_credentials": key if result_cache_key else None,
        "read_only_rootfs": read_only_rootfs,
    }
    if runner == "bwrap":
        if not _bwrap_available():
            pytest.skip("bubblewrap user namespaces unavailable")
        command = local_image.sandbox_command(rootfs, record, **options)
    else:
        image_bin = native_broker_executable().with_name("agcoord-image")
        if not image_bin.is_file() or not local_image._agcoord_image_can_enter(str(image_bin)):
            pytest.skip("uninstalled agcoord-image userns/overlayfs is restricted on this kernel")
        entry = tmp_path / runner
        shutil.copyfile(image_bin, entry)
        entry.chmod(0o755)
        command = local_image.agcoord_image_command(
            rootfs,
            record,
            image_bin=str(entry),
            use_bwrap=runner == "agcoord-image-bwrap",
            **options,
        )
        if runner == "agcoord-image-bwrap":
            nested = Path(_executable(tmp_path / "nested/usr/bin/bwrap")).parents[2]
            split = command.index("--")
            command[split:split] = ["--nested-bwrap-dir", str(nested)]

    done = subprocess.run(command, capture_output=True, text=True, check=False)

    assert (done.returncode, done.stdout) == (0, "ATTRIBUTION_OK\n"), done.stderr
    assert receipt.read_text(encoding="utf-8") == "receipt"
    assert receipt.stat().st_ino == inode
    assert [path.name for path in attributions.iterdir()] == ["receipt.json"]
    assert key.read_text(encoding="utf-8") == "probe-key\n"
    assert (key.stat().st_ino, stat.S_IMODE(key.stat().st_mode)) == (key_inode, 0o600)
    assert [path.name for path in keys.iterdir()] == ["result-cache-client.json"]


def test_attribution_file_is_refused_unless_it_is_a_file_the_job_cannot_reach(tmp_path: Path):
    rootfs, record = _attribution_rootfs(tmp_path)
    workspace, scratch = tmp_path / "ws", tmp_path / "scratch"
    workspace.mkdir()
    scratch.mkdir()
    receipt = tmp_path / "receipt.json"
    receipt.touch()
    link = tmp_path / "link.json"
    link.symlink_to(receipt)
    fifo = tmp_path / "fifo.json"
    os.mkfifo(fifo)
    for inside in (workspace, scratch):
        (inside / "receipt.json").touch()
    image_bin = native_broker_executable().with_name("agcoord-image")

    for build in (local_image.agcoord_image_command, local_image.sandbox_command):

        def command(attribution: Path | None, build=build) -> list[str]:
            return build(
                rootfs,
                record,
                workspace=workspace,
                scratch=scratch,
                declared={},
                command=["/bin/true"],
                batch_attribution_file=attribution,
            )

        for refused, reason in (
            (link, "not a regular file"),
            (fifo, "not a regular file"),
            (tmp_path, "not a regular file"),
            (tmp_path / "missing.json", "is missing"),
            (workspace / "receipt.json", "is inside writable"),
            (scratch / "receipt.json", "is inside writable"),
        ):
            with pytest.raises(image_store.StepFailed, match=reason):
                command(refused)
        assert _attribution_arguments(command(receipt)) != []
        # Any other job gets neither the variable nor the mount.
        assert _attribution_arguments(command(None)) == []

    # The entrypoint checks the file itself, before it enters any namespace.
    if image_bin.is_file():
        accepted = local_image.agcoord_image_command(
            rootfs,
            record,
            workspace=workspace,
            scratch=scratch,
            declared={},
            command=["/bin/true"],
            batch_attribution_file=receipt,
            image_bin=str(image_bin),
        )
        for refused in (link, fifo, tmp_path):
            direct = [str(refused) if part == str(receipt) else part for part in accepted]
            done = subprocess.run(direct, capture_output=True, text=True, check=False)
            assert done.returncode == 125
            assert "must be a regular file (not a symlink)" in done.stderr


def test_executor_takes_the_attribution_file_only_from_its_option(
    tmp_path: Path, monkeypatch, capsys
):
    """A submitter's own variable is ignored, and an older entrypoint still runs the gate."""
    rootfs, record = _attribution_rootfs(tmp_path)
    calls = tmp_path / "calls"

    def entrypoint(name: str, refusal: str) -> str:
        path = Path(_executable(tmp_path / name))
        path.write_text(
            f"#!/bin/sh\ncase \"$*\" in\n{refusal}*--probe*) exit 0 ;;\nesac\n"
            f"printf '%s\\n' \"$@\" >'{calls}'\nexit 125\n",
            encoding="utf-8",
        )
        return str(path)

    class PreparedImageStore:
        def __init__(self, *_arguments, **_options):
            pass

        def prepare_once(self, *_arguments):
            return {"image": IMAGE_ID, "path": str(rootfs)}, record

    monkeypatch.setattr(local_image, "ImageStore", PreparedImageStore)
    monkeypatch.setattr(local_image, "_report_stage", lambda *_arguments, **_fields: True)
    monkeypatch.setattr(local_image, "ATTEMPTS", 1)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("TMPDIR", str(scratch))
    receipt = tmp_path / "receipt.json"
    receipt.touch()
    monkeypatch.setenv("AGCOORD_BATCH_ATTRIBUTION_FILE", str(receipt))
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    arguments = ["--run-id", "land-1", "--state-dir", str(state), "--checkout", str(repo)]
    option = ["--batch-attribution-file", str(receipt)]
    variable = "AGCOORD_BATCH_ATTRIBUTION_FILE=/run/agcoord/batch-attribution.json"

    def started_with(*extra: str) -> list[str]:
        calls.unlink(missing_ok=True)
        local_image.main([*arguments, *extra, "--", "/bin/true"])
        return calls.read_text(encoding="utf-8").splitlines()

    monkeypatch.setattr(local_image, "IMAGE_ENTRY", entrypoint("current", ""))
    assert _attribution_arguments(started_with()) == []
    started = started_with(*option)
    assert started[started.index("--batch-attribution-file") + 1] == str(receipt)
    assert variable in started
    assert "cannot mount a batch attribution file" not in capsys.readouterr().err

    monkeypatch.setattr(
        local_image, "IMAGE_ENTRY", entrypoint("older", "*--batch-attribution-file*) exit 125 ;;\n")
    )
    assert _attribution_arguments(started_with(*option)) == []
    assert "cannot mount a batch attribution file" in capsys.readouterr().err


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
@pytest.mark.parametrize("receipt", ["valid", "malformed", "oversized"])
def test_batched_local_image_land_attributes_its_failure_or_bisects(tmp_path: Path, receipt: str):
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"good.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"src/bad.txt": "2\n"}},
            ],
            base_files={".agcoord/overflow.json": json.dumps({"image": "toolchain:test"})},
        )
        document = json.dumps(
            {
                "format": "agcoord-failure-attribution-v1",
                "failures": [{"unit": "tests/test_bad.py", "causal_paths": ["src/bad.txt"]}],
            }
        )
        write_receipt = {
            "valid": f"printf %s '{document}'",
            "malformed": "printf '{not json'",
            "oversized": f"head -c {4 * 1024 * 1024 + 1} /dev/zero",
        }[receipt]
        gate_script = (
            "echo \"GATE tmp=[$(ls -A /tmp)] run=[$(ls -A /run/agcoord 2>/dev/null)] "
            "env=[$(env | grep '^_*AGCOORD_')]\"; "
            "if test -f src/bad.txt; then "
            f'if test -n "$AGCOORD_BATCH_ATTRIBUTION_FILE"; then {write_receipt} '
            '>"$AGCOORD_BATCH_ATTRIBUTION_FILE"; fi; exit 7; fi'
        )
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "attribution")
        run_ids = {
            pr: client.submit_land(
                "github",
                pr,
                ["/bin/sh", "-c", gate_script],
                checkout=str(checkouts[pr]),
                label=f"attributed land #{pr}",
                resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
                environment=_land_env(
                    gh_bin,
                    tool_dir,
                    tmp_path,
                    tag=f"attribution-{pr}",
                    # A submitter's own value never reaches a gate, so it cannot stop a batch.
                    extra={"AGCOORD_BATCH_ATTRIBUTION_FILE": str(tmp_path / f"submitter-{pr}")},
                ),
                overflow=False,
                local_image=True,
            )
            for pr in (1, 2)
        }
        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        rows = {pr: wait(client, run_id) for pr, run_id in run_ids.items()}
        log = _log_text(client, run_ids[1])

        assert rows[1]["status"] == "passed", log
        assert (rows[2]["status"], rows[2]["failure_reason"]) == ("failed", "gate-failed"), log
        steps = rows[1]["batch"]["steps"]
        gates = [line for line in log.splitlines() if line.startswith("GATE ")]
        assert gates[0] == (
            "GATE tmp=[] run=[batch-attribution.json] "
            "env=[AGCOORD_BATCH_ATTRIBUTION_FILE=/run/agcoord/batch-attribution.json]"
        )
        # The one-PR gates that follow get neither the file nor a variable, the submitter's included.
        assert set(gates[1:]) == {"GATE tmp=[] run=[] env=[]"}
        if receipt == "valid":
            assert [step["outcome"] for step in steps] == ["attributed-gate-failed", "published"]
            assert steps[0]["attributed"] == [
                {"run_id": run_ids[2], "units": ["tests/test_bad.py"]}
            ]
            assert len(gates) == 2
        else:
            assert steps[0]["outcome"] == "bisected"
            assert not any(step["attributed"] for step in steps)
            assert f"ignoring {receipt} failure attribution receipt" in log
        landed = _git(remote, "ls-tree", "-r", "--name-only", "refs/heads/main").splitlines()
        assert "good.txt" in landed
        assert "src/bad.txt" not in landed
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_unbatched_local_image_jobs_get_no_attribution_file(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(tmp_path)
    try:
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        mine = tmp_path / "submitter.json"
        mine.touch()
        environment = _submit_env(
            _make_fake_docker(tmp_path), {"AGCOORD_BATCH_ATTRIBUTION_FILE": str(mine)}
        )
        for kind in ("check", "full"):
            run_id = client.submit(
                [
                    "/bin/sh",
                    "-c",
                    "! env | grep '^_*AGCOORD_' && test ! -e /run/agcoord && echo NO_ATTRIBUTION",
                ],
                kind=kind,
                checkout=str(repo),
                label=f"unbatched {kind}",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 128},
                environment=environment,
                local_image=True,
            )
            assert wait(client, run_id)["status"] == "passed", _log_text(client, run_id)
            assert _log_text(client, run_id).splitlines()[-1] == "NO_ATTRIBUTION"
    finally:
        running.stop()


# --- The workstation's result-cache client key inside a local image (#647) ---

CREDENTIALS = "GOOGLE_APPLICATION_CREDENTIALS"
SANDBOX_KEY = "/run/agcoord/result-cache-client.json"
KEY_TEXT = '{"type": "service_account", "private_key_id": "test-owned-key"}\n'
#: What the kernel answers when a job tries to change a read-only mount or a mount point.
READ_ONLY = ("Read-only file system", "Resource busy", "Device or resource busy")


def _workstation_key(home: Path, text: str = KEY_TEXT) -> Path:
    """Write a test-owned result-cache key at its default place under a test-owned home."""
    key = home / ".config" / "agcoord" / "result-cache-client.json"
    key.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    key.write_text(text, encoding="utf-8")
    key.chmod(0o600)
    # A neighbor that must never become visible beside the one mounted file.
    (key.parent / "other-secret.json").write_text("neighbor-secret\n", encoding="utf-8")
    return key


def _google_cloud_pool(tmp_path: Path) -> dict:
    """A Google Cloud pool, which is what makes the client look for the workstation key."""
    executor = tmp_path / "pool-executor"
    executor.write_text(
        '#!/bin/sh\nwhile [ "$1" != -- ]; do shift; done\nshift\nexec "$@"\n', encoding="utf-8"
    )
    executor.chmod(0o755)
    return {
        "name": "cloud",
        "capacities": {"jobs": 1, "cpu": 8},
        "executor": [str(executor), "overflow-gcp-batch", "--project", "example-project"],
        "max_runtime": 60,
    }


def _credentials_probe(host_home: Path) -> str:
    """A job that reports what it can see and do around the mounted key."""
    attempts = "; ".join(
        f"echo \"TRY {name}: $({command} 2>&1 && echo CHANGED)\""
        for name, command in (
            ("write", f"sh -c 'echo forged >{SANDBOX_KEY}'"),
            ("append", f"sh -c 'echo forged >>{SANDBOX_KEY}'"),
            ("truncate", f"sh -c ': >{SANDBOX_KEY}'"),
            ("unlink", f"rm -f {SANDBOX_KEY}"),
            ("rename", f"mv {SANDBOX_KEY} /run/agcoord/renamed.json"),
            ("replace", f"cp /etc/passwd {SANDBOX_KEY}"),
            ("create", "touch /run/agcoord/new-file"),
            ("mkdir", "mkdir /run/agcoord/new-directory"),
        )
    )
    return (
        f'echo "ENV=${{{CREDENTIALS}-unset}}"; '
        f'if [ -e /run/agcoord ]; then echo "LISTING=$(ls -A /run/agcoord | tr \'\\n\' \',\')"; '
        f'echo "KEY=$(cat {SANDBOX_KEY})"; {attempts}; echo "AFTER=$(cat {SANDBOX_KEY})"; '
        "else echo NO_MOUNT; fi; "
        f"test ! -e {host_home} && echo HOST_HOME_ABSENT; "
        f"env | grep -F {host_home} || echo NO_HOST_HOME_IN_ENV"
    )


def _assert_key_mounted_read_only(
    log: str, text: str = KEY_TEXT, *, beside: tuple[str, ...] = ()
) -> None:
    assert f"ENV={SANDBOX_KEY}\n" in log, log
    listing = "".join(f"{name}," for name in sorted((*beside, "result-cache-client.json")))
    assert f"LISTING={listing}\n" in log, log
    assert f"KEY={text.strip()}\n" in log, log
    assert f"AFTER={text.strip()}\n" in log, log
    attempts = [line for line in log.splitlines() if line.startswith("TRY ")]
    assert len(attempts) == 8, log
    for line in attempts:
        assert "CHANGED" not in line, log
        assert any(reason in line for reason in READ_ONLY), log
    assert "HOST_HOME_ABSENT\n" in log, log
    assert "NO_HOST_HOME_IN_ENV\n" in log, log


def _assert_no_key_mounted(log: str, variable: str = "unset") -> None:
    assert f"ENV={variable}\n" in log, log
    assert "NO_MOUNT\n" in log, log
    assert "HOST_HOME_ABSENT\n" in log, log
    assert "NO_HOST_HOME_IN_ENV\n" in log, log


def _unpacked_test_rootfs(tmp_path: Path) -> Path:
    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    tar_path = tmp_path / "rootfs.tar"
    _build_minimal_rootfs_tar(tar_path)
    subprocess.run(["tar", "-xf", str(tar_path), "-C", str(rootfs)], check=True)
    image_store._ensure_mount_points(rootfs)
    return rootfs


@pytest.mark.parametrize("runner", ["agcoord-image", "agcoord-image-bwrap", "bwrap"])
@pytest.mark.parametrize("user", ["0", "builder"])
@pytest.mark.parametrize("read_only_rootfs", [False, True], ids=["writable-root", "read-only-root"])
def test_sandbox_mounts_only_the_result_cache_key_read_only_at_its_fixed_path(
    tmp_path: Path, runner: str, user: str, read_only_rootfs: bool
):
    image_bin = native_broker_executable().with_name("agcoord-image")
    if runner == "bwrap":
        if not _bwrap_available():
            pytest.skip("bubblewrap user namespaces unavailable")
    elif not image_bin.is_file() or not local_image._agcoord_image_can_enter(str(image_bin)):
        pytest.skip("uninstalled agcoord-image userns/overlayfs is restricted on this kernel")

    rootfs = _unpacked_test_rootfs(tmp_path)
    # Whatever the image keeps at the credential path is shadowed, never merged or followed.
    (rootfs / "run" / "agcoord").mkdir()
    (rootfs / "run" / "agcoord" / "from-image").write_text("image\n", encoding="utf-8")
    # A read-only root needs the home directory of the image's user to mount over.
    (rootfs / "root").mkdir(exist_ok=True)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    home = tmp_path / "host-home"
    key = _workstation_key(home)
    record = {"user": user, "environment": ["PATH=/image/bin:/bin"], "working_directory": "/"}
    common = dict(
        workspace=workspace,
        scratch=scratch,
        # The host path this process holds never reaches the job, even when declared.
        declared={},
        command=["/bin/sh", "-c", _credentials_probe(home)],
        result_cache_credentials=key,
        # The key is mounted before the root is locked, so a read-only root changes nothing.
        read_only_rootfs=read_only_rootfs,
    )
    if runner == "bwrap":
        arguments = local_image.sandbox_command(rootfs, record, **common)
    elif runner == "agcoord-image":
        arguments = local_image.agcoord_image_command(
            rootfs, record, image_bin=str(image_bin), **common
        )
    else:
        entry = tmp_path / "agcoord-image-bwrap"
        shutil.copyfile(image_bin, entry)
        entry.chmod(0o755)
        nested = tmp_path / "nested-bwrap" / "usr" / "bin" / "bwrap"
        nested.parent.mkdir(parents=True)
        nested.write_text("#!/bin/sh\necho nested\n", encoding="utf-8")
        nested.chmod(0o755)
        arguments = local_image.agcoord_image_command(
            rootfs, record, image_bin=str(entry), use_bwrap=True, **common
        )
        arguments[1:1] = ["--nested-bwrap-dir", str(tmp_path / "nested-bwrap")]

    completed = subprocess.run(arguments, capture_output=True, text=True, check=False)
    log = completed.stdout + completed.stderr
    assert completed.returncode == 0, log
    _assert_key_mounted_read_only(log)
    # The host file is untouched, and nothing was created beside it or in the stored image.
    assert key.read_text(encoding="utf-8") == KEY_TEXT
    assert sorted(entry.name for entry in key.parent.iterdir()) == [
        "other-secret.json",
        "result-cache-client.json",
    ]
    assert sorted(entry.name for entry in (rootfs / "run" / "agcoord").iterdir()) == ["from-image"]


def test_sandbox_commands_omit_a_missing_key_and_refuse_anything_but_a_regular_file(
    tmp_path: Path,
):
    rootfs = tmp_path / "rootfs"
    for directory in ("run", "workspace", "etc"):
        (rootfs / directory).mkdir(parents=True)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    home = tmp_path / "host-home"
    key = _workstation_key(home)
    record = {"user": "0", "environment": [], "working_directory": "/workspace"}

    def commands(credentials: Path | None, declared: dict[str, str] | None = None):
        common = dict(
            workspace=workspace,
            scratch=scratch,
            declared=declared or {},
            command=["/bin/true"],
            result_cache_credentials=credentials,
        )
        return (
            local_image.agcoord_image_command(rootfs, record, **common),
            local_image.sandbox_command(rootfs, record, **common),
        )

    image, bwrap = commands(key)
    assert image[image.index("--result-cache-credentials") + 1] == str(key)
    assert f"{CREDENTIALS}={SANDBOX_KEY}" in image
    assert not any(part.startswith(f"{CREDENTIALS}=") and str(home) in part for part in image)
    start = bwrap.index("/run") - 1
    assert bwrap[start : start + 11] == [
        "--tmpfs", "/run",
        "--tmpfs", "/run/agcoord",
        "--ro-bind", str(key), SANDBOX_KEY,
        "--remount-ro", "/run/agcoord",
        "--remount-ro", "/run",
    ]
    assert bwrap[bwrap.index(CREDENTIALS) - 1 :][:3] == ["--setenv", CREDENTIALS, SANDBOX_KEY]
    # The host path appears once, as the mount source, and never as the variable's value,
    # even when this process declares the host path it holds.
    for command in commands(key, {CREDENTIALS: str(key)}):
        assert command.count(str(key)) == 1
        assert f"{CREDENTIALS}={key}" not in command

    # No key on this workstation, or one removed since submission: nothing is mounted and
    # the variable is not set.
    for absent in (None, home / "absent.json", key / "below-a-file.json"):
        for command in commands(absent):
            assert "--result-cache-credentials" not in command
            assert "/run/agcoord" not in command and SANDBOX_KEY not in command
            assert not any(CREDENTIALS in part for part in command)
    # Without a mount, a value the submitter itself declared passes through unchanged.
    for command in commands(None, {CREDENTIALS: "/srv/own-key.json"}):
        assert "/srv/own-key.json" in " ".join(command)
        assert SANDBOX_KEY not in command

    link = home / "link.json"
    link.symlink_to(key)
    dangling = home / "dangling.json"
    dangling.symlink_to(home / "absent.json")
    fifo = home / "fifo.json"
    os.mkfifo(fifo)
    for refused in (link, dangling, fifo, key.parent):
        for build in (local_image.agcoord_image_command, local_image.sandbox_command):
            with pytest.raises(image_store.StepFailed, match="not a regular file") as failure:
                build(
                    rootfs,
                    record,
                    workspace=workspace,
                    scratch=scratch,
                    declared={},
                    command=["/bin/true"],
                    result_cache_credentials=refused,
                )
            assert failure.value.step == "enter"
    with pytest.raises(image_store.StepFailed, match="not an absolute path"):
        commands(Path("relative/key.json"))

    # Bubblewrap's root is read-only, so it needs the image's own /run to mount over.
    (rootfs / "run").rmdir()
    with pytest.raises(image_store.StepFailed, match="/run is missing"):
        local_image.sandbox_command(
            rootfs, record, workspace=workspace, scratch=scratch, declared={},
            command=["/bin/true"], result_cache_credentials=key,
        )
    (rootfs / "run").symlink_to("/tmp")
    with pytest.raises(image_store.StepFailed, match="/run is not a real directory"):
        local_image.sandbox_command(
            rootfs, record, workspace=workspace, scratch=scratch, declared={},
            command=["/bin/true"], result_cache_credentials=key,
        )


def test_agcoord_image_refuses_a_credentials_path_that_is_not_a_regular_file(tmp_path: Path):
    image_bin = native_broker_executable().with_name("agcoord-image")
    if not image_bin.is_file():
        pytest.skip("this broker build has no agcoord-image beside it")
    rootfs = _unpacked_test_rootfs(tmp_path)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    home = tmp_path / "host-home"
    key = _workstation_key(home)
    link = home / "link.json"
    link.symlink_to(key)
    marker = scratch / "ran"

    def run(*options: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                str(image_bin),
                "--rootfs", str(rootfs),
                "--workspace", str(workspace),
                "--scratch", str(scratch),
                "--uid", "0",
                "--gid", "0",
                "--chdir", "/workspace",
                *options,
                "--", "/bin/touch", "/tmp/ran",
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    for refused, reason in (
        (str(link), "must be a regular file"),
        (str(key.parent), "must be a regular file"),
        (str(home / "absent.json"), "cannot inspect"),
        ("relative.json", "absolute host path"),
    ):
        completed = run("--result-cache-credentials", refused)
        assert completed.returncode != 0
        assert reason in completed.stderr, completed.stderr
    # Neither a generic bind option nor a variable naming the host path gets a file in.
    assert run("--ro-file", f"{SANDBOX_KEY}={key}").returncode != 0
    completed = run("--result-cache-credentials", str(key), "--env", f"{CREDENTIALS}={key}")
    assert completed.returncode != 0
    assert SANDBOX_KEY in completed.stderr, completed.stderr
    assert not marker.exists()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_job_receives_the_workstation_key_as_a_fixed_read_only_mount(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(
        tmp_path, overflow_pools=[_google_cloud_pool(tmp_path)]
    )
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        home = tmp_path / "home-with-key"
        key = _workstation_key(home)
        empty_home = tmp_path / "home-without-key"
        empty_home.mkdir()

        def submit(kind: str, submitter_home: Path, declared, **variables: str) -> str:
            environment = {
                "PATH": f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                "HOME": str(submitter_home),
                **variables,
            }
            run_id = client.submit(
                ["/bin/sh", "-c", _credentials_probe(submitter_home)],
                kind=kind,
                checkout=str(repo),
                label=f"result cache key in image {kind}",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                environment=environment,
                overflow=False,
                local_image=True,
                **(
                    {"gate_environment": declared}
                    if kind == "full"
                    else {"local_image_environment": declared}
                ),
            )
            final = wait(client, run_id)
            log = _log_text(client, run_id)
            assert final["status"] == "passed", log
            assert final["pool"] is None and final["local_image"] is True
            return log

        for kind in ("check", "full"):
            # The key is mounted whether or not the repository declares the variable, and a
            # declared name never brings the host path in with it.
            _assert_key_mounted_read_only(submit(kind, home, None))
            _assert_key_mounted_read_only(submit(kind, home, [CREDENTIALS]))
            # A workstation without the key gets neither the mount nor the variable.
            _assert_no_key_mounted(submit(kind, empty_home, [CREDENTIALS]))
            # A value the submitter sets is kept, as for a native job, and is never mounted:
            # it enters the image only when the repository declares it.
            _assert_no_key_mounted(submit(kind, home, None, **{CREDENTIALS: "/srv/own.json"}))
            _assert_no_key_mounted(
                submit(kind, home, [CREDENTIALS], **{CREDENTIALS: "/srv/own.json"}),
                variable="/srv/own.json",
            )
            _assert_no_key_mounted(
                submit(kind, home, [CREDENTIALS], **{CREDENTIALS: ""}), variable=""
            )
        assert key.read_text(encoding="utf-8") == KEY_TEXT
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_job_is_refused_when_the_workstation_key_is_a_symlink(tmp_path: Path):
    running, client, _state, _fixture = _start_scratch_broker(
        tmp_path, overflow_pools=[_google_cloud_pool(tmp_path)]
    )
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
        home = tmp_path / "home"
        key = _workstation_key(home)
        real = home / "elsewhere.json"
        key.rename(real)
        key.symlink_to(real)
        marker = tmp_path / "repo" / "ran"
        run_id = client.submit(
            ["/bin/sh", "-c", f"touch /workspace/ran; cat {SANDBOX_KEY}"],
            checkout=str(repo),
            label="result cache key symlink refused",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment={
                "PATH": f"{tool_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                "HOME": str(home),
            },
            overflow=False,
            local_image=True,
        )
        final = wait(client, run_id)
        log = _log_text(client, run_id)
        assert final["status"] == "failed", log
        assert final["failure_reason"] == "local-image-unavailable", log
        assert final["exit_status"] == 125
        assert "step enter failed on attempt 3 of 3" in log
        assert "is not a regular file (symlinks are refused)" in log
        assert KEY_TEXT.strip() not in log
        assert not marker.exists()
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
@pytest.mark.parametrize("follower", ["another-key", "no-key"])
def test_local_image_lands_batch_whatever_key_each_submitter_holds(
    tmp_path: Path, follower: str
):
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(
        tmp_path, overflow_pools=[_google_cloud_pool(tmp_path)]
    )
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"one.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"two.txt": "2\n"}},
            ],
            base_files={".agcoord/overflow.json": json.dumps({"image": "toolchain:test"})},
        )
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "batch-key")
        claims = {"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256}
        leader_text = '{"private_key_id": "leader-key"}\n'
        run_ids = {}
        homes = {}
        for pr in (1, 2):
            env = _land_env(gh_bin, tool_dir, tmp_path, tag=f"pr{pr}")
            env.pop(CREDENTIALS, None)
            homes[pr] = Path(env["HOME"])
            if pr == 1:
                _workstation_key(homes[pr], leader_text)
            elif follower == "another-key":
                _workstation_key(homes[pr], '{"private_key_id": "follower-key"}\n')
            run_ids[pr] = client.submit_land(
                "github",
                pr,
                ["/bin/sh", "-c", "echo GATE_RUN; " + _credentials_probe(homes[1])],
                checkout=str(checkouts[pr]),
                label=f"local-image land #{pr} with key",
                resources=claims,
                environment=env,
                overflow=False,
                gate_environment=["HOME", "PATH"],
                local_image=True,
            )

        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        rows = {pr: wait(client, rid) for pr, rid in run_ids.items()}
        leader_log = _log_text(client, run_ids[1])
        for pr, row in rows.items():
            assert row["status"] == "passed", f"PR #{pr}: {row}\n{_log_text(client, run_ids[pr])}"
            assert row["local_image"] is True
            # Where each submitter keeps its key, or whether it has one, never splits a batch.
            assert row["batch"] is not None, f"PR #{pr} did not batch"
            assert [m["run_id"] for m in row["batch"]["members"]] == [run_ids[1], run_ids[2]]
        assert leader_log.count("GATE_RUN\n") == 1, leader_log
        # A multi-PR gate's attribution file shares the directory, and nothing else does.
        _assert_key_mounted_read_only(
            leader_log, leader_text, beside=("batch-attribution.json",)
        )
        main_files = subprocess.run(
            [GIT, "-C", str(remote), "ls-tree", "--name-only", "refs/heads/main"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
        assert {"one.txt", "two.txt"} <= set(main_files)
    finally:
        running.stop()


def test_executor_leaves_the_key_out_for_an_entrypoint_too_old_to_mount_it(
    tmp_path: Path, monkeypatch, capsys
):
    """An installed entrypoint that predates the option still runs the job, without the key."""
    rootfs, record = _attribution_rootfs(tmp_path)
    calls = tmp_path / "calls"

    def entrypoint(name: str, refusal: str) -> str:
        path = Path(_executable(tmp_path / name))
        path.write_text(
            f"#!/bin/sh\ncase \"$*\" in\n{refusal}*--probe*) exit 0 ;;\nesac\n"
            f"printf '%s\\n' \"$@\" >'{calls}'\nexit 125\n",
            encoding="utf-8",
        )
        return str(path)

    class PreparedImageStore:
        def __init__(self, *_arguments, **_options):
            pass

        def prepare_once(self, *_arguments):
            return {"image": IMAGE_ID, "path": str(rootfs)}, record

    monkeypatch.setattr(local_image, "ImageStore", PreparedImageStore)
    monkeypatch.setattr(local_image, "_report_stage", lambda *_arguments, **_fields: True)
    monkeypatch.setattr(local_image, "ATTEMPTS", 1)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setenv("TMPDIR", str(scratch))
    key = _workstation_key(tmp_path / "home")
    # The broker gives this process the host path, as it does a native job.
    monkeypatch.setenv(CREDENTIALS, str(key))
    repo = _init_repo(tmp_path / "repo", overflow_config={"image": "toolchain:test"})
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    arguments = [
        "--run-id", "check-1", "--state-dir", str(state), "--checkout", str(repo),
        "--env", CREDENTIALS, "--result-cache-credentials", str(key),
    ]

    def started() -> list[str]:
        calls.unlink(missing_ok=True)
        local_image.main([*arguments, "--", "/bin/true"])
        return calls.read_text(encoding="utf-8").splitlines()

    monkeypatch.setattr(local_image, "IMAGE_ENTRY", entrypoint("current", ""))
    current = started()
    assert current[current.index("--result-cache-credentials") + 1] == str(key)
    assert f"{CREDENTIALS}={SANDBOX_KEY}" in current
    assert "cannot mount the result-cache client key" not in capsys.readouterr().err

    monkeypatch.setattr(
        local_image,
        "IMAGE_ENTRY",
        entrypoint("older", "*--result-cache-credentials*) exit 125 ;;\n"),
    )
    older = started()
    # Neither the option, the mount, nor the host path this process holds reaches the job.
    assert not any(
        CREDENTIALS in part or str(key) in part or "/run/agcoord" in part for part in older
    )
    assert "cannot mount the result-cache client key" in capsys.readouterr().err


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_batched_local_image_land_gets_the_key_beside_its_attribution_file(tmp_path: Path):
    from test_land_batch import _earn_batches_of_four, _submit_hold

    running, client, _state, _fixture = _start_scratch_broker(
        tmp_path, overflow_pools=[_google_cloud_pool(tmp_path)]
    )
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote, _state_file, checkouts, gh_bin = _setup_local_image_prs(
            tmp_path / "repo",
            [
                {"pr": 1, "branch": "feat/p1", "files": {"good.txt": "1\n"}},
                {"pr": 2, "branch": "feat/p2", "files": {"src/bad.txt": "2\n"}},
            ],
            base_files={".agcoord/overflow.json": json.dumps({"image": "toolchain:test"})},
        )
        document = json.dumps(
            {
                "format": "agcoord-failure-attribution-v1",
                "failures": [{"unit": "tests/test_bad.py", "causal_paths": ["src/bad.txt"]}],
            }
        )
        key_text = '{"private_key_id": "batch-key"}\n'
        gate_script = (
            "echo \"GATE run=[$(ls -A /run/agcoord | tr '\\n' ' ')] "
            f"credentials=[${{{CREDENTIALS}-unset}}] key=[$(cat {SANDBOX_KEY})] "
            "attribution=[${AGCOORD_BATCH_ATTRIBUTION_FILE-unset}] "
            f"forged=[$(sh -c 'echo forged >{SANDBOX_KEY}' 2>&1 && echo CHANGED)] "
            f"removed=[$(rm -f {SANDBOX_KEY} 2>&1 && echo CHANGED)]\"; "
            "if test -f src/bad.txt; then "
            f"if test -n \"$AGCOORD_BATCH_ATTRIBUTION_FILE\"; then printf %s '{document}' "
            '>"$AGCOORD_BATCH_ATTRIBUTION_FILE"; fi; exit 7; fi'
        )
        _earn_batches_of_four(client, checkouts[1])
        hold_id, hold_release = _submit_hold(client, tmp_path, checkouts[1], "key-attribution")
        run_ids = {}
        for pr in (1, 2):
            environment = _land_env(gh_bin, tool_dir, tmp_path, tag=f"key-attribution-{pr}")
            environment.pop(CREDENTIALS, None)
            key = _workstation_key(Path(environment["HOME"]), key_text)
            run_ids[pr] = client.submit_land(
                "github",
                pr,
                ["/bin/sh", "-c", gate_script],
                checkout=str(checkouts[pr]),
                label=f"attributed land #{pr} with key",
                resources={"cpu": 1, "disk": 16 * 1024 * 1024, "disk_inodes": 256},
                environment=environment,
                overflow=False,
                local_image=True,
            )
        hold_release.touch()
        assert wait(client, hold_id)["status"] == "passed"
        rows = {pr: wait(client, run_id) for pr, run_id in run_ids.items()}
        log = _log_text(client, run_ids[1])

        assert rows[1]["status"] == "passed", log
        assert (rows[2]["status"], rows[2]["failure_reason"]) == ("failed", "gate-failed"), log
        gates = [line for line in log.splitlines() if line.startswith("GATE ")]
        assert len(gates) == 2, log

        def seen(line: str, name: str) -> str:
            return line.split(f"{name}=[", 1)[1].split("]", 1)[0]

        # The batch gate reads the key and writes its receipt, both in one /run/agcoord.
        assert seen(gates[0], "run") == "batch-attribution.json result-cache-client.json "
        assert seen(gates[0], "attribution") == "/run/agcoord/batch-attribution.json"
        # The one-PR gate that follows keeps the key and has no attribution file or variable.
        assert seen(gates[1], "run") == "result-cache-client.json "
        assert seen(gates[1], "attribution") == "unset"
        for gate in gates:
            assert seen(gate, "credentials") == SANDBOX_KEY
            assert seen(gate, "key") == key_text.strip()
            for attempt in ("forged", "removed"):
                assert "CHANGED" not in seen(gate, attempt), gate
                assert any(reason in seen(gate, attempt) for reason in READ_ONLY), gate
        steps = rows[1]["batch"]["steps"]
        assert [step["outcome"] for step in steps] == ["attributed-gate-failed", "published"]
        assert steps[0]["attributed"] == [{"run_id": run_ids[2], "units": ["tests/test_bad.py"]}]
        assert key.read_text(encoding="utf-8") == key_text
        landed = _git(remote, "ls-tree", "-r", "--name-only", "refs/heads/main").splitlines()
        assert "good.txt" in landed
        assert "src/bad.txt" not in landed
    finally:
        running.stop()
