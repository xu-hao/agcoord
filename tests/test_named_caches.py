"""Behavioral tests for repository-scoped named caches (#630)."""

from __future__ import annotations

import base64
import contextlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import stat
import subprocess
import sys
import tarfile
from types import SimpleNamespace

import pytest

from agcoord import cache_store, cli, image_store, local_image, overflow_image
from agcoord import config as broker_config_module
from agcoord.queue import CoordinatorClient, CoordinatorError, discover_repository, wait
from conftest import RunningCoordinator, caller_environment, wait_for, write_broker_config


IMAGE_ID = "ac" * 32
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


def _init_repo(
    path: Path,
    overflow_config: dict | None = None,
    *,
    remote_url: str | None = None,
) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", "main")
    _git(path, "config", "user.name", "AGCoord test")
    _git(path, "config", "user.email", "agcoord@example.invalid")
    if remote_url is not None:
        _git(path, "remote", "add", "origin", remote_url)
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
        for token in line.strip().split():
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
    symlinks: tuple[tuple[str, str], ...] = (),
) -> None:
    busybox = shutil.which("busybox")
    shell_bin = Path(busybox) if busybox else Path("/bin/sh")
    assert shell_bin.is_file(), "need busybox or /bin/sh to build test rootfs"

    added_dirs: set[str] = set()
    added_entries: set[str] = set()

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
        if rel in added_entries:
            return
        parent = str(Path(rel).parent)
        if parent not in ("", "."):
            add_dir(archive, parent)
        info = tarfile.TarInfo(rel)
        info.size = len(data)
        info.mode = mode
        archive.addfile(info, io.BytesIO(data))
        added_entries.add(rel)

    def add_symlink(archive: tarfile.TarFile, rel: str, target: str) -> None:
        rel = rel.lstrip("/")
        if rel in added_entries:
            return
        parent = str(Path(rel).parent)
        if parent not in ("", "."):
            add_dir(archive, parent)
        info = tarfile.TarInfo(rel)
        info.type = tarfile.SYMTYPE
        info.linkname = target
        info.mode = 0o777
        archive.addfile(info)
        added_entries.add(rel)

    def add_host_file(archive: tarfile.TarFile, host_path: Path, rel: str) -> None:
        resolved = host_path.resolve()
        data = resolved.read_bytes()
        mode = 0o755 if os.access(resolved, os.X_OK) else 0o644
        add_bytes(archive, rel, data, mode=mode)

    with tarfile.open(dest, "w") as archive:
        for rel, target in symlinks:
            add_symlink(archive, rel, target)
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
case "$1" in
image)
    cat "$here/image.json"
    ;;
create|rm)
    exit 0
    ;;
export)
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
    symlinks: tuple[tuple[str, str], ...] = (),
) -> Path:
    tool_dir = root / "fake-docker"
    tool_dir.mkdir(parents=True, exist_ok=True)
    docker = tool_dir / "docker"
    docker.write_text(FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)
    _build_minimal_rootfs_tar(tool_dir / "rootfs.tar", symlinks=symlinks)
    image_doc = [
        {
            "Id": f"sha256:{image_id}",
            "Size": (tool_dir / "rootfs.tar").stat().st_size,
            "Config": {
                "Env": ["PATH=/bin:/usr/bin"],
                "User": "builder",
                "WorkingDir": "/",
            },
        }
    ]
    (tool_dir / "image.json").write_text(json.dumps(image_doc), encoding="utf-8")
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
) -> tuple[RunningCoordinator, CoordinatorClient, Path]:
    fixture_raw = tmp_path / "quota-fs"
    fixture_raw.mkdir(parents=True, exist_ok=True)
    fixture = fixture_raw.resolve()
    state = fixture / "state"
    state.mkdir(parents=True, exist_ok=True)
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
    return running, client, state


def _submit_env(tool_dir: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        **caller_environment(),
        "PATH": f"{tool_dir}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
    }
    if extra:
        env.update(extra)
    return env


def _log_text(client: CoordinatorClient, run_id: str) -> str:
    return base64.b64decode(client.log(run_id)["data"]).decode("utf-8", errors="replace")


# ---------------------------------------------------------------------------
# 1. Declaration & strict validation
# ---------------------------------------------------------------------------


def test_overflow_json_caches_accepts_valid_and_refuses_invalid_declarations(tmp_path: Path):
    repo = _init_repo(tmp_path / "repo")
    (repo / ".agcoord").mkdir(exist_ok=True)
    (repo / ".agcoord/Dockerfile").write_text("FROM scratch\n", encoding="utf-8")

    # Valid with image, dockerfile, context, and empty array.
    for payload in (
        {"image": "toolchain:1", "caches": ["pip", "cargo", "uv.cache", "go-build_1", "a" * 64]},
        {"dockerfile": ".agcoord/Dockerfile", "context": ".", "caches": ["npm"]},
        {"image": "toolchain:1", "caches": []},
    ):
        (repo / ".agcoord/overflow.json").write_text(json.dumps(payload), encoding="utf-8")
        loaded = overflow_image.load_repository_config(repo)
        assert loaded.caches == tuple(payload["caches"])

    # Invalid caches shapes, duplicates, traversals, paths, whitespace, NUL, length > 64.
    invalid_caches: list[object] = [
        "pip",
        123,
        True,
        None,
        {"pip": 1},
        [1],
        [None],
        [True],
        [""],
        [" "],
        ["pip", "pip"],
        ["."],
        [".."],
        [".hidden"],
        ["-dash"],
        ["_under"],
        ["/etc"],
        ["/cache/pip"],
        ["../escape"],
        ["a/b"],
        ["a\\b"],
        ["a\x00b"],
        ["a b"],
        ["pip\n"],
        ["pip\t"],
        ["a:b"],
        ["a,b"],
        ["café"],
        ["a" * 65],
    ]
    running, client, _state = _start_scratch_broker(tmp_path)
    try:
        for bad in invalid_caches:
            (repo / ".agcoord/overflow.json").write_text(
                json.dumps({"image": "toolchain:1", "caches": bad}),
                encoding="utf-8",
            )
            with pytest.raises(overflow_image.PlacementRefused):
                overflow_image.load_repository_config(repo)
            with pytest.raises(CoordinatorError) as exc_info:
                client.submit(
                    ["/bin/true"],
                    checkout=str(repo),
                    label="invalid caches check",
                    resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                    local_image=True,
                )
            assert exc_info.value.code == "image-declaration-invalid", bad
            with pytest.raises(CoordinatorError, match="overflow.json"):
                client.submit(
                    ["/bin/true"],
                    checkout=str(repo),
                    label="invalid caches overflow",
                    resources={"cpu": 1},
                    overflow=True,
                )
        # Unknown keys alongside valid caches are still rejected.
        (repo / ".agcoord/overflow.json").write_text(
            json.dumps({"image": "toolchain:1", "caches": ["pip"], "extra": 1}),
            encoding="utf-8",
        )
        with pytest.raises(overflow_image.PlacementRefused):
            overflow_image.load_repository_config(repo)
    finally:
        running.stop()


# ---------------------------------------------------------------------------
# 2. Repository isolation, worktree sharing, and gate-tree sharing
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_named_caches_isolate_repositories_and_share_across_worktrees_and_gates(tmp_path: Path):
    running, client, state = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote_a = tmp_path / "origin-a.git"
        remote_b = tmp_path / "origin-b.git"
        subprocess.run([GIT, "init", "--bare", str(remote_a)], check=True, capture_output=True)
        subprocess.run([GIT, "init", "--bare", str(remote_b)], check=True, capture_output=True)

        repo_a = _init_repo(
            tmp_path / "repo-a",
            overflow_config={"image": "toolchain:test", "caches": ["pip", "cargo"]},
            remote_url=str(remote_a),
        )
        _git(repo_a, "push", "-u", "origin", "main")
        wt_a = tmp_path / "wt-a"
        _git(repo_a, "worktree", "add", str(wt_a), "-b", "wt-a-branch")

        repo_b = _init_repo(
            tmp_path / "repo-b",
            overflow_config={"image": "toolchain:test", "caches": ["pip", "cargo"]},
            remote_url=str(remote_b),
        )

        # First run in repo A: /cache/pip starts empty, /cache itself is read-only, writes persist.
        run_a1 = client.submit(
            [
                "/bin/sh",
                "-c",
                "test -z \"$(ls -A /cache/pip)\" && echo EMPTY_FIRST && "
                "(touch /cache/undeclared 2>/dev/null && echo CACHE_RW || echo CACHE_RO) && "
                "(mkdir /cache/extra 2>/dev/null && echo MKDIR_RW || echo MKDIR_RO) && "
                "echo wheel-from-a > /cache/pip/pkg.whl && echo CARGO_A > /cache/cargo/tag",
            ],
            checkout=str(repo_a),
            label="repo A warms caches",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_a1 = wait(client, run_a1)
        log_a1 = _log_text(client, run_a1)
        assert row_a1["status"] == "passed", log_a1
        assert "EMPTY_FIRST\n" in log_a1
        assert "CACHE_RO\n" in log_a1
        assert "MKDIR_RO\n" in log_a1

        # Second worktree of repo A reuses the exact same warm caches!
        run_wt = client.submit(
            [
                "/bin/sh",
                "-c",
                "cat /cache/pip/pkg.whl && cat /cache/cargo/tag && "
                "test ! -e /cache/pip/cache.json && test ! -e /cache/pip/use.json && echo META_HIDDEN",
            ],
            checkout=str(wt_a),
            label="worktree A reads warm cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_wt = wait(client, run_wt)
        log_wt = _log_text(client, run_wt)
        assert row_wt["status"] == "passed", log_wt
        assert "wheel-from-a\n" in log_wt
        assert "CARGO_A\n" in log_wt
        assert "META_HIDDEN\n" in log_wt

        # Repo B declares the same cache names ("pip", "cargo") but NEVER sees Repo A's files.
        run_b = client.submit(
            [
                "/bin/sh",
                "-c",
                "test ! -e /cache/pip/pkg.whl && test -z \"$(ls -A /cache/pip)\" && "
                "echo B_ISOLATED && echo wheel-from-b > /cache/pip/pkg.whl",
            ],
            checkout=str(repo_b),
            label="repo B sees isolated empty cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_b = wait(client, run_b)
        log_b = _log_text(client, run_b)
        assert row_b["status"] == "passed", log_b
        assert "B_ISOLATED\n" in log_b

        # Repo A still sees its own pkg.whl and never Repo B's.
        # Full gate runs inside <state_dir>/gate-trees/... and shares Repo A's cache too!
        full_a = client.submit(
            ["/bin/sh", "-c", "cat /cache/pip/pkg.whl"],
            kind="full",
            checkout=str(repo_a),
            label="full gate shares repo A cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            gate_environment=[],
            local_image=True,
        )
        row_full = wait(client, full_a)
        log_full = _log_text(client, full_a)
        assert row_full["status"] == "passed", log_full
        assert log_full.strip() == "wheel-from-a"

        # Verify owner-only permissions on <state_dir>/caches/<repo_key>/<name>.
        caches_root = state / "caches"
        assert stat.S_IMODE(caches_root.lstat().st_mode) == 0o700
        key_a = cache_store.repository_cache_key(discover_repository(repo_a).repository_id)
        key_b = cache_store.repository_cache_key(discover_repository(repo_b).repository_id)
        assert key_a != key_b
        assert stat.S_IMODE((caches_root / key_a).lstat().st_mode) == 0o700
        assert stat.S_IMODE((caches_root / key_a / "pip" / "data").lstat().st_mode) == 0o700
    finally:
        running.stop()


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_land_gate_tree_shares_repository_cache_via_broker_repository_id(tmp_path: Path):
    running, client, state = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        remote = tmp_path / "origin.git"
        subprocess.run([GIT, "init", "--bare", str(remote)], check=True, capture_output=True)
        seed = tmp_path / "seed"
        _init_repo(
            seed,
            overflow_config={"image": "toolchain:test", "caches": ["pip"]},
            remote_url=str(remote),
        )
        _git(seed, "push", "-u", "origin", "main")

        # Clone A warms the cache using a custom --repository identity.
        clone_a = tmp_path / "clone-a"
        subprocess.run(
            [GIT, "clone", "--branch", "main", str(remote), str(clone_a)],
            check=True,
            capture_output=True,
        )
        _git(clone_a, "config", "user.name", "AGCoord test")
        _git(clone_a, "config", "user.email", "agcoord@example.invalid")
        warm = client.submit(
            ["/bin/sh", "-c", "echo shared-land-cache > /cache/pip/from-check"],
            checkout=str(clone_a),
            repository="shared-logical-repo",
            label="warm custom repo cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        assert wait(client, warm)["status"] == "passed"

        # PR branch on clone B runs `agc land --local-image` with the same --repository identity.
        clone_b = tmp_path / "clone-b"
        subprocess.run(
            [GIT, "clone", "--branch", "main", str(remote), str(clone_b)],
            check=True,
            capture_output=True,
        )
        _git(clone_b, "config", "user.name", "AGCoord test")
        _git(clone_b, "config", "user.email", "agcoord@example.invalid")
        _git(clone_b, "switch", "-c", "pr-topic")
        (clone_b / "feature.txt").write_text("pr\n", encoding="utf-8")
        _git(clone_b, "add", "feature.txt")
        _git(clone_b, "commit", "-m", "pr commit")
        head_sha = _git(clone_b, "rev-parse", "HEAD")
        _git(clone_b, "push", "-u", "origin", "pr-topic")

        gh_bin = tmp_path / "fake-gh"
        gh_bin.mkdir()
        gh = gh_bin / "gh"
        gh.write_text(
            f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
payload = json.loads(sys.stdin.read() or "null")
if args[:2] == ["pr", "view"]:
    print(json.dumps({{
        "number": int(args[2]),
        "state": "OPEN",
        "isDraft": False,
        "baseRefName": "main",
        "headRefName": "pr-topic",
        "headRefOid": os.environ["AGCOORD_TEST_HEAD"],
        "isCrossRepository": False,
        "title": "PR #1",
        "headRepositoryOwner": {{"login": "pytest"}},
    }}))
elif args[:2] == ["repo", "view"]:
    print(json.dumps({{"id": "R_1", "nameWithOwner": "org/repo"}}))
elif args[:3] == ["api", "--method", "POST"]:
    print(json.dumps({{
        "sha": "c" * 40,
        "tree": {{"sha": payload["tree"]}},
        "parents": [{{"sha": p}} for p in payload["parents"]],
    }}))
elif args[:2] == ["api", "graphql"]:
    cid = payload["variables"]["input"]["clientMutationId"]
    print(json.dumps({{"data": {{"updateRefs": {{"clientMutationId": cid}}}}}}))
elif args[:1] == ["api"] and "/compare/" in args[1]:
    print(json.dumps({{"merge_base_commit": {{"sha": os.environ["AGCOORD_TEST_HEAD"]}}}}))
else:
    raise SystemExit(1)
""",
            encoding="utf-8",
        )
        gh.chmod(0o755)
        env = _submit_env(tool_dir, {"AGCOORD_TEST_HEAD": head_sha})
        env["PATH"] = f"{gh_bin}{os.pathsep}{env['PATH']}"
        env["PYTHONPATH"] = str(Path(__file__).resolve().parent.parent / "src")

        land_id = client.submit_land(
            "github",
            1,
            ["/bin/sh", "-c", "cat /cache/pip/from-check"],
            checkout=str(clone_b),
            repository="shared-logical-repo",
            label="land gate reuses repo cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=env,
            gate_environment=[],
            local_image=True,
        )
        land_row = wait(client, land_id)
        land_log = _log_text(client, land_id)
        assert land_row["status"] == "passed", land_log
        assert "shared-land-cache\n" in land_log
    finally:
        running.stop()


# ---------------------------------------------------------------------------
# 3. Symlink safety in rootfs, sandbox, and cache store
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_rootfs_cache_symlinks_are_replaced_and_shadowed_safely(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "untouched.txt"
    marker.write_text("safe\n", encoding="utf-8")

    # Case A: image rootfs has /cache as a symlink pointing outside rootfs.
    rootfs = tmp_path / "unit-rootfs"
    rootfs.mkdir()
    (rootfs / "cache").symlink_to(outside)
    image_store._ensure_mount_points(rootfs)
    assert image_store._has_mount_points(rootfs)
    assert not (rootfs / "cache").is_symlink() and (rootfs / "cache").is_dir()
    assert marker.read_text(encoding="utf-8") == "safe\n"

    # sandbox_command itself refuses a symlinked or missing rootfs/cache.
    bad_rootfs = tmp_path / "bad-rootfs"
    bad_rootfs.mkdir()
    (bad_rootfs / "cache").symlink_to(outside)
    cache_dir = tmp_path / "host-cache"
    cache_dir.mkdir(mode=0o700)
    with pytest.raises(image_store.StepFailed, match="not a real directory"):
        local_image.sandbox_command(
            bad_rootfs,
            {"user": "0", "environment": [], "working_directory": "/"},
            workspace=tmp_path,
            scratch=tmp_path,
            declared={},
            command=["/bin/true"],
            cache_mounts={"pip": cache_dir},
        )

    # Case B: unpacked image rootfs has /cache/pip -> ../../outside; bwrap tmpfs shadows it.
    running, client, _state = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(
            tmp_path,
            symlinks=(("cache/pip", "../../outside"),),
        )
        repo = _init_repo(
            tmp_path / "repo",
            overflow_config={"image": "toolchain:symlink", "caches": ["pip"]},
        )
        run_id = client.submit(
            ["/bin/sh", "-c", "echo inside > /cache/pip/entry.txt && cat /cache/pip/entry.txt"],
            checkout=str(repo),
            label="shadow symlinked image cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row = wait(client, run_id)
        log = _log_text(client, run_id)
        assert row["status"] == "passed", log
        assert "inside\n" in log
        assert not (outside / "entry.txt").exists()
        assert marker.read_text(encoding="utf-8") == "safe\n"
    finally:
        running.stop()


# ---------------------------------------------------------------------------
# 4. Size limit, LRU eviction, in-use protection, crash safety, and CLI
# ---------------------------------------------------------------------------


def test_caches_json_strict_validation_and_config_isolation(tmp_path: Path):
    state = tmp_path / "state"
    state.mkdir()
    assert cache_store.load_cache_store_limit(state) == cache_store.DEFAULT_LIMIT
    (state / "caches.json").write_text(json.dumps({"cache_store_limit": 4096}), encoding="utf-8")
    assert cache_store.load_cache_store_limit(state) == 4096

    with pytest.raises(broker_config_module.BrokerConfigError, match="unknown"):
        broker_config_module.parse_broker_config(json.dumps({"cache_store_limit": 1024}))
    (state / "images.json").write_text(json.dumps({"cache_store_limit": 1024}), encoding="utf-8")
    with pytest.raises(CoordinatorError) as img_err:
        image_store.load_image_store_limit(state)
    assert img_err.value.code == "image-config-invalid"

    for raw in (
        json.dumps({"cache_store_limit": None}),
        json.dumps({"cache_store_limit": 0}),
        json.dumps({"cache_store_limit": -1}),
        json.dumps({"cache_store_limit": 2**63}),
        json.dumps({"cache_store_limit": 1.5}),
        json.dumps({"cache_store_limit": "20GiB"}),
        json.dumps({"cache_store_limit": True}),
        json.dumps({"other": 1}),
        "[]",
        "{",
    ):
        (state / "caches.json").write_text(raw, encoding="utf-8")
        with pytest.raises(CoordinatorError) as err:
            cache_store.load_cache_store_limit(state)
        assert err.value.code == "cache-config-invalid", raw
    (state / "caches.json").write_bytes(b"\xff")
    with pytest.raises(CoordinatorError) as err:
        cache_store.load_cache_store_limit(state)
    assert err.value.code == "cache-config-invalid"


def test_cache_store_enforces_lru_eviction_in_use_protection_and_disk_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    state = tmp_path / "state"
    state.mkdir()
    now = [1000.0]
    monkeypatch.setattr(cache_store.time, "time", lambda: now[0])

    store = cache_store.CacheStore(state, limit=150_000, say=lambda _m: None)
    deadline = image_store._Deadline(30.0)

    # Repo A writes 64 KiB, Repo B writes 64 KiB -> total 128 KiB <= 150 KiB (both kept).
    with store.acquire("repo-a", ["pip"], deadline) as mounts:
        (mounts["pip"] / "blob").write_bytes(b"a" * 65_536)
    now[0] = 2000.0
    with store.acquire("repo-b", ["pip"], deadline) as mounts:
        (mounts["pip"] / "blob").write_bytes(b"b" * 65_536)
    assert {(c.repository_id, c.name) for c in store.listed()} == {("repo-a", "pip"), ("repo-b", "pip")}

    # Repo C writes 64 KiB -> post-run enforcement evicts LRU Repo A, keeps Repo B & Repo C.
    now[0] = 3000.0
    with store.acquire("repo-c", ["pip"], deadline) as mounts:
        (mounts["pip"] / "blob").write_bytes(b"c" * 65_536)
    listed = {(c.repository_id, c.name): c for c in store.listed()}
    assert set(listed) == {("repo-b", "pip"), ("repo-c", "pip")}
    assert sum(c.bytes or 0 for c in listed.values()) <= 150_000

    # Single oversized cache (> limit) is evicted on release without wiping healthy caches.
    now[0] = 4000.0
    with store.acquire("repo-d", ["pip"], deadline) as mounts:
        (mounts["pip"] / "huge").write_bytes(b"d" * 200_000)
    listed_after_huge = {(c.repository_id, c.name) for c in store.listed()}
    assert ("repo-d", "pip") not in listed_after_huge
    assert {"repo-b", "repo-c"} == {r for r, _ in listed_after_huge}

    # In-use protection: simulate another live process holding repo-b's cache while repo-c is idle.
    other_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        repo_b_key = cache_store.repository_cache_key("repo-b")
        repo_b_entry = store.root / repo_b_key / "pip"
        start_tok = cache_store._process_start_token(other_proc.pid)
        cache_store._write_use(repo_b_entry, 500.0, [(other_proc.pid, start_tok, "other-lease")])

        # Trying to remove in-use cache fails with cache-in-use.
        with pytest.raises(CoordinatorError) as rm_err:
            store.remove("pip", repository_id="repo-b")
        assert rm_err.value.code == "cache-in-use"

        # Repo E writes 100 KiB -> Repo C (idle, even though newer) is evicted, Repo B (in-use) stays!
        now[0] = 5000.0
        with store.acquire("repo-e", ["pip"], deadline) as mounts:
            (mounts["pip"] / "blob").write_bytes(b"e" * 100_000)
        remaining = {(c.repository_id, c.name): c for c in store.listed()}
        assert ("repo-b", "pip") in remaining
        assert remaining[("repo-b", "pip")].processes == [other_proc.pid]
        assert ("repo-c", "pip") not in remaining

        # If ONLY in-use caches already exceed cache_store_limit, acquire refuses room without deleting them.
        tight_store = cache_store.CacheStore(state, limit=10_000, say=lambda _m: None)
        with pytest.raises(image_store.StepFailed) as room_err:
            with tight_store.acquire("repo-f", ["pip"], deadline):
                pass
        assert room_err.value.step == "room"
        assert (store.root / repo_b_key / "pip" / "data" / "blob").is_file()
    finally:
        other_proc.kill()
        other_proc.wait()

    # Once that process died, its stale lease no longer blocks eviction or removal.
    store.remove("pip", repository_id="repo-b")
    assert ("repo-b", "pip") not in {(c.repository_id, c.name) for c in store.listed()}

    # Disk fullness check (> 89% full) refuses room cleanly when no idle caches remain.
    monkeypatch.setattr(
        image_store.os,
        "statvfs",
        lambda _p: SimpleNamespace(f_frsize=4096, f_blocks=1000, f_bfree=100, f_bavail=100),
    )
    with pytest.raises(image_store.StepFailed) as disk_err:
        with store.acquire("repo-g", ["pip"], deadline):
            pass
    assert disk_err.value.step == "room"
    assert "89%" in disk_err.value.detail


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_local_image_end_to_end_cache_eviction_and_agc_cache_cli(tmp_path: Path):
    running, client, state = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo_a = _init_repo(
            tmp_path / "repo-a",
            overflow_config={"image": "toolchain:test", "caches": ["pip"]},
        )
        repo_b = _init_repo(
            tmp_path / "repo-b",
            overflow_config={"image": "toolchain:test", "caches": ["pip"]},
        )

        # Empty store CLI check.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            assert cli.main(["--state-dir", str(state), "cache", "list"]) == 0
        assert "no named caches" in out.getvalue()

        # Limit allows one 64 KiB cache but not two simultaneously.
        (state / "caches.json").write_text(
            json.dumps({"cache_store_limit": 100_000}),
            encoding="utf-8",
        )
        run_a = client.submit(
            ["/bin/sh", "-c", "dd if=/dev/zero of=/cache/pip/data.bin bs=65536 count=1 2>/dev/null"],
            checkout=str(repo_a),
            label="repo a fills 64k cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        assert wait(client, run_a)["status"] == "passed"

        run_b = client.submit(
            ["/bin/sh", "-c", "dd if=/dev/zero of=/cache/pip/data.bin bs=65536 count=1 2>/dev/null"],
            checkout=str(repo_b),
            label="repo b evicts repo a cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        assert wait(client, run_b)["status"] == "passed"

        # CLI list --json shows only repo B's cache remaining under limit.
        json_out = io.StringIO()
        with contextlib.redirect_stdout(json_out):
            assert cli.main(["--state-dir", str(state), "--json", "cache", "list"]) == 0
        entries = json.loads(json_out.getvalue())["caches"]
        assert len(entries) == 1
        assert entries[0]["name"] == "pip"
        assert entries[0]["repository_id"] == discover_repository(repo_b).repository_id
        assert entries[0]["bytes"] <= 100_000

        # CLI list human output & remove --repo prefix.
        human_out = io.StringIO()
        with contextlib.redirect_stdout(human_out):
            assert cli.main(["--state-dir", str(state), "cache", "list"]) == 0
        assert "pip" in human_out.getvalue()

        rm_out = io.StringIO()
        with contextlib.redirect_stdout(rm_out):
            assert (
                cli.main(
                    [
                        "--state-dir",
                        str(state),
                        "--json",
                        "cache",
                        "remove",
                        "pip",
                        "--repo",
                        entries[0]["repo_key"][:12],
                    ]
                )
                == 0
            )
        assert json.loads(rm_out.getvalue())["removed"] is True

        # Removing nonexistent cache fails with cache-unknown.
        err_out = io.StringIO()
        with contextlib.redirect_stderr(err_out):
            rc = cli.main(
                [
                    "--state-dir",
                    str(state),
                    "--json",
                    "cache",
                    "remove",
                    "pip",
                    "--checkout",
                    str(repo_a),
                ]
            )
        assert rc == 2
        assert json.loads(err_out.getvalue())["code"] == "cache-unknown"
    finally:
        running.stop()


# ---------------------------------------------------------------------------
# 5. Overflow pool portability (build context + real non-root Docker check)
# ---------------------------------------------------------------------------


def test_write_build_context_creates_empty_writable_caches_preserving_non_cached_dockerfile(
    tmp_path: Path,
):
    repo_no_cache = _init_repo(
        tmp_path / "no-cache",
        overflow_config={"image": "test/toolchain:1"},
    )
    buf_plain = io.BytesIO()
    overflow_image.write_build_context(repo_no_cache, "test/toolchain:1", buf_plain)
    buf_plain.seek(0)
    with tarfile.open(fileobj=buf_plain) as arc:
        assert (
            arc.extractfile("Dockerfile").read().decode()
            == "FROM test/toolchain:1\nCOPY workspace /workspace\nWORKDIR /workspace\n"
        )
        assert "cache" not in set(arc.getnames())

    repo_cached = _init_repo(
        tmp_path / "cached",
        overflow_config={"image": "test/toolchain:1", "caches": ["pip", "cargo"]},
    )
    buf_cached = io.BytesIO()
    overflow_image.write_build_context(repo_cached, "test/toolchain:1", buf_cached)
    buf_cached.seek(0)
    with tarfile.open(fileobj=buf_cached) as arc:
        dockerfile = arc.extractfile("Dockerfile").read().decode()
        assert dockerfile == (
            "FROM test/toolchain:1\n"
            "COPY workspace /workspace\n"
            "COPY cache /cache\n"
            "WORKDIR /workspace\n"
        )
        members = {m.name: m for m in arc.getmembers()}
        assert members["cache"].isdir()
        assert members["cache"].mode == 0o755
        for name in ("cache/cargo", "cache/pip"):
            assert members[name].isdir()
            assert members[name].mode == 0o777


def test_overflow_container_with_non_root_user_has_empty_writable_caches(tmp_path: Path):
    docker_bin = shutil.which("docker")
    busybox = shutil.which("busybox")
    if not docker_bin or not busybox:
        pytest.skip("docker and busybox required")
    if subprocess.run([docker_bin, "info"], capture_output=True, check=False).returncode != 0:
        pytest.skip("docker daemon not accessible")

    repo = _init_repo(
        tmp_path / "repo",
        overflow_config={"image": "unused", "caches": ["pip", "cargo"]},
    )
    toolchain_tag = f"agcoord-cache-test-base-{os.getpid()}"
    job_tag = f"agcoord-cache-test-job-{os.getpid()}"

    base_buf = io.BytesIO()
    with tarfile.open(fileobj=base_buf, mode="w") as arc:
        df = b"FROM scratch\nADD rootfs.tar /\nUSER 2000:2000\n"
        info = tarfile.TarInfo("Dockerfile")
        info.size = len(df)
        info.mode = 0o644
        arc.addfile(info, io.BytesIO(df))
        rootfs_tar = tmp_path / "base-rootfs.tar"
        _build_minimal_rootfs_tar(rootfs_tar, uid=2000, gid=2000, user_name="runner")
        info_r = tarfile.TarInfo("rootfs.tar")
        info_r.size = rootfs_tar.stat().st_size
        info_r.mode = 0o644
        arc.addfile(info_r, io.BytesIO(rootfs_tar.read_bytes()))

    subprocess.run(
        [docker_bin, "build", "-q", "-t", toolchain_tag, "-"],
        input=base_buf.getvalue(),
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        ctx_buf = io.BytesIO()
        overflow_image.write_build_context(repo, toolchain_tag, ctx_buf)
        subprocess.run(
            [docker_bin, "build", "-q", "-t", job_tag, "-"],
            input=ctx_buf.getvalue(),
            check=True,
            stdout=subprocess.DEVNULL,
        )
        completed = subprocess.run(
            [
                docker_bin,
                "run",
                "--rm",
                "--network=none",
                "--security-opt=no-new-privileges",
                job_tag,
                "/bin/sh",
                "-c",
                "id -u && "
                "test -z \"$(ls -A /cache/pip)\" && test -z \"$(ls -A /cache/cargo)\" && "
                "touch /cache/pip/ok /cache/cargo/ok && "
                "(touch /cache/escape 2>/dev/null && echo CACHE_RW || echo CACHE_RO)",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        assert completed.stdout.splitlines() == ["2000", "CACHE_RO"]
    finally:
        subprocess.run([docker_bin, "rmi", "-f", job_tag, toolchain_tag], capture_output=True, check=False)


def test_ssh_and_gcp_executors_carry_declared_caches_into_job_build_context(tmp_path: Path):
    from agcoord import overflow_gcp, overflow_ssh

    repo = _init_repo(
        tmp_path / "repo",
        overflow_config={"image": "example/toolchain:1", "caches": ["pip", "cargo"]},
    )
    config = overflow_image.load_repository_config(repo)

    ssh_bin = tmp_path / "ssh-bin"
    ssh_bin.mkdir()
    ssh_tar = tmp_path / "ssh-context.tar"
    ssh_exec = ssh_bin / "ssh"
    ssh_exec.write_text(
        f"#!{sys.executable}\nimport pathlib, sys\n"
        f"pathlib.Path({str(ssh_tar)!r}).write_bytes(sys.stdin.buffer.read())\n",
        encoding="utf-8",
    )
    ssh_exec.chmod(0o755)
    old_path = os.environ.get("PATH", "")
    os.environ["PATH"] = f"{ssh_bin}{os.pathsep}{old_path}"
    try:
        executor = overflow_ssh.SshExecutor(
            destination="builder@dest",
            ssh_options=[],
            local_tool="docker",
            remote_tool="docker",
            passed_environment=[],
        )
        executor.build_run_image(repo, "example/toolchain:1", "agcoord-run:test", caches=config.caches)
    finally:
        os.environ["PATH"] = old_path

    with tarfile.open(ssh_tar) as arc:
        assert "COPY cache /cache\n" in arc.extractfile("Dockerfile").read().decode()
        assert {"cache", "cache/cargo", "cache/pip"} <= set(arc.getnames())

    gcp_bin = tmp_path / "gcp-bin"
    gcp_bin.mkdir()
    gcp_tar = tmp_path / "gcp-context.tar"
    fake_docker = gcp_bin / "docker"
    fake_docker.write_text(
        f"#!{sys.executable}\nimport json, pathlib, sys\n"
        "args = sys.argv[1:]\n"
        "if args[0] == 'build' and args[-1] == '-':\n"
        f"    pathlib.Path({str(gcp_tar)!r}).write_bytes(sys.stdin.buffer.read())\n"
        "elif args[:2] == ['image', 'inspect']:\n"
        "    print(json.dumps(['us-central1-docker.pkg.dev/p/r/run:att@sha256:' + 'a'*64]))\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    fake_gcloud = gcp_bin / "gcloud"
    fake_gcloud.write_text(
        f"#!{sys.executable}\nimport sys\n"
        "if sys.argv[1:3] == ['auth', 'print-access-token']: print('tok')\n",
        encoding="utf-8",
    )
    fake_gcloud.chmod(0o755)
    os.environ["PATH"] = f"{gcp_bin}{os.pathsep}{old_path}"
    try:
        gcloud = overflow_gcp.Gcloud("proj")
        registry = overflow_gcp.Registry("us-central1-docker.pkg.dev/proj/repo", str(fake_docker), gcloud)
        from agcoord.overflow_local_images import LocalImages

        images = LocalImages(
            str(fake_docker),
            tmp_path / "local-images",
            pool="gcp",
            repositories=registry.local_repositories(),
            build_cache_limit=1024**3,
            say=lambda _m: None,
        )
        cleanup: list[list[str]] = []
        overflow_gcp.publish_job_image(
            registry, repo, config, "example/toolchain:1", "att", cleanup, images
        )
    finally:
        os.environ["PATH"] = old_path

    with tarfile.open(gcp_tar) as arc:
        assert "COPY cache /cache\n" in arc.extractfile("Dockerfile").read().decode()
        assert {"cache", "cache/cargo", "cache/pip"} <= set(arc.getnames())


# ---------------------------------------------------------------------------
# 6. Regression coverage for chmod-000 isolation, cold-start races, and live scans
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _bwrap_available(), reason="bubblewrap user namespaces unavailable")
def test_unreadable_cache_dirs_release_lease_and_do_not_block_other_repositories(tmp_path: Path):
    running, client, state = _start_scratch_broker(tmp_path)
    try:
        tool_dir = _make_fake_docker(tmp_path)
        repo_a = _init_repo(
            tmp_path / "repo-a",
            overflow_config={"image": "toolchain:test", "caches": ["pip"]},
        )
        repo_b = _init_repo(
            tmp_path / "repo-b",
            overflow_config={"image": "toolchain:test", "caches": ["pip"]},
        )

        # 1. Job leaves a 000 subdirectory inside /cache/pip AND chmod 000 on /cache/pip itself.
        bad_sub = client.submit(
            [
                "/bin/sh",
                "-c",
                "mkdir -p /cache/pip/locked && echo secret > /cache/pip/locked/file && "
                "chmod 000 /cache/pip/locked && chmod 000 /cache/pip",
            ],
            checkout=str(repo_a),
            label="repo a chmod 000 cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        assert wait(client, bad_sub)["status"] == "passed"

        # Lease must be released immediately and recorded bytes populated.
        store = cache_store.CacheStore(state, limit=None, say=lambda _m: None)
        entries = store.listed()
        assert len(entries) == 1
        assert entries[0].processes == []
        assert (entries[0].bytes or 0) > 0

        # 2. An unrelated repository AND repo A itself must both run cleanly afterwards.
        ok_b = client.submit(
            ["/bin/sh", "-c", "echo ok-b > /cache/pip/b.txt"],
            checkout=str(repo_b),
            label="repo b unaffected by repo a chmod 000",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        assert wait(client, ok_b)["status"] == "passed"

        ok_a = client.submit(
            ["/bin/sh", "-c", "cat /cache/pip/locked/file"],
            checkout=str(repo_a),
            label="repo a recovers restored cache",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        row_a = wait(client, ok_a)
        assert row_a["status"] == "passed"
        assert _log_text(client, ok_a).strip() == "secret"

        # 3. A live in-use cache with chmod 000 subdir also never DoSes another repository.
        started = repo_a / "live-locked-ready"
        release = repo_a / "live-locked-go"
        live_a = client.submit(
            [
                "/bin/sh",
                "-c",
                "mkdir -p /cache/pip/live000 && echo x > /cache/pip/live000/f && "
                "chmod 000 /cache/pip/live000 && touch /workspace/live-locked-ready && "
                "while [ ! -e /workspace/live-locked-go ]; do sleep 0.02; done",
            ],
            checkout=str(repo_a),
            label="repo a live chmod 000",
            resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
            environment=_submit_env(tool_dir),
            local_image=True,
        )
        wait_for(started.exists, "live chmod-000 job did not start")
        try:
            ok_b2 = client.submit(
                ["/bin/sh", "-c", "echo ok-b2 > /cache/pip/b2.txt"],
                checkout=str(repo_b),
                label="repo b runs while repo a holds chmod 000",
                resources={"cpu": 1, "disk": 8 * 1024 * 1024, "disk_inodes": 256},
                environment=_submit_env(tool_dir),
                local_image=True,
            )
            assert wait(client, ok_b2)["status"] == "passed"
        finally:
            release.touch()
            assert wait(client, live_a)["status"] == "passed"

        # 4. Removal cleanly deletes the previously chmod-000 cache.
        assert (
            cli.main(["--state-dir", str(state), "cache", "remove", "pip", "--checkout", str(repo_a)])
            == 0
        )
    finally:
        running.stop()


def test_cold_start_concurrent_acquire_does_not_race_on_caches_dir(tmp_path: Path):
    import threading

    state = tmp_path / "cold-state"
    workers = 8
    barrier = threading.Barrier(workers)
    errors: list[BaseException] = []

    def worker(idx: int) -> None:
        try:
            store = cache_store.CacheStore(state, limit=1024**3, say=lambda _m: None)
            barrier.wait(timeout=10.0)
            with store.acquire(f"repo-{idx}", ["pip"], image_store._Deadline(30.0)) as mounts:
                (mounts["pip"] / "item").write_text(f"ok-{idx}\n", encoding="utf-8")
        except BaseException as exc:  # pragma: no cover - collected for assertion
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30.0)
        assert not t.is_alive()
    assert errors == []


def test_live_cache_scan_handles_concurrent_mutation_and_hardlink_growth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    state = tmp_path / "state"
    store = cache_store.CacheStore(state, limit=1024**3, say=lambda _m: None)
    deadline = image_store._Deadline(30.0)

    with store.acquire("live-repo", ["pip"], deadline) as mounts:
        sub = mounts["pip"] / "sub"
        sub.mkdir()
        target = mounts["pip"] / "base.bin"
        target.write_bytes(b"x" * 4096)
        link = mounts["pip"] / "link.bin"
        os.link(target, link)

        entry_path = store.root / cache_store.repository_cache_key("live-repo") / "pip"
        real_scandir = cache_store.os.scandir
        calls = {"count": 0}

        def mutating_scandir(path):
            calls["count"] += 1
            if calls["count"] <= cache_store._LIVE_SCAN_ATTEMPTS + 1 and str(path) == str(sub):
                raise NotADirectoryError("converted to file mid-scan")
            return real_scandir(path)

        with monkeypatch.context() as mp:
            mp.setattr(cache_store.os, "scandir", mutating_scandir)
            with store._locked("store", deadline):
                sizes, idle = store._measure_all()
            assert len(sizes) == 1
            assert idle == set()
            assert next(iter(sizes.values())) >= 4096

        # Also directly exercise scan(strict=False) when a hard-linked inode grows between
        # two sightings inside the same live scan.
        base_blocks = target.stat().st_blocks
        grown_blocks = base_blocks + 8
        dir_blocks = sub.stat().st_blocks

        class _ProxyEntry:
            def __init__(self, inner, override_blocks=None):
                self._inner = inner
                self._override_blocks = override_blocks

            @property
            def name(self):
                return self._inner.name

            @property
            def path(self):
                return self._inner.path

            def is_dir(self, *, follow_symlinks=True):
                return self._inner.is_dir(follow_symlinks=follow_symlinks)

            def stat(self, *, follow_symlinks=True):
                res = self._inner.stat(follow_symlinks=follow_symlinks)
                if self._override_blocks is None:
                    return res
                return SimpleNamespace(
                    st_mode=res.st_mode,
                    st_dev=res.st_dev,
                    st_ino=res.st_ino,
                    st_blocks=self._override_blocks,
                )

        @contextlib.contextmanager
        def growing_scandir(path):
            with real_scandir(path) as scan:
                entries = sorted(list(scan), key=lambda e: e.name)
            wrapped = []
            for entry in entries:
                extra = grown_blocks if entry.name == "link.bin" else None
                wrapped.append(_ProxyEntry(entry, extra))
            yield iter(wrapped)

        with monkeypatch.context() as mp:
            mp.setattr(
                cache_store,
                "_allocations",
                lambda _e: iter([(_ for _ in ()).throw(cache_store._ScanChanged("live"))]),
            )
            mp.setattr(cache_store.os, "scandir", growing_scandir)
            measured = cache_store._entry_size(entry_path, allow_live_mutation=True)
            assert measured == (dir_blocks + grown_blocks) * 512


def test_wide_and_nested_unreadable_caches_stay_within_rlimit_nofile(tmp_path: Path):
    """Ensure 1,200+ sibling subdirectories never trigger EMFILE during release, measurement, or eviction."""
    state = tmp_path / "state"
    store = cache_store.CacheStore(state, limit=1024**3, say=lambda _m: None)
    deadline = image_store._Deadline(30.0)

    # 1. Create > 1,024 wide sibling directories (plus nested chmod-000 dirs) in a single cache.
    sibling_count = 1250
    with store.acquire("wide-repo", ["pip"], deadline) as mounts:
        root = mounts["pip"]
        for i in range(sibling_count):
            sub = root / f"sub-{i:04d}"
            sub.mkdir()
            if i % 250 == 0:
                (sub / "data.bin").write_bytes(b"w" * 4096)
                os.chmod(sub, 0o000)
        nested = root / "deep"
        cur = nested
        for depth in range(10):
            cur = cur / f"lvl-{depth}"
            cur.mkdir(parents=True)
            if depth in (3, 9):
                (cur / "leaf.bin").write_bytes(b"d" * 2048)
        os.chmod(nested / "lvl-0" / "lvl-1" / "lvl-2" / "lvl-3", 0o000)

    # 2. Lease released, permissions restored, entry measurable & another repo acquires without EMFILE.
    entries = store.listed()
    assert len(entries) == 1
    assert entries[0].processes == []
    assert (entries[0].bytes or 0) > 0
    with store.acquire("other-repo", ["pip"], deadline) as mounts:
        (mounts["pip"] / "ok.txt").write_text("ok\n", encoding="utf-8")

    # 3. Removal cleanly deletes the 1,250+ subdir tree.
    removed = store.remove("pip", repository_id="wide-repo")
    assert removed.name == "pip"

    # 4. Also prove O(1) open descriptors in a fresh child process capped at RLIMIT_NOFILE=64.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    cap = min(64, soft if soft > 0 else 64)
    script = f"""
import os, resource, tempfile
from pathlib import Path
from agcoord import cache_store, image_store

soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, ({cap}, hard))
with tempfile.TemporaryDirectory() as tmp:
    state = Path(tmp) / "state"
    store = cache_store.CacheStore(state, limit=1024**3, say=lambda _m: None)
    deadline = image_store._Deadline(30.0)
    with store.acquire("capped-repo", ["pip"], deadline) as mounts:
        for i in range(200):
            sub = mounts["pip"] / f"dir-{{i:03d}}"
            sub.mkdir()
            if i % 20 == 0:
                (sub / "f").write_bytes(b"z" * 4096)
                os.chmod(sub, 0o000)
    with store.acquire("peer-repo", ["pip"], deadline) as mounts:
        (mounts["pip"] / "p").write_text("ok\\n", encoding="utf-8")
    tiny = cache_store.CacheStore(state, limit=1, say=lambda _m: None)
    with tiny._locked("store", deadline):
        tiny._enforce_post_run_limit()
    assert store.listed() == []
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr!r}\nstdout={proc.stdout!r}"


