"""Run one local job inside the repository's unpacked toolchain image with Bubblewrap.

The broker wraps local-image jobs as::

    <python> -m agcoord.local_image --run-id ID --state-dir PATH --checkout PATH -- COMMAND...

This executor reuses :class:`agcoord.image_store.ImageStore` so the image is built or
fetched, checked, unpacked once per content ID, and marked in-use for the job's lifetime
(this process stays alive as the thin supervisor of ``bwrap`` with ``--die-with-parent``
and forwards termination signals, keeping the PID/start-token recorded in ``use.json``
alive until the sandboxed job exits).  ``bwrap --json-status-fd`` proves whether Bubblewrap
finished sandbox setup and started the command; any failure to prepare or enter retries up
to three times within 15 minutes, reports ``unavailable`` to the broker, prints one
``AGCoord: incident:`` line naming the failing step, and exits 125 without ever running
the command natively.
"""

from __future__ import annotations

import argparse
from collections import deque
import contextlib
import json
import os
from pathlib import Path, PurePosixPath
import select
import signal
import stat
import subprocess
import sys
import time
from typing import Callable, Mapping, Sequence

from .cache_store import CacheStore, load_cache_store_limit
from .image_store import (
    ATTEMPTS,
    RETRY_PAUSE,
    TIME_LIMIT,
    ImageStore,
    StepFailed,
    _Deadline,
    _step,
    load_image_store_limit,
)
from .overflow_gcp_key import CREDENTIALS_ENV
from .overflow_image import (
    CACHE_DIR,
    WORKSPACE,
    load_repository_config,
    repository_root,
    validate_cache_names,
)
from .queue import (
    BATCH_ATTRIBUTION_FILE_ENV,
    CoordinatorClient,
    CoordinatorError,
    discover_repository,
)

IMAGE_ENTRY = "/usr/libexec/agcoord/agcoord-image"
IMAGE_BWRAP_ENTRY = "/usr/libexec/agcoord/agcoord-image-bwrap"
BWRAP = "/usr/bin/bwrap"
DEFAULT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
#: Variables decided by the image or the sandbox, never overridden by the submitter.
IMAGE_OWNED = frozenset({"PATH", "HOME", "TMPDIR", "TMP", "TEMP"})
#: Read-only directory inside the sandbox for the files AGCoord itself provides to a job.
RUNTIME_DIR = "/run/agcoord"
#: Where a multi-PR land gate writes its optional failure attribution, on every host.
BATCH_ATTRIBUTION_MOUNT = f"{RUNTIME_DIR}/batch-attribution.json"
#: Where a job finds the workstation's result-cache client key, whatever its path on the host.
RESULT_CACHE_CREDENTIALS = f"{RUNTIME_DIR}/result-cache-client.json"
EXIT_UNAVAILABLE = 125
_MAX_SYMLINK_HOPS = 40
_EXCLUDED_WRITABLE_HOME_PREFIXES = (
    WORKSPACE,
    "/tmp",
    "/var/tmp",
    CACHE_DIR,
    "/dev",
    "/proc",
    "/sys",
)


def _resolve_in_rootfs(root: Path, relpath: str) -> tuple[Path | None, os.stat_result | None]:
    """Resolve ``relpath`` strictly inside ``root`` (chroot-style symlink confinement)."""
    root_resolved = root.resolve()
    current = root_resolved
    pending: deque[str] = deque(
        part for part in PurePosixPath(relpath).parts if part not in ("", "/", ".")
    )
    hops = 0
    while pending:
        part = pending.popleft()
        if part == "..":
            if current != root_resolved:
                current = current.parent
            continue
        candidate = current / part
        try:
            details = os.lstat(candidate)
        except (FileNotFoundError, NotADirectoryError):
            return None, None
        if stat.S_ISLNK(details.st_mode):
            hops += 1
            if hops > _MAX_SYMLINK_HOPS:
                raise StepFailed("enter", f"too many symlinks resolving /{relpath}")
            target = os.readlink(candidate)
            target_parts = [
                piece for piece in PurePosixPath(target).parts if piece not in ("", "/", ".")
            ]
            if target.startswith("/"):
                current = root_resolved
            for piece in reversed(target_parts):
                pending.appendleft(piece)
            continue
        current = candidate
    try:
        return current, os.lstat(current)
    except OSError:
        return None, None


def _read_rootfs_file(root: Path, relpath: str) -> str | None:
    """Read a regular file inside ``root``, resolving all symlinks strictly confined to ``root``."""
    resolved, details = _resolve_in_rootfs(root, relpath)
    if resolved is None or details is None or resolved == root.resolve():
        return None
    if not stat.S_ISREG(details.st_mode):
        return None
    try:
        fd = os.open(resolved, os.O_RDONLY | os.O_NOFOLLOW)
    except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
        return None
    try:
        fdetails = os.fstat(fd)
        if not stat.S_ISREG(fdetails.st_mode):
            return None
        with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as handle:
            fd = -1
            return handle.read()
    finally:
        if fd >= 0:
            os.close(fd)


def _normalize_sandbox_path(raw: str, chdir: str) -> str:
    """Normalize a path inside the sandbox relative to ``chdir``."""
    base = PurePosixPath(chdir) if not raw.startswith("/") else PurePosixPath("/")
    parts: list[str] = []
    for piece in (base / raw).parts:
        if piece in ("", "/", "."):
            continue
        if piece == "..":
            if parts:
                parts.pop()
        else:
            parts.append(piece)
    return "/" + "/".join(parts)


def _stat_sandbox_path(
    rootfs: Path,
    workspace: Path,
    scratch: Path,
    sandbox_path: str,
    *,
    cache_mounts: Mapping[str, Path] | None = None,
) -> os.stat_result | None:
    """Stat a normalized sandbox path across ``/workspace``, ``/tmp``, ``/cache``, and ``rootfs``."""
    if sandbox_path == WORKSPACE or sandbox_path.startswith(f"{WORKSPACE}/"):
        rel = sandbox_path[len(WORKSPACE) :].lstrip("/")
        if rel == ".git" or rel.startswith(".git/"):
            return None
        _, details = _resolve_in_rootfs(workspace, rel)
        return details
    if sandbox_path == "/tmp" or sandbox_path.startswith("/tmp/"):
        rel = sandbox_path[len("/tmp") :].lstrip("/")
        _, details = _resolve_in_rootfs(scratch, rel)
        return details
    if cache_mounts and (sandbox_path == CACHE_DIR or sandbox_path.startswith(f"{CACHE_DIR}/")):
        if sandbox_path == CACHE_DIR:
            try:
                return os.lstat(rootfs / "cache")
            except OSError:
                return None
        rel = sandbox_path[len(CACHE_DIR) :].lstrip("/")
        cache_name, _, subpath = rel.partition("/")
        host_cache = cache_mounts.get(cache_name)
        if host_cache is None:
            return None
        _, details = _resolve_in_rootfs(host_cache, subpath)
        return details
    _, details = _resolve_in_rootfs(rootfs, sandbox_path.lstrip("/"))
    return details


def _check_sandbox_command(
    rootfs: Path,
    workspace: Path,
    scratch: Path,
    *,
    chdir: str,
    path_env: str,
    program: str,
    cache_mounts: Mapping[str, Path] | None = None,
    has_nested_bwrap: bool = False,
) -> tuple[int | None, str | None]:
    """Check whether ``program`` exists and is executable in the sandbox view.

    Returns ``(None, None)`` when executable (or when ``chdir`` itself is missing so
    ``bwrap --chdir`` handles it as an ``enter`` failure), ``(127, detail)`` when not
    found, or ``(126, detail)`` when found but not executable.
    """
    chdir_norm = _normalize_sandbox_path(chdir, "/")
    chdir_stat = _stat_sandbox_path(
        rootfs, workspace, scratch, chdir_norm, cache_mounts=cache_mounts
    )
    if chdir_stat is None or not stat.S_ISDIR(chdir_stat.st_mode):
        return None, None
    if "/" in program:
        target = _normalize_sandbox_path(program, chdir_norm)
        if has_nested_bwrap and target in {"/usr/bin/bwrap", "/bin/bwrap"}:
            return None, None
        details = _stat_sandbox_path(
            rootfs, workspace, scratch, target, cache_mounts=cache_mounts
        )
        if details is None:
            return 127, f"{program}: command not found in image"
        if not stat.S_ISREG(details.st_mode) or (details.st_mode & 0o111) == 0:
            return 126, f"{program}: permission denied (not executable in image)"
        return None, None
    saw_not_exec = False
    for entry in path_env.split(":"):
        directory = entry or chdir_norm
        candidate = _normalize_sandbox_path(f"{directory}/{program}", chdir_norm)
        if has_nested_bwrap and candidate in {"/usr/bin/bwrap", "/bin/bwrap"}:
            return None, None
        details = _stat_sandbox_path(
            rootfs, workspace, scratch, candidate, cache_mounts=cache_mounts
        )
        if details is None:
            continue
        if stat.S_ISREG(details.st_mode) and (details.st_mode & 0o111) != 0:
            return None, None
        saw_not_exec = True
    if saw_not_exec:
        return 126, f"{program}: permission denied (not executable in image)"
    return 127, f"{program}: command not found on image PATH"


def image_user(root: Path, user: str) -> tuple[int, int, str]:
    """Resolve the image's ``USER`` to ``(uid, gid, home)`` strictly inside ``root``."""
    name, _, group = user.partition(":")
    name = name or "0"
    uid = int(name) if name.isdigit() else None
    gid, home = 0, "/"
    passwd_text = _read_rootfs_file(root, "etc/passwd")
    if passwd_text is not None:
        for line in passwd_text.splitlines():
            fields = line.split(":")
            if len(fields) >= 7 and (fields[0] == name or fields[2] == name):
                try:
                    uid, gid = int(fields[2]), int(fields[3])
                except ValueError as exc:
                    raise StepFailed("enter", f"malformed /etc/passwd entry for {name}: {exc}") from exc
                if uid < 0 or gid < 0:
                    raise StepFailed("enter", f"negative uid/gid in /etc/passwd for {name}")
                home = fields[5] or "/"
                break
    if uid is None:
        raise StepFailed("enter", f"the image has no user {name}")
    if group.isdigit():
        gid = int(group)
    elif group:
        group_text = _read_rootfs_file(root, "etc/group") or ""
        for line in group_text.splitlines():
            fields = line.split(":")
            if len(fields) >= 3 and fields[0] == group:
                try:
                    parsed_gid = int(fields[2])
                except ValueError as exc:
                    raise StepFailed("enter", f"malformed /etc/group entry for {group}: {exc}") from exc
                if parsed_gid < 0:
                    raise StepFailed("enter", f"negative gid in /etc/group for {group}")
                return uid, parsed_gid, home
        raise StepFailed("enter", f"the image has no group {group}")
    return uid, gid, home


def _validate_cache_dir_mounts(
    rootfs: Path,
    cache_mounts: Mapping[str, Path] | None,
) -> dict[str, Path]:
    if not cache_mounts:
        return {}
    cache_names = validate_cache_names(list(cache_mounts), subject="sandbox caches")
    cache_root = rootfs / "cache"
    try:
        cache_root_stat = os.lstat(cache_root)
    except OSError as exc:
        raise StepFailed("enter", f"image rootfs {CACHE_DIR} is missing: {exc}") from exc
    if stat.S_ISLNK(cache_root_stat.st_mode) or not stat.S_ISDIR(cache_root_stat.st_mode):
        raise StepFailed("enter", f"image rootfs {CACHE_DIR} is not a real directory")
    validated: dict[str, Path] = {}
    for cache_name in sorted(cache_names):
        host_cache = cache_mounts[cache_name]
        try:
            host_stat = os.lstat(host_cache)
        except OSError as exc:
            raise StepFailed("enter", f"cache directory {host_cache} is missing: {exc}") from exc
        if stat.S_ISLNK(host_stat.st_mode) or not stat.S_ISDIR(host_stat.st_mode):
            raise StepFailed("enter", f"cache directory {host_cache} is not a real directory")
        validated[cache_name] = host_cache
    return validated


def _validate_result_cache_credentials(key: Path | None) -> Path | None:
    """Return the host key file to mount, or None when there is none to mount.

    The broker names the key the client resolved for jobs on this machine.  A key removed
    since then is left out, as on a workstation that never had one.  Anything other than a
    regular file, a symlink included, is refused: the sandbox receives one file, never a
    path that leads elsewhere.
    """
    if key is None:
        return None
    if not key.is_absolute():
        raise StepFailed("enter", f"result-cache credentials {key} is not an absolute path")
    try:
        details = os.lstat(key)
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as exc:
        raise StepFailed("enter", f"cannot inspect result-cache credentials {key}: {exc}") from exc
    if not stat.S_ISREG(details.st_mode):
        raise StepFailed(
            "enter", f"result-cache credentials {key} is not a regular file (symlinks are refused)"
        )
    return key


def _validate_batch_attribution_file(path: Path, *writable: Path) -> Path:
    """Return the land worker's attribution file, which no ``writable`` mount may contain."""
    try:
        details = os.lstat(path)
    except OSError as exc:
        raise StepFailed("enter", f"batch attribution file {path} is missing: {exc}") from exc
    if not stat.S_ISREG(details.st_mode):
        raise StepFailed("enter", f"batch attribution file {path} is not a regular file")
    # Through such a mount the job could replace the file that the land worker reads.
    resolved = path.resolve()
    for mount in writable:
        if resolved.is_relative_to(mount.resolve()):
            raise StepFailed("enter", f"batch attribution file {path} is inside writable {mount}")
    return path


def _runtime_dir_arguments(
    rootfs: Path,
    files: Mapping[str, Path],
    read_only_files: Mapping[str, Path] | None = None,
) -> list[str]:
    """Build the Bubblewrap arguments that mount host files in a read-only ``RUNTIME_DIR``.

    ``files`` are writable in place and ``read_only_files`` are not; the job can remove,
    rename, or replace none of them, or add another.  The image itself is bound read-only and
    has no such directory, so a private read-only ``/run`` that shows the image's own entries
    holds it.
    """
    try:
        run_stat = os.lstat(rootfs / "run")
    except OSError as exc:
        raise StepFailed("enter", f"image rootfs /run is missing: {exc}") from exc
    if not stat.S_ISDIR(run_stat.st_mode):
        raise StepFailed("enter", "image rootfs /run is not a real directory")
    arguments = ["--tmpfs", "/run"]
    for entry in sorted((rootfs / "run").iterdir()):
        target = f"/run/{entry.name}"
        if target == RUNTIME_DIR:
            continue
        if entry.is_symlink():
            arguments.extend(["--symlink", os.readlink(entry), target])
        else:
            arguments.extend(["--ro-bind", str(entry), target])
    arguments.extend(["--tmpfs", RUNTIME_DIR])
    for target, host_file in files.items():
        arguments.extend(["--bind", str(host_file), target])
    for target, host_file in (read_only_files or {}).items():
        arguments.extend(["--ro-bind", str(host_file), target])
    return [*arguments, "--remount-ro", RUNTIME_DIR, "--remount-ro", "/run"]


def _sandbox_environment_and_chdir(
    rootfs: Path,
    record: Mapping[str, object],
    declared: Mapping[str, str],
    *,
    result_cache_credentials: Path | None = None,
    batch_attribution: bool = False,
) -> tuple[int, int, dict[str, str], str]:
    uid, gid, home = image_user(rootfs, str(record.get("user") or ""))
    environment: dict[str, str] = {"PATH": DEFAULT_PATH, "HOME": home}
    raw_env = record.get("environment")
    if isinstance(raw_env, Sequence) and not isinstance(raw_env, (str, bytes)):
        for item in raw_env:
            key, sep, value = str(item).partition("=")
            if sep and key:
                environment[key] = value
    for key, value in declared.items():
        if key not in IMAGE_OWNED:
            environment[key] = value
    # Never expose broker control variables inside the image.
    for key in [name for name in environment if name.startswith(("AGCOORD_", "_AGCOORD_"))]:
        environment.pop(key, None)
    if batch_attribution:
        environment[BATCH_ATTRIBUTION_FILE_ENV] = BATCH_ATTRIBUTION_MOUNT
    environment["TMPDIR"] = "/tmp"
    environment["TMP"] = "/tmp"
    environment["TEMP"] = "/tmp"
    if result_cache_credentials is not None:
        # The key is mounted at one fixed path, so the job never learns its host path.
        environment[CREDENTIALS_ENV] = RESULT_CACHE_CREDENTIALS
    raw_workdir = str(record.get("working_directory") or "").strip()
    chdir = WORKSPACE if raw_workdir in ("", "/") else raw_workdir
    return uid, gid, environment, chdir


def _writable_home_rel_path(raw_home: str | None) -> str | None:
    """Return normalized rootfs-relative ``$HOME`` when eligible for a writable mount."""
    if raw_home is None or not raw_home.startswith("/") or "\0" in raw_home:
        return None
    if any(seg in (".", "..") for seg in raw_home.split("/")):
        return None
    segments = [seg for seg in raw_home.split("/") if seg]
    if not segments:
        return None
    rel = "/".join(segments)
    normalized = f"/{rel}"
    if any(
        normalized == prefix or normalized.startswith(f"{prefix}/")
        for prefix in _EXCLUDED_WRITABLE_HOME_PREFIXES
    ):
        return None
    return rel


def _inspect_rootfs_dir_prefix(rootfs: Path, rel_path: str) -> tuple[list[str], int]:
    """Verify ``rel_path`` has no symlink/non-dir segments in ``rootfs`` and return existing depth."""
    segments = [seg for seg in rel_path.split("/") if seg]
    current = rootfs
    for idx, seg in enumerate(segments):
        candidate = current / seg
        try:
            details = os.lstat(candidate)
        except FileNotFoundError:
            return segments, idx
        except OSError as exc:
            raise StepFailed("enter", f"cannot inspect image rootfs /{rel_path}: {exc}") from exc
        if stat.S_ISLNK(details.st_mode) or not stat.S_ISDIR(details.st_mode):
            raise StepFailed(
                "enter",
                f"image rootfs /{rel_path} has non-directory or symlink component {seg!r}",
            )
        current = candidate
    return segments, len(segments)


def _bwrap_read_only_writable_mounts(rootfs: Path, home_rel: str | None) -> list[str]:
    """Build Bubblewrap writable ``$HOME`` and ``/var/tmp`` arguments under ``--ro-bind rootfs /``."""
    targets: list[tuple[str, str]] = []
    if home_rel is not None:
        targets.append((home_rel, "0755"))
    targets.append(("var/tmp", "01777"))

    direct: list[tuple[str, str]] = []
    by_ancestor: dict[str, list[tuple[list[str], str]]] = {}
    mounted_exact: set[str] = set()

    for rel_path, perms in targets:
        segments, depth = _inspect_rootfs_dir_prefix(rootfs, rel_path)
        if depth == len(segments):
            direct.append((rel_path, perms))
            mounted_exact.add(rel_path)
            continue
        if depth == 0:
            raise StepFailed(
                "enter",
                f"image rootfs /{segments[0]} is missing for writable /{rel_path}",
            )
        anc_rel = "/".join(segments[:depth])
        if anc_rel in mounted_exact:
            # Ancestor itself (e.g. HOME=/var) is already mounted as a writable tmpfs.
            direct.append((rel_path, perms))
            continue
        by_ancestor.setdefault(anc_rel, []).append((segments[depth:], perms))

    arguments: list[str] = []
    # Reconstruct read-only ancestors shallowest-first before direct tmpfs mounts so re-binding
    # existing sibling entries never shadows a direct writable target or deeper ancestor.
    for anc_rel in sorted(by_ancestor, key=lambda path: (path.count("/"), path)):
        children = by_ancestor[anc_rel]
        anc_host = rootfs / anc_rel
        arguments.extend(["--tmpfs", f"/{anc_rel}"])
        with os.scandir(anc_host) as scan:
            entries = sorted(scan, key=lambda entry: entry.name)
        for entry in entries:
            dest = f"/{anc_rel}/{entry.name}"
            if entry.is_symlink():
                arguments.extend(["--symlink", os.readlink(entry.path), dest])
            else:
                arguments.extend(["--ro-bind", entry.path, dest])
        created_intermediaries: set[str] = set()
        for missing_segments, perms in children:
            cur = anc_rel
            for seg in missing_segments[:-1]:
                cur = f"{cur}/{seg}"
                if cur not in created_intermediaries:
                    arguments.extend(["--dir", f"/{cur}"])
                    created_intermediaries.add(cur)
            leaf = f"{cur}/{missing_segments[-1]}"
            arguments.extend(["--dir", f"/{leaf}", "--perms", perms, "--tmpfs", f"/{leaf}"])
        arguments.extend(["--remount-ro", f"/{anc_rel}"])

    emitted_direct: list[str] = []
    for rel_path, perms in sorted(direct, key=lambda item: (item[0].count("/"), item[0])):
        if any(rel_path.startswith(f"{parent}/") for parent in emitted_direct):
            parent = max(
                (p for p in emitted_direct if rel_path.startswith(f"{p}/")),
                key=len,
            )
            cur = parent
            for seg in rel_path[len(parent) + 1 :].split("/"):
                cur = f"{cur}/{seg}"
                arguments.extend(["--dir", f"/{cur}"])
        arguments.extend(["--perms", perms, "--tmpfs", f"/{rel_path}"])
        emitted_direct.append(rel_path)

    return arguments


def agcoord_image_command(
    rootfs: Path,
    record: Mapping[str, object],
    *,
    workspace: Path,
    scratch: Path,
    declared: Mapping[str, str],
    command: Sequence[str],
    state_dir: Path | None = None,
    cache_mounts: Mapping[str, Path] | None = None,
    batch_attribution_file: Path | None = None,
    image_bin: str | None = None,
    use_bwrap: bool = False,
    read_only_rootfs: bool = False,
    json_status_fd: int | None = None,
    result_cache_credentials: Path | None = None,
) -> list[str]:
    """Build the strict ``agcoord-image`` command line that runs ``command`` inside overlayfs.

    ``result_cache_credentials`` names the one host file the job receives read-only at
    :data:`RESULT_CACHE_CREDENTIALS`.
    """
    credentials = _validate_result_cache_credentials(result_cache_credentials)
    uid, gid, environment, chdir = _sandbox_environment_and_chdir(
        rootfs,
        record,
        declared,
        batch_attribution=batch_attribution_file is not None,
        result_cache_credentials=credentials,
    )
    workspace_resolved = workspace.resolve()
    entry = IMAGE_ENTRY if image_bin is None else image_bin
    arguments = [
        entry,
        "--rootfs",
        str(rootfs),
        "--workspace",
        str(workspace_resolved),
        "--scratch",
        str(scratch),
        "--uid",
        str(uid),
        "--gid",
        str(gid),
        "--chdir",
        chdir,
        "--die-with-parent",
    ]
    if json_status_fd is not None:
        arguments.extend(["--json-status-fd", str(json_status_fd)])
    if use_bwrap:
        arguments.append("--bwrap")
    if read_only_rootfs:
        arguments.append("--read-only-rootfs")
    if state_dir is not None:
        state_resolved = state_dir.resolve()
        if state_resolved == workspace_resolved:
            raise StepFailed("enter", "broker state directory cannot be the repository checkout")
        if workspace_resolved in state_resolved.parents:
            rel = state_resolved.relative_to(workspace_resolved).as_posix()
            arguments.extend(["--mask-workspace", rel])
    for cache_name, host_cache in _validate_cache_dir_mounts(rootfs, cache_mounts).items():
        arguments.extend(["--cache", f"{cache_name}={host_cache}"])
    if batch_attribution_file is not None:
        attribution = _validate_batch_attribution_file(batch_attribution_file, workspace, scratch)
        arguments.extend(["--batch-attribution-file", str(attribution)])
    if credentials is not None:
        arguments.extend(["--result-cache-credentials", str(credentials)])
    for name, value in sorted(environment.items()):
        arguments.extend(["--env", f"{name}={value}"])
    return [*arguments, "--", *command]


def sandbox_command(
    rootfs: Path,
    record: Mapping[str, object],
    *,
    workspace: Path,
    scratch: Path,
    declared: Mapping[str, str],
    command: Sequence[str],
    state_dir: Path | None = None,
    cache_mounts: Mapping[str, Path] | None = None,
    batch_attribution_file: Path | None = None,
    bwrap: str = BWRAP,
    read_only_rootfs: bool = False,
    json_status_fd: int | None = None,
    result_cache_credentials: Path | None = None,
) -> list[str]:
    """Build the Bubblewrap command line that runs ``command`` inside ``rootfs``.

    ``result_cache_credentials`` names the one host file the job receives read-only at
    :data:`RESULT_CACHE_CREDENTIALS`.
    """
    credentials = _validate_result_cache_credentials(result_cache_credentials)
    uid, gid, environment, chdir = _sandbox_environment_and_chdir(
        rootfs,
        record,
        declared,
        batch_attribution=batch_attribution_file is not None,
        result_cache_credentials=credentials,
    )

    workspace_resolved = workspace.resolve()
    arguments = [bwrap]
    if json_status_fd is not None:
        arguments.extend(["--json-status-fd", str(json_status_fd)])
    arguments.extend(
        [
            "--unshare-user",
            "--uid",
            str(uid),
            "--gid",
            str(gid),
            "--unshare-ipc",
            "--die-with-parent",
            "--ro-bind",
            str(rootfs),
            "/",
            "--dev",
            "/dev",
            # The process namespace stays the host's so cgroups and signals keep working.
            "--bind",
            "/proc",
            "/proc",
            "--ro-bind",
            "/sys",
            "/sys",
        ]
    )
    if read_only_rootfs:
        home_rel = _writable_home_rel_path(environment.get("HOME"))
        arguments.extend(_bwrap_read_only_writable_mounts(rootfs, home_rel))
    for host_file in ("/etc/resolv.conf", "/etc/hosts"):
        if Path(host_file).is_file():
            arguments.extend(["--ro-bind-try", host_file, host_file])
    arguments.extend(
        [
            "--bind",
            str(scratch),
            "/tmp",
            "--bind",
            str(workspace_resolved),
            WORKSPACE,
        ]
    )
    git = workspace_resolved / ".git"
    if git.is_symlink():
        arguments.extend(["--ro-bind", "/dev/null", f"{WORKSPACE}/.git"])
    elif git.is_dir():
        arguments.extend(["--tmpfs", f"{WORKSPACE}/.git", "--remount-ro", f"{WORKSPACE}/.git"])
    elif os.path.lexists(git):
        arguments.extend(["--ro-bind", "/dev/null", f"{WORKSPACE}/.git"])

    if state_dir is not None:
        state_resolved = state_dir.resolve()
        if state_resolved == workspace_resolved:
            raise StepFailed("enter", "broker state directory cannot be the repository checkout")
        if workspace_resolved in state_resolved.parents:
            rel = state_resolved.relative_to(workspace_resolved).as_posix()
            masked = f"{WORKSPACE}/{rel}"
            arguments.extend(["--tmpfs", masked, "--remount-ro", masked])

    if cache_mounts:
        cache_names = validate_cache_names(list(cache_mounts), subject="sandbox caches")
        cache_root = rootfs / "cache"
        try:
            cache_root_stat = os.lstat(cache_root)
        except OSError as exc:
            raise StepFailed("enter", f"image rootfs {CACHE_DIR} is missing: {exc}") from exc
        if stat.S_ISLNK(cache_root_stat.st_mode) or not stat.S_ISDIR(cache_root_stat.st_mode):
            raise StepFailed("enter", f"image rootfs {CACHE_DIR} is not a real directory")
        # Shadow any image /cache entries (including symlinks) with a tmpfs, bind only
        # declared repository cache directories writable, then remount /cache read-only.
        arguments.extend(["--tmpfs", CACHE_DIR])
        for cache_name in sorted(cache_names):
            host_cache = cache_mounts[cache_name]
            try:
                host_stat = os.lstat(host_cache)
            except OSError as exc:
                raise StepFailed("enter", f"cache directory {host_cache} is missing: {exc}") from exc
            if stat.S_ISLNK(host_stat.st_mode) or not stat.S_ISDIR(host_stat.st_mode):
                raise StepFailed("enter", f"cache directory {host_cache} is not a real directory")
            arguments.extend(
                [
                    "--dir",
                    f"{CACHE_DIR}/{cache_name}",
                    "--bind",
                    str(host_cache),
                    f"{CACHE_DIR}/{cache_name}",
                ]
            )
        arguments.extend(["--remount-ro", CACHE_DIR])

    writable_files: dict[str, Path] = {}
    if batch_attribution_file is not None:
        writable_files[BATCH_ATTRIBUTION_MOUNT] = _validate_batch_attribution_file(
            batch_attribution_file, workspace, scratch
        )
    read_only_files = {} if credentials is None else {RESULT_CACHE_CREDENTIALS: credentials}
    if writable_files or read_only_files:
        arguments.extend(_runtime_dir_arguments(rootfs, writable_files, read_only_files))

    arguments.extend(["--chdir", chdir, "--clearenv"])
    for name, value in sorted(environment.items()):
        arguments.extend(["--setenv", name, value])
    return [*arguments, "--", *command]


def _report_stage(
    state_dir: Path,
    stage: str,
    *,
    image_id: str | None = None,
    step: str | None = None,
    detail: str | None = None,
    say: Callable[[str], None] | None = None,
    retries: int = 1,
) -> bool:
    for attempt in range(retries):
        try:
            CoordinatorClient(state_dir=state_dir, autostart=False).report_local_image_stage(
                stage,
                image_id=image_id,
                step=step,
                detail=detail,
            )
            return True
        except (CoordinatorError, OSError) as error:
            if attempt + 1 < retries:
                time.sleep(0.1)
                continue
            if say is not None:
                say(f"cannot report local-image stage {stage} to the broker: {error}")
            return False
    return False


def _run_bwrap(
    arguments: Sequence[str],
    status_read_fd: int,
    status_write_fd: int,
    *,
    bwrap: str = BWRAP,
    on_entered: Callable[[], bool] | None = None,
) -> tuple[bool, int]:
    """Run ``bwrap`` and report ``on_entered`` as soon as the command enters the sandbox.

    ``--json-status-fd`` emits ``{"child-pid": N}`` before mounts/chdir and
    ``{"exit-code": M}`` only after the sandboxed command runs and exits.  Watching
    ``/proc/<child-pid>/exe`` transition off ``bwrap`` lets us lock ``stage="enter"``
    immediately while long-running commands execute (so real cgroup OOM kills and
    signals never misclassify an entered job as ``local-image-unavailable``), while
    fast commands lock ``stage="enter"`` upon seeing ``{"exit-code": M}``.
    """
    active_child: list[subprocess.Popen[bytes] | None] = [None]
    received_signal: list[int | None] = [None]
    bwrap_resolved = os.path.realpath(bwrap)

    def forward_signal(signum: int, _frame: object) -> None:
        received_signal[0] = signum
        child = active_child[0]
        if child is not None and child.poll() is None:
            try:
                child.send_signal(signum)
            except ProcessLookupError:
                pass

    prev_term = signal.signal(signal.SIGTERM, forward_signal)
    prev_int = signal.signal(signal.SIGINT, forward_signal)
    previous_umask = os.umask(0o077)
    entered = False
    enter_report_failed = False
    exit_code: int | None = None
    try:
        os.set_blocking(status_read_fd, False)
        try:
            child = subprocess.Popen(arguments, pass_fds=(status_write_fd,))
            active_child[0] = child
        finally:
            os.close(status_write_fd)

        poller = select.poll()
        poller.register(status_read_fd, select.POLLIN | select.POLLHUP)
        buffer = bytearray()
        child_pid: int | None = None
        eof = False

        def mark_entered() -> None:
            nonlocal entered, enter_report_failed
            if entered:
                return
            if on_entered is not None and not on_entered():
                enter_report_failed = True
                if child.poll() is None:
                    try:
                        child.terminate()
                    except ProcessLookupError:
                        pass
                return
            entered = True

        try:
            while not eof:
                timeout_ms = 10 if (child_pid is not None and not entered) else 100
                try:
                    events = poller.poll(timeout_ms)
                except InterruptedError:
                    events = []
                if events:
                    try:
                        chunk = os.read(status_read_fd, 4096)
                    except BlockingIOError:
                        chunk = None
                    except InterruptedError:
                        chunk = None
                    if chunk == b"":
                        eof = True
                    elif chunk:
                        buffer.extend(chunk)
                        while b"\n" in buffer:
                            newline = buffer.index(b"\n")
                            line = bytes(buffer[:newline]).decode("utf-8", errors="replace").strip()
                            del buffer[: newline + 1]
                            if not line:
                                continue
                            try:
                                payload = json.loads(line)
                            except ValueError:
                                continue
                            if not isinstance(payload, dict):
                                continue
                            if isinstance(payload.get("child-pid"), int):
                                child_pid = int(payload["child-pid"])
                            if isinstance(payload.get("exit-code"), int):
                                exit_code = int(payload["exit-code"])
                                mark_entered()
                if child_pid is not None and not entered and not enter_report_failed:
                    try:
                        exe = os.readlink(f"/proc/{child_pid}/exe")
                    except OSError:
                        exe = None
                    if exe is not None and os.path.realpath(exe) != bwrap_resolved:
                        mark_entered()
        finally:
            os.close(status_read_fd)

        while True:
            try:
                rc = child.wait()
                break
            except InterruptedError:
                continue
    finally:
        os.umask(previous_umask)
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

    if enter_report_failed:
        return False, EXIT_UNAVAILABLE
    if exit_code is not None:
        return entered, exit_code
    if received_signal[0] is not None:
        return entered, 128 + received_signal[0]
    normalized = rc if rc >= 0 else 128 + (-rc)
    return entered, normalized


def _agcoord_image_can_enter(image_bin: str, *options: str) -> bool:
    """Return whether ``image_bin`` accepts ``options`` and can set up its whole sandbox."""
    import tempfile

    with tempfile.TemporaryDirectory(prefix="agcoord-img-probe-") as tmp:
        base = Path(tmp)
        rootfs = base / "rootfs"
        workspace = base / "workspace"
        scratch = base / "scratch"
        for sub in ("dev", "etc", "proc", "sys", "tmp", "usr/bin", "workspace"):
            (rootfs / sub).mkdir(parents=True, exist_ok=True)
        workspace.mkdir()
        scratch.mkdir()
        completed = subprocess.run(
            [
                image_bin,
                "--rootfs",
                str(rootfs),
                "--workspace",
                str(workspace),
                "--scratch",
                str(scratch),
                "--uid",
                "0",
                "--gid",
                "0",
                "--chdir",
                WORKSPACE,
                *options,
                "--probe",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        )
        return completed.returncode == 0


def _select_sandbox_runner(
    *, use_bwrap: bool, image_bin: str | None = None, host_managed: bool = True
) -> tuple[str, str]:
    """Select the fixed sandbox entrypoint for a ``--local-image`` run.

    A host-managed broker's job uses only the root-owned installed entrypoints and never falls
    back. An unmanaged broker's job never uses them, whatever the host has installed: it runs a
    development ``agcoord-image`` (``--image-bin`` or ``AGCOORD_LOCAL_IMAGE_BIN``) or ``bwrap``.
    Nested ``bwrap`` is a host-managed opt-in: ``agcoord-image-bwrap`` binds the host-installed
    nested-bwrap tree and cannot be probed apart from it, so an unmanaged job refuses it.
    """
    if host_managed:
        if use_bwrap:
            if os.access(IMAGE_BWRAP_ENTRY, os.X_OK):
                return "agcoord-image", IMAGE_BWRAP_ENTRY
            raise StepFailed(
                "enter",
                f"--bwrap requires host opt-in ({IMAGE_BWRAP_ENTRY} is not installed; "
                "enable with 'agc host install --enable-local-image-bwrap' or "
                "'agc host upgrade --enable-local-image-bwrap')",
            )
        if not os.access(IMAGE_ENTRY, os.X_OK):
            raise StepFailed("enter", f"{IMAGE_ENTRY} is not available or not executable")
        return "agcoord-image", IMAGE_ENTRY
    if use_bwrap:
        raise StepFailed(
            "enter",
            "--bwrap requires a host-managed broker with host opt-in "
            "('agc host install --enable-local-image-bwrap' or "
            "'agc host upgrade --enable-local-image-bwrap')",
        )
    candidates = [path for path in (image_bin, os.environ.get("AGCOORD_LOCAL_IMAGE_BIN")) if path]
    for candidate in candidates:
        if os.access(candidate, os.X_OK) and _agcoord_image_can_enter(candidate):
            return "agcoord-image", candidate
    if os.access(BWRAP, os.X_OK):
        return "bwrap", BWRAP
    raise StepFailed(
        "enter",
        f"an unmanaged broker needs {BWRAP} or a development agcoord-image that can enter "
        "user namespaces",
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agcoord.local_image", allow_abbrev=False)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--checkout", required=True, type=Path)
    parser.add_argument("--repository-id", default=None)
    parser.add_argument("--env", action="append", default=[], metavar="NAME")
    parser.add_argument("--bwrap", action="store_true")
    parser.add_argument("--image-bin", default=None)
    parser.add_argument("--unmanaged", action="store_true")
    parser.add_argument("--result-cache-credentials", default=None, type=Path)
    # An option, since a submitter can set AGCOORD_BATCH_ATTRIBUTION_FILE itself.
    parser.add_argument("--batch-attribution-file", default=None, type=Path)
    words = list(sys.argv[1:] if argv is None else argv)
    split = words.index("--") if "--" in words else len(words)
    options = parser.parse_args(words[:split])
    command = words[split + 1 :]

    def say(message: str) -> None:
        print(f"AGCoord: {message}", file=sys.stderr, flush=True)

    state_dir = options.state_dir
    deadline = _Deadline(TIME_LIMIT)
    last_image_id: str | None = None
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with _step("enter"):
                if not command:
                    raise StepFailed("enter", "no command was given")
                scratch_raw = os.environ.get("TMPDIR")
                if not scratch_raw:
                    raise StepFailed("enter", "the job has no bounded scratch directory for /tmp")
                scratch = Path(scratch_raw).resolve()
                if not scratch.is_dir():
                    raise StepFailed("enter", f"scratch directory {scratch} does not exist")
                root = repository_root(options.checkout)
                config = load_repository_config(root)
                try:
                    limit = load_image_store_limit(state_dir)
                    cache_limit = load_cache_store_limit(state_dir) if config.caches else None
                except CoordinatorError as error:
                    raise StepFailed("enter", str(error)) from error
                repo_id: str | None = None
                if config.caches:
                    if options.repository_id is not None:
                        if not options.repository_id.strip():
                            raise StepFailed("enter", "--repository-id must not be empty")
                        repo_id = options.repository_id.strip()
                    else:
                        try:
                            repo_id = discover_repository(root).repository_id
                        except CoordinatorError as error:
                            raise StepFailed("enter", str(error)) from error

            store = ImageStore(state_dir, limit=limit, say=say)
            summary, record = store.prepare_once(root, config, deadline)
            image_id = str(summary["image"])
            last_image_id = image_id
            rootfs = Path(str(summary["path"]))

            cache_ctx = (
                CacheStore(state_dir, limit=cache_limit, say=say).acquire(
                    repo_id, config.caches, deadline
                )
                if config.caches and repo_id is not None
                else contextlib.nullcontext({})
            )
            with cache_ctx as cache_mounts:
                with _step("enter"):
                    runner_kind, runner_bin = _select_sandbox_runner(
                        use_bwrap=options.bwrap,
                        image_bin=options.image_bin,
                        host_managed=not options.unmanaged,
                    )
                    declared = {
                        name: os.environ[name] for name in options.env if name in os.environ
                    }
                    attribution = options.batch_attribution_file
                    if (
                        attribution is not None
                        and runner_kind == "agcoord-image"
                        # Both installed entrypoints come from one package, and only the plain
                        # one can be probed.
                        and not _agcoord_image_can_enter(
                            IMAGE_ENTRY if options.bwrap else runner_bin,
                            "--batch-attribution-file",
                            str(_validate_batch_attribution_file(attribution)),
                        )
                    ):
                        say(
                            f"{runner_bin} cannot mount a batch attribution file, so this gate "
                            "gets none and its failure is bisected; upgrade the native host"
                        )
                        attribution = None
                    credentials = options.result_cache_credentials
                    if credentials is not None:
                        # This process holds the key's host path, which the broker gave
                        # it because the submitter set none. The job gets the mount only.
                        declared.pop(CREDENTIALS_ENV, None)
                        credentials = _validate_result_cache_credentials(credentials)
                    if (
                        credentials is not None
                        and runner_kind == "agcoord-image"
                        and not _agcoord_image_can_enter(
                            IMAGE_ENTRY if options.bwrap else runner_bin,
                            "--result-cache-credentials",
                            str(credentials),
                        )
                    ):
                        say(
                            f"{runner_bin} cannot mount the result-cache client key, so this "
                            "job runs without it; upgrade the native host"
                        )
                        credentials = None
                    status_r, status_w = os.pipe()
                    try:
                        if runner_kind == "agcoord-image":
                            arguments = agcoord_image_command(
                                rootfs,
                                record,
                                workspace=root.resolve(),
                                scratch=scratch,
                                declared=declared,
                                command=command,
                                state_dir=state_dir,
                                cache_mounts=cache_mounts,
                                batch_attribution_file=attribution,
                                image_bin=runner_bin,
                                use_bwrap=options.bwrap,
                                read_only_rootfs=config.read_only_rootfs,
                                json_status_fd=status_w,
                                result_cache_credentials=credentials,
                            )
                        else:
                            arguments = sandbox_command(
                                rootfs,
                                record,
                                workspace=root.resolve(),
                                scratch=scratch,
                                declared=declared,
                                command=command,
                                state_dir=state_dir,
                                cache_mounts=cache_mounts,
                                batch_attribution_file=attribution,
                                bwrap=runner_bin,
                                read_only_rootfs=config.read_only_rootfs,
                                json_status_fd=status_w,
                                result_cache_credentials=credentials,
                            )
                    except BaseException:
                        os.close(status_r)
                        os.close(status_w)
                        raise
                    raw_workdir = str(record.get("working_directory") or "").strip()
                    chdir = WORKSPACE if raw_workdir in ("", "/") else raw_workdir
                    _, _, sandbox_env, _ = _sandbox_environment_and_chdir(
                        rootfs, record, declared
                    )
                    sandbox_path_env = sandbox_env["PATH"]
                    cmd_rc, cmd_error = _check_sandbox_command(
                        rootfs,
                        root.resolve(),
                        scratch,
                        chdir=chdir,
                        path_env=sandbox_path_env,
                        program=command[0],
                        cache_mounts=cache_mounts,
                        has_nested_bwrap=options.bwrap,
                    )
                    if cmd_rc is not None:
                        os.close(status_r)
                        os.close(status_w)
                        if not _report_stage(
                            state_dir, "enter", image_id=image_id, say=say, retries=5
                        ):
                            raise StepFailed("enter", "could not report enter stage to broker")
                        print(f"AGCoord: {cmd_error}", file=sys.stderr, flush=True)
                        return cmd_rc
                    _report_stage(state_dir, "prepared", image_id=image_id, say=say, retries=5)
                    entered, exit_code = _run_bwrap(
                        arguments,
                        status_r,
                        status_w,
                        bwrap=runner_bin,
                        on_entered=lambda: _report_stage(
                            state_dir, "enter", image_id=image_id, say=say, retries=5
                        ),
                    )
                    if not entered:
                        raise StepFailed(
                            "enter",
                            f"{Path(runner_bin).name} exited {exit_code} before starting the command",
                        )
                    return exit_code
        except StepFailed as failure:
            say(f"attempt {attempt} of {ATTEMPTS} failed: {failure}")
            pause = RETRY_PAUSE * attempt
            if attempt == ATTEMPTS or deadline.left() <= pause:
                _report_stage(
                    state_dir,
                    "unavailable",
                    image_id=last_image_id,
                    step=failure.step,
                    detail=failure.detail,
                    say=say,
                    retries=5,
                )
                print(
                    "AGCoord: incident: the job did not start, because its image is not usable: "
                    f"step {failure.step} failed on attempt {attempt} of {ATTEMPTS}: "
                    f"{failure.detail}",
                    file=sys.stderr,
                    flush=True,
                )
                return EXIT_UNAVAILABLE
            time.sleep(pause)
    return EXIT_UNAVAILABLE


if __name__ == "__main__":
    raise SystemExit(main())
