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
import json
import os
from pathlib import Path, PurePosixPath
import signal
import stat
import subprocess
import sys
import time
from typing import Callable, Mapping, Sequence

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
from .overflow_image import (
    WORKSPACE,
    load_repository_config,
    repository_root,
)
from .queue import CoordinatorClient, CoordinatorError

BWRAP = "/usr/bin/bwrap"
DEFAULT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
#: Variables decided by the image or the sandbox, never overridden by the submitter.
IMAGE_OWNED = frozenset({"PATH", "HOME", "TMPDIR", "TMP", "TEMP"})
EXIT_UNAVAILABLE = 125
_MAX_SYMLINK_HOPS = 40


def _read_rootfs_file(root: Path, relpath: str) -> str | None:
    """Read a regular file inside ``root``, resolving all symlinks strictly confined to ``root``."""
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
            return None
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
    if current == root_resolved:
        return None
    try:
        fd = os.open(current, os.O_RDONLY | os.O_NOFOLLOW)
    except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
        return None
    try:
        details = os.fstat(fd)
        if not stat.S_ISREG(details.st_mode):
            return None
        with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as handle:
            fd = -1
            return handle.read()
    finally:
        if fd >= 0:
            os.close(fd)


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


def sandbox_command(
    rootfs: Path,
    record: Mapping[str, object],
    *,
    workspace: Path,
    scratch: Path,
    declared: Mapping[str, str],
    command: Sequence[str],
    state_dir: Path | None = None,
    bwrap: str = BWRAP,
    json_status_fd: int | None = None,
) -> list[str]:
    """Build the Bubblewrap command line that runs ``command`` inside ``rootfs``."""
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
    environment["TMPDIR"] = "/tmp"
    environment["TMP"] = "/tmp"
    environment["TEMP"] = "/tmp"

    raw_workdir = str(record.get("working_directory") or "").strip()
    chdir = WORKSPACE if raw_workdir in ("", "/") else raw_workdir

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


def _run_bwrap(arguments: Sequence[str], status_read_fd: int, status_write_fd: int) -> tuple[bool, int]:
    """Run ``bwrap`` and return ``(entered, exit_code)`` from ``--json-status-fd``."""
    active_child: list[subprocess.Popen[bytes] | None] = [None]
    received_signal: list[int | None] = [None]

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
    try:
        try:
            child = subprocess.Popen(arguments, pass_fds=(status_write_fd,))
            active_child[0] = child
        finally:
            os.close(status_write_fd)
        raw_status = bytearray()
        try:
            while True:
                try:
                    chunk = os.read(status_read_fd, 4096)
                except InterruptedError:
                    continue
                if not chunk:
                    break
                raw_status.extend(chunk)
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

    exit_code: int | None = None
    for line in raw_status.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            payload = json.loads(line)
        except ValueError:
            continue
        if isinstance(payload, dict) and isinstance(payload.get("exit-code"), int):
            exit_code = int(payload["exit-code"])
    if exit_code is not None:
        return True, exit_code
    if received_signal[0] is not None:
        return True, 128 + received_signal[0]
    normalized = rc if rc >= 0 else 128 + (-rc)
    return False, normalized


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agcoord.local_image", allow_abbrev=False)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--checkout", required=True, type=Path)
    parser.add_argument("--env", action="append", default=[], metavar="NAME")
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
                except CoordinatorError as error:
                    raise StepFailed("enter", str(error)) from error

            store = ImageStore(state_dir, limit=limit, say=say)
            summary, record = store.prepare_once(root, config, deadline)
            image_id = str(summary["image"])
            last_image_id = image_id
            rootfs = Path(str(summary["path"]))

            with _step("enter"):
                if not os.access(BWRAP, os.X_OK):
                    raise StepFailed("enter", f"{BWRAP} is not available or not executable")
                declared = {
                    name: os.environ[name] for name in options.env if name in os.environ
                }
                status_r, status_w = os.pipe()
                try:
                    arguments = sandbox_command(
                        rootfs,
                        record,
                        workspace=root.resolve(),
                        scratch=scratch,
                        declared=declared,
                        command=command,
                        state_dir=state_dir,
                        bwrap=BWRAP,
                        json_status_fd=status_w,
                    )
                except BaseException:
                    os.close(status_r)
                    os.close(status_w)
                    raise
                _report_stage(state_dir, "prepared", image_id=image_id, say=say)
                entered, exit_code = _run_bwrap(arguments, status_r, status_w)
                if not entered:
                    raise StepFailed(
                        "enter",
                        f"Bubblewrap exited {exit_code} before starting the command",
                    )
                _report_stage(state_dir, "enter", image_id=image_id, say=say, retries=5)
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
