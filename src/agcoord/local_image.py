"""Run one local job inside the repository's unpacked toolchain image with Bubblewrap.

The broker wraps local-image jobs as::

    <python> -m agcoord.local_image --run-id ID --state-dir PATH --checkout PATH -- COMMAND...

This executor reuses :class:`agcoord.image_store.ImageStore` so the image is built or
fetched, checked, unpacked once per content ID, and marked in-use for the job's lifetime
(``os.execv`` keeps the same PID and start time that ``use.json`` recorded).  If any step
fails after three attempts within 15 minutes, the executor reports ``unavailable`` to the
broker, prints one ``AGCoord: incident:`` line naming the failing step, and exits 125
without ever running the command natively.
"""

from __future__ import annotations

import argparse
import contextlib
import os
from pathlib import Path
import sys
import time
from typing import Mapping, Sequence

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


def image_user(root: Path, user: str) -> tuple[int, int, str]:
    """Resolve the image's ``USER`` to ``(uid, gid, home)`` as a container runtime does."""
    name, _, group = user.partition(":")
    name = name or "0"
    uid = int(name) if name.isdigit() else None
    gid, home = 0, "/"
    with contextlib.suppress(FileNotFoundError):
        for line in (root / "etc/passwd").read_text(encoding="utf-8", errors="replace").splitlines():
            fields = line.split(":")
            if len(fields) >= 7 and (fields[0] == name or fields[2] == name):
                uid, gid, home = int(fields[2]), int(fields[3]), fields[5] or "/"
                break
    if uid is None:
        raise StepFailed("enter", f"the image has no user {name}")
    if group.isdigit():
        gid = int(group)
    elif group:
        try:
            group_lines = (root / "etc/group").read_text(encoding="utf-8", errors="replace").splitlines()
        except FileNotFoundError:
            group_lines = []
        for line in group_lines:
            fields = line.split(":")
            if len(fields) >= 3 and fields[0] == group:
                return uid, int(fields[2]), home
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
    bwrap: str = BWRAP,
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

    arguments = [
        bwrap,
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
        "--ro-bind",
        "/etc/resolv.conf",
        "/etc/resolv.conf",
        "--ro-bind",
        "/etc/hosts",
        "/etc/hosts",
        "--bind",
        str(scratch),
        "/tmp",
        "--bind",
        str(workspace),
        WORKSPACE,
    ]
    git = workspace / ".git"
    if git.is_dir():
        arguments.extend(["--tmpfs", f"{WORKSPACE}/.git", "--remount-ro", f"{WORKSPACE}/.git"])
    elif os.path.lexists(git):
        arguments.extend(["--ro-bind", "/dev/null", f"{WORKSPACE}/.git"])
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
    say=None,
) -> bool:
    try:
        CoordinatorClient(state_dir=state_dir, autostart=False).report_local_image_stage(
            stage,
            image_id=image_id,
            step=step,
            detail=detail,
        )
        return True
    except (CoordinatorError, OSError) as error:
        if say is not None:
            say(f"cannot report local-image stage {stage} to the broker: {error}")
        return False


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
            rootfs = Path(str(summary["path"]))

            with _step("enter"):
                if not os.access(BWRAP, os.X_OK):
                    raise StepFailed("enter", f"{BWRAP} is not available or not executable")
                declared = {
                    name: os.environ[name] for name in options.env if name in os.environ
                }
                arguments = sandbox_command(
                    rootfs,
                    record,
                    workspace=root.resolve(),
                    scratch=scratch,
                    declared=declared,
                    command=command,
                    bwrap=BWRAP,
                )
                _report_stage(state_dir, "enter", image_id=image_id, say=say)
                os.umask(0o077)
                os.execv(BWRAP, arguments)
        except StepFailed as failure:
            say(f"attempt {attempt} of {ATTEMPTS} failed: {failure}")
            pause = RETRY_PAUSE * attempt
            if attempt == ATTEMPTS or deadline.left() <= pause:
                _report_stage(
                    state_dir,
                    "unavailable",
                    step=failure.step,
                    detail=failure.detail,
                    say=say,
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
