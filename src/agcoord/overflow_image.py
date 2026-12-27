"""The image step shared by overflow executors.

An overflow executor runs a placed job's command somewhere other than this machine, so
it must carry three things there: the repository's toolchain, the job's source, and the
limits the job claimed.  This module derives all three from the checkout and from the
environment the broker gives an executor, without knowing how the target is reached.
"""

from __future__ import annotations

from dataclasses import dataclass
import contextlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import select
import shlex
import shutil
import signal
import stat
import subprocess
import tarfile
import time
from typing import IO, Callable, Mapping, Sequence

from .overflow_local_images import ImagesInUse


REPOSITORY_CONFIG = ".agcoord/overflow.json"
WORKSPACE = "/workspace"
CACHE_DIR = "/cache"
CACHE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
#: The exit status with which an executor reports a working-tree build-context failure.
EXIT_BUILD_CONTEXT_FAILED = 122
#: The exit status with which an executor reports that nothing started remotely,
#: so the job can keep its queue position and the pool can count a pre-start failure.
EXIT_NOT_STARTED = 123
#: The exit status with which an executor reports that it could not obtain a verdict.
EXIT_NO_VERDICT = 125


#: The exit status of a job stopped at its runtime limit, as ``timeout`` reports it.
EXIT_RUNTIME_EXCEEDED = 124


def report_stage(
    stage: str,
    say: Callable[[str], None],
    *,
    exit_status: int | None = None,
    shape: str | None = None,
) -> bool:
    """Tell the broker that the placed job reached ``stage``, and say whether it accepted.

    The broker counts the pool's runtime bound from ``running`` and shows every stage's
    time in ``agc show``.  When ``shape`` is provided on a pre-finish stage, the broker
    reconciles the placement's recorded execution shape, bucket deductions, and budget
    reservation against the pool's declared ``shapes`` catalog.  A report that cannot be
    delivered is written to the job's log and returns False; the caller decides whether to
    report again.
    """
    from agcoord.queue import STATE_DIR_ENV, CoordinatorClient, CoordinatorError

    state_dir = os.environ.get(STATE_DIR_ENV)
    if not state_dir:
        say(f"cannot report stage {stage} to the broker: {STATE_DIR_ENV} is not set")
        return False
    kwargs: dict[str, object] = {}
    if exit_status is not None:
        kwargs["exit_status"] = exit_status
    if shape is not None:
        kwargs["shape"] = shape
    try:
        CoordinatorClient(state_dir=state_dir, autostart=False).report_overflow_stage(stage, **kwargs)
    except (CoordinatorError, OSError) as error:
        say(f"cannot report stage {stage} to the broker: {error}")
        return False
    return True


class ExecutorError(RuntimeError):
    """A failure that prevents the executor from obtaining the command's verdict."""


class PlacementRefused(ExecutorError):
    """A static refusal of one job's placement or claims rather than a broken pool."""


class BuildContextError(ExecutorError):
    """Writing the working tree's build context failed before anything ran remotely."""


class Stopped(Exception):
    """The broker asked this executor to stop."""


#: How long after its first stop signal the broker kills an executor's process group
#: (``CANCEL_GRACE`` in the broker).  It repeats the signal on every pass of its loop until
#: then, about forty times a second, so an executor's whole stop has to fit inside it.
BROKER_STOP_GRACE_SECONDS = 2.0


class StopSignals:
    """The broker's stop signals, raised as :class:`Stopped` in the main thread.

    Python runs a signal's handler at the interpreter's next check for signals.  A stop
    signal that arrives after that check, just before a wait begins, leaves the wait
    uninterrupted, so an executor waiting for its next check of a remote job would sleep
    through the whole poll interval however early it was stopped.  Every stop signal is
    therefore also written to a pipe, and :meth:`sleep` waits on that pipe.

    Only the first stop signal raises.  The broker repeats its signal until the executor
    ends, and a repeat that raised again inside the code handling the stop would end the
    executor with a traceback before it had handed off its cleanup.
    """

    def __init__(self) -> None:
        self._readable, self._written = os.pipe()
        os.set_blocking(self._readable, False)
        os.set_blocking(self._written, False)
        self._accepted = False

    def install(self) -> None:
        self._drain()
        self._accepted = False
        signal.set_wakeup_fd(self._written, warn_on_full_buffer=False)

        def stop(_signal: int, _frame: object) -> None:
            if self._accepted:
                return
            self._accepted = True
            raise Stopped()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)

    def sleep(self, seconds: float) -> None:
        """Wait ``seconds``, unless a stop signal raises :class:`Stopped` first.

        A stop signal that arrived before the wait began ends it at once, like one during it.
        Nothing else ends it early, such as another signal Python handles.
        """
        deadline = time.monotonic() + max(seconds, 0.0)
        wait = select.poll()
        wait.register(self._readable, select.POLLIN)
        while (remaining := deadline - time.monotonic()) > 0:
            if wait.poll(remaining * 1000):
                # A stop signal's handler raises Stopped as the wait returns.  A byte that
                # outlives that records another signal, or a stop already handled.
                self._drain()

    def _drain(self) -> None:
        try:
            while os.read(self._readable, 64):
                pass
        except BlockingIOError:
            pass


_stop_signals: StopSignals | None = None


def stop_on_signals() -> StopSignals:
    """Turn the broker's stop signal into :class:`Stopped` in the main thread.

    Every wait an executor makes itself goes through the returned :class:`StopSignals`, so a
    stop ends it at once, whenever its signal arrives.
    """
    global _stop_signals
    if _stop_signals is None:
        _stop_signals = StopSignals()
    _stop_signals.install()
    return _stop_signals


def ignore_stop_signals() -> None:
    """Let cleanup proceed once a stop has been accepted.

    Processes started afterwards inherit the setting, so the broker's repeated signal to the
    executor's whole process group does not end a call the stop still has to make.
    """
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)


class Handoff:
    """Cleanup commands held by a process that outlives this executor.

    The process runs the commands in order once :meth:`release` is called or this executor
    ends, whichever comes first, however it ends: the executor's end closes the pipe the
    process waits on.  A kill of the executor's process group therefore cannot keep the cleanup
    from running.  The process stays in the broker's cgroup, so a managed broker that is
    stopping waits up to a fixed time for it before it exits and the service manager ends what
    is left in the broker's service.
    """

    def __init__(self, commands: Sequence[Sequence[str]]) -> None:
        script = "; ".join(f"{shlex.join(command)} >/dev/null 2>&1" for command in commands)
        self._holder = subprocess.Popen(
            ["sh", "-c", f"cat >/dev/null; {script}"],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    def release(self) -> None:
        """Let the cleanup run now."""
        if self._holder.stdin is not None:
            self._holder.stdin.close()


def hand_off(commands: Sequence[Sequence[str]]) -> Handoff:
    """Hand cleanup commands to a process in its own session, held until released.

    A stopping broker kills the executor's whole process group a fixed time after its first
    signal (:data:`BROKER_STOP_GRACE_SECONDS`), which can be sooner than one round trip to
    another machine.  Cleanup that must still happen is therefore handed off before any
    call that might be slow, and released once that call is done.
    """
    return Handoff(commands)


def run_detached(commands: Sequence[Sequence[str]]) -> None:
    """Run cleanup commands in order from a process that outlives this executor."""
    hand_off(commands).release()


@dataclass(frozen=True)
class RepositoryOverflow:
    """How one repository's toolchain image is obtained: built here, or named."""

    dockerfile: Path | None
    image: str | None
    context: Path | None = None
    caches: tuple[str, ...] = ()
    read_only_rootfs: bool = False


def validate_cache_names(
    raw: object,
    *,
    subject: str = f"{REPOSITORY_CONFIG} caches",
) -> tuple[str, ...]:
    """Validate an array of unique safe single-component cache names."""
    if not isinstance(raw, list):
        raise PlacementRefused(f"{subject} must be a JSON array of unique cache names")
    seen: set[str] = set()
    names: list[str] = []
    for item in raw:
        if not isinstance(item, str) or CACHE_NAME_PATTERN.fullmatch(item) is None:
            raise PlacementRefused(
                f"{subject} entry {item!r} must be 1..64 ASCII letters, digits, '.', '_', or '-' "
                "starting with a letter or digit"
            )
        if item in seen:
            raise PlacementRefused(f"{subject} declares {item!r} more than once")
        seen.add(item)
        names.append(item)
    return tuple(names)


@dataclass(frozen=True)
class ContainerLimits:
    """The limits a container must carry to honour a job's enforced claims."""

    cpus: int | None = None
    memory: int | None = None
    memory_reservation: int | None = None
    swap: int | None = None
    tmpfs: int | None = None
    tmpfs_inodes: int | None = None
    processes: int | None = None
    tmpfs_exec: bool = False

    def run_options(self) -> list[str]:
        """Return the container-run options, shared by Docker and Podman."""
        options: list[str] = []
        if self.cpus is not None:
            options.append(f"--cpus={self.cpus}")
        if self.memory is not None:
            options.append(f"--memory={self.memory}")
            # Without an explicit swap claim the job gets no swap beyond its memory.
            options.append(f"--memory-swap={self.memory + (self.swap or 0)}")
        if self.memory_reservation is not None:
            options.append(f"--memory-reservation={self.memory_reservation}")
        if self.tmpfs is not None:
            mount = "/tmp:rw," + ("exec," if self.tmpfs_exec else "") + f"size={self.tmpfs}"
            if self.tmpfs_inodes is not None:
                mount += f",nr_inodes={self.tmpfs_inodes}"
            options.append(f"--tmpfs={mount}")
        if self.processes is not None:
            options.append(f"--pids-limit={self.processes}")
        return options


DEFAULT_UMASK = "0077"
NO_NEW_PRIVILEGES_OPTION = "--security-opt=no-new-privileges"
#: Maximum characters per tagged chunk so multibyte lines stay under 16 KiB container log splits.
_LOG_CHUNK_CHARS = 4000


def container_security_options() -> list[str]:
    """Return runtime security options matching local worker ``no_new_privs`` confinement."""
    return [NO_NEW_PRIVILEGES_OPTION]


def container_command(
    command: Sequence[str], *, log_token: str | None = None
) -> list[str]:
    """Wrap ``command`` with ``umask 0077`` and capture-time ``stderr`` into ``stdout``.

    When ``log_token`` is set, every emitted line or chunk is tagged at the source with a
    monotonic sequence number so remote log collectors that reorder upload batches or streams
    can be reassembled in emission order.
    """
    items = list(command)
    if not items:
        raise PlacementRefused("an overflow executor needs a command after --")
    if log_token is None:
        return [
            "/bin/sh",
            "-c",
            f"umask {DEFAULT_UMASK} && exec 2>&1 && exec \"$@\"",
            "agcoord",
            *items,
        ]
    if not re.fullmatch(r"[A-Za-z0-9_-]+", log_token):
        raise ValueError(f"invalid log_token: {log_token!r}")
    awk_body = (
        "BEGIN{n=0}{s=$0;"
        f"while(length(s)>{_LOG_CHUNK_CHARS}){{"
        f'printf "%s:%d:p:%s\\n",t,n++,substr(s,1,{_LOG_CHUNK_CHARS});'
        f"s=substr(s,{_LOG_CHUNK_CHARS + 1})"
        "}"
        'printf "%s:%d:c:%s\\n",t,n++,s'
    )
    script = (
        f"umask {DEFAULT_UMASK} || exit\n"
        "exec 4>&1\n"
        "rc=$(\n"
        "  {\n"
        '    { "$@" 2>&1 3>&- 4>&-; echo $? >&3; } | {\n'
        "      if awk 'BEGIN{fflush()}' </dev/null >/dev/null 2>&1; then\n"
        f"        awk -v t='{log_token}' '{awk_body};fflush()}}' 3>&- >&4 2>&4\n"
        "      elif command -v awk >/dev/null 2>&1; then\n"
        f"        awk -v t='{log_token}' '{awk_body}}}' 3>&- >&4 2>&4\n"
        "      else\n"
        "        n=0\n"
        '        while IFS= read -r l || [ -n "$l" ]; do\n'
        f"          printf '%s:%d:c:%s\\n' '{log_token}' \"$n\" \"$l\"\n"
        "          n=$((n+1))\n"
        "        done 3>&- >&4 2>&4\n"
        "      fi\n"
        "    }\n"
        "  } 3>&1\n"
        ")\n"
        'exit "$rc"'
    )
    return ["/bin/sh", "-c", script, "agcoord", *items]


def container_environment(
    environment: Mapping[str, str],
    passed_environment: Sequence[str],
    limits: ContainerLimits,
) -> dict[str, str]:
    """Forward selected variables, advertising applied scratch at its container path.

    When the placement carries a declared gate environment, only the passed names that
    the repository also declares are forwarded.
    """
    selected = {name: environment[name] for name in passed_environment if name in environment}
    declared = environment.get(OVERFLOW_GATE_ENVIRONMENT_ENV)
    if declared is not None:
        try:
            names = json.loads(declared)
        except ValueError:
            names = None
        if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            raise PlacementRefused(f"{OVERFLOW_GATE_ENVIRONMENT_ENV} is not a list of names")
        selected = {name: value for name, value in selected.items() if name in names}
    if limits.tmpfs is not None:
        selected.update({name: "/tmp" for name in ("TMPDIR", "TMP", "TEMP")})
    return selected


def repository_root(checkout: str | os.PathLike[str]) -> Path:
    """Return the top of the working tree that contains ``checkout``."""
    completed = subprocess.run(
        ["git", "-C", str(checkout), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise PlacementRefused(f"{checkout} is not inside a Git working tree")
    return Path(completed.stdout.strip())


def has_repository_config(checkout: str | os.PathLike[str]) -> bool:
    """Say whether the working tree declares itself able to run in an overflow pool."""
    try:
        return (repository_root(checkout) / REPOSITORY_CONFIG).is_file()
    except ExecutorError:
        return False


def load_repository_config(root: Path) -> RepositoryOverflow:
    """Read the file through which a repository opts in to overflow."""
    path = root / REPOSITORY_CONFIG
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise PlacementRefused(
            f"{REPOSITORY_CONFIG} is missing; the repository has not opted in to overflow"
        ) from exc
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise PlacementRefused(f"cannot read {REPOSITORY_CONFIG}: {exc}") from exc
    if not isinstance(document, dict) or set(document) - {
        "dockerfile",
        "context",
        "image",
        "caches",
        "read_only_rootfs",
    }:
        raise PlacementRefused(
            f"{REPOSITORY_CONFIG} must be an object with only dockerfile, context, image, "
            "caches, or read_only_rootfs"
        )
    caches = validate_cache_names(document["caches"]) if "caches" in document else ()
    if "read_only_rootfs" in document:
        raw_read_only = document["read_only_rootfs"]
        if not isinstance(raw_read_only, bool):
            raise PlacementRefused(
                f"{REPOSITORY_CONFIG} read_only_rootfs must be a JSON boolean"
            )
        read_only_rootfs = raw_read_only
    else:
        read_only_rootfs = False
    dockerfile = document.get("dockerfile")
    image = document.get("image")
    if (dockerfile is None) == (image is None):
        raise PlacementRefused(f"{REPOSITORY_CONFIG} must name exactly one of dockerfile or image")
    if dockerfile is not None:
        if (
            not isinstance(dockerfile, str)
            or not dockerfile.strip()
            or Path(dockerfile).is_absolute()
        ):
            raise PlacementRefused(
                f"{REPOSITORY_CONFIG} dockerfile must be a relative path in the repository"
            )
        resolved_root = root.resolve()
        selected = (root / dockerfile).resolve()
        if resolved_root not in selected.parents or not selected.is_file():
            raise PlacementRefused(
                f"{REPOSITORY_CONFIG} dockerfile must be an existing file in the repository"
            )
        if "context" in document:
            raw_context = document["context"]
            if (
                not isinstance(raw_context, str)
                or not raw_context.strip()
                or Path(raw_context).is_absolute()
            ):
                raise PlacementRefused(
                    f"{REPOSITORY_CONFIG} context must be a relative directory in the repository"
                )
            selected_context = (root / raw_context).resolve()
            if (
                (
                    selected_context != resolved_root
                    and resolved_root not in selected_context.parents
                )
                or not selected_context.is_dir()
            ):
                raise PlacementRefused(
                    f"{REPOSITORY_CONFIG} context must be an existing directory in the repository"
                )
        else:
            selected_context = selected.parent
        return RepositoryOverflow(
            dockerfile=selected,
            image=None,
            context=selected_context,
            caches=caches,
            read_only_rootfs=read_only_rootfs,
        )
    if "context" in document:
        raise PlacementRefused(f"{REPOSITORY_CONFIG} context is allowed only with dockerfile")
    if not isinstance(image, str) or not image.strip() or any(c.isspace() for c in image):
        raise PlacementRefused(f"{REPOSITORY_CONFIG} image must be one image reference")
    return RepositoryOverflow(
        dockerfile=None,
        image=image,
        context=None,
        caches=caches,
        read_only_rootfs=read_only_rootfs,
    )


def _git_listed_files(root: Path, *flags: str) -> set[str]:
    completed = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", *flags],
        capture_output=True,
    )
    if completed.returncode != 0:
        raise BuildContextError("cannot list the working tree's files")
    return {os.fsdecode(name) for name in completed.stdout.split(b"\0") if name}


def _listed_source_files(root: Path) -> tuple[list[str], set[str]]:
    """Return sorted working-tree candidate paths together with the tracked subset."""
    tracked = _git_listed_files(root, "--cached")
    untracked = _git_listed_files(root, "--others", "--exclude-standard") - tracked
    return sorted(tracked | untracked), tracked


def _missing_tracked_file_error(name: str, exact_head: str | bool) -> BuildContextError:
    if isinstance(exact_head, str) and exact_head:
        return BuildContextError(
            f"cannot build the job's image for exact head {exact_head} because tracked "
            f"file {name} is missing from the working tree"
        )
    return BuildContextError(
        f"cannot build the job's image because tracked file {name} is missing from the "
        "exact-head working tree"
    )


def source_files(root: Path, *, exact_head: str | bool = False) -> list[str]:
    """List the working tree's tracked and untracked files, never its ignored ones.

    A clean exact head lists every tracked file of the commit; a check without an exact
    head lists the working state, omitting deleted files.  Ignored files, which is where
    local secrets live, never leave this machine.
    """
    names, tracked = _listed_source_files(root)
    present: list[str] = []
    for name in names:
        try:
            os.lstat(root / name)
        except (FileNotFoundError, NotADirectoryError) as exc:
            if name in tracked and exact_head:
                raise _missing_tracked_file_error(name, exact_head) from exc
            continue
        except OSError as exc:
            raise BuildContextError(
                f"cannot inspect {name} for the build context: {exc.strerror or exc}"
            ) from exc
        present.append(name)
    return present


class _ContextFileReader:
    """Wrap an open worktree file so read errors become :class:`BuildContextError`."""

    def __init__(self, handle: IO[bytes], name: str) -> None:
        self._handle = handle
        self._name = name

    def read(self, size: int = -1) -> bytes:
        try:
            return self._handle.read(size)
        except OSError as exc:
            raise BuildContextError(
                f"cannot read {self._name} for the build context: {exc.strerror or exc}"
            ) from exc


def _write_tar_entry(
    archive: tarfile.TarFile,
    entry: tarfile.TarInfo,
    fileobj: IO[bytes] | _ContextFileReader | None,
    *,
    name: str,
) -> None:
    try:
        archive.addfile(entry, fileobj)  # type: ignore[arg-type]
    except (BrokenPipeError, BuildContextError):
        raise
    except (OSError, tarfile.TarError) as exc:
        detail = exc.strerror if isinstance(exc, OSError) and exc.strerror else str(exc)
        raise BuildContextError(
            f"cannot write {name} to the build context: {detail}"
        ) from exc


def _add_context_entry(
    archive: tarfile.TarFile,
    root: Path,
    name: str,
    *,
    is_tracked: bool,
    exact_head: str | bool,
) -> bool:
    """Add one working-tree path to ``archive``; return False when a vanished file is skipped."""
    path = root / name
    arcname = f"workspace/{name}"
    try:
        details = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError) as exc:
        if is_tracked and exact_head:
            raise _missing_tracked_file_error(name, exact_head) from exc
        return False
    except OSError as exc:
        raise BuildContextError(
            f"cannot inspect {name} for the build context: {exc.strerror or exc}"
        ) from exc

    if stat.S_ISLNK(details.st_mode):
        try:
            target = os.readlink(path)
        except (FileNotFoundError, NotADirectoryError) as exc:
            if is_tracked and exact_head:
                raise _missing_tracked_file_error(name, exact_head) from exc
            return False
        except OSError as exc:
            raise BuildContextError(
                f"cannot read symbolic link {name} for the build context: {exc.strerror or exc}"
            ) from exc
        entry = tarfile.TarInfo(arcname)
        entry.type = tarfile.SYMTYPE
        entry.linkname = target
        entry.mode = 0o777
        entry.mtime = int(details.st_mtime)
        _write_tar_entry(archive, entry, None, name=name)
        return True

    if stat.S_ISDIR(details.st_mode):
        entry = tarfile.TarInfo(arcname)
        entry.type = tarfile.DIRTYPE
        entry.mode = stat.S_IMODE(details.st_mode)
        entry.mtime = int(details.st_mtime)
        _write_tar_entry(archive, entry, None, name=name)
        return True

    if not stat.S_ISREG(details.st_mode):
        raise BuildContextError(
            f"cannot include non-regular file {name} in the build context"
        )

    open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, open_flags)
    except (FileNotFoundError, NotADirectoryError) as exc:
        if is_tracked and exact_head:
            raise _missing_tracked_file_error(name, exact_head) from exc
        return False
    except OSError as exc:
        raise BuildContextError(
            f"cannot read {name} for the build context: {exc.strerror or exc}"
        ) from exc

    with os.fdopen(fd, "rb") as handle:
        try:
            opened_details = os.fstat(handle.fileno())
        except OSError as exc:
            raise BuildContextError(
                f"cannot inspect {name} for the build context: {exc.strerror or exc}"
            ) from exc
        if not stat.S_ISREG(opened_details.st_mode):
            raise BuildContextError(
                f"cannot include non-regular file {name} in the build context"
            )
        try:
            entry = archive.gettarinfo(arcname=arcname, fileobj=handle)
        except (OSError, tarfile.TarError) as exc:
            raise BuildContextError(
                f"cannot add {name} to the build context: {exc}"
            ) from exc
        _write_tar_entry(archive, entry, _ContextFileReader(handle, name), name=name)
    return True


def write_build_context(
    root: Path,
    toolchain: str,
    stream: IO[bytes],
    *,
    caches: Sequence[str] | None = None,
    exact_head: str | bool = False,
) -> int:
    """Write a build context that adds the source as one layer on the toolchain image.

    The image only copies files: nothing is compiled at build time, because a job
    overflows exactly when this machine's CPUs are busy.  When the repository declares
    named caches, empty writable ``/cache/<NAME>`` directories are also copied into the
    image so overflow jobs see the same paths as local-image runs.  Returns the number of
    source files written.
    """
    if caches is None:
        selected_caches = (
            load_repository_config(root).caches
            if os.path.lexists(root / REPOSITORY_CONFIG)
            else ()
        )
    else:
        selected_caches = validate_cache_names(list(caches), subject="build context caches")
    sorted_caches = sorted(selected_caches)
    cache_instruction = f"COPY cache {CACHE_DIR}\n" if sorted_caches else ""
    dockerfile = (
        f"FROM {toolchain}\n"
        f"COPY workspace {WORKSPACE}\n"
        f"{cache_instruction}"
        f"WORKDIR {WORKSPACE}\n"
    ).encode()
    names, tracked = _listed_source_files(root)
    written = 0
    try:
        with tarfile.open(fileobj=stream, mode="w|") as archive:
            info = tarfile.TarInfo("Dockerfile")
            info.size = len(dockerfile)
            info.mode = 0o644
            _write_tar_entry(archive, info, io.BytesIO(dockerfile), name="Dockerfile")
            directory = tarfile.TarInfo("workspace")
            directory.type = tarfile.DIRTYPE
            directory.mode = 0o755
            _write_tar_entry(archive, directory, None, name="workspace")
            for name in names:
                if _add_context_entry(
                    archive,
                    root,
                    name,
                    is_tracked=name in tracked,
                    exact_head=exact_head,
                ):
                    written += 1
            if sorted_caches:
                cache_root = tarfile.TarInfo("cache")
                cache_root.type = tarfile.DIRTYPE
                cache_root.mode = 0o755
                _write_tar_entry(archive, cache_root, None, name="cache")
                for cache_name in sorted_caches:
                    entry = tarfile.TarInfo(f"cache/{cache_name}")
                    entry.type = tarfile.DIRTYPE
                    # Non-root USER images need writable /cache/<NAME> without changing USER.
                    entry.mode = 0o777
                    _write_tar_entry(archive, entry, None, name=f"cache/{cache_name}")
    except (BrokenPipeError, BuildContextError):
        raise
    except (OSError, tarfile.TarError) as exc:
        detail = exc.strerror if isinstance(exc, OSError) and exc.strerror else str(exc)
        raise BuildContextError(f"cannot write the build context: {detail}") from exc
    return written


@dataclass(frozen=True)
class EnforcementTarget:
    """Which kinds of claim one kind of destination can enforce.

    ``dependencies`` lists limits the destination can apply only together with another:
    ``(dependent, base, explanation)`` over :class:`ContainerLimits` field names.
    ``executable_tmpfs`` says whether it can guarantee executable scratch.
    """

    description: str
    kinds: frozenset[str]
    dependencies: tuple[tuple[str, str, str], ...] = ()
    executable_tmpfs: bool = True


#: A Docker or Podman container, which every executor that starts one itself can limit.
CONTAINER = EnforcementTarget(
    description="a container",
    kinds=frozenset({"cpu", "memory", "memory-high", "swap", "tmpfs", "inodes", "processes"}),
    dependencies=(
        ("swap", "memory", "a swap claim needs a memory claim"),
        ("tmpfs_inodes", "tmpfs", "an inode claim needs a tmpfs claim"),
    ),
)


def container_limits(
    resources: Mapping[str, int],
    contract: Mapping[str, Mapping[str, object]],
    target: EnforcementTarget = CONTAINER,
) -> ContainerLimits:
    """Translate a job's enforced claims into limits the target can apply, or refuse.

    Enforcement of a placed job is delegated to the executor.  A ``required`` claim of a
    kind the target cannot limit is refused rather than run unenforced; a best-effort one
    is skipped, as it would be on a host whose backend is unavailable.
    """
    selected: dict[str, int] = {}
    tmpfs_exec = False
    for name, units in resources.items():
        binding = contract.get(name, {})
        mode = binding.get("mode", "admission-only")
        if mode == "admission-only":
            continue
        kind = str(binding.get("kind"))
        field = {
            "cpu": "cpus",
            "memory": "memory",
            "memory-high": "memory_reservation",
            "swap": "swap",
            "tmpfs": "tmpfs",
            # Inodes are enforceable only as the inode limit of a claimed tmpfs.
            "inodes": "tmpfs_inodes",
            "processes": "processes",
        }.get(kind)
        if field is None or kind not in target.kinds:
            if mode == "required":
                raise PlacementRefused(
                    f"required claim {name} of kind {kind} cannot be enforced in "
                    f"{target.description}"
                )
            continue
        if kind == "tmpfs":
            executable = binding.get("exec", False) is True
            if executable and not target.executable_tmpfs:
                if mode == "required":
                    raise PlacementRefused(
                        f"required claim {name} needs executable scratch, which cannot "
                        f"be guaranteed in {target.description}"
                    )
                continue
            tmpfs_exec = executable
        selected[field] = units
    limits = ContainerLimits(**selected, tmpfs_exec=tmpfs_exec)
    for dependent, base, subject in target.dependencies:
        if getattr(limits, dependent) is not None and getattr(limits, base) is None:
            raise PlacementRefused(f"{subject} to be enforced in {target.description}")
    return limits


OVERFLOW_PRIVILEGED_ENV = "AGCOORD_OVERFLOW_PRIVILEGED"
#: The exact 40-hex commit SHA when the placed run is bound to an exact head.
OVERFLOW_HEAD_ENV = "AGCOORD_OVERFLOW_HEAD"
#: The declared gate environment of a placed full or land gate: a JSON list of names.
OVERFLOW_GATE_ENVIRONMENT_ENV = "AGCOORD_OVERFLOW_GATE_ENVIRONMENT"
#: The execution shape chosen by the broker's CSP placement engine (`"host"` when synthesized).
PLACEMENT_SHAPE_ENV = "AGCOORD_PLACEMENT_SHAPE"
#: The synthesized continuous pass-through shape name when `shapes` is omitted on a pool.
HOST_PLACEMENT_SHAPE = "host"


def exact_head_from_environment(environment: Mapping[str, str]) -> str | bool:
    """Return the exact commit SHA (or True for full/land) when bound to an exact head."""
    head = environment.get(OVERFLOW_HEAD_ENV, "").strip()
    if head:
        return head
    return environment.get("AGCOORD_RUN_KIND") in {"full", "land"}


@dataclass(frozen=True)
class Placement:
    """What the broker told an executor about the placed job it must run."""

    run_id: str
    max_runtime: int
    max_start_wait: int
    resources: Mapping[str, int]
    limits: ContainerLimits
    privileged: bool = False
    exact_head: str | bool = False
    placement_shape: str | None = None

    def machine_cpus(self) -> int | None:
        """CPUs a machine created for this job needs.

        An enforced CPU claim decides it.  Otherwise the claim named ``cpu`` does, by the
        same convention the pool's budget uses, so that a job whose claims are only
        admission units still gets a machine of the size it asked for.
        """
        return self.limits.cpus or self.resources.get("cpu")

    def machine_memory(self) -> int | None:
        """Bytes of memory a machine created for this job needs, by the same rule."""
        return self.limits.memory or self.resources.get("memory")


def placement(
    environment: Mapping[str, str],
    target: EnforcementTarget = CONTAINER,
) -> Placement:
    """Read the run ID, start wait, runtime limit, and claims the broker gave a placed job's executor."""
    try:
        run_id = environment["AGCOORD_RUN_ID"]
        max_runtime = int(environment["AGCOORD_OVERFLOW_MAX_RUNTIME"])
        max_start_wait = int(environment["AGCOORD_OVERFLOW_MAX_START_WAIT"])
        resources = json.loads(environment["AGCOORD_OVERFLOW_RESOURCES"])
        contract = json.loads(environment["AGCOORD_OVERFLOW_CONTRACT"])
    except (KeyError, ValueError) as exc:
        raise PlacementRefused(
            "this command is an overflow executor and must be started by the broker "
            "for a job placed in an overflow pool"
        ) from exc
    raw_privileged = environment.get(OVERFLOW_PRIVILEGED_ENV, "0")
    if (
        max_runtime <= 0
        or max_start_wait <= 0
        or not isinstance(resources, dict)
        or not isinstance(contract, dict)
        or raw_privileged not in {"", "0", "1"}
    ):
        raise PlacementRefused("the broker's overflow placement is invalid")
    raw_shape = environment.get(PLACEMENT_SHAPE_ENV, "").strip()
    return Placement(
        run_id=run_id,
        max_runtime=max_runtime,
        max_start_wait=max_start_wait,
        resources=resources,
        limits=container_limits(resources, contract, target),
        privileged=raw_privileged == "1",
        exact_head=exact_head_from_environment(environment),
        placement_shape=raw_shape or None,
    )


def attempt_name(run_id: str) -> str:
    """Return the name of this executor's attempt at a placed run: its run ID and a new token.

    The broker places a run that did not start again under the same run ID as soon as its
    executor exits, while the cleanup that executor handed to a detached process may still
    be deleting what it created elsewhere.  An executor therefore names everything it
    creates elsewhere after its attempt, never after the run alone, so that a new attempt
    never meets a name an earlier one still holds and a cleanup reaches only its own
    attempt's resources.
    """
    return f"{run_id}-{secrets.token_hex(4)}"


def container_tool(preferred: str | None = None) -> str:
    """Return the local container tool: the one asked for, else Docker, else Podman."""
    for candidate in [preferred] if preferred else ["docker", "podman"]:
        if shutil.which(candidate):
            return candidate
    raise ExecutorError(
        "overflow needs Docker or Podman on this machine to build the job's image"
    )


def build_toolchain(
    tool: str,
    root: Path,
    config: RepositoryOverflow,
    in_use: ImagesInUse,
    *,
    timeout: float | None = None,
) -> str:
    """Return a local reference to the repository's toolchain image, building it if needed.

    A Dockerfile is built with the tool's own layer cache and tagged by its image ID, so
    an unchanged toolchain is found again without rebuilding or re-sending it.  A build that
    takes longer than ``timeout`` seconds is stopped with :class:`subprocess.TimeoutExpired`.

    ``in_use`` is what :meth:`LocalImages.in_use` gives.  The image stays only while that lock is
    held, so the caller goes on holding it until it needs the image no more.
    """
    if not isinstance(in_use, ImagesInUse):
        raise TypeError(f"in_use must come from LocalImages.in_use(), not {in_use!r}")
    in_use.require_held()
    if config.image is not None:
        return config.image
    assert config.dockerfile is not None
    context = config.context if config.context is not None else config.dockerfile.parent
    deadline = None if timeout is None else time.monotonic() + timeout
    completed = subprocess.run(
        [tool, "build", "-q", "-f", str(config.dockerfile), str(context)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
        timeout=timeout,
    )
    image_id = completed.stdout.strip().removeprefix("sha256:")
    if completed.returncode != 0 or not image_id:
        raise ExecutorError(f"cannot build the toolchain image from {config.dockerfile}")
    reference = f"agcoord-toolchain:{image_id[:24]}"
    tag_command = [tool, "tag", image_id, reference]
    remaining: float | None = None
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            raise subprocess.TimeoutExpired(tag_command, timeout if timeout is not None else 0.0)
    tagged = subprocess.run(
        tag_command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
        timeout=remaining,
    )
    if tagged.returncode != 0:
        detail = tagged.stderr.strip()
        raise ExecutorError(
            f"cannot tag the toolchain image: {detail}" if detail else "cannot tag the toolchain image"
        )
    return reference


def build_job_image(
    tool: str,
    root: Path,
    toolchain: str,
    image: str,
    *,
    caches: Sequence[str] | None = None,
    exact_head: str | bool = False,
) -> int:
    """Build the job's image on this machine and return the number of source files in it."""
    build = subprocess.Popen(
        [tool, "build", "-q", "-t", image, "-"],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
    )
    assert build.stdin is not None
    try:
        count = write_build_context(
            root, toolchain, build.stdin, caches=caches, exact_head=exact_head
        )
        build.stdin.close()
    except BrokenPipeError:
        count = 0
    except BaseException:
        build.kill()
        with contextlib.suppress(OSError):
            build.stdin.close()
        build.wait()
        raise
    if build.wait() != 0:
        raise ExecutorError("cannot build the job's image")
    return count


def command_line(arguments: Sequence[str]) -> list[str]:
    """Return the carried command that follows the executor's own ``--`` separator.

    Argument parsers differ on whether the separator itself is kept, so one leading
    ``--`` is dropped when present.
    """
    command = list(arguments[1:] if arguments[:1] == ["--"] else arguments)
    if not command:
        raise PlacementRefused("an overflow executor needs a command after --")
    return command
