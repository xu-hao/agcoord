"""Unpacked copies of the images repositories declare, kept below the state directory.

A repository names its toolchain image in ``.agcoord/overflow.json``.  ``agc image prepare`` has the
container tool build or fetch that image, as the overflow executors do, and unpacks its files
into a directory once per content ID, so that they can be used without a container:

    images/
        store.lock           held while an image is unpacked, evicted or deleted
        ID.lock              held while that image is checked, unpacked or removed
        ID/rootfs/           the image's files
        ID/image.json        what was unpacked; every use compares rootfs/ with it
        ID/use.json          when the copy was last used, and by which processes
        .incoming-ID/        an unpack that is running or was killed
        .removed-ID-TOKEN/   a copy that lost its name: deleted as soon as no process uses it

A directory named after an image is complete: it is flushed to disk before it gets that name, and
loses the name before any of it is deleted.  Whoever holds the store's lock owns everything under
the other two names.  Lock files stay, because a process may already have opened one.

A preparation holds three locks, always taken in this order: the container tool's images, shared
(``overflow-images/images.lock`` in the same state directory, see
:mod:`agcoord.overflow_local_images`), from before the build until the export is over; the image's;
and the store's.  Nothing asks for the first while it holds one of the other two.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import stat
import subprocess
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .overflow_image import (
    ExecutorError,
    RepositoryOverflow,
    build_toolchain,
    container_tool,
    load_repository_config,
    repository_root,
)
from .overflow_local_images import ImagesInUse, LocalImages
from .queue import CoordinatorError, _process_start_token, _same_process

DIRECTORY = "images"
#: Owner-only configuration file beside ``config.json``, read only by ``agc image``.
CONFIG_FILENAME = "images.json"
#: The most the store holds unless ``images.json`` says otherwise, as for gate trees.
DEFAULT_LIMIT = 20 * 1024**3
#: An unpack leaves the disk at most this full, so that ``df``, which rounds up, stays below 90%.
MAX_DISK_PERCENT = 89
#: How often a preparation is tried, and how long all of its attempts may take together.
ATTEMPTS = 3
TIME_LIMIT = 15 * 60.0
RETRY_PAUSE = 2.0
#: How often a waiting process looks at a lock, and at the disk while an image is unpacked.
LOCK_INTERVAL = 0.2
WATCH_INTERVAL = 1.0
#: How long removing a container may take, which also has to happen once the time is over.
CLEANUP_TIMEOUT = 10.0

_INCOMING = ".incoming-"
_IMAGE_ID = re.compile(r"[0-9a-f]{64}")
_COPY_NAME = re.compile(r"(?:\.removed-)?([0-9a-f]{64})(?:-[0-9a-f]+)?")
#: Directories the local-image sandbox mounts over, which the read-only rootfs must contain.
MOUNT_POINTS = ("workspace", "tmp", "proc", "dev", "sys", "etc", "cache", "run")
#: Files the local-image sandbox mounts over, so host name resolution works in the image.
MOUNT_FILES = ("etc/resolv.conf", "etc/hosts")
_RECORD_KEYS = {
    "id", "environment", "user", "working_directory", "listing", "entries", "bytes"
}  # fmt: skip


class StepFailed(Exception):
    """One named step of preparing an image failed."""

    def __init__(self, step: str, detail: str) -> None:
        self.step = step
        # A tool may print any number of lines, and an incident is one line.
        self.detail = " ".join(detail.split())[:500]
        super().__init__(f"{step}: {self.detail}")


class ImageUnavailable(RuntimeError):
    """No attempt to prepare the image succeeded; nothing can be used in its place."""

    def __init__(
        self,
        message: str,
        *,
        step: str | None = None,
        detail: str | None = None,
    ) -> None:
        super().__init__(message)
        self.step = step
        self.detail = detail


@contextlib.contextmanager
def _step(name: str) -> Iterator[None]:
    """Report what goes wrong in the block as a failure of this step."""
    try:
        yield
    except subprocess.TimeoutExpired as error:
        raise StepFailed(name, "it was stopped, as the time for all attempts is over") from error
    except (OSError, ExecutorError) as error:
        raise StepFailed(name, str(error)) from error


class _Deadline:
    """The end of the time that all attempts of one command share."""

    def __init__(self, seconds: float) -> None:
        self._end = time.monotonic() + seconds

    def left(self) -> float:
        return max(self._end - time.monotonic(), 0.0)


def _run(command: Sequence[str], timeout: float) -> str:
    """Return what a command printed, or raise what it wrote to standard error."""
    done = subprocess.run(
        command,
        check=False,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=timeout,
    )
    if done.returncode != 0:
        raise ExecutorError(done.stderr.strip() or f"{command[0]} exited {done.returncode}")
    return done.stdout


def size_text(count: int) -> str:
    return f"{count / 1024**3:.2f} GiB"


def image_config_path(state_dir: str | os.PathLike[str]) -> Path:
    """Return the optional owner-only image-store configuration beside ``config.json``."""
    return Path(state_dir) / CONFIG_FILENAME


def parse_store_limit_config(
    state_dir: str | os.PathLike[str],
    *,
    filename: str,
    key: str,
    error_code: str,
    subject: str,
    default: int = DEFAULT_LIMIT,
) -> int:
    """Read a positive integer byte-limit key from an owner-only store JSON config file."""
    path = Path(state_dir) / filename
    try:
        raw_text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return default
    except (OSError, UnicodeError) as error:
        raise CoordinatorError(
            f"cannot read {subject} configuration {path}: {error}",
            code=error_code,
        ) from error
    try:
        document = json.loads(raw_text)
    except json.JSONDecodeError as error:
        raise CoordinatorError(
            f"{subject} configuration {path} is not valid JSON: {error}",
            code=error_code,
        ) from error
    if not isinstance(document, dict):
        raise CoordinatorError(
            f"{subject} configuration {path} must be one JSON object",
            code=error_code,
        )
    unknown = sorted(set(document) - {key})
    if unknown:
        raise CoordinatorError(
            f"{subject} configuration {path} has unknown keys: {', '.join(unknown)}",
            code=error_code,
        )
    if key not in document:
        return default
    value = document[key]
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value < 2**63:
        raise CoordinatorError(
            f"{subject} configuration {path} {key} must be "
            "a positive whole number of bytes",
            code=error_code,
        )
    return value


def load_image_store_limit(state_dir: str | os.PathLike[str]) -> int:
    """Read ``image_store_limit`` from ``images.json``, or return :data:`DEFAULT_LIMIT`."""
    return parse_store_limit_config(
        state_dir,
        filename=CONFIG_FILENAME,
        key="image_store_limit",
        error_code="image-config-invalid",
        subject="image store",
        default=DEFAULT_LIMIT,
    )


@dataclass(frozen=True)
class _Image:
    """What the container tool says about an image."""

    id: str
    size: int
    #: The settings an image keeps outside its files.
    settings: Mapping[str, object]


@dataclass(frozen=True)
class Copy:
    """One row of a listing. A displayed size is never an admission measurement."""

    path: Path
    image_id: str
    bytes: int | None
    last_used: float
    processes: list[int]
    size_source: str = "measured"

    @property
    def published(self) -> bool:
        return self.path.name == self.image_id

    def as_dict(self) -> dict[str, object]:
        moment = datetime.fromtimestamp(self.last_used, UTC)
        row = {
            "image": self.image_id,
            "bytes": self.bytes,
            "last_used": moment.isoformat(timespec="seconds"),
            "processes": self.processes,
            "published": self.published,
        }
        if self.size_source != "measured":
            row["size_source"] = self.size_source
        return row


class ImageStore:
    """The unpacked images of one state directory.

    ``say`` receives a line about anything that takes time, fails or is removed.
    """

    def __init__(self, state_dir: Path, *, limit: int | None, say: Callable[[str], None]) -> None:
        self.root = state_dir / DIRECTORY
        self.limit = DEFAULT_LIMIT if limit is None else limit
        self.say = say
        self._held_locks: set[str] = set()

    # What ``agc image`` does

    def prepare(self, checkout: Path, config: RepositoryOverflow) -> dict[str, object]:
        """Return a complete, checked copy of the image, unpacking it when there is none.

        The calling process is recorded as a user of the copy, which keeps it from being
        removed until that process has ended.
        """
        summary, _record = self.prepare_record(checkout, config)
        return summary

    def prepare_record(
        self, checkout: Path, config: RepositoryOverflow
    ) -> tuple[dict[str, object], dict[str, object]]:
        """Return ``(summary, record)`` for a complete, checked copy of the image."""
        deadline = _Deadline(TIME_LIMIT)
        for attempt in range(1, ATTEMPTS + 1):
            try:
                return self.prepare_once(checkout, config, deadline)
            except StepFailed as failure:
                self.say(f"attempt {attempt} of {ATTEMPTS} failed: {failure}")
                pause = RETRY_PAUSE * attempt
                if attempt == ATTEMPTS or deadline.left() <= pause:
                    raise ImageUnavailable(
                        "cannot prepare the repository's image: "
                        f"step {failure.step} failed on attempt {attempt} of {ATTEMPTS}: "
                        f"{failure.detail}",
                        step=failure.step,
                        detail=failure.detail,
                    ) from failure
                time.sleep(pause)
        raise AssertionError("unreachable")

    def prepare_once(
        self, checkout: Path, config: RepositoryOverflow, deadline: _Deadline
    ) -> tuple[dict[str, object], dict[str, object]]:
        """Run one attempt to prepare and verify the image within ``deadline``."""
        return self._prepare(checkout, config, deadline)

    def published(self) -> list[Copy]:
        """Return all published copies, including damaged ones, most recently used first."""
        return self._copies(include_retiring=False)

    def listed(self) -> list[Copy]:
        """Return published images and any set-aside copies still held by live processes."""
        return self._copies(include_retiring=True)

    def remove(self, prefix: str) -> str:
        """Delete the one image whose ID starts with the prefix, unless a process uses it."""
        if not prefix.strip():
            raise CoordinatorError(
                f"no unpacked image starts with {prefix!r}", code="image-unknown"
            )
        try:
            matches = [
                image_id
                for path, image_id in self._copy_paths()
                if path.name == image_id and image_id.startswith(prefix) and path.is_dir()
            ]
        except OSError as error:
            raise CoordinatorError(
                f"cannot read {self.root}: {error}", code="image-store-unreadable"
            ) from error
        if not matches:
            raise CoordinatorError(
                f"no unpacked image starts with {prefix!r}", code="image-unknown"
            )
        if len(matches) > 1:
            raise CoordinatorError(
                f"{len(matches)} unpacked images start with {prefix!r}; give more of the ID",
                code="image-ambiguous",
            )
        image_id = matches[0]
        path = self.root / image_id
        try:
            with self._locked("store", _Deadline(TIME_LIMIT)), _step("remove"):
                lock = self._try_lock(image_id)
                try:
                    if not path.exists():
                        raise CoordinatorError(
                            f"no unpacked image starts with {prefix!r}", code="image-unknown"
                        )
                    processes = _read_use(path)[1]
                    if lock is None or processes:
                        users = ", ".join(str(pid) for pid, _start in processes)
                        raise CoordinatorError(
                            f"image {image_id[:12]} is in use"
                            + (f" by process {users}" if users else ", being checked or unpacked"),
                            code="image-in-use",
                        )
                    try:
                        aside = self._set_aside(path)
                    except FileNotFoundError as error:
                        raise CoordinatorError(
                            f"no unpacked image starts with {prefix!r}", code="image-unknown"
                        ) from error
                    _delete_tree(aside)
                finally:
                    if lock is not None:
                        os.close(lock)
        except StepFailed as failure:
            raise CoordinatorError(
                f"cannot remove image {image_id[:12]}: {failure}", code="image-remove-failed"
            ) from failure
        return image_id

    # One attempt

    def _prepare(
        self, checkout: Path, config: RepositoryOverflow, deadline: _Deadline
    ) -> tuple[dict[str, object], dict[str, object]]:
        step = "build" if config.image is None else "fetch"
        with _step(step):
            tool = container_tool()
        # A placed job that ends removes toolchains that no pool uses, such as this one, so the
        # images stay in use until the export is over. This lock comes before the store's own.
        with _images_in_use(tool, self.root.parent, deadline, self.say) as in_use:
            with _step(step):
                image = _obtain(tool, checkout, config, in_use, deadline)
            with _step("check"):
                self.root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                self.root.mkdir(mode=0o700, exist_ok=True)
                # When the lock is taken, its holder swept before it began to unpack an image.
                if (lock := self._try_lock("store")) is not None:
                    try:
                        self._sweep(tool)
                    finally:
                        os.close(lock)
            path = self.root / image.id
            with self._locked(image.id, deadline):
                with _step("check"):
                    record = self._check(path)
                unpacked = record is None
                if record is None:
                    with self._locked("store", deadline) as lock:
                        if path.exists():
                            with _step("check"):
                                self.say(
                                    f"the copy of image {image.id[:12]} is damaged and will be unpacked again"
                                )
                                self._set_aside(path)
                        record = self._unpack(tool, image, lock, deadline)
                else:
                    with _step("check"):
                        _note_use(path)
        summary: dict[str, object] = {
            "image": image.id,
            "path": str(path / "rootfs"),
            "entries": record["entries"],
            "bytes": record["bytes"],
            "unpacked": unpacked,
        }
        return summary, record

    def _check(self, path: Path) -> dict[str, object] | None:
        """Return the record of a copy whose files still match it, or None when absent/damaged."""
        if not path.exists():
            return None
        record = _read_record(path)
        rootfs = path / "rootfs"
        with contextlib.suppress(OSError):
            if (
                record is not None
                and _has_mount_points(rootfs)
                and _listing(rootfs)[0] == record["listing"]
            ):
                return record
        return None

    def _unpack(
        self, tool: str, image: _Image, lock: int, deadline: _Deadline
    ) -> dict[str, object]:
        """Unpack and publish an image. The caller holds the image's lock and the store's."""
        with _step("unpack"):
            self._sweep(tool)
            self._make_room(image.size, unpacked=False)
            self.say(f"unpacking image {image.id[:12]}")
            incoming = self.root / f"{_INCOMING}{image.id}"
            root = incoming / "rootfs"
            try:
                root.mkdir(mode=0o700, parents=True)
                root.chmod(0o755)
                self._export(tool, image.id, root, lock, deadline)
                # Ensure the read-only rootfs carries every mount point bwrap binds over.
                _ensure_mount_points(root)
                # Nobody could check a directory that its own owner may not read.
                _open_directories(root, 0o500)
                listing, entries, size = _listing(root)
                record = {
                    "id": image.id,
                    **image.settings,
                    "listing": listing,
                    "entries": entries,
                    "bytes": size,
                }
                (incoming / "image.json").write_text(json.dumps(record, indent=1), encoding="utf-8")
                _note_use(incoming)
                # A rename can reach the disk before the files it publishes, so flush them first.
                _run(["sync", "--file-system", str(incoming)], deadline.left())
                self._make_room(size, unpacked=True)
                incoming.rename(self.root / image.id)
            except BaseException:
                _delete_tree(incoming)
                raise
        return record

    def _export(
        self, tool: str, image_id: str, root: Path, lock: int, deadline: _Deadline
    ) -> None:
        """Stream the image's flattened files from the container tool into a directory.

        The container that this needs is never started.
        """
        container = self._container(image_id)
        _remove_container(tool, container)
        processes: list[subprocess.Popen[bytes]] = []
        with tempfile.TemporaryFile() as export_stderr:
            try:
                with _step("export"):
                    create = [tool, "create", "--name", container, "--network", "none"]
                    _run([*create, image_id, "true"], deadline.left())
                    export = subprocess.Popen(
                        [tool, "export", container],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=export_stderr,
                    )
                    processes.append(export)
                assert export.stdout is not None
                unpack = subprocess.Popen(
                    # Without root nobody can create devices, and a sandbox brings its own.
                    ["tar", "-x", "-p", "--no-same-owner", "--anchored", "--exclude=dev/*",
                     "--exclude=./dev/*", "-C", str(root)],
                    stdin=export.stdout,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    # While tar lives it holds the store's lock, even when this process is killed.
                    pass_fds=(lock,),
                )  # fmt: skip
                processes.append(unpack)
                export.stdout.close()
                while True:
                    try:
                        raw_errors = unpack.communicate(
                            timeout=min(WATCH_INTERVAL, deadline.left())
                        )[1]
                        break
                    except subprocess.TimeoutExpired:
                        if not deadline.left():
                            raise
                        # A tool may report less than it writes.
                        if self._disk_room() < 0:
                            raise StepFailed(
                                "unpack", f"the disk became more than {MAX_DISK_PERCENT}% full"
                            ) from None
                tar_errors = (raw_errors or b"").decode("utf-8", errors="replace").strip()

                def read_export_errors() -> str:
                    export_stderr.seek(0)
                    return export_stderr.read().decode("utf-8", errors="replace").strip()

                if unpack.returncode != 0:
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        export.wait(timeout=min(1.0, deadline.left()))
                    export_errors = read_export_errors()
                    if (
                        export.returncode not in (None, 0, -signal.SIGPIPE)
                        and not (export.returncode == 128 + signal.SIGPIPE and not export_errors)
                        and "broken pipe" not in export_errors.lower()
                        and "epipe" not in export_errors.lower()
                    ):
                        detail = f"{tool} export exited {export.returncode}"
                        if export_errors:
                            detail += f": {export_errors}"
                        raise StepFailed("export", detail)
                    raise StepFailed("unpack", tar_errors or f"tar exited {unpack.returncode}")
                with _step("export"):
                    status = export.wait(timeout=deadline.left())
                    if status != 0:
                        export_errors = read_export_errors()
                        detail = (
                            f"{tool} export exited {status}: {export_errors}"
                            if export_errors
                            else f"{tool} export exited {status}"
                        )
                        raise ExecutorError(detail)
            finally:
                for process in processes:
                    process.kill()
                    process.wait()
                _remove_container(tool, container)

    def _container(self, image_id: str) -> str:
        """Name the container an unpack uses, so that the next caller can remove a leftover."""
        store = hashlib.sha256(os.fsencode(self.root)).hexdigest()
        return f"agcoord-unpack-{store[:12]}-{image_id[:24]}"

    # What the store holds

    def _copy_paths(self) -> Iterator[tuple[Path, str]]:
        for path in self.root.iterdir() if self.root.exists() else ():
            name = _COPY_NAME.fullmatch(path.name)
            if name is not None:
                yield path, name[1]

    def _copies(self, *, include_retiring: bool) -> list[Copy]:
        copies = []
        try:
            for path, image_id in self._copy_paths():
                if path.name != image_id and (not include_retiring or not _read_use(path)[1]):
                    continue
                with contextlib.suppress(FileNotFoundError, NotADirectoryError):
                    copy = _listed_copy(path, image_id)
                    if copy.published or copy.processes:
                        copies.append(copy)
        except OSError as error:
            raise CoordinatorError(
                f"cannot read {self.root}: {error}", code="image-store-unreadable"
            ) from error
        return sorted(copies, key=lambda copy: copy.last_used, reverse=True)

    def _make_room(self, size: int, *, unpacked: bool) -> None:
        """Admit only on a complete measurement under the store lock.

        An eviction plan cannot tell us how much space was actually released. For
        example, an unlinked file can still be open. Check both bounds afresh.
        """
        with _step("room"):
            while True:
                sizes = {}
                for path, image_id in self._copy_paths():
                    with _measuring(path, image_id):
                        sizes[path, image_id] = _copy_size(path)
                # A live user can extend a file in place without changing its
                # directory. Require agreement across complete walks of the store.
                for (path, image_id), measured in sizes.items():
                    with _measuring(path, image_id):
                        if _copy_size(path) != measured:
                            raise _ScanChanged("size changed between scans")
                over_limit = sum(sizes.values()) + size - self.limit
                over_disk = (0 if unpacked else size) - self._disk_room()
                if over_limit <= 0 and over_disk <= 0:
                    return
                self._evict(sizes, size, over_limit, over_disk)

    def _evict(
        self, sizes: dict[tuple[Path, str], int], size: int, over_limit: int, over_disk: int
    ) -> None:
        """Remove the oldest idle copies only if their blocks could cover both deficits."""
        with contextlib.ExitStack() as held:
            evicted = []
            locked = set(self._held_locks)
            links: Counter[tuple[int, int]] = Counter()
            possible = 0
            for path, image_id in sorted(sizes, key=lambda item: _read_use(item[0])[0]):
                if over_limit <= 0 and possible >= over_disk:
                    break
                if path.name == image_id and image_id not in locked:
                    lock = self._try_lock(image_id)
                    if lock is None:
                        continue  # Another process is about to use it.
                    held.callback(os.close, lock)
                    locked.add(image_id)
                if _read_use(path)[1]:
                    continue
                evicted.append((path, image_id))
                over_limit -= sizes[path, image_id]
                if possible < over_disk:
                    with _measuring(path, image_id):
                        possible += _reclaimable(path, links)
            if over_limit > 0:
                raise StepFailed(
                    "room",
                    f"the image needs {size_text(size)}, which does not fit in the "
                    f"{size_text(self.limit)} the store may hold (image_store_limit)",
                )
            if possible < over_disk:
                raise StepFailed(
                    "room",
                    f"the image needs {size_text(size)}, which would leave the disk more than "
                    f"{MAX_DISK_PERCENT}% full",
                )
            for path, image_id in evicted:
                self.say(f"removing image {image_id[:12]}, the least recently used")
                _delete_tree(self._set_aside(path))

    def _disk_room(self) -> int:
        """Return how many bytes may be written before the disk is too full."""
        return disk_room(self.root)

    def _sweep(self, tool: str) -> None:
        """Delete what killed preparations and finished users of damaged copies left behind."""
        for path in list(self.root.glob(f"{_INCOMING}*")):
            _remove_container(tool, self._container(path.name.removeprefix(_INCOMING)))
            _delete_tree(path)
        for path in list(self.root.glob(".removed-*")):
            if not _read_use(path)[1]:
                _delete_tree(path)

    def _set_aside(self, path: Path) -> Path:
        """Take a copy's name away. A process that already uses the copy keeps its files."""
        return set_aside_directory(self.root, path)

    # Locks

    def _try_lock(self, name: str) -> int | None:
        """Return a descriptor that holds the lock, or None when another process holds it.

        The kernel drops the lock once every process that has the descriptor closed it or ended.
        """
        return try_flock(self.root, name)

    @contextlib.contextmanager
    def _locked(self, name: str, deadline: _Deadline) -> Iterator[int]:
        """Hold a lock, waiting for it while there is time."""
        with locked_file(self.root, name, deadline, self.say, self._held_locks) as descriptor:
            yield descriptor


def disk_room(root: Path, *, max_percent: int = MAX_DISK_PERCENT) -> int:
    """Return how many bytes may be written below ``root`` before the disk exceeds ``max_percent``."""
    disk = os.statvfs(root)
    used = disk.f_blocks - disk.f_bfree
    usable = used + disk.f_bavail
    return (usable * max_percent // 100 - used) * disk.f_frsize


def set_aside_directory(root: Path, path: Path, *, label: str | None = None) -> Path:
    """Atomically move ``path`` to a ``.removed-*`` name under ``root`` and fsync ``root``."""
    if path.name.startswith(".removed-"):
        return path
    prefix = label if label is not None else path.name
    aside = root / f".removed-{prefix}-{secrets.token_hex(4)}"
    path.rename(aside)
    # Otherwise a power loss could bring the name back after some files are gone.
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return aside


def try_flock(root: Path, name: str) -> int | None:
    """Return an exclusive flock descriptor on ``root/<name>.lock``, or None if contended."""
    descriptor = os.open(root / f"{name}.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(descriptor)
        return None
    return descriptor


@contextlib.contextmanager
def locked_file(
    root: Path,
    name: str,
    deadline: _Deadline,
    say: Callable[[str], None],
    held_locks: set[str] | None = None,
) -> Iterator[int]:
    """Acquire ``root/<name>.lock`` within ``deadline``, releasing it on exit."""
    with _step("wait"):
        descriptor = try_flock(root, name)
        if descriptor is None:
            say(f"waiting for another process that holds {root / name}.lock")
        while descriptor is None:
            if not deadline.left():
                raise StepFailed("wait", f"another process still holds {root / name}.lock")
            time.sleep(LOCK_INTERVAL)
            descriptor = try_flock(root, name)
    if held_locks is not None:
        held_locks.add(name)
    try:
        yield descriptor
    finally:
        if held_locks is not None:
            held_locks.discard(name)
        os.close(descriptor)


@contextlib.contextmanager
def _images_in_use(
    tool: str, state_dir: Path, deadline: _Deadline, say: Callable[[str], None]
) -> Iterator[ImagesInUse]:
    """Keep placed jobs that end from removing local images, waiting for one while there is time."""
    images = LocalImages.for_image_store(tool, state_dir, say=say)

    def wait() -> None:
        if not deadline.left():
            raise StepFailed(
                "wait", f"another process still holds {images.directory / 'images.lock'}"
            )
        time.sleep(LOCK_INTERVAL)

    with contextlib.ExitStack() as held:
        with _step("wait"):
            in_use = held.enter_context(images.in_use(wait=wait))
        yield in_use


def resolve_image_id(
    checkout: Path,
    *,
    state_dir: Path,
    say: Callable[[str], None],
    timeout: float = TIME_LIMIT,
) -> str:
    """Resolve the 64-hex content ID of the toolchain image declared in ``checkout``.

    ``state_dir`` is the coordinator's, whose placed jobs remove images from the container tool.
    """
    root = repository_root(checkout)
    config = load_repository_config(root)
    tool = container_tool()
    deadline = _Deadline(timeout)
    with _images_in_use(tool, state_dir, deadline, say) as in_use:
        return _obtain(tool, root, config, in_use, deadline).id


def _obtain(
    tool: str,
    checkout: Path,
    config: RepositoryOverflow,
    in_use: ImagesInUse,
    deadline: _Deadline,
) -> _Image:
    """Build or fetch the declared image, and return what the container tool says about it."""
    reference = build_toolchain(tool, checkout, config, in_use, timeout=deadline.left())
    inspect = [tool, "image", "inspect", reference]
    try:
        described = _run(inspect, deadline.left())
    except ExecutorError:
        if config.image is None:
            raise
        _run([tool, "pull", reference], deadline.left())
        described = _run(inspect, deadline.left())
    try:
        document = json.loads(described)[0]
        config_section = document.get("Config") or {}
        image = _Image(
            id=document["Id"].removeprefix("sha256:"),
            size=int(document["Size"]),
            settings={
                "environment": list(config_section.get("Env") or []),
                "user": str(config_section.get("User") or ""),
                "working_directory": str(config_section.get("WorkingDir") or "/"),
            },
        )
    except (ValueError, LookupError, TypeError, AttributeError) as error:
        raise ExecutorError(f"{tool} described {reference} in an unknown form") from error
    if _IMAGE_ID.fullmatch(image.id) is None:
        raise ExecutorError(f"{tool} gave {reference} the unknown content ID {image.id!r}")
    return image


def _remove_container(tool: str, name: str) -> None:
    """Remove a container if there is one. The next unpack of the image tries again."""
    with contextlib.suppress(OSError, subprocess.TimeoutExpired):
        subprocess.run(
            [tool, "rm", "-f", name],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=CLEANUP_TIMEOUT,
        )


class _ScanChanged(OSError):
    """The walk observed incompatible states of the same tree."""


def _blocks(details: os.stat_result, seen: dict[tuple[int, int], int]) -> int:
    """Count an inode once, even when unlinking another name changes its link count."""
    inode = (details.st_dev, details.st_ino)
    if inode in seen:
        if seen[inode] != details.st_blocks:
            raise _ScanChanged("allocation changed between hard links")
        return 0
    seen[inode] = details.st_blocks
    return details.st_blocks


def _listing(root: Path) -> tuple[str, int, int]:
    """Return a digest of every entry below a directory, their number, and the disk they use.

    The digest covers each entry's path, type, mode, size, link target and change time.  File
    contents are not read: the kernel renews the change time at every write, rename and change
    of mode, owner or times, and no process can set it.
    """
    digest = hashlib.sha256()
    entries = blocks = 0
    seen: dict[tuple[int, int], int] = {}
    pending = [(os.fsencode(root), b"")]
    while pending:
        directory, prefix = pending.pop()
        with os.scandir(directory) as scan:
            children = sorted(scan, key=lambda entry: entry.name)
        for entry in children:
            details = entry.stat(follow_symlinks=False)
            name = prefix + entry.name
            kind = stat.S_IFMT(details.st_mode)
            target = os.readlink(entry.path) if kind == stat.S_IFLNK else b""
            length = details.st_size if kind == stat.S_IFREG else 0
            digest.update(
                b"%b\0%o\0%d\0%d\0%b\0"
                % (name, details.st_mode, length, details.st_ctime_ns, target)
            )
            entries += 1
            if kind == stat.S_IFDIR:
                pending.append((entry.path, name + b"/"))
            blocks += _blocks(details, seen)
    return digest.hexdigest(), entries, blocks * 512


_METADATA_FILES = ("image.json", "use.json")
_TRANSIENT_METADATA = "use.json.new"


def _top_entries(root: str) -> dict[str, tuple[str, os.stat_result]]:
    """Snapshot non-metadata entries in a copy root, ignoring transient use.json.new."""
    entries: dict[str, tuple[str, os.stat_result]] = {}
    with os.scandir(root) as scan:
        for entry in scan:
            if entry.name == _TRANSIENT_METADATA or entry.name in _METADATA_FILES:
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                except FileNotFoundError:
                    continue
            details = entry.stat(follow_symlinks=False)
            entries[entry.name] = (entry.path, details)
    return entries


def _top_entry_identities(
    entries: Mapping[str, tuple[str, os.stat_result]],
) -> dict[str, tuple[int, int, int, int, int]]:
    return {
        name: (
            details.st_dev,
            details.st_ino,
            details.st_mode,
            details.st_blocks,
            details.st_ctime_ns,
        )
        for name, (_path, details) in entries.items()
    }


def _walk_directory(root: str, before: os.stat_result) -> Iterator[os.stat_result]:
    """Yield every entry strictly below ``root``, failing if any directory changes."""
    pending = [(root, before)]
    while pending:
        directory, expected = pending.pop()
        with os.scandir(directory) as scan:
            for entry in scan:
                details = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(details.st_mode):
                    pending.append((entry.path, details))
                yield details
        after = os.lstat(directory)
        if not os.path.samestat(expected, after) or expected.st_ctime_ns != after.st_ctime_ns:
            raise _ScanChanged("directory changed during the scan")


def _allocations(copy: Path) -> Iterator[tuple[bool, os.stat_result]]:
    """Yield every allocation and whether it belongs to the image payload.

    Walk from the copy itself so we can measure what remains even if rootfs
    was removed or renamed, while ignoring normal concurrent use.json updates
    in the copy root. A failed walk never produces a usable total.
    """
    root = os.fspath(copy)
    top = copy.lstat()
    yield False, top
    entries = _top_entries(root)
    for name in _METADATA_FILES:
        if name in entries:
            continue
        try:
            details = (copy / name).lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISDIR(details.st_mode):
            yield False, details
    for name, (entry_path, details) in entries.items():
        if stat.S_ISDIR(details.st_mode):
            yield name != "rootfs", details
            for child in _walk_directory(entry_path, details):
                yield True, child
        else:
            yield True, details
    after = copy.lstat()
    if not os.path.samestat(top, after):
        raise _ScanChanged("directory changed during the scan")
    if top.st_ctime_ns != after.st_ctime_ns:
        recheck = _top_entries(root)
        if _top_entry_identities(entries) != _top_entry_identities(recheck):
            raise _ScanChanged("directory changed during the scan")


def _copy_size(copy: Path) -> int:
    """Measure the same payload as _listing, including any stray files in a damaged copy."""

    def scan() -> int:
        seen: dict[tuple[int, int], int] = {}
        return sum(_blocks(info, seen) for payload, info in _allocations(copy) if payload) * 512

    try:
        return scan()
    except (FileNotFoundError, _ScanChanged):
        # An unlink may have invalidated more than one entry. Start from scratch
        # once so a transient change doesn't spoil the listing or force an eviction.
        return scan()


def _reclaimable(copy: Path, links: Counter[tuple[int, int]]) -> int:
    """Bound what eviction could free, including metadata, across the planned copies.

    Only the last link to a file can release its blocks. Only statvfs after
    deletion can tell us whether those blocks actually became available.
    """
    device = copy.parent.stat().st_dev
    blocks = 0
    for _, info in _allocations(copy):
        if info.st_dev != device:
            continue
        if not stat.S_ISDIR(info.st_mode) and info.st_nlink > 1:
            inode = (info.st_dev, info.st_ino)
            links[inode] += 1
            if links[inode] < info.st_nlink:
                continue
        blocks += info.st_blocks
    return blocks * 512


@contextlib.contextmanager
def _measuring(path: Path, image_id: str) -> Iterator[None]:
    """Name the failed dependency and give the operator a way to retry."""
    try:
        yield
    except OSError as error:
        action = (
            f"run agc image remove {image_id} once idle and retry"
            if path.name == image_id
            else "wait for its users to exit and retry"
        )
        raise StepFailed("room", f"cannot measure copy {path.name}, {action}: {error}") from error


def _display_size(path: Path) -> tuple[int | None, str]:
    """Keep historical information available to operators even after a failed scan."""
    with contextlib.suppress(OSError):
        if stat.S_ISDIR((path / "rootfs").lstat().st_mode):
            return _copy_size(path), "measured"
    record = _read_record(path)
    if record is None:
        return None, "unknown"
    recorded = record["bytes"]
    assert isinstance(recorded, int)
    return recorded, "recorded"


def _listed_copy(path: Path, image_id: str) -> Copy:
    """Read a single generation without holding up an unpack or blocking behind one."""
    while True:
        # Pin the directory so its inode cannot be reused while we read size and use.
        descriptor = os.open(path, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            size, source = _display_size(path)
            last_used, processes = _read_use(path)
            if os.path.samestat(os.fstat(descriptor), path.lstat()):
                users = [pid for pid, _start in processes]
                return Copy(path, image_id, size, last_used, users, source)
        finally:
            os.close(descriptor)


def _has_mount_points(root: Path) -> bool:
    """Return whether ``root`` already has real mount-point directories and regular files."""
    for name in MOUNT_POINTS:
        try:
            details = os.lstat(root / name)
        except OSError:
            return False
        if not stat.S_ISDIR(details.st_mode):
            return False
    for name in MOUNT_FILES:
        try:
            details = os.lstat(root / name)
        except OSError:
            return False
        if not stat.S_ISREG(details.st_mode):
            return False
    return True


def _ensure_mount_points(root: Path) -> None:
    """Create or replace sandbox mount points strictly inside ``root`` without following symlinks."""
    root_mode = stat.S_IMODE(os.lstat(root).st_mode)
    if root_mode & 0o700 != 0o700:
        os.chmod(root, root_mode | 0o700)
    for name in MOUNT_POINTS:
        target = root / name
        try:
            details = os.lstat(target)
        except FileNotFoundError:
            target.mkdir(mode=0o755)
            continue
        if stat.S_ISDIR(details.st_mode):
            continue
        target.unlink()
        target.mkdir(mode=0o755)
    etc = root / "etc"
    etc_mode = stat.S_IMODE(os.lstat(etc).st_mode)
    if etc_mode & 0o700 != 0o700:
        os.chmod(etc, etc_mode | 0o700)
    for name in MOUNT_FILES:
        target = root / name
        try:
            details = os.lstat(target)
        except FileNotFoundError:
            fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_WRONLY, 0o644)
            os.close(fd)
            continue
        if stat.S_ISREG(details.st_mode):
            continue
        if stat.S_ISDIR(details.st_mode):
            _delete_tree(target)
        else:
            target.unlink()
        fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_WRONLY, 0o644)
        os.close(fd)


def _open_directories(root: Path, mode: int) -> None:
    """Give the owner at least these permissions on a directory and all directories below it."""
    pending = [os.fspath(root)]
    while pending:
        directory = pending.pop()
        current = stat.S_IMODE(os.lstat(directory).st_mode)
        if current & mode != mode:
            os.chmod(directory, current | mode)
        with os.scandir(directory) as scan:
            pending.extend(entry.path for entry in scan if entry.is_dir(follow_symlinks=False))


def _delete_tree(path: Path) -> None:
    if path.exists():
        _open_directories(path, 0o700)
        shutil.rmtree(path)


def _read_record(copy: Path) -> dict[str, object] | None:
    """Return what was recorded when a copy was unpacked, or None when that is unreadable."""
    try:
        record = json.loads((copy / "image.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if (
        not isinstance(record, dict)
        or set(record) != _RECORD_KEYS
        or not isinstance(record["bytes"], int)
    ):
        return None
    return record


def _read_use(copy: Path) -> tuple[float, list[tuple[int, str]]]:
    """Return when a copy was last used, and the PID and start time of each live user.

    The file is replaced as a whole, so only a power loss, which no user survives, can leave an
    unreadable one.
    """
    try:
        document = json.loads((copy / "use.json").read_text(encoding="utf-8"))
        users = [(int(pid), str(start)) for pid, start in document["processes"]]
        last_used = float(document["last_used"])
    except (OSError, ValueError, LookupError, TypeError):
        with contextlib.suppress(OSError):
            return copy.stat().st_mtime, []
        return 0.0, []
    return last_used, [(pid, start) for pid, start in users if _same_process(pid, start)]


def _note_use(copy: Path) -> None:
    """Record that this process uses a copy from now on. The caller holds the image's lock."""
    me = (os.getpid(), _process_start_token(os.getpid()))
    users = [user for user in _read_use(copy)[1] if user != me]
    written = copy / "use.json.new"
    written.write_text(
        json.dumps({"last_used": time.time(), "processes": [*users, me]}), encoding="utf-8"
    )
    written.replace(copy / "use.json")
