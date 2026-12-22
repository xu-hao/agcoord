"""Named repository-scoped caches kept below the coordinator's state directory.

A repository declares cache names in ``.agcoord/overflow.json`` (for example,
``{"dockerfile": ".agcoord/Dockerfile", "caches": ["pip", "cargo"]}``).  Local-image
jobs mount each declared cache writable at ``/cache/<NAME>`` from an AGCoord-owned
directory scoped strictly to that repository::

    caches/
        store.lock                      held while sweeping, measuring, or evicting
        <repo_key>-<name>.lock          held while creating, checking, or removing one entry
        <repo_key>/
            <name>/
                data/                   mounted writable onto /cache/<name>
                cache.json              repository ID, name, and recorded bytes
                use.json                last-use timestamp and live PID/start/lease records
        .incoming-<repo_key>-<name>-*/  atomic staging directory before publication
        .removed-<repo_key>-<name>-*/   retired cache waiting on finished users / deletion

Metadata lives alongside ``data/``, never inside it, so sandboxed jobs can never inspect
or tamper with ownership, locking, or usage records.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import json
import os
import re
import secrets
import stat
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .image_store import (
    DEFAULT_LIMIT,
    MAX_DISK_PERCENT,
    StepFailed,
    _Deadline,
    _ScanChanged,
    _blocks,
    _delete_tree,
    _step,
    disk_room,
    locked_file,
    parse_store_limit_config,
    set_aside_directory,
    size_text,
    try_flock,
)
from .overflow_image import CACHE_NAME_PATTERN, validate_cache_names
from .queue import CoordinatorError, _process_start_token, _same_process

DIRECTORY = "caches"
CONFIG_FILENAME = "caches.json"
CONFIG_KEY = "cache_store_limit"
CONFIG_INVALID_CODE = "cache-config-invalid"
_INCOMING = ".incoming-"
_REMOVED = ".removed-"
_REPO_KEY_RE = re.compile(r"^[0-9a-f]{32}$")
_METADATA_FILES = ("cache.json", "use.json")
_TRANSIENT_METADATA = "use.json.new"
_RELEASE_LOCK_TIMEOUT = 30.0
_LIVE_SCAN_ATTEMPTS = 5


def cache_config_path(state_dir: str | os.PathLike[str]) -> Path:
    """Return the optional owner-only cache-store configuration beside ``config.json``."""
    return Path(state_dir) / CONFIG_FILENAME


def load_cache_store_limit(state_dir: str | os.PathLike[str]) -> int:
    """Read ``cache_store_limit`` from ``caches.json``, or return :data:`DEFAULT_LIMIT`."""
    return parse_store_limit_config(
        state_dir,
        filename=CONFIG_FILENAME,
        key=CONFIG_KEY,
        error_code=CONFIG_INVALID_CODE,
        subject="cache store",
        default=DEFAULT_LIMIT,
    )


def repository_cache_key(repository_id: str) -> str:
    """Return the filesystem-safe directory key derived from canonical ``repository_id``."""
    if not isinstance(repository_id, str) or not repository_id.strip():
        raise ValueError("repository_id must be a non-empty string")
    return hashlib.sha256(repository_id.encode("utf-8")).hexdigest()[:32]


def _entry_lock_name(repo_key: str, name: str) -> str:
    return f"{repo_key}-{name}"


def _write_json_owner_only(path: Path, payload: Mapping[str, object]) -> None:
    data = json.dumps(payload, sort_keys=True).encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
    finally:
        os.close(fd)


def _ensure_owned_dir(path: Path, *, mode: int = 0o700, parents: bool = False) -> None:
    """Create or verify ``path`` as a real directory owned by the current user."""
    if parents:
        path.parent.mkdir(mode=mode, parents=True, exist_ok=True)
    try:
        details = os.lstat(path)
    except FileNotFoundError:
        try:
            os.mkdir(path, mode)
        except FileExistsError:
            pass
        details = os.lstat(path)
    if stat.S_ISLNK(details.st_mode) or not stat.S_ISDIR(details.st_mode):
        raise StepFailed("cache", f"cache store path {path} is not a real directory")
    if details.st_uid != os.geteuid():
        raise StepFailed("cache", f"cache store path {path} is not owned by the current user")
    fd = os.open(path, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fdetails = os.fstat(fd)
        if fdetails.st_uid != os.geteuid():
            raise StepFailed("cache", f"cache store path {path} is not owned by the current user")
        if stat.S_IMODE(fdetails.st_mode) != mode:
            os.chmod(f"/proc/self/fd/{fd}", mode)
    finally:
        os.close(fd)


def _open_rel_dir_accessible(
    root_fd: int,
    rel_parts: tuple[str, ...],
    *,
    uid: int,
    min_mode: int,
) -> int | None:
    """Resolve ``rel_parts`` below ``root_fd`` with O(1) descriptors and no symlink follows."""
    if not rel_parts:
        return os.dup(root_fd)
    cur_fd: int | None = None
    try:
        for idx, part in enumerate(rel_parts):
            base_fd = root_fd if cur_fd is None else cur_fd
            is_last = idx == len(rel_parts) - 1
            try:
                path_fd = os.open(
                    part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=base_fd
                )
            except OSError as error:
                if (
                    isinstance(error, (FileNotFoundError, NotADirectoryError))
                    or error.errno == errno.ELOOP
                ):
                    return None
                raise
            try:
                details = os.fstat(path_fd)
                if details.st_uid != uid:
                    os.close(path_fd)
                    return None
                mode = stat.S_IMODE(details.st_mode)
                if mode & min_mode != min_mode:
                    os.chmod(f"/proc/self/fd/{path_fd}", mode | min_mode)
                if not is_last:
                    if cur_fd is not None:
                        os.close(cur_fd)
                    cur_fd = path_fd
                    continue
                read_fd = os.open(
                    part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=base_fd
                )
                os.close(path_fd)
                return read_fd
            except OSError as error:
                with contextlib.suppress(OSError):
                    os.close(path_fd)
                if (
                    isinstance(error, (FileNotFoundError, NotADirectoryError))
                    or error.errno == errno.ELOOP
                ):
                    return None
                raise
            except BaseException:
                with contextlib.suppress(OSError):
                    os.close(path_fd)
                raise
    finally:
        if cur_fd is not None:
            os.close(cur_fd)
    return None


def _ensure_dir_tree_accessible(
    entry_path: Path,
    child_name: str,
    *,
    root_mode: int = 0o700,
    child_mode: int = 0o500,
) -> None:
    """Restore owner access on ``entry_path/child_name`` and subdirectories without following symlinks."""
    uid = os.geteuid()
    parent_fd = os.open(entry_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        root_path_fd = os.open(
            child_name, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd
        )
        try:
            details = os.fstat(root_path_fd)
            if details.st_uid != uid:
                raise StepFailed(
                    "cache", f"cache data directory {entry_path / child_name} is not owned by user"
                )
            current = stat.S_IMODE(details.st_mode)
            if current & root_mode != root_mode:
                os.chmod(f"/proc/self/fd/{root_path_fd}", current | root_mode)
        finally:
            os.close(root_path_fd)
        root_fd = os.open(
            child_name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd
        )
    finally:
        os.close(parent_fd)

    pending: list[tuple[str, ...]] = [()]
    try:
        while pending:
            rel_parts = pending.pop()
            target_fd = _open_rel_dir_accessible(
                root_fd, rel_parts, uid=uid, min_mode=child_mode
            )
            if target_fd is None:
                continue
            try:
                with os.scandir(target_fd) as scan:
                    subdirs = [
                        entry.name for entry in scan if entry.is_dir(follow_symlinks=False)
                    ]
            finally:
                os.close(target_fd)
            pending.extend((*rel_parts, sub_name) for sub_name in subdirs)
    finally:
        os.close(root_fd)


@dataclass(frozen=True)
class CacheCopy:
    """One row of ``agc cache list``."""

    path: Path
    repo_key: str
    repository_id: str | None
    name: str
    bytes: int | None
    last_used: float
    processes: list[int]
    published: bool
    size_source: str = "measured"

    def as_dict(self) -> dict[str, object]:
        moment = datetime.fromtimestamp(self.last_used, UTC)
        row: dict[str, object] = {
            "repo_key": self.repo_key,
            "repository_id": self.repository_id,
            "name": self.name,
            "bytes": self.bytes,
            "last_used": moment.isoformat(timespec="seconds"),
            "processes": self.processes,
            "published": self.published,
        }
        if self.size_source != "measured":
            row["size_source"] = self.size_source
        return row


def _read_metadata(entry: Path) -> dict[str, object] | None:
    try:
        document = json.loads((entry / "cache.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if (
        not isinstance(document, dict)
        or not {"repo_key", "repository_id", "name"} <= document.keys()
        or not isinstance(document["repo_key"], str)
        or not isinstance(document["repository_id"], str)
        or not isinstance(document["name"], str)
    ):
        return None
    return document


def _read_use(entry: Path) -> tuple[float, list[tuple[int, str, str]]]:
    """Return ``(last_used, live_leases)`` where each lease is ``(pid, start_token, lease_id)``."""
    try:
        document = json.loads((entry / "use.json").read_text(encoding="utf-8"))
        raw_leases = document["leases"]
        last_used = float(document["last_used"])
        parsed: list[tuple[int, str, str]] = []
        for item in raw_leases:
            pid, start, lease_id = int(item[0]), str(item[1]), str(item[2])
            if _same_process(pid, start):
                parsed.append((pid, start, lease_id))
        return last_used, parsed
    except (OSError, ValueError, LookupError, TypeError):
        with contextlib.suppress(OSError):
            return entry.stat().st_mtime, []
        return 0.0, []


def _write_use(entry: Path, last_used: float, leases: Sequence[tuple[int, str, str]]) -> None:
    staged = entry / _TRANSIENT_METADATA
    _write_json_owner_only(
        staged,
        {"last_used": last_used, "leases": [list(lease) for lease in leases]},
    )
    staged.replace(entry / "use.json")


def _note_lease(entry: Path, lease_id: str) -> None:
    me = (os.getpid(), _process_start_token(os.getpid()), lease_id)
    _, live = _read_use(entry)
    kept = [item for item in live if item != me]
    _write_use(entry, time.time(), [*kept, me])


def _release_lease(
    entry: Path, lease_id: str, recorded_bytes: int | None = None
) -> list[tuple[int, str, str]]:
    """Remove this process's ``lease_id`` from ``use.json`` and return remaining live leases."""
    me_pid = os.getpid()
    me_start = _process_start_token(me_pid)
    _, live = _read_use(entry)
    kept = [
        item
        for item in live
        if not (item[0] == me_pid and item[1] == me_start and item[2] == lease_id)
    ]
    _write_use(entry, time.time(), kept)
    if recorded_bytes is not None:
        metadata = _read_metadata(entry)
        if metadata is not None:
            metadata["bytes"] = recorded_bytes
            _write_json_owner_only(entry / "cache.json", metadata)
    return kept


def _walk_directory(root: str, before: os.stat_result) -> Iterator[os.stat_result]:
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
            raise _ScanChanged("cache directory changed during scan")


def _allocations(entry: Path) -> Iterator[tuple[bool, os.stat_result]]:
    """Yield ``(is_payload, stat_result)`` for a cache entry without following symlinks.

    ``data/`` itself and metadata files are excluded from payload size so an empty cache
    counts as 0 bytes regardless of filesystem directory-block size.
    """
    top = entry.lstat()
    yield False, top
    with os.scandir(entry) as scan:
        children = {child.name: (child.path, child.stat(follow_symlinks=False)) for child in scan}
    for name, (child_path, details) in children.items():
        if name == _TRANSIENT_METADATA or (
            name in _METADATA_FILES and not stat.S_ISDIR(details.st_mode)
        ):
            yield False, details
            continue
        if stat.S_ISDIR(details.st_mode):
            yield name != "data", details
            for grandchild in _walk_directory(child_path, details):
                yield True, grandchild
        else:
            yield True, details
    after = entry.lstat()
    if not os.path.samestat(top, after):
        raise _ScanChanged("cache entry changed during scan")


def _entry_size(entry: Path, *, allow_live_mutation: bool = False) -> int:
    def scan(*, strict: bool) -> int:
        seen: dict[tuple[int, int], int] = {}
        if strict:
            return (
                sum(_blocks(info, seen) for payload, info in _allocations(entry) if payload)
                * 512
            )
        # Live cache writers can modify subdirectories concurrently; collect a bounded
        # snapshot without stalling other repositories on transient mutations.
        total = 0
        data_dir = entry / "data"
        try:
            data_stat = os.lstat(data_dir)
        except OSError:
            return 0
        if stat.S_ISLNK(data_stat.st_mode) or not stat.S_ISDIR(data_stat.st_mode):
            return 0
        pending = [os.fspath(data_dir)]
        while pending:
            current = pending.pop()
            try:
                with os.scandir(current) as scan_it:
                    for item in scan_it:
                        try:
                            details = item.stat(follow_symlinks=False)
                        except (FileNotFoundError, PermissionError, NotADirectoryError):
                            continue
                        if stat.S_ISDIR(details.st_mode):
                            pending.append(item.path)
                        inode = (details.st_dev, details.st_ino)
                        previous = seen.get(inode)
                        if previous is None:
                            seen[inode] = details.st_blocks
                            total += details.st_blocks * 512
                        elif details.st_blocks > previous:
                            total += (details.st_blocks - previous) * 512
                            seen[inode] = details.st_blocks
            except (FileNotFoundError, NotADirectoryError, PermissionError):
                continue
        return total

    if not allow_live_mutation:
        try:
            return scan(strict=True)
        except (FileNotFoundError, _ScanChanged):
            return scan(strict=True)
    for _ in range(_LIVE_SCAN_ATTEMPTS):
        try:
            return scan(strict=True)
        except (FileNotFoundError, NotADirectoryError, PermissionError, _ScanChanged):
            continue
    return scan(strict=False)


def _reclaimable(entry: Path, links: Counter[tuple[int, int]]) -> int:
    device = entry.parent.stat().st_dev
    blocks = 0
    for _, info in _allocations(entry):
        if info.st_dev != device:
            continue
        if not stat.S_ISDIR(info.st_mode) and info.st_nlink > 1:
            inode = (info.st_dev, info.st_ino)
            links[inode] += 1
            if links[inode] < info.st_nlink:
                continue
        blocks += info.st_blocks
    return blocks * 512


def _has_valid_data_dir(entry: Path) -> bool:
    try:
        details = os.lstat(entry / "data")
    except OSError:
        return False
    return (
        not stat.S_ISLNK(details.st_mode)
        and stat.S_ISDIR(details.st_mode)
        and details.st_uid == os.geteuid()
    )


def _display_size(entry: Path) -> tuple[int | None, str]:
    with contextlib.suppress(OSError):
        if _has_valid_data_dir(entry):
            return _entry_size(entry, allow_live_mutation=True), "measured"
    meta = _read_metadata(entry)
    if meta is not None and isinstance(meta.get("bytes"), int):
        return int(meta["bytes"]), "recorded"
    return None, "unknown"


@dataclass(frozen=True)
class _AcquiredEntry:
    repo_key: str
    name: str
    entry_path: Path
    data_path: Path
    lease_id: str


class CacheStore:
    """Repository-scoped named caches under ``<state_dir>/caches``."""

    def __init__(self, state_dir: Path, *, limit: int | None, say: Callable[[str], None]) -> None:
        self.root = state_dir / DIRECTORY
        self.limit = DEFAULT_LIMIT if limit is None else limit
        self.say = say
        self._held_locks: set[str] = set()

    @contextlib.contextmanager
    def acquire(
        self,
        repository_id: str,
        names: Sequence[str],
        deadline: _Deadline,
    ) -> Iterator[dict[str, Path]]:
        """Prepare and pin ``names`` for ``repository_id``, yielding ``{name: host_dir}``."""
        validated = validate_cache_names(list(names), subject="caches")
        if not validated:
            yield {}
            return
        repo_key = repository_cache_key(repository_id)
        sorted_names = sorted(validated)
        acquired: list[_AcquiredEntry] = []
        try:
            with _step("cache"):
                _ensure_owned_dir(self.root.parent, mode=0o700, parents=True)
                _ensure_owned_dir(self.root, mode=0o700)
            with self._locked("store", deadline):
                with _step("cache"):
                    self._sweep()
                    self._clean_damaged_requested(repo_key, sorted_names)
                self._make_room(repo_key, sorted_names)
                with _step("cache"):
                    _ensure_owned_dir(self.root / repo_key, mode=0o700)
                    for name in sorted_names:
                        lease_id = secrets.token_hex(8)
                        lock_name = _entry_lock_name(repo_key, name)
                        with self._locked(lock_name, deadline):
                            entry_path = self.root / repo_key / name
                            if not entry_path.exists():
                                self._create_entry(
                                    repo_key=repo_key,
                                    repository_id=repository_id,
                                    name=name,
                                    entry_path=entry_path,
                                    lease_id=lease_id,
                                )
                            else:
                                self._verify_entry(entry_path, repo_key, name)
                                _note_lease(entry_path, lease_id)
                        acquired.append(
                            _AcquiredEntry(
                                repo_key=repo_key,
                                name=name,
                                entry_path=entry_path,
                                data_path=entry_path / "data",
                                lease_id=lease_id,
                            )
                        )
            yield {item.name: item.data_path for item in acquired}
        finally:
            if acquired:
                self._release_and_enforce(acquired)

    def _release_and_enforce(self, acquired: Sequence[_AcquiredEntry]) -> None:
        deadline = _Deadline(_RELEASE_LOCK_TIMEOUT)
        for item in acquired:
            try:
                with self._locked(_entry_lock_name(item.repo_key, item.name), deadline):
                    if not item.entry_path.is_dir():
                        continue
                    # Always release our lease first so a measurement or chmod failure never
                    # leaves a stale pin in use.json.
                    remaining = _release_lease(item.entry_path, item.lease_id)
                    if not _has_valid_data_dir(item.entry_path):
                        continue
                    if not remaining:
                        _ensure_dir_tree_accessible(
                            item.entry_path,
                            "data",
                            root_mode=0o700,
                            child_mode=0o500,
                        )
                    measured = _entry_size(item.entry_path, allow_live_mutation=True)
                    metadata = _read_metadata(item.entry_path)
                    if metadata is not None:
                        metadata["bytes"] = measured
                        _write_json_owner_only(item.entry_path / "cache.json", metadata)
            except (StepFailed, OSError) as error:
                self.say(f"warning: cannot release cache lease for {item.name}: {error}")
        try:
            with self._locked("store", deadline):
                self._sweep()
                self._enforce_post_run_limit()
        except (StepFailed, OSError) as error:
            self.say(f"warning: cannot enforce cache store limit after run: {error}")

    def listed(self) -> list[CacheCopy]:
        """Return all published cache entries and any in-use retired entries, newest first."""
        if not os.path.lexists(self.root):
            return []
        if stat.S_ISLNK(os.lstat(self.root).st_mode) or not self.root.is_dir():
            raise CoordinatorError(
                f"cache store {self.root} is not a real directory",
                code="cache-store-unreadable",
            )
        entries: list[CacheCopy] = []
        try:
            for path, repo_key, name, published in self._entry_paths():
                if not published and not _read_use(path)[1]:
                    continue
                with contextlib.suppress(FileNotFoundError, NotADirectoryError):
                    copy = self._listed_entry(path, repo_key, name, published)
                    if copy.published or copy.processes:
                        entries.append(copy)
        except OSError as error:
            raise CoordinatorError(
                f"cannot read {self.root}: {error}", code="cache-store-unreadable"
            ) from error
        return sorted(entries, key=lambda item: item.last_used, reverse=True)

    def remove(
        self,
        name: str,
        *,
        repository_id: str | None = None,
        repo_prefix: str | None = None,
    ) -> CacheCopy:
        """Delete one idle cache entry by name and repository identity or prefix."""
        if not name.strip() or CACHE_NAME_PATTERN.fullmatch(name) is None:
            raise CoordinatorError(f"unknown named cache {name!r}", code="cache-unknown")
        if repository_id is not None and repo_prefix is not None:
            raise CoordinatorError(
                "pass either --checkout or --repo, not both",
                code="cache-selector-conflict",
            )
        if not self.root.exists():
            raise CoordinatorError(f"no named cache {name!r}", code="cache-unknown")
        try:
            with self._locked("store", _Deadline(_RELEASE_LOCK_TIMEOUT)), _step("remove"):
                target_repo_key = self._resolve_remove_repo_key(
                    name,
                    repository_id=repository_id,
                    repo_prefix=repo_prefix,
                )
                entry_path = self.root / target_repo_key / name
                lock = self._try_lock(_entry_lock_name(target_repo_key, name))
                try:
                    if not entry_path.exists():
                        raise CoordinatorError(
                            f"no named cache {name!r} for repository {target_repo_key[:12]}",
                            code="cache-unknown",
                        )
                    leases = _read_use(entry_path)[1]
                    if lock is None or leases:
                        pids = ", ".join(str(pid) for pid, _start, _lease in leases)
                        raise CoordinatorError(
                            f"cache {target_repo_key[:12]}/{name} is in use"
                            + (f" by process {pids}" if pids else ", being prepared"),
                            code="cache-in-use",
                        )
                    meta = _read_metadata(entry_path)
                    repo_id = (
                        str(meta["repository_id"])
                        if meta is not None and isinstance(meta.get("repository_id"), str)
                        else None
                    )
                    size, source = _display_size(entry_path)
                    last_used = _read_use(entry_path)[0]
                    aside = self._set_aside(entry_path, target_repo_key, name)
                    _delete_tree(aside)
                    self._prune_empty_repo_dir(target_repo_key)
                    return CacheCopy(
                        path=entry_path,
                        repo_key=target_repo_key,
                        repository_id=repo_id,
                        name=name,
                        bytes=size,
                        last_used=last_used,
                        processes=[],
                        published=False,
                        size_source=source,
                    )
                finally:
                    if lock is not None:
                        os.close(lock)
        except StepFailed as failure:
            raise CoordinatorError(
                f"cannot remove cache {name}: {failure}", code="cache-remove-failed"
            ) from failure

    def _resolve_remove_repo_key(
        self,
        name: str,
        *,
        repository_id: str | None,
        repo_prefix: str | None,
    ) -> str:
        if repository_id is not None:
            key = repository_cache_key(repository_id)
            if not os.path.lexists(self.root / key / name):
                raise CoordinatorError(
                    f"no named cache {name!r} for this repository",
                    code="cache-unknown",
                )
            return key
        assert repo_prefix is not None
        prefix = repo_prefix.strip()
        if not prefix:
            raise CoordinatorError(f"no repository cache matches {repo_prefix!r}", code="cache-unknown")
        matches: list[str] = []
        for path, repo_key, entry_name, published in self._entry_paths():
            if not published or entry_name != name:
                continue
            meta = _read_metadata(path)
            stored_id = (
                str(meta["repository_id"])
                if meta is not None and isinstance(meta.get("repository_id"), str)
                else ""
            )
            if repo_key.startswith(prefix) or (stored_id and stored_id.startswith(prefix)):
                matches.append(repo_key)
        if not matches:
            raise CoordinatorError(
                f"no named cache {name!r} matches repository {prefix!r}",
                code="cache-unknown",
            )
        if len(matches) > 1:
            raise CoordinatorError(
                f"{len(matches)} repositories match {prefix!r} for cache {name!r}; give more of the key",
                code="cache-ambiguous",
            )
        return matches[0]

    def _listed_entry(
        self, path: Path, repo_key: str, name: str, published: bool
    ) -> CacheCopy:
        while True:
            descriptor = os.open(path, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                size, source = _display_size(path)
                last_used, leases = _read_use(path)
                meta = _read_metadata(path)
                repo_id = (
                    str(meta["repository_id"])
                    if meta is not None and isinstance(meta.get("repository_id"), str)
                    else None
                )
                if os.path.samestat(os.fstat(descriptor), path.lstat()):
                    pids = sorted({pid for pid, _start, _lease in leases})
                    return CacheCopy(
                        path=path,
                        repo_key=repo_key,
                        repository_id=repo_id,
                        name=name,
                        bytes=size,
                        last_used=last_used,
                        processes=pids,
                        published=published,
                        size_source=source,
                    )
            finally:
                os.close(descriptor)

    def _entry_paths(self) -> Iterator[tuple[Path, str, str, bool]]:
        if not self.root.exists():
            return
        for child in self.root.iterdir():
            if child.name.startswith(_REMOVED):
                if child.is_dir() and not child.is_symlink():
                    meta = _read_metadata(child)
                    if meta is not None:
                        yield (
                            child,
                            str(meta["repo_key"]),
                            str(meta["name"]),
                            False,
                        )
                    else:
                        yield child, "unknown", child.name, False
                continue
            if _REPO_KEY_RE.fullmatch(child.name) and child.is_dir() and not child.is_symlink():
                for entry in child.iterdir():
                    if CACHE_NAME_PATTERN.fullmatch(entry.name) and entry.is_dir() and not entry.is_symlink():
                        yield entry, child.name, entry.name, True

    def _clean_damaged_requested(self, repo_key: str, names: Sequence[str]) -> None:
        repo_dir = self.root / repo_key
        if not repo_dir.exists():
            return
        if stat.S_ISLNK(os.lstat(repo_dir).st_mode) or not repo_dir.is_dir():
            raise StepFailed("cache", f"cache repository directory {repo_dir} is not a real directory")
        for name in names:
            entry_path = repo_dir / name
            if not os.path.lexists(entry_path):
                continue
            if self._is_entry_healthy(entry_path, repo_key, name):
                continue
            lock = self._try_lock(_entry_lock_name(repo_key, name))
            try:
                if lock is None or _read_use(entry_path)[1]:
                    raise StepFailed("cache", f"cache {repo_key[:12]}/{name} is damaged while in use")
                if stat.S_ISLNK(os.lstat(entry_path).st_mode) or not entry_path.is_dir():
                    entry_path.unlink()
                else:
                    _delete_tree(self._set_aside(entry_path, repo_key, name))
            finally:
                if lock is not None:
                    os.close(lock)

    def _is_entry_healthy(self, entry_path: Path, repo_key: str, name: str) -> bool:
        try:
            details = os.lstat(entry_path)
        except OSError:
            return False
        if stat.S_ISLNK(details.st_mode) or not stat.S_ISDIR(details.st_mode):
            return False
        if details.st_uid != os.geteuid():
            return False
        if not _has_valid_data_dir(entry_path):
            return False
        meta = _read_metadata(entry_path)
        return (
            meta is not None
            and meta.get("repo_key") == repo_key
            and meta.get("name") == name
        )

    def _verify_entry(self, entry_path: Path, repo_key: str, name: str) -> None:
        if not self._is_entry_healthy(entry_path, repo_key, name):
            raise StepFailed("cache", f"cache {repo_key[:12]}/{name} is missing or invalid")
        _ensure_owned_dir(entry_path, mode=0o700)
        if not _read_use(entry_path)[1]:
            _ensure_dir_tree_accessible(
                entry_path,
                "data",
                root_mode=0o700,
                child_mode=0o500,
            )
        else:
            _ensure_owned_dir(entry_path / "data", mode=0o700)

    def _create_entry(
        self,
        *,
        repo_key: str,
        repository_id: str,
        name: str,
        entry_path: Path,
        lease_id: str,
    ) -> None:
        incoming = self.root / f"{_INCOMING}{repo_key}-{name}-{secrets.token_hex(4)}"
        try:
            _ensure_owned_dir(incoming, mode=0o700)
            _ensure_owned_dir(incoming / "data", mode=0o700)
            _write_json_owner_only(
                incoming / "cache.json",
                {
                    "repository_id": repository_id,
                    "repo_key": repo_key,
                    "name": name,
                    "bytes": 0,
                },
            )
            _note_lease(incoming, lease_id)
            directory = os.open(incoming, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            incoming.rename(entry_path)
        except BaseException:
            _delete_tree(incoming)
            raise

    def _measure_all(self) -> tuple[dict[tuple[Path, str, str, bool], int], set[tuple[Path, str, str, bool]]]:
        """Measure all entries, enforcing two agreeing walks on idle entries."""
        sizes: dict[tuple[Path, str, str, bool], int] = {}
        idle_items: set[tuple[Path, str, str, bool]] = set()
        for path, repo_key, name, published in self._entry_paths():
            key = (path, repo_key, name, published)
            is_live = bool(_read_use(path)[1])
            entry_lock: int | None = None
            try:
                if not is_live and published:
                    entry_lock = self._try_lock(_entry_lock_name(repo_key, name))
                    if entry_lock is None:
                        is_live = True
                    else:
                        is_live = bool(_read_use(path)[1])
                if not is_live and _has_valid_data_dir(path):
                    _ensure_dir_tree_accessible(
                        path,
                        "data",
                        root_mode=0o700,
                        child_mode=0o500,
                    )
                sizes[key] = _entry_size(path, allow_live_mutation=is_live)
                if not is_live:
                    second = _entry_size(path, allow_live_mutation=False)
                    if second != sizes[key]:
                        raise _ScanChanged("idle cache changed between scans")
                    idle_items.add(key)
            except OSError as error:
                if isinstance(error, _ScanChanged):
                    raise
                raise StepFailed("room", f"cannot measure cache {repo_key[:12]}/{name}: {error}") from error
            finally:
                if entry_lock is not None:
                    os.close(entry_lock)
        return sizes, idle_items

    def _make_room(self, target_repo_key: str, target_names: Sequence[str]) -> None:
        target_set = set(target_names)
        with _step("room"):
            while True:
                try:
                    sizes, _idle = self._measure_all()
                except _ScanChanged:
                    continue
                total = sum(sizes.values())
                over_limit = total - self.limit
                over_disk = -disk_room(self.root)
                if over_limit <= 0 and over_disk <= 0:
                    return
                self._evict(
                    sizes,
                    over_limit=over_limit,
                    over_disk=over_disk,
                    prefer_keep={(target_repo_key, name) for name in target_set},
                )
                try:
                    after_sizes, _ = self._measure_all()
                except _ScanChanged:
                    continue
                after_total = sum(after_sizes.values())
                if after_total > self.limit:
                    raise StepFailed(
                        "room",
                        f"named caches in use hold {size_text(after_total)}, which exceeds the "
                        f"{size_text(self.limit)} limit ({CONFIG_KEY})",
                    )
                if disk_room(self.root) < 0:
                    raise StepFailed(
                        "room",
                        f"named caches cannot be prepared because the disk is more than "
                        f"{MAX_DISK_PERCENT}% full",
                    )
                return

    def _enforce_post_run_limit(self) -> None:
        for _ in range(_LIVE_SCAN_ATTEMPTS):
            try:
                sizes, _idle = self._measure_all()
            except _ScanChanged:
                continue
            over_limit = sum(sizes.values()) - self.limit
            over_disk = -disk_room(self.root)
            if over_limit <= 0 and over_disk <= 0:
                return
            self._evict(
                sizes,
                over_limit=over_limit,
                over_disk=over_disk,
                prefer_keep=set(),
                strict_room=False,
            )
            return

    def _evict(
        self,
        sizes: dict[tuple[Path, str, str, bool], int],
        *,
        over_limit: int,
        over_disk: int,
        prefer_keep: set[tuple[str, str]],
        strict_room: bool = True,
    ) -> None:
        with contextlib.ExitStack() as held:
            evicted: list[tuple[Path, str, str, bool]] = []
            locked = set(self._held_locks)
            links: Counter[tuple[int, int]] = Counter()
            possible = 0

            def candidate_order(item: tuple[Path, str, str, bool]) -> tuple[int, int, float]:
                path, repo_key, name, published = item
                # Evict entries that exceed the entire store limit individually first so one
                # oversized cache never wipes out healthy warm caches of other repositories.
                individually_oversized = 0 if sizes[item] > self.limit else 1
                # Prefer keeping caches the current run needs unless they still exceed the limit.
                priority = 1 if (published and (repo_key, name) in prefer_keep) else 0
                return (individually_oversized, priority, _read_use(path)[0])

            for key in sorted(sizes, key=candidate_order):
                if over_limit <= 0 and possible >= over_disk:
                    break
                path, repo_key, name, published = key
                if published:
                    lock_name = _entry_lock_name(repo_key, name)
                    if lock_name not in locked:
                        lock = self._try_lock(lock_name)
                        if lock is None:
                            continue
                        held.callback(os.close, lock)
                        locked.add(lock_name)
                if _read_use(path)[1]:
                    continue
                if published and (repo_key, name) in prefer_keep and sizes[key] == 0 and over_disk <= 0:
                    continue
                evicted.append(key)
                over_limit -= sizes[key]
                if possible < over_disk:
                    try:
                        if _has_valid_data_dir(path):
                            _ensure_dir_tree_accessible(
                                path,
                                "data",
                                root_mode=0o700,
                                child_mode=0o500,
                            )
                        possible += _reclaimable(path, links)
                    except OSError as error:
                        if strict_room:
                            raise StepFailed(
                                "room",
                                f"cannot measure cache {repo_key[:12]}/{name}: {error}",
                            ) from error
            if strict_room:
                if over_limit > 0:
                    raise StepFailed(
                        "room",
                        f"named caches in use exceed the {size_text(self.limit)} limit ({CONFIG_KEY})",
                    )
                if possible < over_disk:
                    raise StepFailed(
                        "room",
                        f"evicting idle caches would still leave the disk more than "
                        f"{MAX_DISK_PERCENT}% full",
                    )
            pruned_repos: set[str] = set()
            for path, repo_key, name, published in evicted:
                if published:
                    self.say(f"removing cache {repo_key[:12]}/{name}, the least recently used")
                    _delete_tree(self._set_aside(path, repo_key, name))
                    pruned_repos.add(repo_key)
                else:
                    _delete_tree(path)
            for repo_key in pruned_repos:
                self._prune_empty_repo_dir(repo_key)

    def _prune_empty_repo_dir(self, repo_key: str) -> None:
        repo_dir = self.root / repo_key
        with contextlib.suppress(OSError):
            if repo_dir.is_dir() and not any(repo_dir.iterdir()):
                repo_dir.rmdir()

    def _sweep(self) -> None:
        if not self.root.exists():
            return
        for path in list(self.root.glob(f"{_INCOMING}*")):
            _delete_tree(path)
        for path in list(self.root.glob(f"{_REMOVED}*")):
            if not _read_use(path)[1]:
                _delete_tree(path)
        for child in list(self.root.iterdir()):
            if _REPO_KEY_RE.fullmatch(child.name) and child.is_dir() and not child.is_symlink():
                self._prune_empty_repo_dir(child.name)

    def _set_aside(self, path: Path, repo_key: str, name: str) -> Path:
        return set_aside_directory(self.root, path, label=f"{repo_key}-{name}")

    def _try_lock(self, name: str) -> int | None:
        return try_flock(self.root, name)

    @contextlib.contextmanager
    def _locked(self, name: str, deadline: _Deadline) -> Iterator[int]:
        with locked_file(self.root, name, deadline, self.say, self._held_locks) as descriptor:
            yield descriptor
