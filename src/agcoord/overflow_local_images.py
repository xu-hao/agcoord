"""The images overflow executors leave in this machine's container tool, and its build cache.

Every placed job builds images here.  The toolchain is tagged ``agcoord-toolchain:ID``, and an
executor whose pool runs jobs from a registry also tags the toolchain and the job's image under
that registry's name before it pushes them.  Once the destination holds what it needs, the local
copies have no further use, except the toolchain, which the next job of the same repository finds
here instead of building it again.

Each executor therefore does three things:

- While it needs its local images, from the toolchain's build until the destination holds them,
  it holds this machine's images lock shared (:meth:`LocalImages.in_use`).  Building the
  toolchain takes the held lock as an argument, so no caller can build without it.
- Once the destination holds a toolchain, it records that toolchain's local tags as current for
  its pool and repository (:meth:`LocalImages.keep`).
- After that, and at every end of its job however the job ends, it tidies
  (:meth:`LocalImages.tidy`): when no job holds the lock, it removes every image under the names
  the executors give their images that is current for no pool and repository, and trims the build
  cache to its cap.  When another job holds the lock, that job tidies once it is done, so the tidy
  is left to it.  A stopped executor tidies from a process of its own
  (:meth:`LocalImages.tidy_detached`), because the broker kills it shortly after stopping it.

The image store (:mod:`agcoord.image_store`) builds the same toolchain to unpack it, and holds the
same lock until it has.  It never tidies: what a placed job left to it goes at a later tidy.

Locks are taken in one order: ``images.lock``, then either the record's lock, which is released
before anything else is taken, or the image store's locks.  Nothing takes ``images.lock`` while it
holds one of those, and a tidy, the only exclusive holder, never waits for it.

Removal is never forced, so an image a container uses stays.  An image that stays, for that or any
other reason, is tried again at every later tidy.

A job whose executor cannot open ``images.lock`` fails before anything is built, because nothing
would protect its images.  Nothing else here fails a job: a :meth:`LocalImages.keep` or
:meth:`LocalImages.tidy` that fails is reported in the job's log, and the images stay until a later
tidy removes them.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import sys
from typing import Callable, Iterator, Mapping, Sequence


#: The name under which an executor tags a toolchain it builds.
TOOLCHAIN_REPOSITORY = "agcoord-toolchain"
#: The directory below the broker's state directory that holds the lock and the record.
DIRECTORY = "overflow-images"
#: The default cap on the build cache, in bytes: Docker Desktop's default for its builder.
DEFAULT_BUILD_CACHE_LIMIT = 20 * 1024**3
BUILD_CACHE_OPTION = "--build-cache-limit"
_STATE_DIR_ENV = "AGCOORD_STATE_DIR"
_POOL_ENV = "AGCOORD_OVERFLOW_POOL"


def _byte_count(value: str) -> int:
    try:
        count = int(value)
    except ValueError:
        count = -1
    if count < 0:
        raise argparse.ArgumentTypeError(f"expected a whole number of bytes, not {value!r}")
    return count


def add_build_cache_option(parser: argparse.ArgumentParser) -> None:
    """Add the option that caps this machine's build cache to an executor's parser."""
    parser.add_argument(
        BUILD_CACHE_OPTION,
        type=_byte_count,
        default=DEFAULT_BUILD_CACHE_LIMIT,
        metavar="BYTES",
        help=(
            "after each build, trim the local Docker build cache, oldest entries first, to at "
            f"most this many bytes (default: {DEFAULT_BUILD_CACHE_LIMIT}, 20 GiB)"
        ),
    )


def _name(reference: str) -> str:
    """Return the repository part of ``NAME:TAG``."""
    name, separator, tag = reference.rpartition(":")
    return name if separator and "/" not in tag else reference


#: What only this module can pass, so that only :meth:`LocalImages.in_use` makes the proof below.
_TOKEN = object()


class ImagesInUse:
    """Proof that this process holds the images lock shared; :meth:`LocalImages.in_use` gives it."""

    def __init__(self, token: object = None) -> None:
        if token is not _TOKEN:
            raise TypeError("only LocalImages.in_use() gives an ImagesInUse")
        self._held = True

    def require_held(self) -> None:
        """Refuse to go on once the lock was released."""
        if not self._held:
            raise RuntimeError("the lock on this machine's images was already released")

    def _release(self) -> None:
        self._held = False


class LocalImages:
    """The images of one placed job's executor in this machine's container tool.

    ``repositories`` are the names, besides :data:`TOOLCHAIN_REPOSITORY`, under which the
    executor tags images it builds; every executor's names are recorded, so any executor's tidy
    covers them all.
    """

    def __init__(
        self,
        tool: str,
        directory: Path,
        *,
        pool: str,
        repositories: Sequence[str] = (),
        build_cache_limit: int,
        say: Callable[[str], None],
    ) -> None:
        self.tool = tool
        self.directory = directory
        self.pool = pool
        self.repositories = sorted({TOOLCHAIN_REPOSITORY, *repositories})
        self.build_cache_limit = build_cache_limit
        self.say = say

    @classmethod
    def for_placement(
        cls,
        tool: str,
        environment: Mapping[str, str],
        *,
        repositories: Sequence[str] = (),
        build_cache_limit: int,
        say: Callable[[str], None],
    ) -> LocalImages:
        """Return the images of the placed job the broker started this executor for."""
        from agcoord.overflow_image import PlacementRefused

        state_dir = environment.get(_STATE_DIR_ENV)
        pool = environment.get(_POOL_ENV)
        if not state_dir or not pool:
            raise PlacementRefused(
                "this command is an overflow executor and must be started by the broker "
                "for a job placed in an overflow pool"
            )
        return cls(
            tool,
            Path(state_dir) / DIRECTORY,
            pool=pool,
            repositories=repositories,
            build_cache_limit=build_cache_limit,
            say=say,
        )

    @classmethod
    def for_image_store(
        cls, tool: str, state_dir: Path, *, say: Callable[[str], None]
    ) -> LocalImages:
        """Return the images as the image store of this state directory uses them.

        The store belongs to no pool, and only holds the lock: it neither keeps nor tidies.
        """
        return cls(
            tool,
            state_dir / DIRECTORY,
            pool="",
            build_cache_limit=DEFAULT_BUILD_CACHE_LIMIT,
            say=say,
        )

    @contextlib.contextmanager
    def in_use(self, *, wait: Callable[[], None] | None = None) -> Iterator[ImagesInUse]:
        """Keep this machine's images from removal while the block runs.

        The lock belongs to the open file, so it ends with this process however it ends.  While
        a tidy holds it, ``wait`` is called between attempts and may raise to give up; without
        ``wait`` this waits as long as the tidy takes.  A lock that cannot be opened is refused
        with ``ExecutorError``, because nothing would protect the images.
        """
        descriptor = self._open("images.lock")
        if descriptor is None:
            from agcoord.overflow_image import ExecutorError

            raise ExecutorError(f"cannot hold {self.directory}/images.lock to keep local images")
        held = ImagesInUse(_TOKEN)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                self.say("waiting for another job to finish removing unused images")
                while wait is not None:
                    wait()
                    with contextlib.suppress(BlockingIOError):
                        fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
                        break
                else:
                    fcntl.flock(descriptor, fcntl.LOCK_SH)
            self._update(self._add_repositories)
            yield held
        finally:
            held._release()
            os.close(descriptor)

    def keep(self, root: Path, references: Sequence[str]) -> None:
        """Record ``references`` as the current toolchain of this pool and repository.

        Whatever was current for them before is superseded, and goes at the next tidy unless
        another pool or repository holds it as current.
        """
        common = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True,
            text=True,
        )
        if common.returncode != 0:
            self.say(f"cannot record the current toolchain: {root} is not a Git working tree")
            return
        # Every worktree of one repository shares its common directory.
        key = f"{self.pool}\n{common.stdout.strip()}"

        def record_current(record: dict[str, object]) -> None:
            current = record["current"]
            assert isinstance(current, dict)
            current[key] = list(references)

        self._update(record_current)

    def tidy(self) -> None:
        """Remove the images no job needs and trim the build cache, unless a job holds them."""
        descriptor = self._open("images.lock")
        if descriptor is None:
            return
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                # The job that holds the images tidies once it is done with them.
                return
            record = self._update(_forget_missing_repositories)
            if record is None:
                return
            current = {reference for kept in record["current"].values() for reference in kept}
            for reference in self._listed():
                if _name(reference) in record["repositories"] and reference not in current:
                    self._remove(reference)
            self._trim_build_cache()
        finally:
            os.close(descriptor)

    def tidy_detached(self) -> None:
        """Tidy from a process that outlives this executor, as a stopped executor must.

        The process reports to this executor's standard error, which is the job's log.
        """
        try:
            subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "agcoord.overflow_local_images",
                    f"--tool={self.tool}",
                    f"--directory={self.directory}",
                    f"--pool={self.pool}",
                    f"{BUILD_CACHE_OPTION}={self.build_cache_limit}",
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError as error:
            self.say(f"cannot start removing unused images: {error}")

    def _open(self, name: str) -> int | None:
        try:
            # mkdir gives its mode only to the last directory, and the state directory is private.
            self.directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.directory.mkdir(mode=0o700, exist_ok=True)
            return os.open(self.directory / name, os.O_CREAT | os.O_RDWR, 0o600)
        except OSError as error:
            self.say(f"cannot open {self.directory / name} to manage local images: {error}")
            return None

    def _add_repositories(self, record: dict[str, object]) -> None:
        known = record["repositories"]
        assert isinstance(known, list)
        record["repositories"] = sorted({*known, *self.repositories})

    def _update(
        self, change: Callable[[dict[str, object]], None]
    ) -> dict[str, object] | None:
        """Apply ``change`` to the record under its own lock, and return the result.

        The record holds every name executors tag images under, and the current toolchain's
        tags for each pool and repository.  One it cannot read is started again.
        """
        descriptor = self._open("record.json")
        if descriptor is None:
            return None
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            with os.fdopen(os.dup(descriptor), "r+", encoding="utf-8") as stream:
                text = stream.read()
                record = _parse(text)
                if record is None:
                    if text:
                        self.say(f"starting again the unreadable record {self.directory}/record.json")
                    record = {"repositories": [], "current": {}}
                change(record)
                stream.seek(0)
                stream.truncate()
                json.dump(record, stream, sort_keys=True)
            return record
        except OSError as error:
            self.say(f"cannot update {self.directory}/record.json: {error}")
            return None
        finally:
            os.close(descriptor)

    def _listed(self) -> list[str]:
        listed = subprocess.run(
            [self.tool, "image", "ls", "--format", "{{.Repository}}:{{.Tag}}"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        if listed.returncode != 0:
            self.say(f"cannot list local images: {_last_line(listed.stderr)}")
            return []
        podman = PurePosixPath(self.tool).name == "podman"
        references = []
        for line in listed.stdout.splitlines():
            reference = line.strip()
            if not reference or "<none>" in reference:
                continue
            # Podman names an image built here under localhost/.
            if podman:
                reference = reference.removeprefix("localhost/")
            references.append(reference)
        return references

    def _remove(self, reference: str) -> None:
        # Never forced: an image a container uses stays, and is tried again at the next tidy.
        removed = subprocess.run(
            [self.tool, "rmi", reference],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        if removed.returncode == 0:
            self.say(f"removed unused image {reference}")
        else:
            self.say(
                f"cannot remove unused image {reference} now, tried again after the next "
                f"build: {_last_line(removed.stderr)}"
            )

    def _trim_build_cache(self) -> None:
        # Podman keeps no build cache apart from its images.
        if PurePosixPath(self.tool).name != "docker":
            return
        trimmed = subprocess.run(
            [
                self.tool,
                "builder",
                "prune",
                "--force",
                f"--max-used-space={self.build_cache_limit}",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        if trimmed.returncode != 0:
            self.say(
                f"cannot trim the build cache to {self.build_cache_limit} bytes, tried again "
                f"after the next build: {_last_line(trimmed.stderr)}"
            )


def _forget_missing_repositories(record: dict[str, object]) -> None:
    """Drop the current toolchains of repositories that no longer exist here.

    A repository whose clone was deleted or moved runs no more jobs from there, so its toolchain
    is current for nothing.
    """
    current = record["current"]
    assert isinstance(current, dict)
    for key in list(current):
        common = key.partition("\n")[2]
        if not Path(common).is_dir():
            del current[key]


def _parse(text: str) -> dict[str, object] | None:
    try:
        record = json.loads(text)
    except ValueError:
        return None
    if (
        not isinstance(record, dict)
        or set(record) != {"repositories", "current"}
        or not isinstance(record["repositories"], list)
        or not all(isinstance(name, str) for name in record["repositories"])
        or not isinstance(record["current"], dict)
        or not all(
            isinstance(kept, list) and all(isinstance(reference, str) for reference in kept)
            for kept in record["current"].values()
        )
    ):
        return None
    return record


def _last_line(text: str) -> str:
    lines = text.strip().splitlines()
    return lines[-1].strip() if lines else "no reason given"


def main(arguments: Sequence[str] | None = None) -> int:
    """Tidy this machine's images once, for an executor that could not wait for it."""
    parser = argparse.ArgumentParser(prog="python -m agcoord.overflow_local_images")
    parser.add_argument("--tool", required=True)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--pool", required=True)
    add_build_cache_option(parser)
    args = parser.parse_args(arguments)

    def say(message: str) -> None:
        print(f"agc overflow: {message}", file=sys.stderr, flush=True)

    LocalImages(
        args.tool,
        args.directory,
        pool=args.pool,
        build_cache_limit=args.build_cache_limit,
        say=say,
    ).tidy()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
