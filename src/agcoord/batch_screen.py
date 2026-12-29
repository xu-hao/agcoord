"""Ask the target branch's own fast check which queued lands may join a batch.

Everything that runs comes from one commit of the target branch: the declaration, the
command's files, and the working directory. The tentative merge is checked out beside it as
data only, so no queued request can choose or change what runs with the submitter's rights.
"""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager, suppress
import ctypes
from dataclasses import asdict, dataclass
from functools import cached_property
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time
from typing import IO, Any, Iterator, Mapping, Sequence, TextIO

from .queue import CoordinatorError, _parent_pid

DECLARATION_PATH = ".agcoord/batch-screen.json"
INPUT_FORMAT = "agcoord-batch-screen-v1"
INPUT_FILE_ENV = "AGCOORD_BATCH_SCREEN_FILE"
TARGET_ROOT_ENV = "AGCOORD_BATCH_SCREEN_TARGET_ROOT"
CANDIDATE_ROOT_ENV = "AGCOORD_BATCH_SCREEN_CANDIDATE_ROOT"
DEFAULT_MAX_RUNTIME = 60
#: Seconds from the start of a round to its end, so also the most one command may ask for.
ROUND_MAX_RUNTIME = 300
#: How long after that it may take to confirm that no accepted branch has moved.
CONFIRM_MAX_RUNTIME = 30

#: Why a request was kept out, in the words the broker records.
REFUSED = "refused"
LEADER_REFUSED = "leader-refused"
NO_VERDICT = "no-verdict"

#: All that a check keeps of the submitter's environment, besides ``LC_*``. The run's own
#: variables stay so that a nested submission is refused.
_KEPT_VARIABLES = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "TZ",
        "AGCOORD_RUN_ID",
        "AGCOORD_RUN_KIND",
        "AGCOORD_STATE_DIR",
    }
)
#: Git variables that let the submitter reach the remote. Any other one could point a read at
#: a different repository, object store, or remote, so none of them is kept.
_GIT_TRANSPORT = (
    "GIT_ALLOW_PROTOCOL",
    "GIT_ASKPASS",
    "GIT_CONFIG_GLOBAL",
    "GIT_CONFIG_NOSYSTEM",
    "GIT_CONFIG_SYSTEM",
    "GIT_HTTP_",
    "GIT_PROXY_",
    "GIT_SSH",
    "GIT_SSL_",
)
#: A tree can name a filter or a driver, but only configuration can give it a command.
_GIT_ISOLATION = {
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_ATTR_NOSYSTEM": "1",
    "GIT_TERMINAL_PROMPT": "0",
}
_LONGEST_LINK = 4096
_MOST_LINKS_FOLLOWED = 40
_PR_SET_CHILD_SUBREAPER = 36
#: How long killed processes may take to disappear.
_KILL_SECONDS = 5


class ScreenError(RuntimeError):
    """The check could not give a verdict."""


class DeclarationError(ScreenError):
    """The declaration exists but cannot be used."""


@dataclass(frozen=True)
class Declaration:
    command: tuple[str, ...]
    max_runtime: int = DEFAULT_MAX_RUNTIME


@dataclass(frozen=True)
class Request:
    """One queued land, as the check's input describes it."""

    run_id: str
    publication_request: int
    branch: str
    head_sha: str


def parse_declaration(raw: bytes) -> Declaration:
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise DeclarationError(f"is not valid JSON: {exc}") from exc
    if not isinstance(document, dict) or set(document) - {"command", "max_runtime"}:
        raise DeclarationError("must be an object with only command and max_runtime")
    command = document.get("command")
    if (
        not isinstance(command, list)
        or not command
        or not all(isinstance(word, str) and "\0" not in word for word in command)
        or not command[0]
    ):
        raise DeclarationError(
            "command must be a non-empty list of NUL-free strings that names an executable"
        )
    max_runtime = document.get("max_runtime", DEFAULT_MAX_RUNTIME)
    if type(max_runtime) is not int or not 1 <= max_runtime <= ROUND_MAX_RUNTIME:
        raise DeclarationError(
            f"max_runtime must be whole seconds from 1 to {ROUND_MAX_RUNTIME}"
        )
    return Declaration(tuple(command), max_runtime)


def working_tree_declaration(root: Path) -> Declaration | None:
    """Read the declaration that a working tree would bring to its branch."""
    path = root / DECLARATION_PATH
    if not os.path.lexists(path):
        return None
    if path.resolve() != root.resolve() / DECLARATION_PATH or not path.is_file():
        raise DeclarationError("must be a regular file, reached without a symbolic link")
    try:
        return parse_declaration(path.read_bytes())
    except OSError as exc:
        raise DeclarationError(f"cannot be read: {exc}") from exc


def _source_environment(submitted: Mapping[str, str]) -> dict[str, str]:
    """Keep the submitter's access to the remote, but nothing that redirects Git."""
    kept = {
        name: value
        for name, value in submitted.items()
        if not name.startswith("GIT_") or name.startswith(_GIT_TRANSPORT)
    }
    return {**kept, "GIT_NO_REPLACE_OBJECTS": "1", "GIT_TERMINAL_PROMPT": "0"}


def _isolated_environment(submitted: Mapping[str, str]) -> dict[str, str]:
    """Keep only what the check may know of the submitter, and no Git setting at all."""
    kept = {
        name: value
        for name, value in submitted.items()
        if name in _KEPT_VARIABLES or name.startswith("LC_")
    }
    # An empty or relative entry would look for commands inside the candidate once a check
    # changes into it.
    absolute = [entry for entry in kept.get("PATH", "").split(":") if entry.startswith("/")]
    return {**kept, "PATH": ":".join(absolute) or os.defpath, **_GIT_ISOLATION}


def _all_children_ended() -> bool:
    """Reap every child that has ended, and return whether the kernel knows of no other."""
    try:
        while os.waitpid(-1, os.WNOHANG)[0]:
            pass
    except ChildProcessError:
        return True
    return False


def _end_children() -> None:
    """Kill all that a command left. Its orphans are children of this process by now.

    Only this function reaps them, so no number it signals can belong to another process. The
    land itself ends if one survives: its gate must not run beside a process out of control.
    """
    ends = time.monotonic() + _KILL_SECONDS
    own = os.getpid()
    while not _all_children_ended():
        if time.monotonic() >= ends:
            raise CoordinatorError(
                "batch screening left a process that cannot be stopped",
                code="batch-screen-cleanup-failed",
            )
        for name in os.listdir("/proc"):
            if name.isdigit() and _parent_pid(int(name)) == own:
                with suppress(PermissionError):
                    os.kill(int(name), signal.SIGKILL)
        time.sleep(0.005)


def _adopt_orphans(adopt: bool) -> None:
    arguments = [ctypes.c_ulong(value) for value in (adopt, 0, 0, 0)]
    library = ctypes.CDLL(None, use_errno=True)
    if library.prctl(_PR_SET_CHILD_SUBREAPER, *arguments) != 0:
        number = ctypes.get_errno()
        raise OSError(number, f"cannot adopt orphaned processes: {os.strerror(number)}")


class _Processes:
    """Run commands one at a time until a deadline, each gone with all it started."""

    def __init__(self, seconds: int) -> None:
        self._seconds = seconds
        self._ends = time.monotonic() + seconds
        self._signals: list[int] = []

    @contextmanager
    def supervised(self) -> Iterator[None]:
        """Adopt orphans, and hold SIGTERM and SIGINT back until the caller has cleaned up."""
        if not _all_children_ended():
            raise ScreenError("the land worker is still running another process")
        _adopt_orphans(True)
        handlers = {
            number: signal.signal(number, lambda signum, _frame: self._signals.append(signum))
            for number in (signal.SIGTERM, signal.SIGINT)
        }
        try:
            yield
        finally:
            try:
                # No other error on its way out may hide a process that is still running.
                _end_children()
            finally:
                for number, handler in handlers.items():
                    signal.signal(number, handler)
                _adopt_orphans(False)
                if self._signals:
                    os.kill(os.getpid(), self._signals[0])

    def run(
        self,
        command: Sequence[str],
        *,
        directory: str | Path,
        environment: Mapping[str, str],
        stdout: IO[Any],
        stderr: IO[Any],
        limit: int | None = None,
    ) -> int:
        """Return the exit status, negative for a signal, once nothing it started is left."""
        self._refuse_when_over()
        started = time.monotonic()
        process = subprocess.Popen(
            command,
            cwd=directory,
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            start_new_session=True,
        )
        pause = 0.0005
        try:
            while (status := process.poll()) is None:
                self._refuse_when_over()
                if limit is not None and time.monotonic() - started >= limit:
                    raise ScreenError(f"still running after {limit} s")
                pause = min(pause * 2, 0.05)
                time.sleep(pause)
            return status
        finally:
            _end_children()
            process.poll()

    def _refuse_when_over(self) -> None:
        if self._signals:
            raise ScreenError("the land is being stopped")
        if time.monotonic() >= self._ends:
            raise ScreenError(f"its {self._seconds} s are used up")

    def git(
        self, directory: Path, *arguments: str, environment: Mapping[str, str]
    ) -> bytes:
        with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
            # Not started from the directory: a relative PATH entry must not lead into it.
            # No detached maintenance, which would be killed halfway with all else it started.
            quiet = ("-c", "gc.auto=0", "-c", "maintenance.auto=false")
            status = self.run(
                ["git", *quiet, "-C", str(directory), *arguments],
                directory="/",
                environment=environment,
                stdout=output,
                stderr=errors,
            )
            if status != 0:
                errors.seek(0)
                detail = errors.read().decode("utf-8", "replace").strip()
                raise ScreenError(f"git {arguments[0]} failed: {detail or status}")
            output.seek(0)
            return output.read()


@contextmanager
def _private_directory() -> Iterator[Path]:
    directory = tempfile.mkdtemp(prefix="agcoord-batch-screen-")
    try:
        yield Path(directory)
    finally:
        try:
            shutil.rmtree(directory)
        except PermissionError:
            # The check may have made directories read-only.
            for parent, names, _files in os.walk(directory):
                for name in names:
                    path = os.path.join(parent, name)
                    if not os.path.islink(path):
                        os.chmod(path, 0o700)
            shutil.rmtree(directory)


def _stays_inside(path: bytes, links: Mapping[bytes, bytes]) -> bool:
    """Follow the link at ``path`` through the tree's own names, without touching the disk."""
    reached = path.split(b"/")[:-1]
    pending: deque[bytes] = deque()
    target: bytes | None = links[path]
    followed = 0
    while True:
        if target is not None:
            followed += 1
            if (
                not target
                or target.startswith(b"/")
                or b"\0" in target
                or len(target) > _LONGEST_LINK
                or followed > _MOST_LINKS_FOLLOWED
            ):
                return False
            pending.extendleft(reversed(target.split(b"/")))
            target = None
        if not pending:
            return True
        part = pending.popleft()
        if part == b"..":
            if not reached:
                return False
            reached.pop()
        elif part not in (b"", b"."):
            target = links.get(b"/".join([*reached, part]))
            if target is None:
                reached.append(part)


class ScreeningRound:
    """Decide in queue order which requests may join the leader of one land."""

    def __init__(
        self,
        *,
        checkout: Path,
        target_branch: str,
        target_sha: str,
        leader: Request,
        environment: Mapping[str, str],
        out: TextIO,
    ) -> None:
        self._processes = _Processes(ROUND_MAX_RUNTIME)
        self._checkout = checkout
        self._target_branch = target_branch
        self._target_sha = target_sha
        self._leader = leader
        self._source = _source_environment(environment)
        self._isolated = _isolated_environment(environment)
        self._out = out
        self._declaration: Declaration | None = None
        self._accepted: list[Request] = []
        #: Set once no later request can be accepted, to the reason why.
        self.closed: str | None = None

    def open(self) -> bool:
        """Return whether the target branch declares a check.

        A declaration that cannot be used admits nobody, so the leader lands alone.
        """
        try:
            with self._processes.supervised():
                self._declaration = self._committed_declaration()
        except (OSError, ValueError, ScreenError) as exc:
            self.closed = NO_VERDICT
            self._say(
                f"cannot use {DECLARATION_PATH} of {self._target_branch} at "
                f"{self._target_sha}: {exc}; landing without a batch"
            )
            return True
        return self._declaration is not None

    def _committed_declaration(self) -> Declaration | None:
        entry = self._source_git("ls-tree", "-z", self._target_sha, "--", DECLARATION_PATH)
        if not entry:
            return None
        mode, _kind, blob = entry.split(b"\t", 1)[0].split()
        if mode not in (b"100644", b"100755"):
            raise DeclarationError("must be a regular file")
        return parse_declaration(self._source_git("cat-file", "blob", blob.decode("ascii")))

    def admit(self, addition: Request, *, base_sha: str, tip: str) -> str | None:
        """Return why ``addition`` must stay out, or ``None`` if ``tip`` may be claimed.

        ``base_sha`` is the last accepted merge and ``tip`` adds this request to it. The
        leader is checked by itself first, once there is somebody to join it.
        """
        if self.closed is None and not self._accepted:
            outcome = self._check(self._leader, base_sha=self._target_sha, tip=base_sha)
            self.closed = LEADER_REFUSED if outcome == REFUSED else outcome
        if self.closed is not None:
            return self.closed
        outcome = self._check(addition, base_sha=base_sha, tip=tip)
        if outcome == NO_VERDICT:
            self.closed = outcome
        return outcome

    def unmoved_followers(self) -> list[Request]:
        """Return the accepted followers, up to the first whose branch has moved.

        The checks took time, and an accepted merge stands only while each head in it does.
        """
        if len(self._accepted) < 2:
            return []
        heads = {f"refs/heads/{self._target_branch}": self._target_sha}
        heads.update(
            (f"refs/heads/{request.branch}", request.head_sha) for request in self._accepted
        )
        processes = _Processes(CONFIRM_MAX_RUNTIME)
        try:
            with processes.supervised():
                listed = processes.git(
                    self._checkout, "ls-remote", "origin", *heads, environment=self._source
                )
        except (OSError, ValueError, ScreenError) as exc:
            self._say(f"cannot confirm the accepted heads: {exc}; landing without a batch")
            return []
        advertised = {
            ref: sha.lower()
            for sha, _tab, ref in (
                line.partition("\t") for line in os.fsdecode(listed).split("\n")
            )
        }
        unmoved = 0
        for ref, sha in heads.items():
            if advertised.get(ref) != sha:
                self._say(f"no longer covers {ref}, which moved; claiming only what precedes it")
                break
            unmoved += 1
        # The target and the leader come first, and nobody can be claimed without them.
        return self._accepted[1 : max(unmoved - 1, 1)]

    def _check(self, addition: Request, *, base_sha: str, tip: str) -> str | None:
        subject = f"#{addition.publication_request}"
        if self._accepted:
            subject += " on top of " + ", ".join(
                f"#{request.publication_request}" for request in self._accepted
            )
        self._say(f"started for {subject} at {tip}")
        try:
            with self._processes.supervised(), _private_directory() as private:
                status = self._status(private, addition, base_sha=base_sha, tip=tip)
            if status not in (0, 1):
                raise ScreenError(
                    f"exit status {status}" if status > 0 else f"killed by signal {-status}"
                )
        except (OSError, ValueError, ScreenError) as exc:
            self._say(f"gave no verdict for {subject}: {exc}; adding no more requests")
            return NO_VERDICT
        if status == 1:
            self._say(f"refused {subject}")
            return REFUSED
        self._say(f"accepted {subject}")
        self._accepted.append(addition)
        return None

    def _status(self, private: Path, addition: Request, *, base_sha: str, tip: str) -> int:
        assert self._declaration is not None
        target, candidate = private / "target", private / "candidate"
        self._materialize(self._target_sha, target, links=True)
        self._materialize(tip, candidate, links=False)
        self._restore_inner_links(candidate)
        scratch = private / "tmp"
        scratch.mkdir()
        document = private / "input.json"
        document.write_text(
            json.dumps(
                {
                    "format": INPUT_FORMAT,
                    "target_branch": self._target_branch,
                    "target_sha": self._target_sha,
                    "base_sha": base_sha,
                    "head_sha": tip,
                    "addition": asdict(addition),
                    "accepted": [asdict(request) for request in self._accepted],
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return self._processes.run(
            self._declaration.command,
            directory=target,
            environment={
                **self._isolated,
                **dict.fromkeys(("TMPDIR", "TMP", "TEMP"), str(scratch)),
                INPUT_FILE_ENV: str(document),
                TARGET_ROOT_ENV: str(target),
                CANDIDATE_ROOT_ENV: str(candidate),
            },
            stdout=self._out,
            stderr=self._out,
            limit=self._declaration.max_runtime,
        )

    @cached_property
    def _source_paths(self) -> list[str]:
        """The object store that the checkout borrows from, and its list of cut-off commits."""
        paths = ("--git-path", "objects", "--git-path", "shallow")
        found = self._source_git("rev-parse", "--path-format=absolute", *paths)
        return os.fsdecode(found).split("\n")[:2]

    def _materialize(self, commit: str, root: Path, *, links: bool) -> None:
        """Check ``commit`` out into a repository of its own that only borrows objects.

        The repository is written out rather than initialized, so no template, default, or
        user setting shapes it, and it has no remote to fetch from. Files hold the exact
        stored bytes: the attributes line outranks any ``.gitattributes`` in the tree.
        """
        objects, shallow = self._source_paths
        git_directory = root / ".git"
        for name in ("info", "objects/info", "refs"):
            (git_directory / name).mkdir(parents=True)
        (git_directory / "HEAD").write_text(f"{commit}\n", encoding="ascii")
        (git_directory / "objects/info/alternates").write_bytes(os.fsencode(f"{objects}\n"))
        (git_directory / "info/attributes").write_text(
            "* -text !eol !ident !filter !working-tree-encoding\n", encoding="ascii"
        )
        (git_directory / "config").write_text(
            "[core]\n"
            "\trepositoryFormatVersion = 0\n"
            f"\tattributesFile = {os.devnull}\n"
            f"\texcludesFile = {os.devnull}\n"
            f"\tsymlinks = {'true' if links else 'false'}\n",
            encoding="ascii",
        )
        if os.path.exists(shallow):
            shutil.copyfile(shallow, git_directory / "shallow")
        self._private_git(root, "read-tree", "--reset", "-u", "HEAD")

    def _restore_inner_links(self, root: Path) -> None:
        """Make links of the candidate's again where they cannot lead outside it.

        Its checkout wrote every link as a regular file that holds the link's target.
        """
        base = os.fsencode(root)
        links: dict[bytes, bytes] = {}
        for entry in self._private_git(root, "ls-files", "--stage", "-z").split(b"\0"):
            if entry.startswith(b"120000 "):
                path = entry.split(b"\t", 1)[1]
                with open(os.path.join(base, path), "rb") as stream:
                    links[path] = stream.read(_LONGEST_LINK + 1)
        for path, target in links.items():
            if _stays_inside(path, links):
                placed = os.path.join(base, path)
                os.unlink(placed)
                os.symlink(target, placed)

    def _source_git(self, *arguments: str) -> bytes:
        """Read the leader's repository, which may have to fetch from its remote first."""
        return self._processes.git(self._checkout, *arguments, environment=self._source)

    def _private_git(self, root: Path, *arguments: str) -> bytes:
        return self._processes.git(root, *arguments, environment=self._isolated)

    def _say(self, message: str) -> None:
        print(f"Land coordinator: fast check {message}", file=self._out, flush=True)
