"""Fail any test that reaches the user's own AGCoord directories its pytest session started with.

A client given no state directory goes to the user's default one, where a live
coordinator may be serving, and a suite that runs as an admitted job has that
coordinator's directory in ``AGCOORD_STATE_DIR``; the user broker directory holds the
broker an unmanaged spool selects. ``conftest.py`` gives each test a home of its own so
that defaults stay inside it; this check catches whatever still reaches the session's
directories.

While a test phase runs, a Python audit hook watches the test process. A file,
directory, or socket operation on a path inside one of those directories, or a child
process whose command line or environment names one, or whose environment would resolve
the default state directory there, is refused before it happens and fails the test. A
child whose environment has no ``HOME`` resolves the home in the password database, as
``Path.home()`` does. Paths are compared after resolving ``..`` and symbolic links, but
nothing inside a protected directory is ever examined. What the session itself was given
is its own even inside such a directory: an admitted run's checkout and temporary
directory can lie in its coordinator's state directory. The hook sees only operations
Python audits; ``os.stat`` and ``os.mkfifo``, for example, are not.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
import os
import pwd
import string
import threading
from typing import Any

import pytest


_CHILD_EVENTS = frozenset(
    {"subprocess.Popen", "os.exec", "os.posix_spawn", "os.spawn", "os.system"}
)
_PATH_EVENT_PREFIXES = ("os.", "shutil.", "glob.", "pathlib.", "sqlite3.")
# Only a Unix socket's address is a path.
_SOCKET_EVENTS = frozenset({"socket.bind", "socket.connect", "socket.sendmsg", "socket.sendto"})
# Changing this process's own environment reaches nothing; the children it starts are checked.
_UNWATCHED = frozenset({"os.putenv", "os.unsetenv"})
_DELIMITERS = frozenset(string.whitespace + "'\"=:;,")
_MAX_LINKS = 40

_STATE_DIRECTORY = (
    "a state directory this test session started with, where a live coordinator may be serving"
)
_BROKER_DIRECTORY = (
    "the user broker directory this test session started with, which an unmanaged spool's "
    "configuration may select"
)


def home_directory(environment: Mapping[str, str]) -> str:
    """Return the home a process started with ``environment`` uses, as ``Path.home()`` does."""
    return environment.get("HOME") or pwd.getpwuid(os.getuid()).pw_dir


def default_state_directory(environment: Mapping[str, str]) -> str:
    """Return where a client started with ``environment`` and no state directory goes.

    This follows :func:`agcoord.queue.state_dir_for`, but reads the given environment
    rather than this process's.
    """
    if environment.get("AGCOORD_STATE_DIR"):
        return environment["AGCOORD_STATE_DIR"]
    if environment.get("XDG_STATE_HOME"):
        return os.path.join(environment["XDG_STATE_HOME"], "agcoord")
    return os.path.join(home_directory(environment), ".local", "state", "agcoord")


def user_broker_directory(environment: Mapping[str, str]) -> str:
    """Return where ``agc host install --user`` puts the broker for ``environment``'s home."""
    return os.path.join(home_directory(environment), ".local", "libexec", "agcoord")


def _inside(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip(os.sep) + os.sep)


class StateDirectoryGuard:
    """The session's AGCoord directories and the audit hook that keeps tests out of them."""

    def __init__(
        self,
        environment: Mapping[str, str],
        *,
        owned: Iterable[str | os.PathLike[str]],
    ) -> None:
        default = {
            name: value for name, value in environment.items() if name != "AGCOORD_STATE_DIR"
        }
        homeless = {
            name: value
            for name, value in default.items()
            if name not in {"HOME", "XDG_STATE_HOME"}
        }
        directories = {
            default_state_directory(environment): _STATE_DIRECTORY,
            default_state_directory(default): _STATE_DIRECTORY,
            default_state_directory(homeless): _STATE_DIRECTORY,
            user_broker_directory(environment): _BROKER_DIRECTORY,
            user_broker_directory(homeless): _BROKER_DIRECTORY,
        }
        roots: dict[str, str] = {}
        for directory, description in directories.items():
            lexical = os.path.abspath(directory)
            # Clients resolve the directory's parents, so name it by that spelling too; the
            # directory itself is never examined.
            parent, name = os.path.split(lexical)
            for root in (lexical, os.path.join(os.path.realpath(parent), name)):
                roots.setdefault(root, description)
        self.roots = dict(sorted(roots.items()))
        # A directory the session owns stays its own inside a root, but never a whole root.
        self.exempt = tuple(
            sorted(
                {
                    path
                    for path in map(os.path.realpath, owned)
                    if any(_inside(path, root) and path != root for root in self.roots)
                }
            )
        )
        self._armed = False
        self._lock = threading.Lock()
        self._touches: list[str] = []

    @contextmanager
    def watching(self) -> Iterator[None]:
        """Watch one test phase, and fail it if anything in it reached a protected path."""
        with self._lock:
            self._touches = []
        self._armed = True
        outcome: BaseException | None = None
        try:
            yield
        except BaseException as raised:
            outcome = raised
            raise
        finally:
            self._armed = False
            with self._lock:
                touches, self._touches = self._touches, []
            # A refusal also fails the phase from where it happened, unless the test caught
            # it or it happened on another thread; report every refusal either way.
            message = "\n".join(dict.fromkeys(touches))
            if touches and not (
                isinstance(outcome, pytest.fail.Exception) and outcome.msg == message
            ):
                pytest.fail(message, pytrace=False)

    def audit(self, event: str, arguments: tuple[Any, ...]) -> None:
        """The audit hook: refuse an operation that reaches a protected path."""
        if not self._armed:
            return
        if event in _CHILD_EVENTS:
            touch = self._child(event, arguments)
        elif event == "open":
            touch = self._path(arguments[0], event)
        elif event in _SOCKET_EVENTS or (
            event.startswith(_PATH_EVENT_PREFIXES) and event not in _UNWATCHED
        ):
            paths = arguments[1:] if event in _SOCKET_EVENTS else arguments
            touch = next(
                filter(None, (self._path(value, event) for value in _strings(paths))),
                None,
            )
        else:
            return
        if touch is None:
            return
        with self._lock:
            self._touches.append(touch)
        pytest.fail(touch, pytrace=False)

    def _child(self, event: str, arguments: tuple[Any, ...]) -> str | None:
        explicit = arguments[-1] if arguments and isinstance(arguments[-1], Mapping) else None
        # A child started without an environment of its own inherits this process's.
        environment = os.environ if explicit is None else explicit
        words = arguments if explicit is None else arguments[:-1]
        for value in _strings(words, nested=True):
            touch = self._absolute_paths(value, f"{event} command line")
            if touch is not None:
                return touch
        for name, value in environment.items():
            touch = self._absolute_paths(value, f"{event} environment {name}")
            if touch is not None:
                return touch
        for resolved in (
            default_state_directory(environment),
            user_broker_directory(environment),
        ):
            root = self._reached(self._resolve(os.path.abspath(resolved)))
            if root is not None:
                return self._refusal(
                    f"{event} starts a child whose environment resolves {resolved}", root
                )
        return None

    def _path(self, value: Any, what: str) -> str | None:
        """Refuse a path an operation resolves from this process's working directory."""
        text = _text(value)
        if text is None:
            return None
        root = self._reached(self._resolve(os.path.abspath(text)))
        return None if root is None else self._refusal(f"{what} names {text}", root)

    def _absolute_paths(self, value: Any, what: str) -> str | None:
        """Refuse a command-line word or environment value holding an absolute path inside."""
        text = _text(value)
        if text is None:
            return None
        start = text.find(os.sep)
        while start >= 0:
            end = start
            while end < len(text) and text[end] not in _DELIMITERS:
                end += 1
            if start == 0 or text[start - 1] in _DELIMITERS:
                path = text[start:end]
                root = self._reached(self._resolve(path))
                if root is not None:
                    return self._refusal(f"{what} names {path}", root)
            start = text.find(os.sep, end)
        return None

    def _resolve(self, path: str) -> str:
        """Resolve ``..`` and symbolic links in an absolute ``path``, as ``realpath`` does.

        The walk stops at a protected directory: anything below it is named, never looked
        at. Only what the session owns inside one, and the directories above that, which
        are real by construction, are walked through.
        """
        resolved = os.sep
        pending = [part for part in reversed(path.split(os.sep)) if part]
        links = 0
        while pending:
            part = pending.pop()
            if part == ".":
                continue
            if part == "..":
                resolved = os.path.dirname(resolved)
                continue
            candidate = os.path.join(resolved, part)
            if any(_inside(candidate, root) for root in self.roots):
                if any(_inside(exempt, candidate) for exempt in self.exempt):
                    resolved = candidate
                    continue
                if not any(_inside(candidate, exempt) for exempt in self.exempt):
                    return os.path.normpath(os.path.join(candidate, *reversed(pending)))
            try:
                target = os.readlink(candidate)
            except OSError:
                resolved = candidate
                continue
            links += 1
            if links > _MAX_LINKS:
                return os.path.normpath(os.path.join(candidate, *reversed(pending)))
            if os.path.isabs(target):
                resolved = os.sep
            pending.extend(part for part in reversed(target.split(os.sep)) if part)
        return resolved

    def _reached(self, path: str) -> str | None:
        for root in self.roots:
            if _inside(path, root):
                if any(_inside(path, exempt) for exempt in self.exempt):
                    return None
                return root
        return None

    def _refusal(self, what: str, root: str) -> str:
        return (
            f"{what}: {root} is {self.roots[root]}; give every client a state directory and "
            "broker the test owns"
        )


def _text(value: Any) -> str | None:
    if isinstance(value, os.PathLike):
        value = os.fspath(value)
    if isinstance(value, bytes):
        value = os.fsdecode(value)
    if not isinstance(value, str) or not value or "\0" in value:
        return None
    return value


def _strings(values: Any, *, nested: bool = False) -> Iterator[Any]:
    """Yield the path-like values among an audit event's arguments."""
    for value in values:
        if isinstance(value, (str, bytes, os.PathLike)):
            yield value
        elif nested and isinstance(value, (list, tuple)):
            yield from _strings(value)
