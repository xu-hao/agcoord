"""Fail any test that reaches a state directory its pytest session started with.

A client given no state directory goes to the user's default one, where a live
coordinator may be serving, and a suite that runs as an admitted job has that
coordinator's directory in ``AGCOORD_STATE_DIR``. ``conftest.py`` gives each test a home
of its own so such a client stays inside it; this check catches whatever still names the
session's directories.

While a test phase runs, a Python audit hook watches the test process. A file,
directory, or socket operation on a path inside one of those directories, or a child
process whose command line or environment names one, or whose environment would resolve
the default state directory there, is refused before it happens and fails the test. The
hook reads only the paths the operation names, never the directories themselves. What the
session itself was given is its own even inside such a directory: an admitted run's
checkout and temporary directory can lie in its coordinator's state directory. A child
started with an environment that names no home at all is not checked.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
import os
import string
import threading
from typing import Any

import pytest


_CHILD_EVENTS = frozenset(
    {"subprocess.Popen", "os.exec", "os.posix_spawn", "os.spawn", "os.system"}
)
_PATH_EVENT_PREFIXES = ("os.", "shutil.", "glob.", "pathlib.", "socket.", "sqlite3.")
# Changing this process's own environment reaches nothing; the children it starts are checked.
_UNWATCHED = frozenset({"os.putenv", "os.unsetenv"})
_NAME_CHARACTERS = frozenset(string.ascii_letters + string.digits + "._-")
_DELIMITERS = frozenset(string.whitespace + "'\"=:;,")


def default_state_directory(environment: Mapping[str, str]) -> str | None:
    """Return where a client started with ``environment`` and no state directory goes.

    This follows :func:`agcoord.queue.state_dir_for`, but reads the given environment
    rather than this process's. ``None`` means the environment names no home.
    """
    if environment.get("AGCOORD_STATE_DIR"):
        return environment["AGCOORD_STATE_DIR"]
    if environment.get("XDG_STATE_HOME"):
        return os.path.join(environment["XDG_STATE_HOME"], "agcoord")
    if environment.get("HOME"):
        return os.path.join(environment["HOME"], ".local", "state", "agcoord")
    return None


def _inside(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip(os.sep) + os.sep)


class StateDirectoryGuard:
    """The session's state directories and the audit hook that keeps tests out of them."""

    def __init__(
        self,
        environment: Mapping[str, str],
        *,
        owned: Iterable[str | os.PathLike[str]],
    ) -> None:
        default = {
            name: value for name, value in environment.items() if name != "AGCOORD_STATE_DIR"
        }
        directories = {
            default_state_directory(environment),
            default_state_directory(default)
            or os.path.join(os.path.expanduser("~"), ".local", "state", "agcoord"),
        }
        roots: set[str] = set()
        for directory in filter(None, directories):
            lexical = os.path.abspath(directory)
            roots.add(lexical)
            # Clients resolve the directory's parents, so name it by that spelling too.
            parent, name = os.path.split(lexical)
            roots.add(os.path.join(os.path.realpath(parent), name))
        self.roots = tuple(sorted(roots))
        # A directory the session owns stays its own inside a root, but never a whole root.
        self.exempt = tuple(
            sorted(
                path
                for directory in owned
                for path in {os.path.abspath(directory), os.path.realpath(directory)}
                if any(_inside(path, root) and path != root for root in self.roots)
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
        if event == "open":
            touch = self._named(arguments[0], event, path=True)
        elif event in _CHILD_EVENTS:
            touch = self._child(event, arguments)
        elif event.startswith(_PATH_EVENT_PREFIXES) and event not in _UNWATCHED:
            touch = next(
                filter(
                    None,
                    (self._named(value, event, path=True) for value in _strings(arguments)),
                ),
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
        for value in _strings(arguments if explicit is None else arguments[:-1]):
            touch = self._named(value, f"{event} command line", path=False)
            if touch is not None:
                return touch
        for name, value in environment.items():
            touch = self._named(value, f"{event} environment {name}", path=False)
            if touch is not None:
                return touch
        resolved = default_state_directory(environment)
        if resolved is not None:
            root = self._reached(os.path.abspath(resolved))
            if root is not None:
                return self._refusal(
                    f"{event} gives a child an environment whose default state directory "
                    f"is {resolved}",
                    root,
                )
        return None

    def _named(self, value: Any, what: str, *, path: bool) -> str | None:
        """Name the protected directory ``value`` reaches, if any.

        With ``path``, ``value`` is a path the operation itself resolves from this process's
        working directory. Otherwise it is a word of a command line or an environment value,
        and only an absolute path inside it counts.
        """
        if isinstance(value, os.PathLike):
            value = os.fspath(value)
        if isinstance(value, bytes):
            value = os.fsdecode(value)
        if not isinstance(value, str) or not value or "\0" in value:
            return None
        if path:
            root = self._reached(os.path.abspath(value))
            if root is not None:
                return self._refusal(f"{what} names {value}", root)
        for root in self.roots:
            start = value.find(root)
            while start >= 0:
                end = start + len(root)
                if (start == 0 or value[start - 1] in _DELIMITERS) and (
                    end == len(value) or value[end] not in _NAME_CHARACTERS
                ):
                    while end < len(value) and value[end] not in _DELIMITERS:
                        end += 1
                    if self._reached(value[start:end]) is not None:
                        return self._refusal(f"{what} names {value[start:end]}", root)
                start = value.find(root, start + 1)
        return None

    def _reached(self, path: str) -> str | None:
        for root in self.roots:
            if _inside(path, root):
                if any(_inside(path, exempt) for exempt in self.exempt):
                    return None
                return root
        return None

    @staticmethod
    def _refusal(what: str, root: str) -> str:
        return (
            f"{what}: {root} is a state directory this test session started with, where a "
            "live coordinator may be serving; give every client a state directory the test "
            "owns"
        )


def _strings(values: Any, depth: int = 0) -> Iterator[Any]:
    """Yield every path-like value in an audit event's arguments."""
    for value in values:
        if isinstance(value, (str, bytes, os.PathLike)):
            yield value
        elif isinstance(value, (list, tuple)) and depth < 2:
            yield from _strings(value, depth + 1)
