from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Callable, Sequence, TypeVar

import pytest

from agcoord.config import config_path
from agcoord.queue import (
    CoordinatorClient,
    CoordinatorError,
    broker_config,
    configured_capacities,
    queue_paths,
    state_dir_for,
)
from session_processes import pytest_sessionfinish  # noqa: F401 - pytest calls this hook
from state_directory_guard import StateDirectoryGuard


T = TypeVar("T")

ROOT = Path(__file__).resolve().parent.parent
NATIVE_BROKER_ENV = "AGCOORD_TEST_NATIVE_BROKER"
#: What an admitted AGCoord run sets for its own command. A test is never that run's caller,
#: so neither the test process nor any child it starts keeps them.
ADMITTED_RUN_VARIABLES = ("AGCOORD_RUN_ID", "AGCOORD_RUN_KIND", "AGCOORD_STATE_DIR")
#: The home this session started with, before each test was given its own.
SESSION_HOME = Path.home()
#: Fails any test that reaches a state directory this session started with. The suite's own
#: checkout, working directory, and temporary directory stay usable even inside one, as when
#: the suite runs as a gate from a checkout in its coordinator's state directory.
STATE_DIRECTORY_GUARD = StateDirectoryGuard(
    os.environ,
    owned=(ROOT, Path.cwd(), tempfile.gettempdir()),
)
sys.addaudithook(STATE_DIRECTORY_GUARD.audit)
_native_broker_scratch: Path | None = None
_native_broker: Path | None = None
#: Longest a test waits for something its own actions make certain to happen, such as a
#: broker it started beginning to serve. Reaching it means something hung. It is not a speed
#: requirement: how fast the host runs decides how long a test takes, never whether it
#: passes, so it is far longer than any such wait takes on a starved host.
HANG_GUARD = 120.0


def wait_for(
    observe: Callable[[], T],
    failure: str,
    *,
    timeout: float = 10.0,
) -> T:
    deadline = time.monotonic() + timeout
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            result = observe()
            if result:
                return result
        except (CoordinatorError, FileNotFoundError, ProcessLookupError) as exc:
            last_error = exc
        time.sleep(0.01)
    detail = f"; last error: {last_error}" if last_error is not None else ""
    pytest.fail(f"{failure}{detail}")


def write_broker_config(state_dir: Path, **sections: object) -> Path:
    """Write one test-owned state directory's configuration file before its broker starts."""
    state_dir.mkdir(parents=True, exist_ok=True)
    path = config_path(state_dir)
    path.write_text(json.dumps(sections), encoding="utf-8")
    return path


def caller_environment() -> dict[str, str]:
    """Return this process's environment without the variables of an admitted run."""
    return {
        name: value
        for name, value in os.environ.items()
        if name not in ADMITTED_RUN_VARIABLES
    }


@pytest.fixture(autouse=True)
def _own_home(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    """Give each test a home of its own, so a client given no state directory stays inside it.

    ``HOME`` and the XDG base directories point into a fresh directory, and the variables of
    an admitted run (present when the suite itself runs as an AGCoord job) leave this
    process too. The default state directory in that home is a regular file, so a client
    that falls back to it fails at once, naming it, and starts nothing.
    """
    home = tmp_path_factory.mktemp("home")
    for name in ADMITTED_RUN_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(home))
    for name, directory in (
        ("XDG_CACHE_HOME", ".cache"),
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_DATA_HOME", ".local/share"),
        ("XDG_STATE_HOME", ".local/state"),
    ):
        monkeypatch.setenv(name, str(home / directory))
    unusable = state_dir_for()
    unusable.parent.mkdir(parents=True)
    unusable.write_text(
        "A test gave a client no state directory. This file stands where the default state "
        "directory would be, so that client failed here instead of reaching a coordinator.\n",
        encoding="utf-8",
    )


#: Where a host installation of AGCoord keeps its root-owned files.
HOST_INSTALLATION_ROOTS = (Path("/usr/libexec/agcoord"), Path("/var/lib/agcoord"))
#: Host-installed paths a test may still name: the default broker path is configuration that
#: tests compare as text, and the code runs it only through the test's own subprocess double.
HOST_INSTALLATION_NAMES_KEPT = frozenset({"DEFAULT_NATIVE_BROKER_PATH", "INSTALLED_BROKER"})


def host_installation_paths() -> list[tuple[object, str, Path]]:
    """Return each AGCoord module constant that names a file of a live host installation."""
    import importlib
    import pkgutil

    import agcoord

    found: list[tuple[object, str, Path]] = []
    for info in pkgutil.iter_modules(agcoord.__path__, "agcoord."):
        if info.name == "agcoord.__main__":
            continue
        module = importlib.import_module(info.name)
        for name, value in vars(module).items():
            if name in HOST_INSTALLATION_NAMES_KEPT or not isinstance(value, (str, Path)):
                continue
            path = Path(value)
            if any(path == root or root in path.parents for root in HOST_INSTALLATION_ROOTS):
                found.append((module, name, path))
    return found


#: Captured at import, before any test replaces them.
HOST_INSTALLATION_PATHS = host_installation_paths()


@pytest.fixture(autouse=True)
def _own_host_installation(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """Give each test an empty host installation of its own.

    Every module constant naming a file under ``/usr/libexec/agcoord`` or ``/var/lib/agcoord``
    points into a fresh, empty directory instead, so what this workstation has installed (an
    upgraded broker, the ``agcoord-image`` entrypoints, the nested-bwrap opt-in) cannot change
    a result. A test that needs an installed file creates it there or patches the constant.
    """
    root = tmp_path_factory.mktemp("host-installation")
    for module, name, path in HOST_INSTALLATION_PATHS:
        stand_in = root / path.relative_to("/")
        value = getattr(module, name)
        monkeypatch.setattr(module, name, str(stand_in) if isinstance(value, str) else stand_in)
    return root


@pytest.hookimpl(wrapper=True)
def pytest_runtest_setup(item: pytest.Item):
    with STATE_DIRECTORY_GUARD.watching():
        return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item: pytest.Item):
    with STATE_DIRECTORY_GUARD.watching():
        return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None):
    with STATE_DIRECTORY_GUARD.watching():
        return (yield)


@pytest.fixture(scope="session", autouse=True)
def _native_broker_scratch_dir(tmp_path_factory: pytest.TempPathFactory):
    """Own the session directory that holds the one development broker the suite drives."""
    global _native_broker, _native_broker_scratch
    _native_broker_scratch = tmp_path_factory.mktemp("native-broker")
    yield
    _native_broker = None
    _native_broker_scratch = None


def native_broker_executable() -> Path:
    """Return the session's development broker, building and staging it on first use.

    ``AGCOORD_TEST_NATIVE_BROKER`` names a prebuilt executable, absolute or relative to this
    checkout; otherwise the workspace binary is built with the locked dependency set.  The
    staged copy is 0755 because the build output honours the umask and clients refuse a
    group-writable executable.
    """
    global _native_broker
    if _native_broker is not None:
        return _native_broker
    if _native_broker_scratch is None:
        raise RuntimeError("the native broker scratch directory is only available in a session")
    configured = os.environ.get(NATIVE_BROKER_ENV)
    if configured:
        source = ROOT / configured
        if not source.is_file():
            raise RuntimeError(f"{NATIVE_BROKER_ENV} must name an existing executable: {source}")
    else:
        cargo = shutil.which("cargo")
        if cargo is None:
            raise RuntimeError(
                f"cargo is not installed; set {NATIVE_BROKER_ENV} to a prebuilt agcoord-broker"
            )
        # The test's own home holds no toolchain, so name the one the session's home holds.
        toolchain = dict(os.environ)
        toolchain.setdefault("CARGO_HOME", str(SESSION_HOME / ".cargo"))
        toolchain.setdefault("RUSTUP_HOME", str(SESSION_HOME / ".rustup"))
        completed = subprocess.run(
            [cargo, "build", "--locked", "-p", "agcoord-broker"],
            cwd=ROOT,
            env=toolchain,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
            text=True,
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "cargo could not build the development broker the suite drives:\n"
                + completed.stdout
            )
        source = ROOT / "target" / "debug" / "agcoord-broker"
    staged = _native_broker_scratch / "agcoord-broker"
    shutil.copyfile(source, staged)
    staged.chmod(0o755)
    image_source = source.parent / "agcoord-image"
    if image_source.is_file():
        staged_image = _native_broker_scratch / "agcoord-image"
        shutil.copyfile(image_source, staged_image)
        staged_image.chmod(0o755)
    _native_broker = staged
    return staged


class RunningCoordinator:
    """One test-owned native broker serving an isolated state directory.

    The suite drives the protocol-5 owner exactly as installed clients do: the state
    directory's ``config.json`` selects the executable and every observation goes through
    the public JSON commands.  The test that constructs an instance starts and stops it.
    """

    def __init__(
        self,
        state_dir: Path,
        *,
        capacities: dict[str, int] | None = None,
        idle_timeout: float | None = 30.0,
        options: Sequence[str] = (),
    ) -> None:
        self.paths = queue_paths(state_dir=state_dir)
        self.capacities = dict(capacities) if capacities is not None else None
        self.idle_timeout = idle_timeout
        self.options = list(options)
        self.process: subprocess.Popen[bytes] | None = None
        state_dir = self.paths.state_dir
        self.stderr_path = state_dir.parent / f"{state_dir.name}.broker-stderr"

    @property
    def pid(self) -> int:
        if self.process is None:
            raise AssertionError("the native broker is not running")
        return self.process.pid

    def command(self) -> list[str]:
        command = [
            str(native_broker_executable()),
            "serve",
            "--state-dir",
            str(self.paths.state_dir),
        ]
        if self.idle_timeout is not None:
            command.extend(("--idle-timeout", str(self.idle_timeout)))
        capacities = self.capacities
        if capacities is None:
            capacities = configured_capacities(broker_config(self.paths.state_dir).capacities)
        for name, units in sorted(capacities.items()):
            command.extend(("--capacity", f"{name}={units}"))
        command.extend(self.options)
        return command

    def start(self) -> CoordinatorClient:
        assert self.process is None, "the native broker is already running"
        state_dir = self.paths.state_dir
        state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = config_path(state_dir)
        document = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        document["native_broker"] = {
            "path": str(native_broker_executable()),
            "allow_development": True,
        }
        path.write_text(json.dumps(document), encoding="utf-8")
        with open(self.stderr_path, "wb") as stderr:
            self.process = subprocess.Popen(
                self.command(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=stderr,
                env=caller_environment(),
            )
        client = CoordinatorClient(state_dir=state_dir, autostart=False)

        def serving() -> bool:
            assert self.process is not None
            if self.process.poll() is not None:
                raise AssertionError(
                    "the native broker exited with "
                    f"{self.process.returncode} before serving: {self.stderr_text()}"
                )
            return (
                broker_listening(state_dir)
                and client.snapshot()["broker_pid"] == self.process.pid
            )

        wait_for(serving, "the native broker never exposed a snapshot", timeout=HANG_GUARD)
        return client

    def is_running(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def stderr_text(self) -> str:
        try:
            return self.stderr_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return "<stderr was not captured>"

    def kill(self) -> None:
        """Crash the broker the way an owner loss would, without any cleanup."""
        process = self.process
        self.process = None
        assert process is not None, "the native broker is not running"
        process.kill()
        process.wait(timeout=10)

    def wait(self, timeout: float = 10.0) -> int:
        """Wait for the broker to exit on its own and return its exit status."""
        process = self.process
        assert process is not None, "the native broker is not running"
        status = process.wait(timeout=timeout)
        self.process = None
        return status

    def stop(self) -> None:
        process = self.process
        if process is None:
            return
        self.process = None
        if process.poll() is None:
            # A first stop signal lets running work finish and a second interrupts it, so a
            # test that stops its broker mid-job does not wait out the stop grace.
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=HANG_GUARD)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
                raise AssertionError(
                    f"the native broker failed to stop on SIGTERM "
                    f"(exit {process.returncode} after kill): {self.stderr_text()}"
                )
        assert process.returncode == 0, (
            f"the native broker exited with {process.returncode}: {self.stderr_text()}"
        )


def broker_listening(state_dir: Path) -> bool:
    """Whether a live broker accepts connections on ``state_dir``'s socket.

    A broker binds its socket only after it has created, migrated and opened its spool, so a
    test that reads the spool after this cannot contend with the broker's startup. Reading a
    spool its broker is still creating could: a read the host deschedules for longer than the
    broker's busy bound refuses the broker's start. The socket of a broker that has exited
    refuses the connection. The state directory's descriptor keeps the socket's path short.
    """
    try:
        directory = os.open(state_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as probe:
            probe.connect(f"/proc/self/fd/{directory}/broker.sock")
    except (FileNotFoundError, ConnectionRefusedError):
        return False
    finally:
        os.close(directory)
    return True


@pytest.fixture
def coordinator(tmp_path: Path):
    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 2})
    client = running.start()
    yield running, client
    running.stop()
