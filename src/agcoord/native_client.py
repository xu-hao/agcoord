"""Strict process boundary for the selected protocol-5 native broker.

The Python package remains the user-facing CLI and TUI.  It treats the Rust executable as a
versioned local protocol peer: selection is explicit, identity is checked before execution,
and every command exchanges one JSON value over standard streams, bounded unless its size
grows with the live queue.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import socket
import stat
import struct
import subprocess
import time
from typing import Any, Mapping, Sequence

from .config import DEFAULT_NATIVE_BROKER_PATH, NativeBrokerConfig


NATIVE_PROTOCOL = 5
NATIVE_WIRE_VERSION = 1
NATIVE_IMPLEMENTATION = "rust-native"
BROKER_SOCKET_NAME = "broker.sock"
#: The selected broker identified itself, and it is on another release line than this client.
RELEASE_LINE_UNSUPPORTED_CODE = "broker-release-line-unsupported"
MAX_NATIVE_JSON_BYTES = 1024 * 1024
MAX_SOCKET_FRAME_BYTES = MAX_NATIVE_JSON_BYTES + 4096
_SOCKET_CHUNK_BYTES = 32 * 1024
_SOCKET_RECV_BYTES = 64 * 1024
_SOCKET_FALLBACK = object()
_NON_SOCKET_COMMANDS = frozenset(
    {
        "serve",
        "identity",
        "host-preflight",
        "host-client-preflight",
        "host-recover-hold",
        "host-drain-hold",
        # A blocking wait would stall the broker's one serving thread.
        "wait",
    }
)
# Read-only commands can safely fall back to subprocess execution if a closing broker
# resets the socket before returning a response.
_SOCKET_READONLY_COMMANDS = frozenset(
    {
        "inspect",
        "status",
        "log",
        "lease-list",
        "drain-status",
        "batch-status",
        "host-recover-status",
        "host-drain-status",
    }
)
_RELEASE_BUILD = re.compile(r"^sha256:[0-9a-f]{64}$")
_MAINTENANCE_NATIVE_VERSION = re.compile(r"^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$")
_SUPPORTED_RELEASE_TARGET = "x86_64-unknown-linux-musl"
_SUPPORTED_DEVELOPMENT_TARGETS = frozenset(
    {_SUPPORTED_RELEASE_TARGET, "x86_64-unknown-linux-gnu"}
)


def _release_line() -> re.Pattern[str]:
    """Match the broker versions of this client's own release line, its major.minor.

    The client and broker ship at the same version, so the line follows ``__version__``, and a
    release that moves to a new minor version moves the line with it.  ``__version__`` is read
    here, not at import, because the package imports this module before it sets the version.
    """
    from . import __version__

    major, minor = __version__.split(".")[:2]
    return re.compile(rf"^{major}\.{minor}\.\d+(?:[-+][0-9A-Za-z.-]+)?$")


def on_release_line(version: str) -> bool:
    """Whether a broker of ``version`` is on this client's own release line.

    Every ordinary command, and every report an overflow executor (this client) makes to the
    broker that started it, needs such a broker; only host maintenance reaches another line.
    """
    return _release_line().fullmatch(version) is not None


class NativeClientError(RuntimeError):
    """A stable native refusal translated for the Python command line."""

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class NativeBrokerIdentity:
    """The immutable identity reported by one selected executable."""

    name: str
    version: str
    protocol: int
    implementation: str
    build: str
    target: str
    sqlite: str


@dataclass(frozen=True)
class NativeBrokerCommand:
    """One validated executable and the identity a live owner must retain."""

    path: Path
    identity: NativeBrokerIdentity

    @classmethod
    def select(cls, configured: NativeBrokerConfig, *, timeout: float = 5.0) -> "NativeBrokerCommand":
        return cls._select(configured, admitted_callback=False, timeout=timeout)

    @classmethod
    def select_for_host_maintenance(
        cls,
        configured: NativeBrokerConfig,
        *,
        timeout: float = 5.0,
    ) -> "NativeBrokerCommand":
        """Select the installed outgoing broker so one host upgrade can drain it.

        A managed host upgrade must command the broker that is actually installed,
        which is on the previous release line until activation replaces it. Every
        other selection boundary still applies; only the client's own release-line
        pin is widened, and the durable protocol must still match exactly.
        """
        return cls._select(configured, admitted_callback=False, host_maintenance=True, timeout=timeout)

    @classmethod
    def select_for_admitted_callback(
        cls,
        configured: NativeBrokerConfig,
    ) -> "NativeBrokerCommand":
        """Select only the fixed release broker from its admitted callback domain."""
        return cls._select(configured, admitted_callback=True)

    @classmethod
    def _select(
        cls,
        configured: NativeBrokerConfig,
        *,
        admitted_callback: bool,
        host_maintenance: bool = False,
        timeout: float = 5.0,
    ) -> "NativeBrokerCommand":
        deadline = time.monotonic() + timeout
        path = Path(configured.path)
        _validate_host_platform()
        if not path.is_absolute():
            raise NativeClientError("native broker executable path must be absolute")
        try:
            details = path.lstat()
        except FileNotFoundError as exc:
            raise NativeClientError(
                f"native broker executable does not exist: {path}; install the host "
                "package or configure native_broker.path"
            ) from exc
        except OSError as exc:
            raise NativeClientError(
                f"cannot inspect native broker executable {path}: {exc}"
            ) from exc
        if stat.S_ISLNK(details.st_mode) or not stat.S_ISREG(details.st_mode):
            raise NativeClientError(
                f"native broker executable must be a regular file, not a symlink: {path}"
            )
        if details.st_mode & 0o022:
            raise NativeClientError(
                f"native broker executable must not be group- or world-writable: {path}"
            )
        allowed_owners = {0, os.geteuid()} if configured.allow_development else {0}
        callback_owner = False
        pinned_owner = False
        if details.st_uid not in allowed_owners and admitted_callback:
            callback_owner = _is_attested_callback_owner(
                path,
                configured=configured,
                observed_uid=details.st_uid,
            )
        if (
            details.st_uid not in allowed_owners
            and not admitted_callback
            and details.st_uid == os.geteuid()
        ):
            _require_pinned_user_broker(path)
            pinned_owner = True
        if details.st_uid not in allowed_owners and not callback_owner and not pinned_owner:
            owner = "root" if not configured.allow_development else "root or the current user"
            raise NativeClientError(
                f"native broker executable must be owned by {owner}: {path}"
            )
        if admitted_callback and not callback_owner:
            raise NativeClientError(
                "native broker admitted callbacks require the fixed installed release "
                "from AGCoord's restricted user namespace"
            )
        if details.st_mode & 0o111 == 0 or not os.access(path, os.X_OK):
            raise NativeClientError(f"native broker executable is not executable: {path}")
        if callback_owner:
            _attest_admitted_callback(path)
        identity = _read_identity(path, host_maintenance=host_maintenance, timeout=min(5.0, _remaining(deadline)))
        if identity.build == "development":
            if not configured.allow_development:
                raise NativeClientError(
                    "native broker reports a development build; set "
                    "native_broker.allow_development only for an explicitly trusted "
                    "development executable"
                )
            if identity.target not in _SUPPORTED_DEVELOPMENT_TARGETS:
                raise NativeClientError(
                    f"native broker target is unsupported: {identity.target}"
                )
        else:
            if not _RELEASE_BUILD.fullmatch(identity.build):
                raise NativeClientError("native broker reports an invalid release build ID")
            if identity.target != _SUPPORTED_RELEASE_TARGET:
                raise NativeClientError(
                    f"native broker release target is unsupported: {identity.target}"
                )
        return cls(path=path, identity=identity)

    def invoke(
        self,
        command: str,
        *,
        state_dir: str | os.PathLike[str],
        arguments: Sequence[str] = (),
        timeout: float | None = None,
    ) -> Any:
        deadline = None if timeout is None else time.monotonic() + timeout
        # A queue-cancelling drain returns one ID per cancelled row. Use the
        # subprocess transport so a deep queue cannot overflow the socket frame.
        # Before this flag, each drain option consumes one value.
        if command == "drain" and "--cancel-queued" in arguments[::2]:
            return self._subprocess_invoke(
                command, state_dir=state_dir, arguments=arguments,
                max_stdout_bytes=None, timeout=None,
            )
        # A snapshot has one row for every live run, so no frame or receipt limit fits it.  Read
        # it from the spool in a subprocess, as with bounded resource history, whose size
        # also grows with the number of resources: every row arrives, and the broker's one serving
        # thread never stops to build or send the answer.
        if command in {"snapshot", "allocation-history"}:
            remaining = _remaining(deadline) if deadline is not None else 30.0
            return self._subprocess_invoke(
                command, state_dir=state_dir, arguments=arguments,
                max_stdout_bytes=None, timeout=min(30.0, remaining),
            )
        if command not in _NON_SOCKET_COMMANDS:
            socket_result = self._socket_invoke(
                command, state_dir=state_dir, arguments=arguments,
                **({"deadline": deadline} if deadline is not None else {}),
            )
            if socket_result is not _SOCKET_FALLBACK:
                return socket_result
        remaining = _remaining(deadline) if deadline is not None else 30.0
        return self._subprocess_invoke(command, state_dir=state_dir, arguments=arguments, timeout=min(30.0, remaining))

    def _socket_invoke(
        self,
        command: str,
        *,
        state_dir: str | os.PathLike[str],
        arguments: Sequence[str],
        deadline: float | None = None,
    ) -> Any:
        sock_path = Path(state_dir) / BROKER_SOCKET_NAME
        try:
            sock_stat = os.lstat(sock_path)
        except OSError:
            return _SOCKET_FALLBACK
        if not stat.S_ISSOCK(sock_stat.st_mode):
            return _SOCKET_FALLBACK
        if sock_stat.st_uid != os.geteuid():
            raise NativeClientError(
                "broker socket belongs to another user",
                code="broker-socket-unauthorized",
            )
        request_payload = json.dumps(
            {
                "wire": NATIVE_WIRE_VERSION,
                "command": command,
                "arguments": ["--state-dir", str(state_dir), *arguments],
            },
            separators=(",", ":"),
        ).encode("utf-8")
        if len(request_payload) > MAX_SOCKET_FRAME_BYTES:
            raise NativeClientError(
                f"native broker command {command!r} request exceeds maximum byte limit"
            )
        dir_fd: int | None = None
        if len(os.fsencode(sock_path)) < 108:
            connect_target = str(sock_path)
        else:
            try:
                dir_fd = os.open(
                    state_dir,
                    os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0),
                )
            except OSError:
                return _SOCKET_FALLBACK
            connect_target = f"/proc/self/fd/{dir_fd}/{BROKER_SOCKET_NAME}"
        try:
            sock = socket.socket(
                socket.AF_UNIX,
                socket.SOCK_SEQPACKET | getattr(socket, "SOCK_CLOEXEC", 0),
            )
        except OSError:
            if dir_fd is not None:
                os.close(dir_fd)
            return _SOCKET_FALLBACK
        try:
            sock.settimeout(min(30.0, _remaining(deadline)) if deadline is not None else 30.0)
            try:
                sock.connect(connect_target)
            except OSError:
                return _SOCKET_FALLBACK
            try:
                _send_socket_frame(sock, request_payload, **({"deadline": deadline} if deadline is not None else {}))
            except _PreSendDisconnect:
                return _SOCKET_FALLBACK
            except NativeClientError as exc:
                if exc.code == "broker-socket-failed" and command in _SOCKET_READONLY_COMMANDS:
                    return _SOCKET_FALLBACK
                raise
            try:
                raw_response = _recv_socket_frame(sock, **({"deadline": deadline} if deadline is not None else {}))
            except NativeClientError as exc:
                if exc.code == "broker-socket-failed" and command in _SOCKET_READONLY_COMMANDS:
                    return _SOCKET_FALLBACK
                raise
        finally:
            sock.close()
            if dir_fd is not None:
                os.close(dir_fd)
        response = _decode_json(
            raw_response,
            subject=f"native broker socket {command} result",
            max_bytes=MAX_SOCKET_FRAME_BYTES,
        )
        if not isinstance(response, dict) or not isinstance(response.get("ok"), bool):
            raise NativeClientError(
                f"native broker socket command {command!r} returned an invalid envelope"
            )
        if response["ok"]:
            if "result" not in response:
                raise NativeClientError(
                    f"native broker socket command {command!r} omitted result"
                )
            return response["result"]
        code = response.get("code")
        message = response.get("message")
        if not isinstance(code, str) or not code or not isinstance(message, str) or not message:
            raise NativeClientError(
                f"native broker socket command {command!r} returned an invalid refusal"
            )
        if code == "broker-wire-unsupported":
            return _SOCKET_FALLBACK
        raise NativeClientError(message, code=code)

    def _subprocess_invoke(
        self,
        command: str,
        *,
        state_dir: str | os.PathLike[str],
        arguments: Sequence[str] = (),
        max_stdout_bytes: int | None = MAX_NATIVE_JSON_BYTES,
        timeout: float | None = 30,
    ) -> Any:
        argv = [
            str(self.path),
            command,
            "--state-dir",
            str(state_dir),
            *arguments,
        ]
        try:
            completed = subprocess.run(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
                timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise NativeClientError(
                f"cannot run native broker command {command!r}: {exc}"
            ) from exc
        return _command_result(
            command, completed.returncode, completed.stdout, completed.stderr,
            max_stdout_bytes=max_stdout_bytes,
        )

    def invoke_blocking(
        self,
        command: str,
        *,
        state_dir: str | os.PathLike[str],
        arguments: Sequence[str] = (),
    ) -> Any:
        """Run one command that blocks until it has an answer, however long that takes.

        Its standard input is a pipe only this process holds open, so the command ends as
        soon as this process stops waiting for it, whether it returns, raises, or is killed.
        """
        argv = [str(self.path), command, "--state-dir", str(state_dir), *arguments]
        lifeline, held = os.pipe()
        try:
            process = subprocess.Popen(
                argv,
                stdin=lifeline,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        except OSError as exc:
            os.close(held)
            raise NativeClientError(
                f"cannot run native broker command {command!r}: {exc}"
            ) from exc
        finally:
            os.close(lifeline)
        try:
            stdout, stderr = process.communicate()
        finally:
            os.close(held)
            if process.poll() is None:
                process.kill()
                process.wait()
        return _command_result(command, process.returncode, stdout, stderr)

    def serve_arguments(
        self,
        state_dir: str | os.PathLike[str],
        capacities: Mapping[str, int],
    ) -> list[str]:
        command = [str(self.path), "serve", "--state-dir", str(state_dir)]
        for name, units in sorted(capacities.items()):
            command.extend(("--capacity", f"{name}={units}"))
        return command


def _command_result(
    command: str,
    returncode: int,
    stdout: bytes,
    stderr: bytes,
    *,
    max_stdout_bytes: int | None = MAX_NATIVE_JSON_BYTES,
) -> Any:
    if (
        (max_stdout_bytes is not None and len(stdout) > max_stdout_bytes)
        or len(stderr) > MAX_NATIVE_JSON_BYTES
    ):
        raise NativeClientError(
            f"native broker command {command!r} returned oversized output"
        )
    if returncode != 0:
        refusal = _decode_refusal(stderr)
        if refusal is not None:
            raise NativeClientError(refusal[1], code=refusal[0])
        raise NativeClientError(
            f"native broker command {command!r} failed with exit status "
            f"{returncode} and no valid refusal"
        )
    if stderr.strip():
        raise NativeClientError(
            f"native broker command {command!r} wrote unexpected standard error"
        )
    return _decode_json(
        stdout, subject=f"native broker {command} result", max_bytes=max_stdout_bytes
    )


def _validate_host_platform() -> None:
    if platform.system() != "Linux" or platform.machine() not in {"x86_64", "AMD64"}:
        raise NativeClientError(
            "the native broker currently supports only Linux x86_64 hosts"
        )


def _read_proc_integer(path: Path) -> int | None:
    try:
        raw = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return None
    try:
        value = int(raw, 10)
    except ValueError:
        return None
    return value if 0 <= value < 2**32 - 1 else None


def _one_entry_identity_map(path: Path, identity: int) -> bool:
    try:
        fields = path.read_text(encoding="ascii").split()
    except (OSError, UnicodeError):
        return False
    return fields == [str(identity), str(identity), "1"]


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
    except OSError as exc:
        raise NativeClientError(f"cannot hash native broker executable {path}: {exc}") from exc
    return digest.hexdigest()


def _require_pinned_user_broker(path: Path) -> None:
    """Trust a current-user-owned executable only when it is this client's pinned release.

    The pin arrives with the Python distribution, so it can establish that a file the user
    downloaded is the broker this exact release was built against. The comparison happens
    before the file is executed for its identity, and it never relaxes the mode, symlink,
    target, build, or version checks that follow.
    """
    from . import __version__
    from .native_host import pinned_broker_digest

    expected = pinned_broker_digest()
    if expected is None:
        raise NativeClientError(
            f"this agc {__version__} client carries no native-host pin, so the user-owned "
            f"broker {path} cannot be verified; install a release client, or set "
            "native_broker.allow_development to trust a build from source",
            code="native-broker-unpinned-client",
        )
    actual = _file_sha256(path)
    if actual != expected:
        raise NativeClientError(
            f"{path} is not the broker this agc {__version__} client was released with "
            f"(sha256 {actual}, pinned {expected}); rerun `agc host install --user` to fetch "
            "it, or set native_broker.allow_development to trust a build from source",
            code="native-broker-pin-mismatch",
        )


def _is_attested_callback_owner(
    path: Path,
    *,
    configured: NativeBrokerConfig,
    observed_uid: int,
) -> bool:
    """Recognize only AGCoord's narrow namespace view of host root.

    An overflow UID is never ownership evidence by itself: every unmapped host owner has
    that representation.  The fixed managed path, exact one-entry identity maps, denied
    setgroups state, and native AppArmor attestation together establish the callback case.
    """
    if (
        configured.allow_development
        or not configured.managed_service
        or path != Path(DEFAULT_NATIVE_BROKER_PATH)
    ):
        return False
    effective_uid = os.geteuid()
    effective_gid = os.getegid()
    if effective_uid <= 0 or effective_gid <= 0:
        return False
    overflow_uid = _read_proc_integer(Path("/proc/sys/kernel/overflowuid"))
    if overflow_uid is None or observed_uid != overflow_uid:
        return False
    if not _one_entry_identity_map(Path("/proc/self/uid_map"), effective_uid):
        return False
    if not _one_entry_identity_map(Path("/proc/self/gid_map"), effective_gid):
        return False
    try:
        setgroups = Path("/proc/self/setgroups").read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return False
    return setgroups == "deny"


def _attest_admitted_callback(path: Path) -> None:
    try:
        completed = subprocess.run(
            [str(path), "host-client-preflight"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise NativeClientError(
            "cannot attest the native broker admitted callback"
        ) from exc
    if completed.returncode != 0:
        refusal = _decode_refusal(completed.stderr)
        code = refusal[0] if refusal is not None else "invalid-refusal"
        raise NativeClientError(
            f"native broker admitted callback attestation was refused ({code})"
        )
    if completed.stderr.strip():
        raise NativeClientError(
            "native broker admitted callback attestation wrote unexpected standard error"
        )
    value = _decode_json(
        completed.stdout,
        subject="native broker admitted callback attestation",
    )
    if value != {
        "ready": True,
        "profile": "agcoord-broker-client",
        "user_namespace_denied": True,
    }:
        raise NativeClientError(
            "native broker admitted callback attestation has an incompatible JSON shape"
        )


def _read_identity(path: Path, *, host_maintenance: bool = False, timeout: float = 5.0) -> NativeBrokerIdentity:
    try:
        completed = subprocess.run(
            [str(path), "identity", "--json"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise NativeClientError(f"cannot identify native broker executable {path}: {exc}") from exc
    if completed.returncode != 0:
        raise NativeClientError(
            f"native broker identity command failed with exit status {completed.returncode}"
        )
    if completed.stderr.strip():
        raise NativeClientError("native broker identity wrote unexpected standard error")
    value = _decode_json(completed.stdout, subject="native broker identity")
    expected = {
        "name",
        "version",
        "protocol",
        "implementation",
        "build",
        "target",
        "sqlite",
    }
    if not isinstance(value, dict) or set(value) != expected:
        raise NativeClientError("native broker identity has an incompatible JSON shape")
    if (
        value["name"] != "agcoord-broker"
        or value["protocol"] != NATIVE_PROTOCOL
        or value["implementation"] != NATIVE_IMPLEMENTATION
        or any(
            not isinstance(value[key], str) or not value[key]
            for key in ("version", "build", "target", "sqlite")
        )
    ):
        raise NativeClientError("native broker identity is incompatible with this client")
    admitted = _MAINTENANCE_NATIVE_VERSION if host_maintenance else _release_line()
    if not admitted.fullmatch(value["version"]):
        raise NativeClientError(
            f"native broker version is unsupported by this client: {value['version']}",
            code=RELEASE_LINE_UNSUPPORTED_CODE,
        )
    return NativeBrokerIdentity(**value)


class _PreSendDisconnect(Exception):
    """Peer reset the socket before any request byte was transmitted."""


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise NativeClientError("native broker probe deadline expired", code="broker-probe-timeout")
    return remaining


def _send_socket_frame(sock: socket.socket, payload: bytes, *, deadline: float | None = None) -> None:
    framed = struct.pack(">I", len(payload)) + payload
    try:
        for offset in range(0, len(framed), _SOCKET_CHUNK_BYTES):
            if deadline is not None:
                sock.settimeout(min(30.0, _remaining(deadline)))
            chunk = framed[offset : offset + _SOCKET_CHUNK_BYTES]
            sent = sock.send(chunk)
            if sent != len(chunk):
                raise NativeClientError(
                    "short write on native broker socket", code="broker-socket-failed"
                )
    except (BrokenPipeError, ConnectionResetError) as exc:
        if offset == 0:
            raise _PreSendDisconnect() from exc
        raise NativeClientError(
            f"cannot write native broker socket request: {exc}",
            code="broker-socket-failed",
        ) from exc
    except (OSError, TimeoutError) as exc:
        raise NativeClientError(
            f"cannot write native broker socket request: {exc}",
            code="broker-socket-failed",
        ) from exc


def _recv_socket_frame(sock: socket.socket, *, deadline: float | None = None) -> bytes:
    buffer = bytearray()
    expected_len: int | None = None
    try:
        while True:
            if expected_len is not None and len(buffer) >= 4 + expected_len:
                if len(buffer) > 4 + expected_len:
                    raise NativeClientError(
                        "native broker socket frame contains trailing bytes",
                        code="broker-socket-failed",
                    )
                return bytes(buffer[4:])
            if deadline is not None:
                sock.settimeout(min(30.0, _remaining(deadline)))
            chunk = sock.recv(_SOCKET_RECV_BYTES)
            if not chunk:
                raise NativeClientError(
                    "unexpected EOF reading native broker socket response",
                    code="broker-socket-failed",
                )
            if len(buffer) + len(chunk) > 4 + MAX_SOCKET_FRAME_BYTES:
                raise NativeClientError(
                    "native broker socket response exceeded maximum byte limit",
                    code="broker-socket-failed",
                )
            buffer.extend(chunk)
            if expected_len is None and len(buffer) >= 4:
                expected_len = struct.unpack(">I", buffer[:4])[0]
                if expected_len > MAX_SOCKET_FRAME_BYTES:
                    raise NativeClientError(
                        "native broker socket response exceeded maximum byte limit",
                        code="broker-socket-failed",
                    )
    except (OSError, TimeoutError) as exc:
        raise NativeClientError(
            f"cannot read native broker socket response: {exc}",
            code="broker-socket-failed",
        ) from exc


def _decode_json(
    raw: bytes,
    *,
    subject: str,
    max_bytes: int | None = MAX_NATIVE_JSON_BYTES,
) -> Any:
    if max_bytes is not None and len(raw) > max_bytes:
        raise NativeClientError(f"{subject} is oversized")
    try:
        text = raw.decode("utf-8", errors="strict")
        value = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise NativeClientError(f"{subject} is not valid UTF-8 JSON") from exc
    return value


def _decode_refusal(raw: bytes) -> tuple[str, str] | None:
    try:
        value = _decode_json(raw, subject="native broker refusal")
    except NativeClientError:
        return None
    if (
        isinstance(value, dict)
        and set(value) == {"code", "message"}
        and isinstance(value["code"], str)
        and value["code"]
        and isinstance(value["message"], str)
        and value["message"]
    ):
        return value["code"], value["message"]
    return None
