"""Overflow executor that runs a placed job in a container on another machine over SSH.

Configure it as a pool's executor::

    "executor": ["agc", "overflow-ssh", "builder@workstation"]

The broker starts it in the job's checkout as ``agc overflow-ssh DESTINATION -- COMMAND``.
It sends the repository's toolchain image to the destination, sends the job's source and
builds it into a run image there, runs the command in a container limited to the job's
claims, relays the output, and exits with the command's status.  The destination needs
only an SSH login that allows remote port forwarding, and Docker or Podman; it never needs
forge or registry credentials.

The toolchain image reaches the destination as a pull by the destination's own container
runtime from a registry this executor serves through the SSH connection, so only the layers
the destination lacks cross the link (see :mod:`agcoord.overflow_registry`).
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import random
import re
import shlex
import signal
import stat
import subprocess
import sys
import tempfile
import time
from typing import Callable, Iterator, Sequence

from agcoord.overflow_image import (
    BuildContextError,
    ContainerLimits,
    EXIT_BUILD_CONTEXT_FAILED,
    EXIT_NOT_STARTED,
    EXIT_NO_VERDICT,
    ExecutorError,
    PlacementRefused,
    Stopped,
    attempt_name,
    build_toolchain,
    command_line,
    container_command,
    container_environment,
    container_security_options,
    container_tool,
    ignore_stop_signals,
    load_repository_config,
    placement,
    report_stage,
    repository_root,
    stop_on_signals,
    write_build_context,
)
from agcoord import overflow_memory
from agcoord.overflow_local_images import LocalImages, add_build_cache_option
from agcoord.overflow_registry import CertificateError, ImageArchiveError, ToolchainRegistry


#: ``ssh`` exits with this status for its own failures rather than the remote command's.
SSH_FAILED = 255
#: Seconds the remote container is given to stop after its runtime limit before it is killed.
STOP_GRACE = 10
#: How many times the running report is sent before the container would start, and the
#: pause between attempts.
RUNNING_REPORT_ATTEMPTS = 3
RUNNING_REPORT_PAUSE_SECONDS = 1.0
#: How many times one transfer of the toolchain image is tried before the placement ends as
#: not started, and the pause before the second try (each later pause is one longer).
TRANSFER_ATTEMPTS = 3
TRANSFER_RETRY_PAUSE_SECONDS = 2.0
#: How often a placement that waits for another one's transfer looks again.
TRANSFER_LOCK_POLL_SECONDS = 1.0
#: The loopback ports on the destination a transfer's registry may be forwarded to.
FORWARD_PORTS = range(20000, 60000)
#: The name and tag under which the destination pulls the image, before it tags it as itself.
TRANSFER_REPOSITORY = "agcoord-transfer"
TRANSFER_TAG = "image"
#: What ``ssh`` reports, in either case, when the destination did not grant a remote forward.
_FORWARD_REFUSED = "remote port forwarding failed"
#: The directory in the container where files kept on the destination are mounted.
DESTINATION_FILES = "/run/agcoord/files"
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class SshExecutor:
    def __init__(
        self,
        *,
        destination: str,
        ssh_options: Sequence[str],
        local_tool: str,
        remote_tool: str,
        passed_environment: Sequence[str],
        privileged: bool = False,
        destination_files: Sequence[tuple[str, str]] = (),
        lock_directory: Path | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # Everything streamed over the connection (the toolchain's layers, each job's source)
        # is compressed by ssh itself; an option the operator passes is read first and wins.
        self.ssh = ["ssh", "-o", "BatchMode=yes", *ssh_options, "-o", "Compression=yes", destination]
        self.destination = destination
        self.lock_directory = lock_directory
        self.sleep = sleep
        self.local_tool = local_tool
        self.remote_tool = remote_tool
        self.passed_environment = list(passed_environment)
        self.privileged = privileged
        self.destination_files = list(destination_files)
        self.memory_attempts: set[str] = set()
        self.containers: set[str] = set()
        self.built_images: set[str] = set()

    def remote(
        self,
        arguments: Sequence[str],
        *,
        forward: tuple[int, int] | None = None,
        **options: object,
    ) -> subprocess.Popen[bytes]:
        """Start one command on the destination.

        ``forward`` is a pair of ports: the loopback port the destination listens on, and
        the port on this machine that connections to it reach.  The connection ends if the
        destination does not grant it.
        """
        prefix = self.ssh[:-1]
        if forward is not None:
            prefix = [
                *prefix,
                "-o",
                "ExitOnForwardFailure=yes",
                "-R",
                f"127.0.0.1:{forward[0]}:127.0.0.1:{forward[1]}",
            ]
        return subprocess.Popen([*prefix, self.ssh[-1], shlex.join(arguments)], **options)

    def remote_status(self, arguments: Sequence[str]) -> int:
        process = self.remote(
            arguments,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return process.wait()

    def check_destination_files(self) -> None:
        """Confirm each file to mount is a readable regular file on the destination.

        The destination answers with an exit status alone; the file is never read here.
        """
        for name, path in self.destination_files:
            status = self.remote_status(
                ["sh", "-c", 'test -f "$1" && test -r "$1"', "agcoord", path]
            )
            if status == SSH_FAILED:
                raise ExecutorError("cannot reach the overflow destination over SSH")
            if status != 0:
                raise ExecutorError(
                    f"destination file {name} is not a readable regular file on the "
                    f"destination: {path}"
                )

    def holds_toolchain(self, toolchain: str) -> bool:
        status = self.remote_status([self.remote_tool, "image", "inspect", toolchain])
        if status == SSH_FAILED:
            raise ExecutorError("cannot reach the overflow destination over SSH")
        return status == 0

    def ensure_toolchain(self, toolchain: str) -> None:
        """Make the destination hold the toolchain image, sending the layers it lacks.

        One placement at a time sends a given image to a given destination: the others wait
        for it and look again, so a link that is slow for one transfer is not shared by
        copies of it.
        """
        if self.holds_toolchain(toolchain):
            return
        with self._one_transfer(toolchain):
            if self.holds_toolchain(toolchain):
                return
            self._send_toolchain(toolchain)

    @contextlib.contextmanager
    def _one_transfer(self, toolchain: str) -> Iterator[None]:
        """Hold this machine's lock on sending ``toolchain`` to this destination.

        The lock belongs to the open file, so it is released when this process ends, however
        it ends.  The wait is made of short sleeps that a stop signal ends at once.
        """
        directory = self.lock_directory
        if directory is None:
            directory = Path(tempfile.gettempdir()) / f"agcoord-overflow-ssh-{os.getuid()}"
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        owned = directory.lstat()
        if not stat.S_ISDIR(owned.st_mode) or owned.st_uid != os.getuid():
            raise ExecutorError(f"the transfer lock directory {directory} is not this user's own")
        key = hashlib.sha256(
            "\0".join([self.destination, self.remote_tool, toolchain]).encode()
        ).hexdigest()
        descriptor = os.open(directory / f"{key}.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            announced = False
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if not announced:
                        _say(
                            "waiting for another job to finish sending toolchain image "
                            f"{toolchain}"
                        )
                        announced = True
                    self.sleep(TRANSFER_LOCK_POLL_SECONDS)
            yield
        finally:
            os.close(descriptor)

    def _ssh_attempt(
        self, arguments: Sequence[str], *, forward: tuple[int, int] | None = None
    ) -> tuple[int, str]:
        """Run one command on the destination; return its status and what it wrote to
        standard error."""
        process = self.remote(
            arguments,
            forward=forward,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            _, error = process.communicate()
        except BaseException:
            process.kill()
            process.wait()
            raise
        return process.returncode, error.decode(errors="replace").strip()

    def _check_forwarding(self) -> None:
        """Refuse before anything is saved when the destination will not forward a port."""
        for _ in range(TRANSFER_ATTEMPTS):
            port = random.SystemRandom().choice(FORWARD_PORTS)
            status, error = self._ssh_attempt(["true"], forward=(port, port))
            if status == 0:
                return
            if _FORWARD_REFUSED not in error.lower():
                if status == SSH_FAILED:
                    raise ExecutorError("cannot reach the overflow destination over SSH")
                raise ExecutorError(f"cannot check the overflow destination: {_last_line(error)}")
        raise ExecutorError(
            "the overflow destination refused the SSH remote port forward that sending the "
            "toolchain image needs: its sshd must allow TCP forwarding for this user "
            "(AllowTcpForwarding yes) and a free loopback port"
        )

    def _save_toolchain(self, toolchain: str, archive: Path) -> None:
        process = subprocess.Popen(
            [self.local_tool, "save", "-o", str(archive), toolchain],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
        )
        try:
            status = process.wait()
        except BaseException:
            process.kill()
            process.wait()
            raise
        if status != 0:
            raise ExecutorError(f"cannot save toolchain image {toolchain} to send it")

    def _send_toolchain(self, toolchain: str) -> None:
        """Let the destination pull the toolchain from a registry served through SSH.

        The destination's container runtime asks the registry for the image's manifest and
        fetches only the layers it does not already hold.  A transfer that is interrupted is
        tried again a bounded number of times; the runtime keeps what it finished, so a retry
        fetches the rest.  When the bound is spent the placement ends as not started.
        """
        _say(f"sending toolchain image {toolchain}: only the layers the destination lacks")
        self._check_forwarding()
        with tempfile.TemporaryDirectory(prefix="agcoord-toolchain-") as scratch:
            archive = Path(scratch) / "image.tar"
            self._save_toolchain(toolchain, archive)
            try:
                registry = ToolchainRegistry(
                    archive, TRANSFER_REPOSITORY, TRANSFER_TAG, progress=_say
                )
            except (CertificateError, ImageArchiveError) as error:
                raise ExecutorError(f"cannot send toolchain image {toolchain}: {error}") from error
            with registry:
                self._pull_through(toolchain, registry)
            _say(
                f"toolchain image {toolchain} is on the destination: sent "
                f"{registry.layers_sent} of {len(registry.image.layers)} layers "
                f"({registry.bytes_sent} bytes)"
            )

    def _pull_through(self, toolchain: str, registry: ToolchainRegistry) -> None:
        failure = ""
        for attempt in range(1, TRANSFER_ATTEMPTS + 1):
            port = random.SystemRandom().choice(FORWARD_PORTS)
            status, error = self._ssh_attempt(
                self._pull_command(toolchain, port), forward=(port, registry.port)
            )
            if status == 0:
                return
            failure = _last_line(error) or f"exit status {status}"
            _say(f"sending toolchain image {toolchain}: attempt {attempt} failed: {failure}")
            # A connection that dropped just after the image arrived left nothing to retry.
            if self.remote_status([self.remote_tool, "image", "inspect", toolchain]) == 0:
                return
            if attempt < TRANSFER_ATTEMPTS:
                self.sleep(TRANSFER_RETRY_PAUSE_SECONDS * attempt)
        raise ExecutorError(
            f"cannot send toolchain image {toolchain} to the destination after "
            f"{TRANSFER_ATTEMPTS} attempts: {failure}"
        )

    def _pull_command(self, toolchain: str, port: int) -> list[str]:
        """The command that pulls the image through the forwarded port and names it."""
        source = f"127.0.0.1:{port}/{TRANSFER_REPOSITORY}:{TRANSFER_TAG}"
        pull = [self.remote_tool, "pull"]
        if PurePosixPath(self.remote_tool).name == "podman":
            # The registry's certificate is self-signed.  Docker already treats a loopback
            # registry as insecure, whichever image store it uses, and skips the verification;
            # Podman must be told to.
            pull.append("--tls-verify=false")
        pull.append(source)
        tag = [self.remote_tool, "tag", source, toolchain]
        remove = [self.remote_tool, "rmi", source]
        return [
            "sh",
            "-c",
            f"{shlex.join(pull)} && {shlex.join(tag)}; status=$?; "
            f"{shlex.join(remove)} >/dev/null 2>&1; exit $status",
        ]

    def build_run_image(
        self,
        root: Path,
        toolchain: str,
        image: str,
        *,
        caches: Sequence[str] | None = None,
        exact_head: str | bool = False,
    ) -> None:
        """Build the job's image on the destination from a streamed build context."""
        build = self.remote(
            [self.remote_tool, "build", "-q", "-t", image, "-"],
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
            raise ExecutorError("cannot build the job's image on the destination")
        self.built_images.add(image)
        _say(f"built {image} from {count} source files")

    def memory_journal(self, name: str | None = None, *, remove: bool = False) -> list[str]:
        # This local journal contains only names acquired by this executor. It never
        # discovers objects from Docker labels or the destination's unit inventory.
        import fcntl
        directory = Path(os.environ['AGCOORD_OVERFLOW_READING']).parent
        key = hashlib.sha256(json.dumps([self.ssh, self.remote_tool]).encode()).hexdigest()
        path = directory / ('.ssh-memory-' + key)
        with path.open('a+') as journal:
            fcntl.flock(journal, fcntl.LOCK_EX)
            journal.seek(0)
            names = set(journal.read().splitlines())
            if name is not None:
                names.discard(name) if remove else names.add(name)
                journal.seek(0)
                journal.truncate()
                journal.write(''.join(n + '\n' for n in sorted(names)))
                journal.flush()
            return sorted(names)

    def prune_memory(self) -> None:
        for name in self.memory_journal():
            process = self.remote(overflow_memory.parent_command('prune', name, 0, self.remote_tool),
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if process.wait() == 0:
                self.memory_journal(name, remove=True)

    def prepare_memory(self, name: str, limits: ContainerLimits, lifetime: int = 600) -> None:
        if overflow_memory.enabled() and limits.memory is not None:
            overflow_memory.clear()
            overflow_memory.record_preparation(False)
            prepared = self.remote(overflow_memory.parent_command("prepare", name, limits.memory, self.remote_tool, lifetime), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            output, error = prepared.communicate()
            try:
                record = json.loads(output)
                if set(record) != {'prepared'} or type(record['prepared']) is not bool:
                    raise ValueError('invalid preparation record')
            except (ValueError, TypeError) as invalid:
                # This executor has not invoked the carried command. Record that
                # fact even when the helper cannot supply usable counters.
                overflow_memory.unavailable('destination returned no preparation evidence')
                raise ExecutorError('destination returned no preparation evidence') from invalid
            if not record['prepared']:
                reason = _last_line(error.decode(errors="replace"))[:512] or "destination could not prepare memory measurement"
                overflow_memory.unavailable(reason)
                raise ExecutorError("destination cannot measure memory; retry with submitted claims")
            self.memory_attempts.add(name)
            self.memory_journal(name)


    def run(
        self,
        *,
        name: str,
        image: str,
        limits: ContainerLimits,
        max_runtime: int,
        command: Sequence[str],
        cpus: int | None = None,
    ) -> int:
        """Run the command in its limited container and return its exit status."""
        measured = overflow_memory.enabled() and limits.memory is not None
        environment = container_environment(os.environ, self.passed_environment, limits)
        wrapped_command = container_command(command, cpus=cpus)
        overflow_memory.record_preparation(True)
        self.containers.add(name)
        process = self.remote(
            [
                # The destination enforces the runtime limit itself, so a lost connection
                # or a lost broker cannot leave the container running.
                "timeout",
                f"--kill-after={STOP_GRACE}",
                str(max_runtime),
                self.remote_tool,
                "run",
                "--rm",
                f"--name={name}",
                *(["--privileged"] if self.privileged else []),
                *container_security_options(),
                *limits.run_options(),
                *([f"--cgroup-parent={overflow_memory.unit(name)}"] if measured else []),
                *(f"--env={name}={value}" for name, value in environment.items()),
                *(
                    option
                    for variable, path in self.destination_files
                    for option in (
                        f"--mount=type=bind,source={path},"
                        f"target={DESTINATION_FILES}/{variable},readonly",
                        f"--env={variable}={DESTINATION_FILES}/{variable}",
                    )
                ),
                image,
                *wrapped_command,
            ],
            stdin=subprocess.DEVNULL,
        )
        status = process.wait()
        if overflow_memory.protocol() and status != SSH_FAILED:
            if overflow_memory.enabled():
                self.containers.discard(name)
            report_stage("command-finished", _say, exit_status=status)
        if measured:
            try:
                measurement = self.remote(overflow_memory.parent_command("read", name, limits.memory, self.remote_tool), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
                output, _ = measurement.communicate()
                if measurement.returncode != 0:
                    raise ExecutorError("cannot read the destination parent memory cgroup")
                try:
                    value = overflow_memory.reading(json.loads(output), limits.memory)
                    overflow_memory.write(value, limits.memory)
                except ValueError as error:
                    raise ExecutorError("invalid destination memory reading") from error
            except (ExecutorError, ValueError, OSError) as error:
                _say(f"memory reading unavailable: {error}")
            finally:
                try:
                    removal = self.remote(overflow_memory.parent_command("remove", name, limits.memory, self.remote_tool), stdin=subprocess.DEVNULL)
                    if removal.wait() != 0:
                        raise ExecutorError("cannot remove the destination parent memory cgroup")
                    self.memory_attempts.discard(name)
                    self.memory_journal(name, remove=True)
                except (ExecutorError, OSError) as error:
                    _say(f"{error}; a later connection will retry cleanup")
        return status

    def cleanup_command(self, name: str, image: str) -> list[str]:
        parent_cleanup = (shlex.join(overflow_memory.parent_command("remove", name, 0, self.remote_tool)) + " >/dev/null 2>&1; ") if name in self.memory_attempts else ""
        if overflow_memory.enabled():
            script = ""
            if name in self.containers:
                script += f"{shlex.quote(self.remote_tool)} rm -f {shlex.quote(name)} >/dev/null 2>&1; "
            script += parent_cleanup
            if image in self.built_images:
                script += f"{shlex.quote(self.remote_tool)} rmi -f {shlex.quote(image)} >/dev/null 2>&1; "
            script += "true"
        else:
            script = (
                f"{shlex.quote(self.remote_tool)} rm -f {shlex.quote(name)} >/dev/null 2>&1; "
                + f"{shlex.quote(self.remote_tool)} rmi -f {shlex.quote(image)} >/dev/null 2>&1; true"
            )
        return [*self.ssh[:1], "-o", "ConnectTimeout=10", *self.ssh[1:], script]

    def cleanup(self, name: str, image: str, *, detached: bool) -> None:
        """Remove the container and the job's image from the destination.

        A stopping broker kills this executor's process group shortly after signalling it,
        which may be sooner than an SSH round trip.  The stop path therefore cleans up from
        a detached process that outlives the group.
        """
        process = subprocess.Popen(
            self.cleanup_command(name, image),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=detached,
        )
        if not detached:
            process.wait()


def _last_line(text: str) -> str:
    lines = text.strip().splitlines()
    return lines[-1].strip() if lines else ""


def _say(message: str) -> None:
    print(f"agc overflow-ssh: {message}", file=sys.stderr, flush=True)


def _destination_file(value: str) -> tuple[str, str]:
    name, separator, path = value.partition("=")
    if not separator:
        raise argparse.ArgumentTypeError(f"expected NAME=PATH, not {value!r}")
    if not _ENVIRONMENT_NAME.fullmatch(name):
        raise argparse.ArgumentTypeError(f"{name!r} is not an environment variable name")
    if not PurePosixPath(path).is_absolute():
        raise argparse.ArgumentTypeError(
            f"the path for {name} must be absolute on the destination, not {path!r}"
        )
    if "," in path:
        # A comma would end the path inside the container tool's mount option.
        raise argparse.ArgumentTypeError(f"the path for {name} must not contain a comma")
    return name, path


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agc overflow-ssh",
        description=(
            "AGCoord overflow executor: run a placed job in a limited container on "
            "another machine over SSH."
        ),
    )
    parser.add_argument("destination", help="SSH destination, such as user@host")
    parser.add_argument(
        "--ssh-option",
        action="append",
        default=[],
        metavar="OPTION",
        help="extra ssh -o option, such as Port=2222 (repeatable)",
    )
    parser.add_argument("--runtime", help="local container tool (default: docker, else podman)")
    parser.add_argument(
        "--remote-runtime",
        default="docker",
        help="container tool on the destination (default: docker)",
    )
    parser.add_argument(
        "--privileged",
        action="store_true",
        help="run the remote container with --privileged (also enabled when AGCOORD_OVERFLOW_PRIVILEGED=1)",
    )
    parser.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="NAME",
        help="pass this environment variable into the container (repeatable)",
    )
    parser.add_argument(
        "--destination-file",
        action="append",
        default=[],
        type=_destination_file,
        metavar="NAME=PATH",
        help=(
            "mount the file at this absolute path on the destination read-only into the "
            "container and set NAME to where it is mounted (repeatable)"
        ),
    )
    add_build_cache_option(parser)
    overflow_memory.add_declaration(parser)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def main(arguments: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(arguments)
    file_names = [name for name, _ in args.destination_file]
    for name in file_names:
        if file_names.count(name) > 1:
            parser.error(f"argument --destination-file: {name} is named more than once")
        if name in args.env:
            parser.error(
                f"argument --destination-file: {name} is also passed with --env; "
                "name it in one of the two"
            )
    name = image = None
    executor = None
    images: LocalImages | None = None
    started = False
    try:
        stops = stop_on_signals()
        overflow_memory.clear()
        overflow_memory.record_preparation(False)
        command = command_line(args.command)
        placed = placement(os.environ)
        root = repository_root(Path.cwd())
        config = load_repository_config(root)
        local_tool = container_tool(args.runtime)
        ssh_options = [part for option in args.ssh_option for part in ("-o", option)]
        executor = SshExecutor(
            destination=args.destination,
            ssh_options=ssh_options,
            local_tool=local_tool,
            remote_tool=args.remote_runtime,
            passed_environment=args.env,
            privileged=args.privileged or placed.privileged,
            destination_files=args.destination_file,
            sleep=stops.sleep,
        )
        # Before anything is built: a pool whose file is missing fails as not started.
        executor.check_destination_files()
        images = LocalImages.for_placement(
            local_tool, os.environ, build_cache_limit=args.build_cache_limit, say=_say
        )
        with images.in_use() as in_use:
            toolchain = build_toolchain(local_tool, root, config, in_use)
            executor.ensure_toolchain(toolchain)
            images.keep(root, [toolchain] if config.dockerfile is not None else [])
        # The destination holds the toolchain, so this machine keeps only the current one.
        images.tidy()
        attempt = os.environ["AGCOORD_OVERFLOW_ATTEMPT"] if overflow_memory.enabled() else attempt_name(placed.run_id)
        name = f"agcoord-{attempt}"
        image = f"agcoord-run:{attempt}"
        if overflow_memory.enabled() and placed.limits.memory is not None:
            try:
                executor.prune_memory()
            except (OSError, ExecutorError):
                pass
        executor.prepare_memory(name, placed.limits, placed.max_start_wait + placed.max_runtime + STOP_GRACE)
        executor.build_run_image(
            root, toolchain, image, caches=config.caches, exact_head=placed.exact_head
        )
        report_stage("image-pushed", _say)
        # The broker counts the runtime from this report and the destination's own limit
        # from the container's start, which follows it, so the broker ends the job first.
        # Nothing has run yet, so a report the broker never accepts ends as not started.
        for report_attempt in range(1, RUNNING_REPORT_ATTEMPTS + 1):
            if report_stage("running", _say):
                break
            if report_attempt == RUNNING_REPORT_ATTEMPTS:
                raise ExecutorError(
                    f"the broker did not accept that the job is running after "
                    f"{report_attempt} reports"
                )
            stops.sleep(RUNNING_REPORT_PAUSE_SECONDS)
        started = True
        status = executor.run(
            name=name,
            image=image,
            limits=placed.limits,
            cpus=placed.machine_cpus(),
            max_runtime=placed.max_runtime,
            command=command,
        )
    except Stopped:
        ignore_stop_signals()
        if executor is not None and name is not None and image is not None:
            executor.cleanup(name, image, detached=True)
        if images is not None:
            images.tidy_detached()
        if not started:
            _say("stopped before the remote container started")
            return EXIT_NOT_STARTED if overflow_memory.refused() or not overflow_memory.protocol() else EXIT_NO_VERDICT
        return 128 + signal.SIGTERM
    except BuildContextError as error:
        _say(str(error))
        if executor is not None and name is not None and image is not None:
            executor.cleanup(name, image, detached=False)
        if images is not None:
            images.tidy()
        return EXIT_BUILD_CONTEXT_FAILED
    except PlacementRefused as error:
        _say(str(error))
        if executor is not None and name is not None and image is not None:
            executor.cleanup(name, image, detached=False)
        if images is not None:
            images.tidy()
        return EXIT_NO_VERDICT
    except ExecutorError as error:
        _say(str(error))
        if executor is not None and name is not None and image is not None:
            executor.cleanup(name, image, detached=False)
        if images is not None:
            images.tidy()
        if overflow_memory.protocol():
            if not started and overflow_memory.refused():
                return EXIT_NOT_STARTED
            return EXIT_NO_VERDICT
        return EXIT_NO_VERDICT if started else EXIT_NOT_STARTED
    executor.cleanup(name, image, detached=False)
    if status == SSH_FAILED:
        _say("the SSH connection failed before the command returned a verdict")
        return EXIT_NO_VERDICT
    return status


if __name__ == "__main__":
    raise SystemExit(main())
