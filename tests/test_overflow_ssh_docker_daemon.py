"""The toolchain transfer against real Docker daemons, one per image store.

Opt-in, because it needs throwaway daemons the suite cannot start itself: set
``AGCOORD_TEST_DOCKER_DAEMONS`` to the names of running Docker-in-Docker containers, for
example one on the containerd image store and one on the classic one.  Each runs privileged in
a network namespace of its own (``--network none``), so the bridge, interfaces and firewall
rules its daemon manages are its own and the host's are never touched::

    docker run -d --privileged --network none --name agc-store-containerd \\
        -e DOCKER_TLS_CERTDIR= docker:dind dockerd --feature containerd-snapshotter=true
    docker run -d --privileged --network none --name agc-store-classic \\
        -e DOCKER_TLS_CERTDIR= docker:dind dockerd --feature containerd-snapshotter=false \\
        --storage-driver overlay2
    AGCOORD_TEST_DOCKER_DAEMONS=agc-store-containerd,agc-store-classic \\
        pytest tests/test_overflow_ssh_docker_daemon.py
    docker rm -f -v agc-store-containerd agc-store-classic

The check refuses a daemon container that shares any namespace with the host: a daemon
started with ``--bridge=none`` on the host's network deletes the host's own ``docker0``.

The daemon still pulls from a registry on its own loopback address, as a real destination
does.  The stand-in for ssh carries the remote forward across the namespace boundary: a relay
container (``python:3.12-slim``, pulled if missing) joins the daemon's network namespace with
``--network container:<daemon>``, listens on the forwarded loopback port there, and passes
each connection through a Unix socket in a shared directory to the registry on this machine.
The test adds images to the daemons and removes them again, and removes every relay container
it starts.  The docker client on this machine builds and saves the toolchain.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

import pytest

from agcoord.overflow_ssh import SshExecutor

#: The docker client of this machine, found before a test puts its own ``docker`` first on PATH.
REAL_DOCKER = shutil.which("docker") or "docker"
NAMES = [name for name in os.environ.get("AGCOORD_TEST_DOCKER_DAEMONS", "").split(",") if name]
#: The image of the relay that joins a daemon's network namespace; it needs only ``python3``.
RELAY_IMAGE = "python:3.12-slim"
#: The namespaces a daemon container must not share with the host, by inspect field.
HOST_NAMESPACE_FIELDS = {
    "network": "NetworkMode",
    "pid": "PidMode",
    "ipc": "IpcMode",
    "uts": "UTSMode",
    "user": "UsernsMode",
    "cgroup": "CgroupnsMode",
}

#: Runs inside the daemon's network namespace: it listens on the forwarded loopback port there
#: and carries each connection through the Unix socket to the ssh stand-in on this machine.
RELAY = """\
import socket, sys, threading
port, path = int(sys.argv[1]), sys.argv[2]


def relay(source, target):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        for side in (source, target):
            try:
                side.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", port))
listener.listen()
print("listening", flush=True)
while True:
    client, _ = listener.accept()
    server = socket.socket(socket.AF_UNIX)
    server.connect(path)
    threading.Thread(target=relay, args=(client, server), daemon=True).start()
    threading.Thread(target=relay, args=(server, client), daemon=True).start()
"""

#: Stands in for ssh.  A remote forward becomes a relay container in the daemon's network
#: namespace and a Unix socket here that reaches the registry; the command runs through the
#: daemon's container.  The relay container goes when the command ends.
SSH = """\
#!{python}
import os, shutil, socket, subprocess, sys, tempfile, threading
docker, container, image, relay_source = {docker!r}, {container!r}, {image!r}, {relay!r}
arguments = sys.argv[1:]
forward = None
while arguments and arguments[0] in ("-o", "-R"):
    if arguments[0] == "-R":
        forward = arguments[1].split(":")
    arguments = arguments[2:]


def relay(source, target):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        for side in (source, target):
            try:
                side.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def accept(listener, port):
    while True:
        client, _ = listener.accept()
        server = socket.create_connection(("127.0.0.1", port))
        threading.Thread(target=relay, args=(client, server), daemon=True).start()
        threading.Thread(target=relay, args=(server, client), daemon=True).start()


if forward is None:
    sys.exit(subprocess.call(["sh", "-c", arguments[1]]))
# A short directory: a Unix socket path holds at most 107 bytes.
directory = tempfile.mkdtemp(prefix="agc-tunnel-", dir="/tmp")
name = f"{{container}}-relay-{{os.getpid()}}"
listener = socket.socket(socket.AF_UNIX)
listener.bind(os.path.join(directory, "socket"))
listener.listen()
threading.Thread(target=accept, args=(listener, int(forward[3])), daemon=True).start()
relay_container = subprocess.Popen(
    [
        docker, "run", "--rm", "--name", name, "--network", f"container:{{container}}",
        "--volume", f"{{directory}}:/tunnel", image,
        "python3", "-c", relay_source, forward[1], "/tunnel/socket",
    ],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.PIPE,
)
try:
    # Like ssh with ExitOnForwardFailure: no listener in the daemon's namespace, no command.
    if relay_container.stdout.readline() != b"listening\\n":
        sys.exit(255)
    sys.exit(subprocess.call(["sh", "-c", arguments[1]]))
finally:
    subprocess.run([docker, "rm", "-f", name], capture_output=True, check=False)
    relay_container.wait()
    shutil.rmtree(directory, ignore_errors=True)
"""

#: The remote ``docker``: the client inside the daemon's container.
DOCKER = """\
#!/bin/sh
exec {docker} exec -i {container} docker "$@"
"""


def refuse_host_namespaces(container: str, docker: str = REAL_DOCKER) -> None:
    """Fail unless the daemon container keeps every namespace of its own.

    A Docker daemon manages its namespace's interfaces and firewall, and one started with
    ``--bridge=none`` deletes any ``docker0`` there: on the host's network that is the
    host's own bridge.
    """
    inspected = subprocess.run(
        [docker, "container", "inspect", "--format", "{{json .HostConfig}}", container],
        capture_output=True,
        check=False,
    )
    assert inspected.returncode == 0, inspected.stderr.decode()
    config = json.loads(inspected.stdout)
    shared = [kind for kind, field in HOST_NAMESPACE_FIELDS.items() if config[field] == "host"]
    if shared:
        pytest.fail(
            f"refusing daemon container {container}: it shares the host's "
            f"{', '.join(shared)} namespace; start it with --network none and no host "
            "namespace, as this module's docstring shows"
        )


def _docker(*arguments: str, stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run([REAL_DOCKER, *arguments], input=stdin, capture_output=True, check=False)


def _image(directory: Path, tag: str, files: dict[str, int]) -> str:
    """Build an image on the local daemon with one layer per file, from nothing."""
    directory.mkdir()
    lines = ["FROM scratch"]
    for name, size in files.items():
        (directory / name).write_bytes(os.urandom(size))
        lines.append(f"COPY {name} /{name}")
    (directory / "Dockerfile").write_text("\n".join(lines) + "\n")
    built = _docker("build", "-q", "-t", tag, str(directory))
    assert built.returncode == 0, built.stderr.decode()
    return tag


@pytest.mark.skipif(
    not NAMES, reason="set AGCOORD_TEST_DOCKER_DAEMONS to throwaway Docker daemon containers"
)
@pytest.mark.parametrize("container", NAMES)
def test_a_real_daemon_pulls_the_toolchain_and_then_only_the_layer_it_lacks(
    container: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
):
    docker = REAL_DOCKER
    refuse_host_namespaces(container)
    store = _docker("exec", container, "docker", "info", "--format", "{{.DriverStatus}}")
    assert store.returncode == 0, store.stderr.decode()
    bin_directory = tmp_path / "bin"
    bin_directory.mkdir()
    python = shutil.which("python3") or "python3"
    (bin_directory / "ssh").write_text(
        SSH.format(
            python=python, docker=docker, container=container, image=RELAY_IMAGE, relay=RELAY
        )
    )
    (bin_directory / "docker").write_text(DOCKER.format(docker=docker, container=container))
    for tool in bin_directory.iterdir():
        tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_directory}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    first = f"agcoord-store-check:{tmp_path.name[-12:].lower().replace('_', '-')}-one"
    second = first[:-3] + "two"
    executor = SshExecutor(
        destination="builder@destination",
        ssh_options=[],
        local_tool=docker,
        remote_tool="docker",
        passed_environment=[],
        lock_directory=tmp_path / "locks",
    )
    try:
        _image(tmp_path / "one", first, {"base": 300_000, "library": 200_000, "top": 100_000})
        executor.ensure_toolchain(first)
        assert _docker("exec", container, "docker", "image", "inspect", first).returncode == 0
        assert "sent 3 of 3 layers" in capfd.readouterr().err

        # The same first layers under a different top layer: only that layer crosses.
        top = tmp_path / "two"
        top.mkdir()
        shutil.copy(tmp_path / "one" / "base", top / "base")
        shutil.copy(tmp_path / "one" / "library", top / "library")
        (top / "top").write_bytes(os.urandom(50_000))
        (top / "Dockerfile").write_text(
            "FROM scratch\nCOPY base /base\nCOPY library /library\nCOPY top /top\n"
        )
        assert _docker("build", "-q", "-t", second, str(top)).returncode == 0
        executor.ensure_toolchain(second)
        assert _docker("exec", container, "docker", "image", "inspect", second).returncode == 0
        assert "sent 1 of 3 layers" in capfd.readouterr().err
    finally:
        _docker("rmi", "-f", first, second)
        _docker("exec", container, "docker", "rmi", "-f", first, second)


def _inspecting(tmp_path: Path, host_config: dict[str, str]) -> str:
    """A docker client that answers ``container inspect`` with this host configuration."""
    answer = tmp_path / "host-config.json"
    answer.write_text(json.dumps(host_config))
    client = tmp_path / "docker"
    client.write_text(f"#!/bin/sh\ncat {answer}\n")
    client.chmod(0o755)
    return str(client)


OWN_NAMESPACES = {
    "NetworkMode": "none",
    "PidMode": "",
    "IpcMode": "private",
    "UTSMode": "",
    "UsernsMode": "",
    "CgroupnsMode": "private",
}


def test_a_daemon_container_on_the_host_network_is_refused(tmp_path: Path):
    docker = _inspecting(tmp_path, {**OWN_NAMESPACES, "NetworkMode": "host"})
    with pytest.raises(pytest.fail.Exception, match="shares the host's network namespace"):
        refuse_host_namespaces("agc-store-containerd", docker=docker)


def test_a_daemon_container_with_namespaces_of_its_own_is_accepted(tmp_path: Path):
    refuse_host_namespaces("agc-store-containerd", docker=_inspecting(tmp_path, OWN_NAMESPACES))
