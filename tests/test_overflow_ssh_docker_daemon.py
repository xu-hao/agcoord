"""The toolchain transfer against real Docker daemons, one per image store.

Opt-in, because it needs throwaway daemons the suite cannot start itself: set
``AGCOORD_TEST_DOCKER_DAEMONS`` to the names of running Docker-in-Docker containers, for
example one on the containerd image store and one on the classic one.  Each must run
privileged on the host network with its bridge off, so the daemon's loopback address is this
machine's::

    docker run -d --privileged --network host --name agc-store-containerd \\
        -e DOCKER_TLS_CERTDIR= docker:dind dockerd --bridge=none --iptables=false \\
        --ip6tables=false --feature containerd-snapshotter=true
    docker run -d --privileged --network host --name agc-store-classic \\
        -e DOCKER_TLS_CERTDIR= docker:dind dockerd --bridge=none --iptables=false \\
        --ip6tables=false --feature containerd-snapshotter=false --storage-driver overlay2
    AGCOORD_TEST_DOCKER_DAEMONS=agc-store-containerd,agc-store-classic \\
        pytest tests/test_overflow_ssh_docker_daemon.py

The test only adds images to those daemons and removes them again; remove the containers
afterwards.  The docker client on this machine builds and saves the toolchain.
"""

from __future__ import annotations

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

pytestmark = pytest.mark.skipif(
    not NAMES, reason="set AGCOORD_TEST_DOCKER_DAEMONS to throwaway Docker daemon containers"
)

#: Stands in for ssh: it relays a remote forward to the registry on this machine (the daemon
#: shares this machine's loopback address) and runs the command through the daemon's container.
SSH = """\
#!{python}
import os, socket, sys, threading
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


if forward is not None:
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", int(forward[1])))
    listener.listen()
    threading.Thread(target=accept, args=(listener, int(forward[3])), daemon=True).start()
import subprocess
sys.exit(subprocess.call(["sh", "-c", arguments[1]]))
"""

#: The remote ``docker``: the client inside the daemon's container.
DOCKER = """\
#!/bin/sh
exec {docker} exec -i {container} docker "$@"
"""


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


@pytest.mark.parametrize("container", NAMES)
def test_a_real_daemon_pulls_the_toolchain_and_then_only_the_layer_it_lacks(
    container: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
):
    docker = REAL_DOCKER
    store = _docker("exec", container, "docker", "info", "--format", "{{.DriverStatus}}")
    assert store.returncode == 0, store.stderr.decode()
    bin_directory = tmp_path / "bin"
    bin_directory.mkdir()
    python = shutil.which("python3") or "python3"
    (bin_directory / "ssh").write_text(SSH.format(python=python))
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
