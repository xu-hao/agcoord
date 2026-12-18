"""A read-only container registry that serves one image saved by the local container tool.

The SSH overflow executor sends a toolchain image to its destination by letting the
destination's own container runtime pull it from this registry through an SSH remote port
forward.  A pull downloads only the layers the destination does not hold, the way any pull
from a registry does, so a toolchain that changed in one layer costs that layer, and a layer
that arrived before a dropped connection is not fetched again.  The destination needs nothing
installed for it: its runtime already speaks the registry protocol, and treats a loopback
registry as one it may reach without TLS.

The registry serves the archive the local tool wrote with ``save``.  It reads the archive's
``manifest.json`` and the image's configuration, names each layer by its digest, and sends a
layer's bytes straight from the archive, without unpacking it.
"""

from __future__ import annotations

from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile
import threading
from typing import Callable

MANIFEST_TYPE = "application/vnd.docker.distribution.manifest.v2+json"
CONFIG_TYPE = "application/vnd.docker.container.image.v1+json"
LAYER_TYPES = {
    "tar": "application/vnd.docker.image.rootfs.diff.tar",
    "gzip": "application/vnd.docker.image.rootfs.diff.tar.gzip",
    "zstd": "application/vnd.oci.image.layer.v1.tar+zstd",
}
_CHUNK = 1024 * 1024
_BLOB_PATH = re.compile(r"(?:.*/)?blobs/sha256/([0-9a-f]{64})")
_ROUTE = re.compile(r"/v2/(?P<name>.+)/(?P<kind>manifests|blobs)/(?P<reference>[^/]+)")
_RANGE = re.compile(r"bytes=(?P<start>\d*)-(?P<end>\d*)")
#: How many symbolic links an archive member may chain through before it is refused.
_LINK_DEPTH = 8


class ImageArchiveError(ValueError):
    """The archive the container tool saved is not an image this registry can serve."""


@dataclass(frozen=True)
class Blob:
    """One object the registry serves: where its bytes are in the archive."""

    digest: str
    media_type: str
    offset: int
    size: int


def _sha256(path: Path, offset: int, size: int) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        stream.seek(offset)
        remaining = size
        while remaining:
            chunk = stream.read(min(_CHUNK, remaining))
            if not chunk:
                break
            digest.update(chunk)
            remaining -= len(chunk)
    return "sha256:" + digest.hexdigest()


def _compression(head: bytes) -> str:
    if head[:2] == b"\x1f\x8b":
        return "gzip"
    if head[:4] == b"\x28\xb5\x2f\xfd":
        return "zstd"
    return "tar"


class SavedImage:
    """The configuration and layers of the one image in a saved archive."""

    def __init__(self, archive: Path) -> None:
        self.archive = archive
        try:
            with tarfile.open(archive, "r:") as saved:
                members = {member.name: member for member in saved}
                self._read(saved, members)
        except (tarfile.TarError, OSError, KeyError, ValueError, TypeError, IndexError) as error:
            raise ImageArchiveError(f"cannot read the saved image: {error}") from error

    def _read(self, saved: tarfile.TarFile, members: dict[str, tarfile.TarInfo]) -> None:
        def resolve(name: str) -> tarfile.TarInfo:
            member = members[name]
            for _ in range(_LINK_DEPTH):
                if not member.issym():
                    break
                target = PurePosixPath(name).parent / member.linkname
                name = _normal(target)
                member = members[name]
            else:
                raise ValueError(f"{name} links too deeply")
            if not member.isfile():
                raise ValueError(f"{name} is not a file")
            return member

        manifest_file = saved.extractfile(resolve("manifest.json"))
        assert manifest_file is not None
        manifests = json.loads(manifest_file.read())
        if len(manifests) != 1:
            raise ValueError("the archive holds more than one image")
        entry = manifests[0]
        config_member = resolve(entry["Config"])
        config_file = saved.extractfile(config_member)
        assert config_file is not None
        self.config_bytes = config_file.read()
        diff_ids = json.loads(self.config_bytes)["rootfs"]["diff_ids"]
        names = entry["Layers"]
        if len(names) != len(diff_ids):
            raise ValueError("the image's layers and its configuration disagree")
        self.config = Blob(
            "sha256:" + hashlib.sha256(self.config_bytes).hexdigest(),
            CONFIG_TYPE,
            config_member.offset_data,
            config_member.size,
        )
        self.layers: list[Blob] = []
        for name, diff_id in zip(names, diff_ids):
            member = resolve(name)
            with self.archive.open("rb") as stream:
                stream.seek(member.offset_data)
                kind = _compression(stream.read(4))
            if kind == "tar":
                # An uncompressed layer is its own diff ID.
                digest = diff_id
            else:
                named = _BLOB_PATH.fullmatch(_normal(PurePosixPath(name)))
                digest = (
                    "sha256:" + named.group(1)
                    if named
                    else _sha256(self.archive, member.offset_data, member.size)
                )
            self.layers.append(Blob(digest, LAYER_TYPES[kind], member.offset_data, member.size))

    def manifest(self) -> bytes:
        return json.dumps(
            {
                "schemaVersion": 2,
                "mediaType": MANIFEST_TYPE,
                "config": _descriptor(self.config),
                "layers": [_descriptor(layer) for layer in self.layers],
            },
            separators=(",", ":"),
        ).encode()


def _normal(path: PurePosixPath) -> str:
    parts: list[str] = []
    for part in path.parts:
        if part == "..":
            parts.pop()
        elif part != ".":
            parts.append(part)
    return "/".join(parts)


def _descriptor(blob: Blob) -> dict[str, object]:
    return {"mediaType": blob.media_type, "size": blob.size, "digest": blob.digest}


class ToolchainRegistry:
    """Serve one saved image as ``repository:tag`` on a loopback port until closed.

    ``layers_sent`` and ``bytes_sent`` count the layers a puller fetched and the layer bytes
    that went out, so the executor can say what the destination lacked.  ``progress`` is
    called with a line when a layer has been sent in full.
    """

    def __init__(
        self,
        archive: Path,
        repository: str,
        tag: str,
        *,
        progress: Callable[[str], None] | None = None,
    ) -> None:
        self.image = SavedImage(archive)
        self.repository = repository
        self.tag = tag
        self.bytes_sent = 0
        self._served: dict[str, int] = {}
        self._progress = progress
        self._lock = threading.Lock()
        manifest = self.image.manifest()
        self._manifest = manifest
        self._manifest_digest = "sha256:" + hashlib.sha256(manifest).hexdigest()
        self._blobs = {blob.digest: blob for blob in (self.image.config, *self.image.layers)}
        registry = self

        class Handler(_Handler):
            owner = registry

        self._server = _Server(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    def __enter__(self) -> ToolchainRegistry:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=10)

    def record(self, blob: Blob, sent: int) -> None:
        """Count bytes of a layer that went out, and report the layer once all of it has."""
        if blob.digest == self.image.config.digest or not sent:
            return
        with self._lock:
            before = self._served.get(blob.digest, 0)
            self._served[blob.digest] = before + sent
            self.bytes_sent += sent
            finished = before < blob.size <= before + sent
        if finished and self._progress is not None:
            self._progress(f"sent layer {blob.digest[7:19]} ({blob.size} bytes)")

    @property
    def layers_sent(self) -> int:
        """How many layers a puller has fetched at least part of."""
        with self._lock:
            return len(self._served)


class _Server(ThreadingHTTPServer):
    def handle_error(self, request: object, client_address: object) -> None:
        # A puller that drops its connection, as one does when a layer it already holds makes
        # it stop reading, is not an error of this registry.
        if isinstance(sys.exc_info()[1], (ConnectionError, TimeoutError)):
            return
        super().handle_error(request, client_address)  # type: ignore[arg-type]


class _Handler(BaseHTTPRequestHandler):
    owner: ToolchainRegistry
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        pass

    def do_GET(self) -> None:
        self._serve(send_body=True)

    def do_HEAD(self) -> None:
        self._serve(send_body=False)

    def _serve(self, *, send_body: bool) -> None:
        path = self.path.partition("?")[0]
        if path in {"/v2", "/v2/"}:
            self._send_bytes(b"{}", "application/json", {}, send_body)
            return
        route = _ROUTE.fullmatch(path)
        if route is None or route["name"] != self.owner.repository:
            self._not_found()
            return
        reference = route["reference"]
        if route["kind"] == "manifests":
            if reference not in {self.owner.tag, self.owner._manifest_digest}:
                self._not_found()
                return
            headers = {"Docker-Content-Digest": self.owner._manifest_digest}
            self._send_bytes(self.owner._manifest, MANIFEST_TYPE, headers, send_body)
            return
        blob = self.owner._blobs.get(reference)
        if blob is None:
            self._not_found()
            return
        self._send_blob(blob, send_body)

    def _not_found(self) -> None:
        self._send_bytes(b"{}", "application/json", {}, True, status=404)

    def _send_bytes(
        self,
        body: bytes,
        content_type: str,
        headers: dict[str, str],
        send_body: bool,
        *,
        status: int = 200,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Docker-Distribution-API-Version", "registry/2.0")
        for name, value in headers.items():
            self.send_header(name, value)
        self.end_headers()
        if send_body:
            self.wfile.write(body)

    def _send_blob(self, blob: Blob, send_body: bool) -> None:
        start, end = 0, blob.size - 1
        wanted = _RANGE.fullmatch(self.headers.get("Range", ""))
        status = 200
        if wanted is not None:
            if wanted["start"]:
                start = int(wanted["start"])
                if wanted["end"]:
                    end = min(end, int(wanted["end"]))
            elif wanted["end"]:
                start = max(0, blob.size - int(wanted["end"]))
            if start > end:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{blob.size}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            status = 206
        length = end - start + 1
        self.send_response(status)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Docker-Content-Digest", blob.digest)
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{blob.size}")
        self.end_headers()
        if not send_body:
            return
        sent = 0
        try:
            with self.owner.image.archive.open("rb") as stream:
                stream.seek(blob.offset + start)
                while sent < length:
                    chunk = stream.read(min(_CHUNK, length - sent))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    sent += len(chunk)
        finally:
            self.owner.record(blob, sent)
