"""The registry that serves a saved toolchain image to the destination's container runtime."""

from __future__ import annotations

import gzip
import http.client
import hashlib
import io
import json
from pathlib import Path
import ssl
import tarfile
import urllib.error
import urllib.request

import pytest

from agcoord.overflow_registry import ImageArchiveError, ToolchainRegistry


#: A runtime reaching a loopback registry does not verify its certificate.
UNVERIFIED = ssl.create_default_context()
UNVERIFIED.check_hostname = False
UNVERIFIED.verify_mode = ssl.CERT_NONE


def _digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _archive(path: Path, layers: list[bytes], *, legacy: bool = False, gzipped: bool = False) -> None:
    """Write what ``docker save`` writes: the image's configuration, layers and manifest.json."""
    config = json.dumps(
        {"rootfs": {"type": "layers", "diff_ids": [_digest(layer) for layer in layers]}}
    ).encode()
    stored = [gzip.compress(layer) if gzipped else layer for layer in layers]
    entries: dict[str, bytes] = {}
    if legacy:
        config_name = f"{_digest(config)[7:]}.json"
        names = [f"{_digest(layer)[7:19]}/layer.tar" for layer in layers]
    else:
        config_name = f"blobs/sha256/{_digest(config)[7:]}"
        names = [f"blobs/sha256/{_digest(blob)[7:]}" for blob in stored]
    entries[config_name] = config
    entries.update(zip(names, stored))
    entries["manifest.json"] = json.dumps(
        [{"Config": config_name, "RepoTags": ["toolchain:one"], "Layers": names}]
    ).encode()
    with tarfile.open(path, "w") as archive:
        for name, data in entries.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


def _get(registry: ToolchainRegistry, path: str, **headers: str):
    request = urllib.request.Request(f"https://127.0.0.1:{registry.port}{path}", headers=headers)
    return urllib.request.urlopen(request, context=UNVERIFIED)


LAYERS = [b"base" * 5000, b"library" * 3000, b"application" * 1000]


@pytest.mark.parametrize("legacy", [False, True])
def test_the_manifest_names_the_configuration_and_every_layer_by_its_digest(
    tmp_path: Path, legacy: bool
):
    _archive(tmp_path / "image.tar", LAYERS, legacy=legacy)

    with ToolchainRegistry(tmp_path / "image.tar", "transfer", "image") as registry:
        with _get(registry, "/v2/transfer/manifests/image") as response:
            manifest = json.loads(response.read())
            digest = response.headers["Docker-Content-Digest"]
        with _get(registry, f"/v2/transfer/manifests/{digest}") as response:
            assert _digest(response.read()) == digest

        assert [layer["digest"] for layer in manifest["layers"]] == [_digest(l) for l in LAYERS]
        assert [layer["size"] for layer in manifest["layers"]] == [len(l) for l in LAYERS]
        with _get(registry, f"/v2/transfer/blobs/{manifest['layers'][1]['digest']}") as response:
            assert response.read() == LAYERS[1]
        config = manifest["config"]
        with _get(registry, f"/v2/transfer/blobs/{config['digest']}") as response:
            assert _digest(response.read()) == config["digest"]
        # Only layers a puller fetched count as sent, and only their bytes.
        assert registry.layers_sent == 1
        assert registry.bytes_sent == len(LAYERS[1])


def test_a_layer_is_sent_from_where_a_dropped_transfer_stopped(tmp_path: Path):
    _archive(tmp_path / "image.tar", LAYERS)
    layer = LAYERS[0]

    with ToolchainRegistry(tmp_path / "image.tar", "transfer", "image") as registry:
        with _get(registry, f"/v2/transfer/blobs/{_digest(layer)}", Range="bytes=12000-") as response:
            assert response.status == 206
            assert response.headers["Content-Range"] == f"bytes 12000-{len(layer) - 1}/{len(layer)}"
            assert response.read() == layer[12000:]
        with _get(registry, f"/v2/transfer/blobs/{_digest(layer)}", Range="bytes=-100") as response:
            assert response.read() == layer[-100:]
        with pytest.raises(urllib.error.HTTPError) as refused:
            _get(registry, f"/v2/transfer/blobs/{_digest(layer)}", Range="bytes=999999-")
        assert refused.value.code == 416


def test_a_compressed_layer_keeps_the_digest_it_was_saved_under(tmp_path: Path):
    _archive(tmp_path / "image.tar", LAYERS, gzipped=True)

    with ToolchainRegistry(tmp_path / "image.tar", "transfer", "image") as registry:
        with _get(registry, "/v2/transfer/manifests/image") as response:
            manifest = json.loads(response.read())
        (layer, *_) = manifest["layers"]
        assert layer["mediaType"].endswith("tar.gzip")
        with _get(registry, f"/v2/transfer/blobs/{layer['digest']}") as response:
            assert _digest(response.read()) == layer["digest"]


def test_what_the_image_does_not_hold_is_not_found(tmp_path: Path):
    _archive(tmp_path / "image.tar", LAYERS)

    with ToolchainRegistry(tmp_path / "image.tar", "transfer", "image") as registry:
        for path in (
            "/v2/other/manifests/image",
            "/v2/transfer/manifests/stale",
            f"/v2/transfer/blobs/{_digest(b'unknown')}",
        ):
            with pytest.raises(urllib.error.HTTPError) as refused:
                _get(registry, path)
            assert refused.value.code == 404, path
        with _get(registry, "/v2/") as response:
            assert response.status == 200


def test_an_archive_that_is_not_one_saved_image_is_refused(tmp_path: Path):
    (tmp_path / "image.tar").write_bytes(b"not an archive")

    with pytest.raises(ImageArchiveError):
        ToolchainRegistry(tmp_path / "image.tar", "transfer", "image")


def test_the_registry_speaks_https_only(tmp_path: Path):
    # Docker's containerd image store never falls back to plain HTTP for a loopback registry.
    _archive(tmp_path / "image.tar", LAYERS)

    with ToolchainRegistry(tmp_path / "image.tar", "transfer", "image") as registry:
        with pytest.raises((urllib.error.URLError, http.client.HTTPException, ConnectionError)):
            urllib.request.urlopen(f"http://127.0.0.1:{registry.port}/v2/", timeout=5)
        with _get(registry, "/v2/") as response:
            assert response.status == 200
