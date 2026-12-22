"""Tests see an empty host installation of their own, never the workstation's."""

from __future__ import annotations

from pathlib import Path

from agcoord import local_image, native_host
from conftest import HOST_INSTALLATION_PATHS, HOST_INSTALLATION_ROOTS


def test_every_host_installed_path_points_into_the_tests_own_installation(
    _own_host_installation: Path,
):
    covered = {(module.__name__, name) for module, name, _path in HOST_INSTALLATION_PATHS}
    assert {
        ("agcoord.local_image", "IMAGE_ENTRY"),
        ("agcoord.local_image", "IMAGE_BWRAP_ENTRY"),
        ("agcoord.native_host", "INSTALLED_IMAGE_BWRAP"),
        ("agcoord.native_host", "ACTIVE_IMAGE_BWRAP_MARKER"),
    } <= covered
    for module, name, path in HOST_INSTALLATION_PATHS:
        current = Path(getattr(module, name))
        assert current == _own_host_installation / path.relative_to("/"), (module.__name__, name)
        assert not any(
            current == root or root in current.parents for root in HOST_INSTALLATION_ROOTS
        ), (module.__name__, name)


def test_installed_nested_bwrap_opt_in_follows_the_tests_own_installation():
    assert native_host._active_local_image_bwrap() is False

    native_host.INSTALLED_IMAGE_BWRAP.parent.mkdir(parents=True)
    native_host.INSTALLED_IMAGE_BWRAP.write_text("", encoding="utf-8")
    assert native_host._active_local_image_bwrap() is True

    native_host.ACTIVE_IMAGE_BWRAP_MARKER.parent.mkdir(parents=True)
    native_host.ACTIVE_IMAGE_BWRAP_MARKER.write_text("disabled\n", encoding="utf-8")
    assert native_host._active_local_image_bwrap() is False


def test_host_managed_runner_reads_the_tests_own_installation():
    entry = Path(local_image.IMAGE_ENTRY)
    entry.parent.mkdir(parents=True)
    entry.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    entry.chmod(0o755)
    assert local_image._select_sandbox_runner(use_bwrap=False) == ("agcoord-image", str(entry))
