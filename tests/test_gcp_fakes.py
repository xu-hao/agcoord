"""Readers of the executor doubles see complete provider state during cleanup."""
import json
import os
import select
import subprocess
import sys

import pytest

from conftest import HANG_GUARD
from gcp_fakes import Cloud, REGISTRY


@pytest.mark.parametrize("mutation", ["image-delete", "tag-delete", "push"])
def test_registry_read_during_mutation_sees_complete_state(tmp_path, mutation):
    cloud = Cloud(tmp_path, "overflow-gcp-batch")
    tag = f"{REGISTRY}/run:original"
    new_tag = f"{REGISTRY}/run:next"
    (cloud.state / "registry.json").write_text(json.dumps({tag: "sha256:example"}))
    (cloud.state / "images.json").write_text(json.dumps({new_tag: "sha256:example"}))
    command = {
        "image-delete": ["gcloud", "artifacts", "docker", "images", "delete", tag],
        "tag-delete": ["gcloud", "artifacts", "docker", "tags", "delete", tag],
        "push": ["docker", "push", new_tag],
    }[mutation]
    ready_read, ready_write = os.pipe()
    release_read, release_write = os.pipe()
    # Stop the real double precisely after its write opens/truncates its output.
    # A provider-state reader must still see the previous complete snapshot.
    script = '''
import os, runpy, sys
from pathlib import Path
original = Path.write_text
def held_write(path, data, *args, **kwargs):
    if path.parent == Path(os.environ['FAKE_STATE']) and path.name.startswith('registry'):
        with path.open('w') as stream:
            os.write(int(os.environ['READY_FD']), b'1')
            os.read(int(os.environ['RELEASE_FD']), 1)
            return stream.write(data)
    return original(path, data, *args, **kwargs)
Path.write_text = held_write
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(cloud.bin / command[0]), *command[1:]],
        env=cloud.environment(READY_FD=str(ready_write), RELEASE_FD=str(release_read)),
        pass_fds=(ready_write, release_read), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        assert select.select([ready_read], [], [], HANG_GUARD)[0], "writer did not reach barrier"
        assert os.read(ready_read, 1) == b"1"
        assert cloud.job_tags() == {tag}
    finally:
        os.write(release_write, b"1")
        try:
            output = process.communicate(timeout=HANG_GUARD)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=HANG_GUARD)
            for fd in (ready_read, ready_write, release_read, release_write):
                os.close(fd)
    assert process.returncode == 0, output
    assert cloud.job_tags() == ({tag, new_tag} if mutation == "push" else set())
