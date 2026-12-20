"""Parent-group readings survive child removal; only the side channel is measured."""
import io
import json
import os
import subprocess
from pathlib import Path

import pytest

from agcoord.overflow_ssh import SshExecutor
from agcoord.overflow_image import ContainerLimits, Placement
from agcoord.overflow_gcp_batch import BatchOptions, job_config


class RemoteProcess:
    def __init__(self, output=b'', status=0):
        self.stdout = io.BytesIO(output)
        self.returncode = status
    def communicate(self):
        return self.stdout.read(), b''
    def wait(self):
        return self.returncode


@pytest.mark.parametrize('status', [0, 137])
def test_ssh_reads_after_container_disappears_and_keeps_stdin(tmp_path, monkeypatch, status):
    result = tmp_path / 'reading'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'attempt-one')
    calls = []
    child_exists = False
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    def remote(argv, **options):
        nonlocal child_exists
        calls.append(argv)
        if 'run' in argv:
            child_exists = True
            assert options['stdin'] == subprocess.DEVNULL
            # This is precisely the child-reclamation boundary; no PID/cgroup survives.
            child_exists = False
            return RemoteProcess(status=status)
        if 'read' in argv:
            assert not child_exists
            return RemoteProcess(json.dumps(dict(limit=1024, peak=1024 if status else 500, oom_kill=int(status == 137))).encode())
        return RemoteProcess()
    monkeypatch.setattr(executor, 'remote', remote)
    assert executor.run(name='agcoord-test', image='test-image', limits=ContainerLimits(memory=1024), max_runtime=60, command=['cat']) == status
    reading = json.loads(result.read_text())
    assert reading == dict(attempt='attempt-one', limit=1024, peak=1024 if status else 500, oom_kill=int(status == 137))
    assert any('read' in call for call in calls)


def test_batch_has_outside_container_final_measurement(monkeypatch, tmp_path):
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(tmp_path / 'reading'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'attempt-one')
    placed = Placement('test-run', 60, 60, {'memory': 1024}, ContainerLimits(memory=1024))
    config = job_config(image='test-image', command=['cat'], placed=placed,
                        options=BatchOptions('region', None, None, False, [], 1), log_token='token')
    runnables = config['taskGroups'][0]['taskSpec']['runnables']
    assert len(runnables) == 3
    assert 'script' in runnables[0]
    assert '--cgroup-parent=' in runnables[1]['container']['options']
    assert runnables[2]['alwaysRun'] is True
    assert 'container' not in runnables[2]
    assert runnables[2]['labels']['agcoord-reading'] == 'attempt-one'
