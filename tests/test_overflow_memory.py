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

@pytest.fixture(autouse=True)
def preparation_channel(tmp_path, monkeypatch):
    monkeypatch.setenv('AGCOORD_OVERFLOW_PREPARATION', str(tmp_path/'preparation'))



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
        if 'inspect' in argv:
            return RemoteProcess(json.dumps(status == 137).encode())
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


@pytest.mark.parametrize('provider_container_retained', [False, True])
def test_parent_counters_survive_child_removal_and_batch_final_step(tmp_path, monkeypatch, provider_container_retained):
    from agcoord.overflow_memory import PARENT_SCRIPT, unit
    from agcoord.overflow_gcp_batch import BatchJob
    root = tmp_path / 'cgroup'
    root.mkdir()
    binary = tmp_path / 'bin'
    binary.mkdir()
    group = root / unit('attempt-one')
    import sys
    programs = {
        'docker': f'''#!/bin/sh
case "$1" in
info) echo systemd;;
ps) [ {int(provider_container_retained)} = 0 ] || echo provider-container;;
inspect) echo '||{group.name}';;
rm) echo 'must not remove a provider-managed container' >&2; exit 99;;
esac
''',
        'id': '#!/bin/sh\necho 0\n',
        'busctl': f'''#!{sys.executable}
from pathlib import Path
Path({str(group.with_suffix('.pending'))!r}).touch()
''',
        'systemctl': f'''#!{sys.executable}
import sys, shutil
from pathlib import Path
if 'show' in sys.argv: print('agcoord-memory-expiry=0' if '--property=Description' in sys.argv else '/{group.name}')
elif 'start' in sys.argv:
    p=Path({str(group)!r});p.mkdir()
    for name,value in [('memory.max','1024'),('memory.peak','0'),('memory.events','oom_kill 0\\n'),('cgroup.events','populated 0\\n')]:
        (p/name).write_text(value)
elif sys.argv[-1].endswith('.slice'): shutil.rmtree({str(group)!r})
''',
    }
    for name, content in programs.items():
        path = binary / name
        path.write_text(content)
        path.chmod(0o755)
    monkeypatch.setenv('PATH', str(binary) + os.pathsep + os.environ['PATH'])
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'attempt-one')
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(tmp_path / 'result'))
    placed = Placement('test-run', 60, 60, {'memory': 1024}, ContainerLimits(memory=1024))
    config = job_config(image='test-image', command=['cat'], placed=placed,
                        options=BatchOptions('region', None, None, False, [], 1), log_token='token')
    steps = config['taskGroups'][0]['taskSpec']['runnables']
    def execute(step):
        return subprocess.run(['sh', '-c', step['script']['text'].replace('/sys/fs/cgroup', str(root))],
                              capture_output=True, text=True, check=True)
    execute(steps[0])
    child = group / 'container'
    child.mkdir()
    # Event-controlled fixture: kill/removal occurs before the final kernel read.
    (group / 'memory.peak').write_text('1024')
    (group / 'memory.events').write_text('oom_kill 1\n')
    child.rmdir()
    result = json.loads(execute(steps[2]).stdout)
    assert result['agcoord_memory'] == dict(limit=1024, peak=1024, oom_kill=1)
    assert not group.exists()
    class CloudDouble:
        project = 'test-project'
        def json(self, *args, **kwargs):
            assert args[:2] == ('logging', 'read')
            return [
                {'textPayload': json.dumps(result)},  # carried output cannot qualify
                {'labels': result['logging.googleapis.com/labels'],
                 'jsonPayload': {'agcoord_memory': result['agcoord_memory']}},
            ]
    job = BatchJob(CloudDouble(), 'region', 'name')
    job.uid = 'job-uid'
    assert job.memory_reading(1024)
    assert json.loads((tmp_path / 'result').read_text())['oom_kill'] == 1


def test_ssh_stdin_reader_reaches_eof_and_receipt_like_output_is_only_output(tmp_path, monkeypatch, capfd):
    result = tmp_path / 'reading'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'stdin-attempt')
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    def remote(argv, **options):
        if 'run' in argv:
            return RemoteProcess(status=subprocess.run(['sh', '-c', 'cat; echo \'{"peak":99999999,"oom_kill":1}\''], timeout=10, **options).returncode)
        if 'inspect' in argv:
            return RemoteProcess(b'false')
        if 'read' in argv:
            return RemoteProcess(b'{"limit":1024,"peak":500,"oom_kill":0}')
        return RemoteProcess()
    monkeypatch.setattr(executor, 'remote', remote)
    assert executor.run(name='test', image='image', limits=ContainerLimits(memory=1024), max_runtime=60, command=['cat']) == 0
    assert '99999999' in capfd.readouterr().out
    assert json.loads(result.read_text())['peak'] == 500


def test_each_land_gate_clears_previous_measurement_even_when_exec_fails(tmp_path):
    from agcoord.land import _run_gate
    result = tmp_path / 'reading'
    result.write_text('{"attempt":"previous","peak":123}')
    output = io.StringIO()
    assert _run_gate([str(tmp_path / 'missing-executor')], checkout=tmp_path,
                     environment={**os.environ, 'AGCOORD_OVERFLOW_READING': str(result)}, out=output) == 127
    assert not result.exists()

@pytest.mark.parametrize('failure', ['read', 'remove', 'malformed'])
def test_success_survives_missing_reading_or_failed_removal(tmp_path, monkeypatch, failure):
    result = tmp_path / 'result'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'attempt')
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    calls = []
    def remote(argv, **options):
        calls.append(argv)
        if failure in argv:
            return RemoteProcess(status=1)
        if 'inspect' in argv:
            return RemoteProcess(b'true' if failure == 'oom-disagreement' else b'false')
        if failure == 'malformed':
            return RemoteProcess(b'[]')
        return RemoteProcess(b'{"limit":1024,"peak":500,"oom_kill":0}')
    monkeypatch.setattr(executor, 'remote', remote)
    assert executor.run(name='test', image='untrusted-image', limits=ContainerLimits(memory=1024), max_runtime=60, command=['true']) == 0
    assert any('remove' in call for call in calls)
    assert result.exists() == (failure == 'remove')


def test_rootful_management_never_uses_the_job_image():
    from agcoord.overflow_memory import parent_command, MANAGEMENT_IMAGE
    command = parent_command('prepare', 'attempt', 1024, 'docker')
    assert MANAGEMENT_IMAGE in command
    assert 'sudo' not in ' '.join(command)
    assert '--privileged' not in ' '.join(command)


def test_batch_removes_slice_even_when_counter_read_fails(tmp_path, monkeypatch):
    from agcoord import overflow_memory
    removed = tmp_path / 'removed'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(tmp_path / 'result'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'attempt')
    monkeypatch.setattr(overflow_memory, 'batch_script', lambda action, *args: 'false' if action == 'read' else f'touch {removed}')
    placed = Placement('test-run', 60, 60, {'memory':1024}, ContainerLimits(memory=1024))
    config = job_config(image='image', command=['true'], placed=placed, options=BatchOptions('region', None, None, False, [], 1))
    final = config['taskGroups'][0]['taskSpec']['runnables'][-1]
    result = subprocess.run(['sh','-c',final['script']['text']], capture_output=True)
    assert removed.exists()
    assert result.returncode == 0
    assert not result.stdout


@pytest.mark.parametrize('available', [True, False])
def test_pool_learning_incident_is_visible_in_tui(available):
    from agcoord.tui import _overflow_pools_summary, _breaker_text
    pool = {'name':'builder','available':available,'capacities':{'jobs':1},
            'memory_learning':{'state':'incident','reason':'memory.peak unavailable',
                               'retry_at':'2030-01-01T00:30:00Z','failures':2}}
    for text in (_overflow_pools_summary({'overflow_pools':[pool]}),
                 _breaker_text({'pool':pool,'now':None})):
        assert 'learning unavailable' in text
        assert 'memory.peak unavailable' in text
        assert '2030-01-01T00:30:00Z' in text


def test_measured_ssh_container_auto_removes_and_never_inspects_exited_child(tmp_path, monkeypatch):
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(tmp_path/'result'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'auto-remove')
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    calls = []
    def remote(argv, **options):
        calls.append(argv)
        if 'read' in argv:
            return RemoteProcess(b'{"limit":1024,"peak":1024,"oom_kill":1}')
        return RemoteProcess(status=137 if 'run' in argv else 0)
    monkeypatch.setattr(executor, 'remote', remote)
    assert executor.run(name='job', image='image', limits=ContainerLimits(memory=1024), max_runtime=60, command=['true']) == 137
    assert '--rm' in next(c for c in calls if 'run' in c)
    assert not any('inspect' in c for c in calls)
    assert json.loads((tmp_path/'result').read_text())['oom_kill'] == 1


def test_ssh_name_collision_never_cleans_objects_not_acquired(tmp_path, monkeypatch):
    from agcoord.overflow_image import ExecutorError
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(tmp_path/'reading'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'collision')
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    monkeypatch.setattr(executor, 'remote', lambda *args, **kwargs: RemoteProcess(b'{"prepared":false}', 1))
    with pytest.raises(ExecutorError):
        executor.prepare_memory('occupied', ContainerLimits(memory=1024))
    binary=tmp_path/'bin'; binary.mkdir()
    calls=tmp_path/'calls'
    docker=binary/'docker'
    docker.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$CALLS"\n')
    docker.chmod(0o755)
    monkeypatch.setenv('CALLS',str(calls))
    monkeypatch.setenv('PATH',str(binary)+os.pathsep+os.environ['PATH'])
    subprocess.run(['sh','-c',executor.cleanup_command('occupied','unrelated-image')[-1]],check=True)
    assert not calls.exists(), 'failed acquisition gives no cleanup authority'


def test_exact_slice_prune_uses_fractional_uptime_and_never_inventories_objects(tmp_path, monkeypatch):
    from agcoord.overflow_memory import PARENT_SCRIPT, unit
    import sys
    binary=tmp_path/'bin'; binary.mkdir()
    root=tmp_path/'groups'; root.mkdir()
    group=root/unit('fractional')
    uptime=tmp_path/'uptime'; uptime.write_text('0.99 0.00\n')
    description=tmp_path/'description'
    removed=tmp_path/'removed'
    programs={
        'id':'#!/bin/sh\necho 0\n',
        'docker':'#!/bin/sh\ncase "$1" in info) echo systemd;; ps|images) exit 0;; esac\n',
        'busctl':f'''#!{sys.executable}
import sys
from pathlib import Path
a=sys.argv
if any(v.endswith('.timer') for v in a): raise SystemExit(0)
Path({str(description)!r}).write_text(a[a.index('Description')+2])
p=Path({str(group)!r});p.mkdir()
for n,v in [('memory.max','1024'),('memory.peak','0'),('memory.events','oom_kill 0\\n'),('cgroup.events','populated 0\\n')]: (p/n).write_text(v)
''',
        'systemctl':f'''#!{sys.executable}
import sys,shutil
from pathlib import Path
a=sys.argv
if 'list-units' in a: print({group.name!r})
elif 'show' in a: print(Path({str(description)!r}).read_text() if '--property=Description' in a else '/{group.name}')
elif 'stop' in a:
 Path({str(removed)!r}).touch();shutil.rmtree({str(group)!r})
''',
    }
    for n,v in programs.items():
        (binary/n).write_text(v);(binary/n).chmod(0o755)
    monkeypatch.setenv('PATH',str(binary)+os.pathsep+os.environ['PATH'])
    script=PARENT_SCRIPT.replace('/proc/uptime',str(uptime)).replace('/sys/fs/cgroup',str(root))
    def run(action):
        return subprocess.run(['sh','-c',script,'test',action,group.name,'1024','docker','90'],capture_output=True)
    assert run('prepare').returncode == 0
    uptime.write_text('90.00 0.00\n')
    run('prune')
    assert group.exists() and not removed.exists()
    uptime.write_text('90.99 0.00\n')
    assert run('prune').returncode == 0
    assert not group.exists() and removed.exists()


def test_prune_memory_retires_already_stopped_slice(tmp_path, monkeypatch):
    import sys
    binary = tmp_path / 'bin'
    binary.mkdir()
    root = tmp_path / 'groups'
    root.mkdir()
    reading = tmp_path / 'reading'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(reading))
    unit_fn = __import__('agcoord.overflow_memory', fromlist=['unit']).unit
    active_unit = unit_fn('still-active')
    err_unit = unit_fn('systemd-err')
    active_group = root / active_unit
    active_group.mkdir()
    for n, v in [('cgroup.events', 'populated 0\n')]:
        (active_group / n).write_text(v)
    programs = {
        'id': '#!/bin/sh\necho 0\n',
        'docker': '#!/bin/sh\ncase "$1" in info) echo \'["name=rootless"]\';; esac\n',
        'systemctl': f'''#!{sys.executable}
import sys
args = sys.argv[1:]
unit = args[1]
if unit == '{err_unit}':
    raise SystemExit(1)
if '--property=ControlGroup' in args:
    print('/{active_unit}' if unit == '{active_unit}' else '')
elif '--property=ActiveState' in args:
    print('active' if unit == '{active_unit}' else 'inactive')
elif '--property=Description' in args:
    print('agcoord-memory-expiry=999999')
''',
    }
    for name, content in programs.items():
        path = binary / name
        path.write_text(content)
        path.chmod(0o755)
    monkeypatch.setenv('PATH', str(binary) + os.pathsep + os.environ['PATH'])
    executor = SshExecutor(destination='double', ssh_options=[], local_tool='docker', remote_tool='docker', passed_environment=[])
    monkeypatch.setattr(executor, 'remote', lambda argv, **kwargs: subprocess.Popen(
        [arg.replace('/sys/fs/cgroup', str(root)) for arg in argv],
        **kwargs,
    ))
    executor.memory_journal('already-gone')
    executor.memory_journal('still-active')
    executor.memory_journal('systemd-err')
    executor.prune_memory()
    assert executor.memory_journal() == ['still-active', 'systemd-err']
