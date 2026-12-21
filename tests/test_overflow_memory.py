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
    for name,value in [('memory.max','1024'),('memory.peak','0'),('memory.events','oom_kill 0\\n')]:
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

@pytest.mark.parametrize('failure', ['read', 'remove', 'malformed', 'oom-disagreement'])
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
    assert not result.exists()


def test_rootful_management_never_uses_the_job_image():
    from agcoord.overflow_memory import parent_command, MANAGEMENT_IMAGE
    command = parent_command('prepare', 'attempt', 1024, 'docker')
    assert MANAGEMENT_IMAGE in command
    assert 'image-with-broken-chroot' not in ' '.join(command)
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


def test_later_connection_removes_only_expired_owned_slices(tmp_path, monkeypatch):
    from agcoord.overflow_memory import PARENT_SCRIPT
    binary = tmp_path / 'bin'
    binary.mkdir()
    removed = tmp_path / 'removed'
    programs = {
        'id':'echo 0', 'docker':'[ "$1" != info ] || echo systemd',
        'systemctl': '''case "$1" in
list-units) printf '%s\\n' agcoordold.slice agcoordlive.slice agcoordother.slice;;
show) case "$2" in
agcoordold.slice) echo agcoord-memory-expiry=100;;
agcoordlive.slice) echo agcoord-memory-expiry=300;;
agcoordother.slice) echo unrelated;; esac;;
stop) case "$2" in *.slice) echo "$2" >> "$REMOVED";; esac;;
esac''',
    }
    for name, body in programs.items():
        path = binary/name
        path.write_text('#!/bin/sh\n'+body+'\n')
        path.chmod(0o755)
    uptime = tmp_path/'uptime'
    uptime.write_text('200.00 0.00\n')
    monkeypatch.setenv('PATH', str(binary)+os.pathsep+os.environ['PATH'])
    monkeypatch.setenv('REMOVED', str(removed))
    result = subprocess.run(['sh','-c',PARENT_SCRIPT.replace('/proc/uptime',str(uptime)),'test','prune','agcoordtest.slice','0','docker'],capture_output=True)
    assert result.returncode == 0, result.stderr
    assert removed.read_text().splitlines() == ['agcoordold.slice']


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


@pytest.mark.parametrize('exited', [False, True])
def test_expired_attempt_recovery_removes_owned_container_even_after_exit(tmp_path, monkeypatch, exited):
    """An executor crash leaves Docker metadata after the child cgroup disappears."""
    import sys
    from agcoord.overflow_memory import PARENT_SCRIPT
    binary = tmp_path / 'bin'; binary.mkdir()
    removed = tmp_path / 'removed'
    programs = {
        'id': '#!/bin/sh\necho 0\n',
        'systemctl': '''#!/bin/sh
case "$1" in
list-units) printf '%s\\n' agcoordold.slice agcoordlive.slice agcoordother.slice;;
show) case "$2" in
agcoordold.slice) echo agcoord-memory-expiry=100;;
agcoordlive.slice) echo agcoord-memory-expiry=300;;
agcoordother.slice) echo unrelated;; esac;;
stop) case "$2" in *.slice) echo "$2" >> "$REMOVED";; esac;;
esac
''',
        'docker': f'''#!{sys.executable}
import json,os,sys
args=sys.argv[1:]
if args[0]=='info': print('systemd')
elif args[0]=='ps':
 assert '-a' in args or '--all' in args, 'recovery must include exited containers'
 print('owned\\nlive\\nforeign')
elif args[0]=='inspect':
 name=args[-1]
 unit={{'owned':'agcoordold.slice','foreign':'agcoordother.slice','live':'agcoordlive.slice'}}[name]
 labels={{'agcoord.memory-owner':'v1','agcoord.memory-unit':unit}} if name!='foreign' else {{}}
 assert '--format' in args
 print('|'.join([labels.get('agcoord.memory-owner',''),labels.get('agcoord.memory-unit',''),unit]))
elif args[0]=='images': pass
elif args[0]=='rm':
 with open(os.environ['REMOVED'],'a') as f: f.write(args[-1]+'\\n')
else: raise SystemExit(1)
''',
    }
    for name, body in programs.items():
        (binary/name).write_text(body); (binary/name).chmod(0o755)
    uptime=tmp_path/'uptime'; uptime.write_text('200.00 0.00\n')
    monkeypatch.setenv('PATH',str(binary)+os.pathsep+os.environ['PATH'])
    monkeypatch.setenv('REMOVED',str(removed))
    result=subprocess.run(['sh','-c',PARENT_SCRIPT.replace('/proc/uptime',str(uptime)),
                           'test','prune','agcoordtest.slice','0','docker'], capture_output=True)
    assert result.returncode==0, result.stderr
    assert set(removed.read_text().splitlines())=={'owned','agcoordold.slice'}


def test_prepared_parent_schedules_destination_expiry_without_an_observer(tmp_path, monkeypatch):
    """Execute the scheduled action before/after expiry, without a second connection."""
    import sys
    from agcoord.overflow_memory import PARENT_SCRIPT, unit
    root = tmp_path / 'cgroup'; root.mkdir()
    binary = tmp_path / 'bin'; binary.mkdir()
    scheduled = tmp_path / 'scheduled'
    removed = tmp_path / 'removed'
    uptime = tmp_path / 'uptime'; uptime.write_text('0.00 0.00\n')
    group = root / unit('orphan')
    programs = {
        'id': '#!/bin/sh\necho 0\n',
        'docker': f'''#!{sys.executable}
import sys
from pathlib import Path
args=sys.argv[1:]
if args[0]=='info': print('systemd')
elif args[0]=='ps':
 assert '--all' in args
 print('owned')
elif args[0]=='inspect': print('v1|{group.name}|{group.name}')
elif args[0]=='images': print('owned-image')
elif args[:2]==['image','inspect']: print('v1|{group.name}')
elif args[0] in ['rm','rmi']:
 with Path({str(removed)!r}).open('a') as f: f.write(args[-1]+'\\n')
else: raise SystemExit(1)
''',
        'busctl': f'''#!{sys.executable}
import json,sys
from pathlib import Path
args=sys.argv[1:]
if args[args.index('StartTransientUnit')+2].endswith('.timer'):
 Path({str(scheduled)!r}).write_text(json.dumps(args))
 raise SystemExit(0)
p=Path({str(group)!r}); p.mkdir()
for name,value in [('memory.max','1024'),('memory.peak','0'),('memory.events','oom_kill 0\\n')]: (p/name).write_text(value)
''',
        'systemctl': f'''#!{sys.executable}
import sys,shutil
from pathlib import Path
if sys.argv[1]=='show': print('agcoord-memory-expiry=90' if '--property=Description' in sys.argv else '/{group.name}')
elif sys.argv[1]=='stop':
 with Path({str(removed)!r}).open('a') as f: f.write(sys.argv[2]+'\\n')
 if sys.argv[2].endswith('.slice'): shutil.rmtree({str(group)!r})
''',
        'systemd-run': f'''#!{sys.executable}
import json,sys
from pathlib import Path
Path({str(scheduled)!r}).write_text(json.dumps(sys.argv[1:]))
''',
    }
    for name, body in programs.items():
        (binary / name).write_text(body); (binary / name).chmod(0o755)
    monkeypatch.setenv('PATH', str(binary) + os.pathsep + os.environ['PATH'])
    script = PARENT_SCRIPT.replace('/sys/fs/cgroup', str(root)).replace('/proc/uptime', str(uptime))
    result = subprocess.run(['sh', '-c', script, 'test', 'prepare', group.name, '1024', 'docker', '90'], capture_output=True)
    assert result.returncode == 0, result.stderr
    assert scheduled.exists(), 'preparation must arm destination-side cleanup'
    args = json.loads(scheduled.read_text())
    assert args[args.index('TimersMonotonic')+1:args.index('TimersMonotonic')+5] == ['a(st)', '1', 'OnActiveSec', '90000000']
    assert args.count('inactive-or-failed') == 2 and args[-2:] == ['1', 'no-env-expand']
    begin = args.index('ExecStartEx') + 5
    action = args[begin:begin+7]
    assert 'expire' in action
    # The executor is gone. Only the timer's fixed destination program executes.
    uptime.write_text('89.00 0.00\n')
    subprocess.run(action, check=True, capture_output=True)
    assert group.exists() and not removed.exists()
    uptime.write_text('90.00 0.00\n')
    subprocess.run(action, check=True, capture_output=True)
    assert not group.exists()
    assert set(removed.read_text().splitlines()) == {
        'owned', 'owned-image', group.name, group.name.removesuffix('.slice') + '-expiry.timer'
    }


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
