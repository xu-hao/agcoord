"""Docker-group measurement lifecycle, with every destination command doubled."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord.overflow_ssh import SshExecutor
from agcoord.overflow_image import ContainerLimits


@pytest.mark.parametrize('status', [0, 137])
def test_docker_group_sentinel_retains_bounded_peak_without_sudo(tmp_path, monkeypatch, status):
    binary = tmp_path/'bin'
    binary.mkdir()
    group_root = tmp_path/'cgroups'
    group_root.mkdir()
    (group_root/'cgroup.controllers').write_text('memory cpu pids')
    state = tmp_path/'state.json'
    state.write_text('{}')
    events = tmp_path/'events'
    program = '''
import json, os, sys
from pathlib import Path
args=sys.argv[1:]; p=Path(os.environ['DOUBLE_STATE']); data=json.loads(p.read_text())
root=Path(os.environ['DOUBLE_CGROUP'])
def opt(prefix): return next(a[len(prefix):] for a in args if a.startswith(prefix))
if args[0]=='info':
 print('[]' if 'SecurityOptions' in args[-1] else ('2' if 'CgroupVersion' in args[-1] else 'systemd'))
elif args[0]=='run':
 name=opt('--name='); parent=opt('--cgroup-parent='); limit=int(opt('--memory='))
 sentinel=name.endswith('-sentinel')
 if sentinel:
  assert any('@sha256:' in a for a in args)
  assert '--privileged' not in args and not any('host' in a for a in args)
  assert not any(a.startswith(('--mount','-v')) for a in args)
  assert '--network=none' in args and '--cap-drop=ALL' in args
  group=root/parent; group.mkdir()
  (group/'memory.peak').write_text('4096'); (group/'memory.events').write_text('oom_kill 0\\n')
 else:
  assert '--rm' not in args
  assert limit + 16*1024**2 == 64*1024**2
  group=root/parent; assert group.exists()
  (group/'memory.peak').write_text(str(60*1024**2))
  (group/'memory.events').write_text('oom_kill '+str(int(os.environ['DOUBLE_STATUS']=='137'))+'\\n')
 data[name]={'limit':limit,'parent':parent,'oom':not sentinel and os.environ['DOUBLE_STATUS']=='137','running':sentinel}
 p.write_text(json.dumps(data))
 with open(os.environ['DOUBLE_EVENTS'],'a') as f: f.write(('sentinel' if sentinel else 'job-exit')+'\\n')
 if not sentinel: raise SystemExit(int(os.environ['DOUBLE_STATUS']))
 print('container-id')
elif args[0]=='inspect':
 d=data[args[-1]]
 print(d['limit'],d['parent'],str(d['oom']).lower(),str(d['running']).lower())
elif args[0]=='rm':
 name=args[-1]
 if name in data:
  if name.endswith('-sentinel'):
   with open(os.environ['DOUBLE_EVENTS'],'a') as f: f.write('remove\\n')
  del data[name];p.write_text(json.dumps(data))
elif args[0]=='ps': pass
else: raise SystemExit(1)
'''
    (binary/'docker').write_text(f'#!{sys.executable}\n'+program)
    (binary/'docker').chmod(0o755)
    for name in ('sudo','systemctl','busctl'):
        (binary/name).write_text('#!/bin/sh\necho forbidden-host-management >&2\nexit 99\n')
        (binary/name).chmod(0o755)
    monkeypatch.setenv('PATH',str(binary)+os.pathsep+os.environ['PATH'])
    monkeypatch.setenv('DOUBLE_STATE',str(state))
    monkeypatch.setenv('DOUBLE_CGROUP',str(group_root))
    monkeypatch.setenv('DOUBLE_STATUS',str(status))
    monkeypatch.setenv('DOUBLE_EVENTS',str(events))
    result=tmp_path/'reading'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING',str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT','attempt')
    executor=SshExecutor(destination='double',ssh_options=[],local_tool='docker',remote_tool='docker',passed_environment=[])
    def remote(argv, **kwargs):
        argv=[arg.replace('/sys/fs/cgroup',str(group_root)) for arg in argv]
        if 'read' in argv:
            with events.open('a') as f: f.write('read\n')
        return subprocess.Popen(argv,**kwargs)
    monkeypatch.setattr(executor,'remote',remote)
    executor.prepare_memory('agcoord-test','job-image',ContainerLimits(memory=64*1024**2))
    assert executor.run(name='agcoord-test',image='job-image',limits=ContainerLimits(memory=64*1024**2),max_runtime=60,command=['cat'])==status
    value=json.loads(result.read_text())
    assert value==dict(attempt='attempt',limit=64*1024**2,peak=60*1024**2,oom_kill=int(status==137))
    assert events.read_text().splitlines()==['sentinel','job-exit','read','remove']
