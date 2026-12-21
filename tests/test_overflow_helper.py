"""Pinned management helper lifecycle with a Docker-group destination double."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord.overflow_ssh import SshExecutor
from agcoord.overflow_image import ContainerLimits


@pytest.mark.parametrize('status', [0, 137])
@pytest.mark.parametrize('restriction', ['none', 'manager-permission', 'private-bus', 'chroot', 'bus-policy', 'properties-policy', 'timer-private-bus', 'timer-arguments'])
def test_docker_group_helper_retains_bounded_peak_without_sudo(tmp_path, monkeypatch, status, restriction):
    binary=tmp_path/'bin'; binary.mkdir()
    root=tmp_path/'cgroups'; root.mkdir()
    events=tmp_path/'events'
    program='''
import json, os, subprocess, sys
from pathlib import Path
args=sys.argv[1:]; root=Path(os.environ['DOUBLE_CGROUP'])
if args[0]=='info':
 print(json.dumps(['name=apparmor']) if 'SecurityOptions' in args[-1] and os.environ['DOUBLE_RESTRICTION'].endswith('-policy') else '[]' if 'SecurityOptions' in args[-1] else 'systemd')
elif args[0]=='run' and any('@sha256:' in a for a in args):
 assert '--privileged' not in args and '--network=none' in args and '--cgroupns=private' in args
 assert '--cap-drop=ALL' in args and '--cap-add=SYS_CHROOT' in args
 assert '--mount=type=bind,source=/,target=/agcoord-host,readonly' in args
 assert 'job-image' not in args
 i=args.index('chroot'); assert args[i+1:i+5]==['/agcoord-host','/bin/sh','-c',args[i+4]]
 script=args[i+4].replace('/sys/fs/cgroup',str(root))
 action=args[i+6]
 with open(os.environ['DOUBLE_EVENTS'],'a') as f:f.write(action+'\\n')
 os.environ['DOUBLE_HELPER']='1'
 os.environ['DOUBLE_SYS_ADMIN']=str('--cap-add=SYS_ADMIN' in args)
 os.environ['DOUBLE_BUS_ALLOWED']=str('--security-opt=apparmor=unconfined' in args)
 for name in ['SYSTEMD_IGNORE_CHROOT','SYSTEMD_IN_CHROOT','SYSTEMD_OFFLINE','SYSTEMCTL_FORCE_BUS','DBUS_SYSTEM_BUS_ADDRESS']: os.environ.pop(name,None)
 for option in args:
  if option.startswith('--env='):
   name,value=option[6:].split('=',1);os.environ[name]=value
 os.execvp('sh',['sh','-c',script,*args[i+5:]])
elif args[0]=='run':
 assert '--rm' not in args
 assert '--security-opt=apparmor=unconfined' not in args
 parent=next(a.split('=',1)[1] for a in args if a.startswith('--cgroup-parent='))
 limit=int(next(a.split('=',1)[1] for a in args if a.startswith('--memory=')))
 group=root/parent; assert (group/'memory.max').read_text()==str(limit)
 # The child is removed at exit; the parent remains for the following read.
 child=group/'child';child.mkdir();child.rmdir()
 (group/'memory.peak').write_text(str(limit-100))
 (group/'memory.events').write_text('oom_kill '+str(int(os.environ['DOUBLE_STATUS']=='137'))+'\\n')
 with open(os.environ['DOUBLE_EVENTS'],'a') as f:f.write('job-exit\\n')
 raise SystemExit(int(os.environ['DOUBLE_STATUS']))
elif args[0]=='inspect': print('true' if os.environ['DOUBLE_STATUS']=='137' else 'false')
elif args[0] in ['ps','images']: pass
else:raise SystemExit(1)
'''
    (binary/'docker').write_text(f'#!{sys.executable}\n'+program)
    (binary/'docker').chmod(0o755)
    programs={
        'systemd-run':'#!/bin/sh\nif [ "$DOUBLE_RESTRICTION" = timer-private-bus ]; then echo "Failed to connect to system scope bus via local transport: No data available" >&2; exit 1; fi\nexit 0\n',
        'id':'#!/bin/sh\nif [ "$DOUBLE_HELPER" = 1 ]; then echo 0; else echo 1000; fi\n',
        'sudo':'#!/bin/sh\necho forbidden-sudo >&2\nexit 99\n',
        'busctl':f'''#!{sys.executable}
import os,sys
from pathlib import Path
if os.environ['DOUBLE_RESTRICTION']=='manager-permission' and os.environ.get('DOUBLE_SYS_ADMIN')!='True':
 print('Call failed: Access denied',file=sys.stderr);raise SystemExit(1)
if os.environ['DOUBLE_RESTRICTION']=='bus-policy' and os.environ.get('DOUBLE_BUS_ALLOWED')!='True':
 print('Call failed: Access denied',file=sys.stderr);raise SystemExit(1)
args=sys.argv
if os.environ['DOUBLE_RESTRICTION']=='timer-arguments' and '-c' in args and '--' not in args[:args.index('call')]:
 print("busctl: invalid option -- 'c'",file=sys.stderr);raise SystemExit(1)
if args[args.index('StartTransientUnit')+2].endswith('.timer'):
 assert 'ExecStartEx' in args and 'no-env-expand' in args
 raise SystemExit(0)
unit=next(a for a in args if a.startswith('agcoord') and a.endswith('.slice'))
limit=args[args.index('MemoryMax')+2]
p=Path(os.environ['DOUBLE_CGROUP'])/unit;p.mkdir()
for name,value in [('memory.max',limit),('memory.peak','0'),('memory.events','oom_kill 0\\n')]: (p/name).write_text(value)
''',
        'systemctl':f'''#!{sys.executable}
import os,sys,shutil
from pathlib import Path
args=sys.argv[1:]
if os.environ['DOUBLE_RESTRICTION']=='properties-policy' and os.environ.get('DOUBLE_BUS_ALLOWED')!='True':
 print('Failed to get properties: Access denied',file=sys.stderr);raise SystemExit(1)
if os.environ['DOUBLE_RESTRICTION']=='private-bus' and (os.environ.get('SYSTEMCTL_FORCE_BUS')!='1' or os.environ.get('DBUS_SYSTEM_BUS_ADDRESS')!='unix:path=/run/dbus/system_bus_socket'):
 print('Failed to connect to system scope bus via local transport: No data available',file=sys.stderr);raise SystemExit(1)
if os.environ['DOUBLE_RESTRICTION']=='chroot' and args[0] in ['start','stop'] and os.environ.get('SYSTEMD_IGNORE_CHROOT')!='1' and os.environ.get('SYSTEMD_IN_CHROOT')!='0':
 print('Running in chroot, ignoring command',file=sys.stderr);raise SystemExit(0)
if args[0]=='show':print('agcoord-memory-expiry=600' if '--property=Description' in args else '/'+args[1])
elif args[0]=='stop' and args[1].endswith('.slice'):shutil.rmtree(Path(os.environ['DOUBLE_CGROUP'])/args[1])
''',
    }
    for name,body in programs.items():
        (binary/name).write_text(body);(binary/name).chmod(0o755)
    monkeypatch.setenv('PATH',str(binary)+os.pathsep+os.environ['PATH'])
    monkeypatch.setenv('DOUBLE_CGROUP',str(root))
    monkeypatch.setenv('DOUBLE_STATUS',str(status))
    monkeypatch.setenv('DOUBLE_EVENTS',str(events))
    monkeypatch.setenv('DOUBLE_RESTRICTION',restriction)
    result=tmp_path/'reading'
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING',str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT','attempt')
    executor=SshExecutor(destination='double',ssh_options=[],local_tool='docker',remote_tool='docker',passed_environment=[])
    monkeypatch.setattr(executor,'remote',lambda argv,**kwargs:subprocess.Popen(argv,**kwargs))
    executor.prepare_memory('agcoord-test',ContainerLimits(memory=1024))
    assert executor.run(name='agcoord-test',image='job-image',limits=ContainerLimits(memory=1024),max_runtime=60,command=['cat'])==status
    assert json.loads(result.read_text())==dict(attempt='attempt',limit=1024,peak=924,oom_kill=int(status==137))
    assert events.read_text().splitlines()==['prepare','job-exit','read','remove']
    assert not list(root.iterdir())
