"""Post-exit kernel memory readings. Job output is never a reading channel.

Deliberate interference by jobs or executor credentials is outside this contract.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shlex

from agcoord.overflow_image import ExecutorError


def enabled() -> bool:
    return 'AGCOORD_OVERFLOW_READING' in os.environ


def protocol() -> bool:
    return 'AGCOORD_OVERFLOW_PREPARATION' in os.environ


def clear() -> None:
    for key in ('AGCOORD_OVERFLOW_READING', 'AGCOORD_OVERFLOW_PREPARATION'):
        if key in os.environ:
            Path(os.environ[key]).unlink(missing_ok=True)


def record_preparation(prepared: bool) -> None:
    if protocol():
        Path(os.environ['AGCOORD_OVERFLOW_PREPARATION']).write_text(json.dumps({
            'attempt': os.environ['AGCOORD_OVERFLOW_ATTEMPT'], 'prepared': prepared}))


def refused() -> bool:
    if not protocol():
        return False
    try:
        value = json.loads(Path(os.environ['AGCOORD_OVERFLOW_PREPARATION']).read_text())
        return value.get('attempt') == os.environ['AGCOORD_OVERFLOW_ATTEMPT'] and (
            value.get('unavailable') is True or value.get('prepared') is False)
    except (OSError, ValueError, AttributeError):
        return False


def reading(value: object, limit: int) -> dict:
    if (not isinstance(value, dict) or set(value) != {'limit', 'peak', 'oom_kill'}
            or any(type(value[k]) is not int or value[k] < 0 for k in value)
            or value['limit'] != limit or value['peak'] > limit
            or value['oom_kill'] > 2**63 - 1):
        raise ExecutorError('missing or invalid parent cgroup memory reading')
    return value


def write(value: object, limit: int) -> None:
    value = reading(value, limit)
    target = Path(os.environ['AGCOORD_OVERFLOW_READING'])
    temporary = target.with_suffix('.next')
    temporary.write_text(json.dumps({'attempt': os.environ['AGCOORD_OVERFLOW_ATTEMPT'], **value}))
    temporary.replace(target)


def unit(attempt: str) -> str:
    # A single slice component: systemd interprets hyphens as hierarchy separators.
    import hashlib
    return 'agcoord' + hashlib.sha256(attempt.encode()).hexdigest()[:32] + '.slice'


# Only an exact slice acquired by this executor is removed. Containers auto-remove;
# an empty retained slice holds counters, not a running process or reserved memory.
PARENT_SCRIPT = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; lifetime=${5:-600}
user=
if [ "$(id -u)" != 0 ]; then user=--user; fi
if [ "$action" = prepare ]; then
    created=false
    prepared=false
    finish() {
        if [ "$prepared" = false ] && [ "$created" = true ]; then
            systemctl $user stop "$unit" >&2 || true
        fi
        printf '{"prepared":%s}\n' "$prepared"
    }
    trap finish EXIT
    if [ "${tool##*/}" = podman ]; then
        driver=$("$tool" info --format '{{.Host.CgroupManager}}')
    else
        driver=$("$tool" info --format '{{.CgroupDriver}}')
    fi
    [ "$driver" = systemd ]
    expiry=$(awk -v span="$lifetime" '{printf "%.9f", $1 + span}' /proc/uptime)
    busctl $user -- call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' "$unit" fail 4 MemoryAccounting b true MemoryMax t "$limit" StopWhenUnneeded b false Description s "agcoord-memory-expiry=$expiry" 0 >/dev/null
    created=true
    systemctl $user start "$unit"
fi
group=/sys/fs/cgroup$(systemctl $user show "$unit" --property=ControlGroup --value)
if [ "$action" = prune ] && [ "$group" = /sys/fs/cgroup ]; then
    active=$(systemctl $user show "$unit" --property=ActiveState --value)
    [ "$active" = inactive ] || [ "$active" = failed ]
    exit 0
fi
test "$group" != /sys/fs/cgroup
case "$action" in
prepare)
    test "$(cat "$group/memory.max")" = "$limit"
    test "$(cat "$group/memory.peak")" = 0
    test "$(awk '$1=="oom_kill" {print $2}' "$group/memory.events")" = 0
    prepared=true
    ;;
read)
    applied=$(cat "$group/memory.max")
    peak=$(cat "$group/memory.peak")
    killed=$(awk '$1=="oom_kill" {print $2}' "$group/memory.events")
    printf '{"limit":%s,"peak":%s,"oom_kill":%s}\n' "$applied" "$peak" "$killed"
    ;;
prune)
    description=$(systemctl $user show "$unit" --property=Description --value)
    expiry=${description#agcoord-memory-expiry=}
    [ "$expiry" != "$description" ]
    awk -v expiry="$expiry" '{exit !($1 >= expiry)}' /proc/uptime
    [ "$(awk '$1=="populated" {print $2}' "$group/cgroup.events")" = 0 ]
    systemctl $user stop "$unit"
    ;;
remove)
    [ "$(awk '$1=="populated" {print $2}' "$group/cgroup.events")" = 0 ]
    systemctl $user stop "$unit"
    ;;
*) exit 125;;
esac
'''


# Official BusyBox 1.37.0-musl multi-platform index, verified from the registry.
# Only this independent image's static chroot runs with destination root access.
MANAGEMENT_IMAGE = "docker.io/library/busybox@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d"


def parent_command(action: str, attempt: str, limit: int, tool: str, lifetime: int = 600) -> list[str]:
    """Use docker-group authority without sudo or code from the carried image."""
    script = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; program=$5; lifetime=$6; helper=$7
if [ "${tool##*/}" = podman ]; then
    exec /bin/sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool" "$lifetime"
fi
security=$("$tool" info --format '{{json .SecurityOptions}}')
if printf '%s' "$security" | grep -q rootless; then
    exec /bin/sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool" "$lifetime"
fi
# Docker's application profile can deny host D-Bus messages independently of
# Unix credentials and capabilities. This exception is only for the pinned
# management helper, which must operate the host manager through the existing bus.
apparmor=
if printf '%s' "$security" | grep -q 'name=apparmor'; then
    apparmor=--security-opt=apparmor=unconfined
fi
exec "$tool" run --rm --network=none --cgroupns=private --read-only \
    --cap-drop=ALL --cap-add=SYS_CHROOT --cap-add=SYS_ADMIN --security-opt=no-new-privileges \
    $apparmor \
    --user=0:0 --pids-limit=32 --memory=67108864 --memory-swap=67108864 \
    --mount=type=bind,source=/,target=/agcoord-host,readonly \
    --env=DBUS_SYSTEM_BUS_ADDRESS=unix:path=/run/dbus/system_bus_socket \
    --env=SYSTEMCTL_FORCE_BUS=1 --env=SYSTEMD_OFFLINE=0 \
    --env=SYSTEMD_IGNORE_CHROOT=1 --env=SYSTEMD_IN_CHROOT=0 \
    --entrypoint=/bin/busybox "$helper" chroot /agcoord-host /bin/sh -c "$program" \
    agcoord-memory "$action" "$unit" "$limit" "$tool" "$lifetime"
'''
    return ['sh', '-c', script, 'agcoord-parent', action, unit(attempt), str(limit), tool, PARENT_SCRIPT, str(lifetime), MANAGEMENT_IMAGE]


def batch_script(action: str, attempt: str, limit: int) -> str:
    if action == 'remove':
        # Batch owns the VM and its container metadata. The final runnable removes
        # only our parent; container metadata belongs to the provider.
        script = 'set -eu; user=; if [ "$(id -u)" != 0 ]; then user=--user; fi; systemctl $user stop "$1"'
        return shlex.join(['sh', '-c', script, 'agcoord-parent', unit(attempt)])
    return shlex.join(['sh', '-c', PARENT_SCRIPT, 'agcoord-parent', action, unit(attempt), str(limit), 'docker', '0'])


def unavailable(reason: str) -> None:
    target = Path(os.environ['AGCOORD_OVERFLOW_PREPARATION'])
    target.write_text(json.dumps({'attempt': os.environ['AGCOORD_OVERFLOW_ATTEMPT'], 'unavailable': True, 'reason': reason}))


def add_declaration(parser) -> None:
    import argparse
    class Declare(argparse.Action):
        def __call__(self, parser, namespace, values, option_string=None):
            print('{"memory_readings":1}')
            parser.exit()
    parser.add_argument('--describe-memory', action=Declare, nargs=0, help=argparse.SUPPRESS)


def preparation(value: object) -> bool:
    """A preparation record is evidence, never a command exit-code convention."""
    if (not isinstance(value, dict) or set(value) != {'attempt', 'prepared'}
            or value['attempt'] != os.environ['AGCOORD_OVERFLOW_ATTEMPT']
            or type(value['prepared']) is not bool):
        raise ExecutorError('missing or invalid preparation record')
    return value['prepared']
