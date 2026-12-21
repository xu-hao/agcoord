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


def clear() -> None:
    if enabled():
        Path(os.environ['AGCOORD_OVERFLOW_READING']).unlink(missing_ok=True)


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


# Run on the host, not in the measured container. No process is kept in the group:
# an explicitly started systemd slice holds it until cleanup.
PARENT_SCRIPT = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; lifetime=${5:-600}
case "$unit" in agcoord*.slice) ;; *) exit 125;; esac
user=
if [ "$(id -u)" != 0 ]; then user=--user; fi
if [ "${tool##*/}" = podman ]; then
    driver=$(podman info --format '{{.Host.CgroupManager}}')
else
    driver=$("$tool" info --format '{{.CgroupDriver}}')
fi
case "$driver" in
systemd)
    if [ "$action" = prune ]; then
        now=$(cut -d. -f1 /proc/uptime)
        for stale in $(systemctl $user list-units 'agcoord*.slice' --all --plain --no-legend | awk '{print $1}'); do
            case "$stale" in agcoord*.slice) ;; *) continue;; esac
            description=$(systemctl $user show "$stale" --property=Description --value) || continue
            case "$description" in agcoord-memory-expiry=*) expiry=${description#*=};; *) continue;; esac
            case "$expiry" in ''|*[!0-9]*) continue;; esac
            if [ "$expiry" -le "$now" ]; then systemctl $user stop "$stale" || true; fi
        done
        exit 0
    fi
    if [ "$action" = prepare ]; then
        expiry=$(( $(cut -d. -f1 /proc/uptime) + lifetime ))
        busctl $user call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' "$unit" fail 4 MemoryAccounting b true MemoryMax t "$limit" StopWhenUnneeded b false Description s "agcoord-memory-expiry=$expiry" 0 >/dev/null
        # StartTransientUnit returns a queued job, not an activation barrier.
        systemctl $user start "$unit"
    fi
    group=/sys/fs/cgroup$(systemctl $user show "$unit" --property=ControlGroup --value)
    test "$group" != /sys/fs/cgroup
    ;;
*) echo 'post-exit memory measurement requires the systemd cgroup v2 driver' >&2; exit 125;;
esac
case "$action" in
prepare)
    test "$(cat "$group/memory.max")" = "$limit"
    test "$(cat "$group/memory.peak")" = 0
    test "$(awk '$1=="oom_kill" {print $2}' "$group/memory.events")" = 0
    ;;
read)
    applied=$(cat "$group/memory.max")
    peak=$(cat "$group/memory.peak")
    killed=$(awk '$1=="oom_kill" {print $2}' "$group/memory.events")
    printf '{"limit":%s,"peak":%s,"oom_kill":%s}\n' "$applied" "$peak" "$killed"
    ;;
remove)
    systemctl $user stop "$unit"
    ;;
*) exit 125;;
esac
'''


# Official BusyBox 1.37.0-musl multi-platform index, verified from the registry.
# Only this independent image's static chroot runs with destination root access.
MANAGEMENT_IMAGE = "docker.io/library/busybox@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d"


def parent_command(action: str, attempt: str, limit: int, tool: str, image: str, lifetime: int = 600) -> list[str]:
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
    return shlex.join(['sh', '-c', PARENT_SCRIPT, 'agcoord-parent', action, unit(attempt), str(limit), 'docker'])


def unavailable(reason: str) -> None:
    target = Path(os.environ['AGCOORD_OVERFLOW_READING'])
    target.write_text(json.dumps({'attempt': os.environ['AGCOORD_OVERFLOW_ATTEMPT'], 'unavailable': True, 'reason': reason}))


def add_declaration(parser) -> None:
    import argparse
    class Declare(argparse.Action):
        def __call__(self, parser, namespace, values, option_string=None):
            print('{"memory_readings":1}')
            parser.exit()
    parser.add_argument('--describe-memory', action=Declare, nargs=0, help=argparse.SUPPRESS)
