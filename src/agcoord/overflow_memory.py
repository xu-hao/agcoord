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


# Both the timer and later connections use this ownership-checked cleanup. Docker's
# retained metadata matters even after the container's child cgroup has disappeared.
_RECOVERY = r'''
user=
if [ "$(id -u)" != 0 ]; then user=--user; fi
owned_expiry() {
    description=$(systemctl $user show "$1" --property=Description --value) || return 1
    case "$description" in agcoord-memory-expiry=*) expiry=${description#*=};; *) return 1;; esac
    case "$expiry" in ''|*[!0-9]*) return 1;; esac
}
remove_owned() {
    target=$1
    owned_expiry "$target" || return 0
    foreign=false
    containers=$("$tool" ps --all --quiet) || return 1
    for container in $containers; do
        identity=$("$tool" inspect --format '{{index .Config.Labels "agcoord.memory-owner"}}|{{index .Config.Labels "agcoord.memory-unit"}}|{{.HostConfig.CgroupParent}}' "$container") || return 1
        case "$identity" in
        "v1|$target|$target") "$tool" rm -f "$container" >/dev/null || return 1;;
        *"|$target") foreign=true;;
        esac
    done
    # Never stop a cgroup that has acquired a container we do not own.
    [ "$foreign" = false ] || return 1
    images=$("$tool" images --quiet --filter "label=agcoord.memory-owner=v1" --filter "label=agcoord.memory-unit=$target") || return 1
    for image in $images; do
        identity=$("$tool" image inspect --format '{{index .Config.Labels "agcoord.memory-owner"}}|{{index .Config.Labels "agcoord.memory-unit"}}' "$image") || return 1
        [ "$identity" != "v1|$target" ] || "$tool" rmi "$image" >/dev/null || return 1
    done
    systemctl $user stop "$target"
}
'''
_EXPIRY = 'set -eu\naction=$1; unit=$2; tool=$3\n' + _RECOVERY + r'''
[ "$action" = expire ]
owned_expiry "$unit" || exit 0
now=$(cut -d. -f1 /proc/uptime)
if [ "$expiry" -le "$now" ]; then
    remove_owned "$unit"
    systemctl $user stop "${unit%.slice}-expiry.timer"
fi
'''

# Run on the host, not in the measured container. A transient timer bounds retained
# objects even when the executor is killed and no later SSH connection arrives.
PARENT_SCRIPT = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; lifetime=${5:-600}
case "$unit" in agcoord*.slice) ;; *) exit 125;; esac
''' + _RECOVERY + r'''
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
            owned_expiry "$stale" || continue
            if [ "$expiry" -le "$now" ]; then
                remove_owned "$stale" || continue
                systemctl $user stop "${stale%.slice}-expiry.timer" || true
            fi
        done
        exit 0
    fi
    if [ "$action" = prepare ]; then
        expiry=$(( $(cut -d. -f1 /proc/uptime) + lifetime ))
        if [ "$lifetime" -gt 0 ]; then
            # Arm before creating anything retained. No resident observer and no job
            # image code: systemd runs this fixed cleanup with destination binaries.
            busctl $user -- call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' \
                "${unit%.slice}-expiry.timer" fail 4 \
                TimersMonotonic 'a(st)' 1 OnActiveSec "$((lifetime * 1000000))" \
                AccuracyUSec t 1000000 RemainAfterElapse b false CollectMode s inactive-or-failed \
                1 "${unit%.slice}-expiry.service" 4 Type s oneshot TimeoutStartUSec t 30000000 \
                CollectMode s inactive-or-failed ExecStartEx 'a(sasas)' 1 /bin/sh 7 /bin/sh -c ''' + shlex.quote(_EXPIRY) + r''' \
                agcoord-expiry expire "$unit" "$tool" 1 no-env-expand >/dev/null
        fi
        busctl $user -- call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' "$unit" fail 4 MemoryAccounting b true MemoryMax t "$limit" StopWhenUnneeded b false Description s "agcoord-memory-expiry=$expiry" 0 >/dev/null
        # StartTransientUnit returns a queued job, not an activation barrier.
        systemctl $user start "$unit"
    fi
    if [ "$action" = remove ]; then
        remove_owned "$unit"
        systemctl $user stop "${unit%.slice}-expiry.timer" || true
        exit 0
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
        # only our parent; SSH's labelled Docker-object recovery does not apply.
        script = 'set -eu; user=; if [ "$(id -u)" != 0 ]; then user=--user; fi; systemctl $user stop "$1"'
        return shlex.join(['sh', '-c', script, 'agcoord-parent', unit(attempt)])
    return shlex.join(['sh', '-c', PARENT_SCRIPT, 'agcoord-parent', action, unit(attempt), str(limit), 'docker', '0'])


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
