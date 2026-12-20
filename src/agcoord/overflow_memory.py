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


def parent_command(action: str, attempt: str, limit: int, tool: str, image: str, lifetime: int = 600) -> list[str]:
    """Only destination-owned binaries may execute with destination host access.

    Existing noninteractive sudo is optional: absent authority refuses measurement,
    allowing the broker to retry this destination at submitted claims.
    """
    script = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; program=$5; lifetime=$6
if [ "$(id -u)" = 0 ] || [ "${tool##*/}" = podman ] || "$tool" info --format '{{json .SecurityOptions}}' | grep -q rootless; then
    exec /bin/sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool" "$lifetime"
fi
exec sudo -n /bin/sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool" "$lifetime"
'''
    return ['sh', '-c', script, 'agcoord-parent', action, unit(attempt), str(limit), tool, PARENT_SCRIPT, str(lifetime)]


def batch_script(action: str, attempt: str, limit: int) -> str:
    return shlex.join(['sh', '-c', PARENT_SCRIPT, 'agcoord-parent', action, unit(attempt), str(limit), 'docker'])


def unavailable() -> None:
    target = Path(os.environ['AGCOORD_OVERFLOW_READING'])
    target.write_text(json.dumps({'attempt': os.environ['AGCOORD_OVERFLOW_ATTEMPT'], 'unavailable': True}))


def add_declaration(parser) -> None:
    import argparse
    class Declare(argparse.Action):
        def __call__(self, parser, namespace, values, option_string=None):
            print('{"memory_readings":1}')
            parser.exit()
    parser.add_argument('--describe-memory', action=Declare, nargs=0, help=argparse.SUPPRESS)
