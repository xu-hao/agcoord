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
# a started slice (systemd) or an explicitly created directory (cgroupfs) holds it.
PARENT_SCRIPT = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4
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
    if [ "$action" = prepare ]; then
        busctl $user call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartTransientUnit 'ssa(sv)a(sa(sv))' "$unit" fail 2 MemoryAccounting b true MemoryMax t "$limit" 0 >/dev/null
    fi
    group=/sys/fs/cgroup$(systemctl $user show "$unit" --property=ControlGroup --value)
    test "$group" != /sys/fs/cgroup
    ;;
cgroupfs)
    group=/sys/fs/cgroup/docker/$unit
    if [ "$action" = prepare ]; then
        mkdir "$group"
        printf '%s\n' "$limit" > "$group/memory.max"
        printf '+memory\n' > "$group/cgroup.subtree_control"
    fi
    ;;
*) echo 'unsupported cgroup driver' >&2; exit 125;;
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
    if [ "$driver" = systemd ]; then systemctl $user stop "$unit"; else rmdir "$group"; fi
    ;;
*) exit 125;;
esac
'''


def parent_command(action: str, attempt: str, limit: int, tool: str, image: str) -> list[str]:
    """Use existing daemon authority for rootful Docker; rootless uses its user manager.

    The short-lived management container finishes before/after the carried container;
    it neither joins the measured parent nor shares a host namespace.
    """
    script = r'''
set -eu
action=$1; unit=$2; limit=$3; tool=$4; image=$5; program=$6
if [ "$(id -u)" = 0 ] || [ "${tool##*/}" = podman ] || "$tool" info --format '{{json .SecurityOptions}}' | grep -q rootless; then
    exec sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool"
fi
exec "$tool" run --rm --privileged --user=0 --entrypoint=chroot \
    --mount=type=bind,source=/,target=/agcoord-host \
    "$image" /agcoord-host /bin/sh -c "$program" agcoord-memory "$action" "$unit" "$limit" "$tool"
'''
    return ['sh', '-c', script, 'agcoord-parent', action, unit(attempt), str(limit), tool, image, PARENT_SCRIPT]


def batch_script(action: str, attempt: str, limit: int) -> str:
    return shlex.join(['sh', '-c', PARENT_SCRIPT, 'agcoord-parent', action, unit(attempt), str(limit), 'docker'])
