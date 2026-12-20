"""AGCOORD_MEMORY_OBSERVER_V1: standalone SSH-side container memory observer.

This program uses only the Python standard library on the destination. The command
waits for authorization, then remains alive after its child exits until the observer
has read the kernel's peak. Container output uses stderr; stdout carries control JSON.
"""
from __future__ import annotations

import json
from pathlib import Path, PurePosixPath
import secrets
import select
import signal
import subprocess
import sys
import time


def read_memory(pid: int, container_id: str, *, proc: Path = Path("/proc"),
                cgroups: Path = Path("/sys/fs/cgroup")) -> dict:
    process = proc / str(pid)
    before = (process / "stat").read_text().rsplit(")", 1)[1].split()[19]
    paths = [line[3:] for line in (process / "cgroup").read_text().splitlines()
             if line.startswith("0::")]
    if len(paths) != 1 or ".." in PurePosixPath(paths[0]).parts or container_id not in paths[0]:
        raise RuntimeError("the runtime PID has no attributable cgroup v2 memory controller")
    leaf = cgroups / paths[0].lstrip("/")
    applied = int((leaf / "memory.max").read_text())
    peak = int((leaf / "memory.peak").read_text())
    events = dict(line.split() for line in (leaf / "memory.events").read_text().splitlines())
    if not {"max", "oom", "oom_kill"} <= events.keys():
        raise RuntimeError("the memory controller has no complete limit counters")
    counters = {name: int(value) for name, value in events.items()}
    after = (process / "stat").read_text().rsplit(")", 1)[1].split()[19]
    if before != after or applied <= 0 or peak < 0 or any(value < 0 for value in counters.values()):
        raise RuntimeError("the container's memory controller changed during observation")
    return {"applied": applied, "peak": peak,
            "limit_hit": counters["max"] > 0 or counters["oom"] > 0,
            "oom_killed": counters["oom"] > 0 and counters["oom_kill"] > 0,
            "host_oom": counters["oom"] == 0 and counters["oom_kill"] > 0}


def memory_receipt(name: str, sample: dict, *, limit: int, runtime_oom: bool,
                   complete: bool) -> dict:
    if sample["applied"] != limit or sample["host_oom"]:
        raise RuntimeError("memory enforcement changed or host OOM interrupted the container")
    hit = sample["limit_hit"] or runtime_oom
    return {"complete": complete, "resources": {name: {
        "applied": limit, "peak": max(sample["peak"], limit if hit else 0),
        "limit_hit": hit, "oom_killed": sample["oom_killed"] or runtime_oom,
    }}}


def observe(config: dict) -> None:
    tool, name = config["runtime"], config["name"]

    def command(*arguments, check=True):
        return subprocess.run([tool, *arguments], capture_output=True, text=True,
                              check=check, timeout=10)

    def inspect():
        value, = json.loads(command("inspect", name).stdout)
        if (not isinstance(value["Id"], str) or len(value["Id"]) != 64
                or any(c not in "0123456789abcdef" for c in value["Id"])
                or type(value["State"]["Running"]) is not bool
                or type(value["State"]["OOMKilled"]) is not bool
                or value["HostConfig"]["Memory"] != config["memory"]):
            raise RuntimeError("the runtime inspection does not attest this memory limit")
        return value

    def send(receipt, status=None):
        print(json.dumps({"receipt": receipt, "exit_status": status}), flush=True)

    def stopped(_signum, _frame):
        for signum in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, signal.SIG_IGN)
        raise InterruptedError("the SSH observer was stopped")

    for signum in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, stopped)
    status_file = "/tmp/.agcoord-command-status-" + secrets.token_hex(16)
    wrapper = (
        'umask 0077; status=$1; shift; '
        'IFS= read -r permit || exit 125; '
        '"$@"; rc=$?; printf "%s\\n" "$rc" >"$status" || exit 125; '
        'IFS= read -r release; exit "$rc"'
    )
    attached = None
    try:
        command("create", "--interactive", f"--name={name}", *config["options"],
                config["image"], "/bin/sh", "-c", wrapper, "agcoord-observer",
                status_file, *config["command"])
        attached = subprocess.Popen([tool, "start", "--attach", "--interactive", name],
                                    stdin=subprocess.PIPE, stdout=sys.stderr, stderr=sys.stderr)
        # PID publication follows container creation. No carried command can start
        # until the local broker has accepted the preflight receipt and running report.
        deadline = time.monotonic() + config["max_start_wait"]
        while True:
            state = inspect()
            if state["State"]["Running"] and state["State"]["Pid"] > 0:
                break
            if attached.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("the runtime did not expose a live container PID")
            time.sleep(0.02)
        sample = read_memory(state["State"]["Pid"], state["Id"])
        send(memory_receipt(config["resource"], sample, limit=config["memory"],
                            runtime_oom=state["State"]["OOMKilled"], complete=False))
        if not select.select([sys.stdin], [], [], max(0, deadline - time.monotonic()))[0]:
            raise RuntimeError("the broker did not authorize the remote command")
        if sys.stdin.readline() != "start\n":
            raise RuntimeError("the broker withdrew authorization")
        attached.stdin.write(b"start\n")
        attached.stdin.flush()
        deadline = time.monotonic() + config["max_runtime"]
        while True:
            state = inspect()
            if not state["State"]["Running"]:
                if not state["State"]["OOMKilled"]:
                    raise RuntimeError("the container ended without its final kernel measurement")
                status = state["State"]["ExitCode"]
                break
            sample = read_memory(state["State"]["Pid"], state["Id"])
            result = command("exec", name, "/bin/sh", "-c", 'IFS= read -r rc <"$1" && printf "%s\\n" "$rc"', "agcoord-status", status_file,
                             check=False)
            if result.returncode == 0:
                status = int(result.stdout.strip())
                # The supervisor still holds the cgroup, including after a very fast
                # command. Read the peak before allowing it to exit and be reclaimed.
                sample = read_memory(state["State"]["Pid"], state["Id"])
                attached.stdin.write(b"release\n")
                attached.stdin.close()
                attached.wait(timeout=10)
                state = inspect()
                if state["State"]["Running"] or state["State"]["ExitCode"] != status:
                    raise RuntimeError("the runtime's verdict changed before reclamation")
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("the container reached its destination runtime bound")
            time.sleep(0.05)
        send(memory_receipt(config["resource"], sample, limit=config["memory"],
                            runtime_oom=state["State"]["OOMKilled"], complete=True), status)
    finally:
        command("rm", "-f", name, check=False)
        if attached is not None:
            if attached.stdin is not None and not attached.stdin.closed:
                attached.stdin.close()
            attached.wait(timeout=10)


def observer_program() -> str:
    return Path(__file__).read_text(encoding="utf-8")


if __name__ == "__main__":
    try:
        observe(json.loads(sys.argv[1]))
    except Exception as error:
        print(json.dumps({"error": str(error)}), flush=True)
        raise SystemExit(1)
