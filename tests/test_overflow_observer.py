"""Destination kernel counters and runtime state, without real memory pressure."""
import io
import json
from pathlib import Path
import subprocess

import pytest

from agcoord import overflow_observer as observer


GIB = 1024**3
CONTAINER = "a" * 64


def kernel(tmp_path):
    proc, cgroups = tmp_path / "proc", tmp_path / "cgroups"
    process = proc / "123"
    process.mkdir(parents=True)
    (process / "stat").write_text("123 (container) S " + "0 " * 18 + "99\n")
    (process / "cgroup").write_text(f"0::/docker/{CONTAINER}\n")
    leaf = cgroups / "docker" / CONTAINER
    leaf.mkdir(parents=True)
    (leaf / "memory.max").write_text(str(8 * GIB))
    (leaf / "memory.peak").write_text("0")
    (leaf / "memory.events").write_text("max 0\noom 0\noom_kill 0\n")
    return proc, cgroups, leaf


@pytest.mark.parametrize(("exit_status", "oom"), [(0, False), (137, False), (137, True)])
def test_observer_attests_the_final_kernel_peak_and_runtime_oom(tmp_path, monkeypatch, capsys,
                                                            exit_status, oom):
    proc, cgroups, leaf = kernel(tmp_path)
    state = {"running": True, "started": False, "removed": False, "peaks": []}
    read_memory = observer.read_memory

    def measure(pid, identifier):
        assert state["running"], "the peak must be read while the cgroup still exists"
        value = read_memory(pid, identifier, proc=proc, cgroups=cgroups)
        state["peaks"].append(value["peak"])
        return value

    class Input(io.BytesIO):
        def write(self, value):
            if value == b"start\n":
                state["started"] = True
                if oom:
                    state["running"] = False
                    for path in leaf.iterdir():
                        path.unlink()
                else:
                    # A fast command is already done. Its supervisor keeps the cgroup
                    # alive until the observer reads this final kernel high-water mark.
                    (leaf / "memory.peak").write_text(str(3 * GIB))
            elif value == b"release\n":
                assert state["peaks"][-1] == 3 * GIB
                state["running"] = False
            else:
                pytest.fail(f"unexpected container input {value!r}")
            return len(value)

    class Attached:
        stdin = Input()

        def wait(self, **_options):
            assert not state["running"]
            return exit_status

        def poll(self):
            return None if state["running"] else exit_status

    def runtime(arguments, **_options):
        verb = arguments[1]
        output = ""
        if verb == "inspect":
            output = json.dumps([{"Id": CONTAINER, "HostConfig": {"Memory": 8 * GIB},
                                 "State": {"Running": state["running"],
                                           "Pid": 123 if state["running"] else 0,
                                           "OOMKilled": oom and state["started"],
                                           "ExitCode": exit_status}}])
        elif verb == "exec":
            assert state["started"]
            output = str(exit_status)
        elif verb == "rm":
            state.update(removed=True, running=False)
        else:
            assert verb == "create"
        return subprocess.CompletedProcess(arguments, 0, output, "")

    monkeypatch.setattr(observer, "read_memory", measure)
    monkeypatch.setattr(observer.subprocess, "run", runtime)
    monkeypatch.setattr(observer.subprocess, "Popen", lambda *args, **kwargs: Attached())
    monkeypatch.setattr(observer.signal, "signal", lambda *args: None)
    monkeypatch.setattr(observer.sys, "stdin", io.StringIO("start\n"))
    monkeypatch.setattr(observer.select, "select", lambda inputs, *args: (inputs, [], []))
    monkeypatch.setattr(observer.time, "sleep", lambda *args: pytest.fail("a controlled event was missed"))
    observer.observe({"runtime": "docker", "name": "owned-container", "image": "owned-image",
                      "options": [], "command": ["true"], "memory": 8 * GIB,
                      "resource": "ram", "max_start_wait": 60, "max_runtime": 60})
    frames = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(frames) == 2
    assert frames[0]["receipt"]["complete"] is False
    assert frames[1] == {"exit_status": exit_status, "receipt": {"complete": True, "resources": {
        "ram": {"applied": 8 * GIB, "peak": 8 * GIB if oom else 3 * GIB,
                "limit_hit": oom, "oom_killed": oom},
    }}}
    assert state["removed"]


def test_observer_refuses_an_unrelated_container_cgroup(tmp_path):
    proc, cgroups, _ = kernel(tmp_path)
    with pytest.raises(RuntimeError, match="attributable"):
        observer.read_memory(123, "b" * 64, proc=proc, cgroups=cgroups)


def test_observer_refuses_changed_enforcement_and_host_oom(tmp_path):
    proc, cgroups, leaf = kernel(tmp_path)
    sample = observer.read_memory(123, CONTAINER, proc=proc, cgroups=cgroups)
    with pytest.raises(RuntimeError, match="enforcement changed"):
        observer.memory_receipt("ram", sample, limit=4 * GIB, runtime_oom=False, complete=True)
    (leaf / "memory.events").write_text("max 0\noom 0\noom_kill 1\n")
    sample = observer.read_memory(123, CONTAINER, proc=proc, cgroups=cgroups)
    with pytest.raises(RuntimeError, match="host OOM"):
        observer.memory_receipt("ram", sample, limit=8 * GIB, runtime_oom=False, complete=True)
