"""A test-owned Google Cloud for the overflow executors.

Google Cloud is a fake ``gcloud`` that records every call and answers from files the test
controls, and the container tool is a fake ``docker`` that behaves like Docker where the
executors depend on it.  An executor under test runs as the real ``python -m agcoord
SUBCOMMAND`` subprocess the broker would start.  Nothing here contacts a cloud API:
running a real job is a benchmark, not a test.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from typing import Iterator

import pytest

import agcoord


@contextmanager
def _locked(path: Path) -> Iterator[None]:
    with open(path.with_name(f".{path.name}.lock"), "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _write_text_atomic(path: Path, text: str) -> None:
    temporary = path.with_name(
        f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


FAKE_GCLOUD = """\
#!{python}
from contextlib import contextmanager
import fcntl, json, os, sys, time
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
argv = sys.argv[1:]
stdin = sys.stdin.read() if "--config=-" in argv else ""


@contextmanager
def locked(path):
    with open(path.with_name(f".{{path.name}}.lock"), "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def write_atomic(path, text):
    temporary = path.with_name(f"{{path.name}}.{{os.getpid()}}.tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def append_line(path, line):
    with locked(path):
        existing = path.read_text(encoding="utf-8") if path.exists() else ""
        write_atomic(path, f"{{existing}}{{line}}\\n")


append_line(state / "gcloud.log", json.dumps({{"argv": argv, "stdin": stdin}}))
# The jobs that exist, one file each, and the image tags in the registry.
jobs = state / "jobs"
jobs.mkdir(exist_ok=True)
registry = state / "registry.json"


def next_of(name, default):
    # Answer from a list the test wrote; the last answer repeats.
    path = state / (name + ".json")
    with locked(path):
        answers = json.loads(path.read_text(encoding="utf-8")) if path.exists() else default
        if len(answers) > 1:
            write_atomic(path, json.dumps(answers[1:]))
        return answers[0]


PROGRESS = {progress!r}
PRIVATE_KEY = {private_key!r}


def fail():
    sys.stderr.write("ERROR: (gcloud) fake gcloud failure\\n")
    raise SystemExit(1)


def refuse(message):
    sys.stderr.write(f"ERROR: (gcloud) {{message}}\\n")
    raise SystemExit(1)


def ask_for_job(name):
    append_line(state / "job-names.log", name)


def asked_for():
    names = state / "job-names.log"
    return names.read_text().splitlines() if names.exists() else []


def next_for_job(kind, name, default):
    # A test may answer for one job alone, by its place among the jobs asked for, from 0.
    names = asked_for()
    own = f"{{kind}}-{{names.index(name) if name in names else 0}}"
    return next_of(own if (state / (own + ".json")).exists() else kind, default)


def delete_job(name):
    # Deleting a job takes a while; while the test holds deletions, the job still exists.
    deadline = time.monotonic() + 20
    while (state / "hold-job-deletion").exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    (jobs / name).unlink(missing_ok=True)


def tags():
    return json.loads(registry.read_text()) if registry.exists() else {{}}


def package(reference):
    return reference.split("@", 1)[0] if "@" in reference else reference.rsplit(":", 1)[0]


if (state / "gcloud-fails").exists() and (state / "gcloud-fails").read_text(encoding="utf-8") in argv:
    fail()
flaky = state / "gcloud-fails-times.json"
if flaky.exists():
    with locked(flaky):
        if flaky.exists():
            plan = json.loads(flaky.read_text(encoding="utf-8"))
            if plan["times"] > 0 and plan["match"] in argv:
                plan["times"] -= 1
                write_atomic(flaky, json.dumps(plan))
                fail()


# Like the real gcloud, report progress on standard error even with --quiet.
sys.stderr.write(PROGRESS)

def simulate_submitted_command(cmd, *, project, log_name_base, chunk_lines):
    import subprocess
    proc = subprocess.run(cmd, capture_output=True, text=True)
    stdout_lines = proc.stdout[:-1].split("\\n") if proc.stdout.endswith("\\n") else (proc.stdout.split("\\n") if proc.stdout else [])
    stderr_lines = proc.stderr[:-1].split("\\n") if proc.stderr.endswith("\\n") else (proc.stderr.split("\\n") if proc.stderr else [])
    chunks = []
    # Split stdout and stderr separately into multi-line upload chunks, then deliver later
    # chunks before earlier ones with identical timestamps and rising receiveTimestamps.
    for stream_name, lines in (("stdout", stdout_lines), ("stderr", stderr_lines)):
        for start in range(0, len(lines), chunk_lines):
            payload = "\\n".join(lines[start : start + chunk_lines]) + "\\n"
            chunks.append((stream_name, payload))
    batches = []
    seen = []
    for index, (stream_name, payload) in enumerate(reversed(chunks)):
        log_name = (
            f"projects/{{project}}/logs/run.googleapis.com%2F{{stream_name}}"
            if log_name_base == "run"
            else f"projects/{{project}}/logs/batch_task_logs"
        )
        minute, second = divmod(10 + index, 60)
        seen.append(
            {{
                "insertId": f"chunk-{{index}}",
                "timestamp": "2026-11-11T00:00:05Z",
                "receiveTimestamp": f"2026-11-11T00:{{minute:02d}}:{{second:02d}}Z",
                "logName": log_name,
                "textPayload": payload,
            }}
        )
        batches.append(list(seen))
    batches.append([])
    logs_path = state / "logs.json"
    with locked(logs_path):
        write_atomic(logs_path, json.dumps(batches))
    return proc.returncode, len(chunks)


def answer_slowly():
    # The provider takes this many seconds to answer a check of a job's state.
    delay = state / "describe-delay"
    if delay.exists():
        time.sleep(float(delay.read_text()))


verb = argv[:3]
if argv[:2] == ["auth", "print-access-token"]:
    print("fake-access-token")
elif argv[:2] == ["logging", "read"]:
    if (state / "hold-logging-read").exists():
        (state / "logging-read-held").touch()
        deadline = time.monotonic() + 20
        while (state / "hold-logging-read").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
    import re
    from datetime import datetime, timezone
    query = argv[2] if len(argv) > 2 else ""
    rules_path = state / "logging-failures.json"
    if rules_path.exists():
        with locked(rules_path):
            if rules_path.exists():
                rules = json.loads(rules_path.read_text(encoding="utf-8"))
                for rule in rules:
                    if rule["times"] > 0:
                        kind = rule.get("kind", "any")
                        is_prep = 'labels."agcoord-preparation"' in query or 'jsonPayload.agcoord_preparation:*' in query
                        is_mem = 'jsonPayload.agcoord_memory:*' in query
                        is_output = not is_prep and not is_mem
                        matches = (
                            kind == "any"
                            or (kind == "output" and is_output)
                            or (kind == "preparation" and is_prep)
                            or (kind == "memory" and is_mem)
                        )
                        if matches and rule.get("contains", "") in query:
                            rule["times"] -= 1
                            write_atomic(rules_path, json.dumps(rules))
                            refuse(rule.get("error", "fake logging read failure"))
    if 'labels."agcoord-preparation"' in query or 'jsonPayload.agcoord_preparation:*' in query:
        doc = json.loads((state / "job.json").read_text())
        token = doc["taskGroups"][0]["taskSpec"]["runnables"][-1]["labels"]["agcoord-reading"]
        # A test may give one Batch job preparation evidence of its own, by its place.
        of_job = re.search(r'labels\\.job_uid="job-uid-(\\d+)"', query)
        own = f"preparations-{{int(of_job.group(1)) - 1}}" if of_job else "preparations"
        result = next_of(
            own if (state / (own + ".json")).exists() else "preparations",
            [{{"attempt": token, "prepared": True}}],
        )
        print(json.dumps([] if result is None else [{{"labels": {{"agcoord-preparation": token}}, "jsonPayload": {{"agcoord_preparation": result}}}}]))
        raise SystemExit(0)
    if 'jsonPayload.agcoord_memory:*' in query:
        doc = json.loads((state / "job.json").read_text())
        final = doc["taskGroups"][0]["taskSpec"]["runnables"][-1]
        result = next_of("memory-readings", [None])
        print(json.dumps([] if result is None else [{{"labels": final["labels"], "jsonPayload": {{"agcoord_memory": result}}}}]))
        raise SystemExit(0)

    def stamp_key(raw):
        match = re.fullmatch(
            r"(\\d{{4}}-\\d{{2}}-\\d{{2}}T\\d{{2}}:\\d{{2}}:\\d{{2}})(?:\\.(\\d+))?(Z|[+-]\\d{{2}}:\\d{{2}})",
            raw,
        )
        if not match:
            return (0, 0)
        whole, fraction, zone = match.groups()
        offset = "+00:00" if zone == "Z" else zone
        dt = datetime.fromisoformat(whole + offset).astimezone(timezone.utc)
        nanos = int((fraction or "").ljust(9, "0")[:9])
        return (int(dt.timestamp()), nanos)

    min_ts = re.search(r'\\btimestamp>="([^"]+)"', query)
    gt_ts = re.search(r'\\btimestamp>"([^"]+)"', query)
    eq_ts = re.search(r'\\btimestamp="([^"]+)"', query)
    min_rx = re.search(r'\\breceiveTimestamp>="([^"]+)"', query)
    # A test may give one Batch job output of its own, by its place among the jobs asked for.
    of_job = re.search(r'labels\\.job_uid="job-uid-(\\d+)"', query)
    own = f"logs-{{int(of_job.group(1)) - 1}}" if of_job else "logs"
    selected = []
    # A command prints a line unless a test says otherwise: an executor waits for the output
    # of a command that finished without any.
    printed = {{
        "insertId": "fake-command-line",
        "timestamp": "2026-11-11T00:00:09Z",
        "logName": "projects/example-project/logs/run.googleapis.com%2Fstdout",
        "textPayload": "fake command output",
    }}
    for item in next_of(own if (state / (own + ".json")).exists() else "logs", [[printed]]):
        if min_ts and "timestamp" in item and stamp_key(item["timestamp"]) < stamp_key(min_ts.group(1)):
            continue
        if gt_ts and "timestamp" in item and stamp_key(item["timestamp"]) <= stamp_key(gt_ts.group(1)):
            continue
        if eq_ts and "timestamp" in item and stamp_key(item["timestamp"]) != stamp_key(eq_ts.group(1)):
            continue
        if min_rx and "receiveTimestamp" in item and stamp_key(item["receiveTimestamp"]) < stamp_key(min_rx.group(1)):
            continue
        selected.append(item)
    if "--order=asc" in argv:
        selected.sort(key=lambda item: stamp_key(item.get("timestamp", "")))
    limit_arg = next((word for word in argv if word.startswith("--limit=")), None)
    if limit_arg is not None:
        selected = selected[: int(limit_arg.split("=", 1)[1])]
    print(json.dumps(selected))

# --- IAM: a service account key, written where the real gcloud would write it
elif argv[:4] == ["iam", "service-accounts", "keys", "create"]:
    account = next(word.split("=", 1)[1] for word in argv if word.startswith("--iam-account="))
    key_id = next_of("key-ids", ["0123456789abcdef0123456789abcdef01234567"])
    mask = os.umask(0)
    os.umask(mask)
    write_atomic(state / "keys-create-umask", oct(mask))
    with open(argv[4], "w", encoding="utf-8") as key:
        json.dump(
            {{
                "type": "service_account",
                "project_id": "example-project",
                "private_key_id": key_id,
                "private_key": PRIVATE_KEY,
                "client_email": account,
            }},
            key,
        )
    sys.stderr.write(
        f"created key [{{key_id}}] of type [json] as [{{argv[4]}}] for [{{account}}]\\n"
    )

# --- Artifact Registry: deleting an image by tag deletes it only with its only tag, unless
# --delete-tags also takes every other tag of that image, as the real gcloud documents.
elif argv[:4] == ["artifacts", "docker", "images", "delete"]:
    with locked(registry):
        current = tags()
        reference = argv[4]
        digest = reference.split("@", 1)[1] if "@" in reference else current.get(reference)
        if digest is None:
            refuse(f"NOT_FOUND: image {{reference}} does not exist")
        holders = [
            tag for tag, value in current.items()
            if value == digest and package(tag) == package(reference)
        ]
        if "--delete-tags" not in argv and set(holders) - {{reference}}:
            refuse(f"FAILED_PRECONDITION: image {{reference}} has other tags")
        for tag in holders:
            del current[tag]
        write_atomic(registry, json.dumps(current))
elif argv[:4] == ["artifacts", "docker", "tags", "delete"]:
    with locked(registry):
        current = tags()
        if argv[4] not in current:
            refuse(f"NOT_FOUND: tag {{argv[4]}} does not exist")
        del current[argv[4]]
        write_atomic(registry, json.dumps(current))

# --- Batch
elif verb == ["batch", "jobs", "submit"]:
    ask_for_job(argv[3])
    if (jobs / argv[3]).exists():
        refuse(f"ALREADY_EXISTS: Job {{argv[3]}} already exists")
    refusal = next_of("submit-refusals", [None])
    if refusal:
        refuse(refusal)
    (jobs / argv[3]).touch()
    write_atomic(state / "job.json", stdin)
    if (state / "simulate-chunked-logs.json").exists():
        cfg = json.loads((state / "simulate-chunked-logs.json").read_text(encoding="utf-8"))
        job_doc = json.loads(stdin)
        container = next(r["container"] for r in job_doc["taskGroups"][0]["taskSpec"]["runnables"] if "container" in r)
        cmd = [container["entrypoint"], *container["commands"]]
        rc, chunk_count = simulate_submitted_command(
            cmd,
            project=cfg["project"],
            log_name_base="batch",
            chunk_lines=cfg["chunk_lines"],
        )
        write_atomic(state / "exit-code", str(rc))
        states_path = state / "states.json"
        with locked(states_path):
            write_atomic(
                states_path,
                json.dumps(["RUNNING"] * max(2, chunk_count) + ["SUCCEEDED" if rc == 0 else "FAILED"]),
            )
    # Each job the provider creates has an identity of its own.
    uid = f"job-uid-{{len(asked_for())}}"
    print(json.dumps({{"uid": uid, "createTime": "2026-11-11T00:00:00Z"}}))
elif verb == ["batch", "jobs", "describe"]:
    answer_slowly()
    name = argv[3].rsplit("/", 1)[-1]
    if (state / "cancelled" / name).exists():
        # Cancelling takes a while, and the cancelled job stays until it is deleted.
        answers = ["CANCELLATION_IN_PROGRESS", "CANCELLED"]
        status = {{"state": next_for_job("cancelled-states", name, answers)}}
    else:
        status = {{"state": next_for_job("states", name, ["QUEUED", "RUNNING", "SUCCEEDED"])}}
    events = next_for_job("events", name, [[]])
    if events:
        status["statusEvents"] = [
            {{"type": "STATUS_CHANGED", "description": description}} for description in events
        ]
    # What else a test says the job's status holds, such as its run duration.
    status.update(next_for_job("job-status", name, [{{}}]))
    print(json.dumps({{"status": status}}))
elif verb == ["batch", "jobs", "cancel"]:
    name = argv[3].rsplit("/", 1)[-1]
    if not (jobs / name).exists():
        refuse(f"NOT_FOUND: Job {{name}} does not exist")
    (state / "cancelled").mkdir(exist_ok=True)
    (state / "cancelled" / name).touch()
elif verb == ["batch", "tasks", "describe"]:
    name = argv[3].split("/jobs/", 1)[1].split("/", 1)[0]
    task_error = next_for_job("task-error", name, [None])
    if task_error is not None:
        sys.stderr.write(task_error.replace("{{task}}", argv[3]) + "\\n")
        raise SystemExit(1)
    raw_task_stdout = next_for_job("task-raw-stdout", name, [None])
    if raw_task_stdout is not None:
        sys.stdout.write(raw_task_stdout)
        raise SystemExit(0)
    events = [{{"type": "STATUS_CHANGED"}}]
    if (state / "exit-code").exists():
        code = int((state / "exit-code").read_text())
        events.append({{"taskExecution": {{"exitCode": code}}}})
    status = {{"statusEvents": events}}
    # What a test says the task's status is instead.
    status.update(next_for_job("task-status", name, [{{}}]))
    # What a test says the whole answer is instead, when it is not a task with a status.
    answer = next_for_job("task-answer", name, [{{"status": status}}])
    print(json.dumps(answer))
elif verb == ["batch", "jobs", "delete"]:
    delete_job(argv[3].rsplit("/", 1)[-1])

# --- Cloud Run jobs
elif verb == ["run", "jobs", "replace"]:
    # The definition is a file that exists only while this command runs.
    definition = Path(argv[3]).read_text(encoding="utf-8")
    write_atomic(state / "job.json", definition)
    write_atomic(state / "job-file", argv[3])
    # Replacing creates the job, or changes the one that has its name.
    name = json.loads(definition)["metadata"]["name"]
    ask_for_job(name)
    (jobs / name).touch()
elif verb == ["run", "jobs", "delete"]:
    # Deleting a job deletes its executions.
    delete_job(argv[3])
elif verb == ["run", "jobs", "describe"]:
    job = json.loads((state / "job.json").read_text())
    task = job["spec"]["template"]["spec"]["template"]["spec"]
    if (state / "server-max-retries").exists():
        # A server that ignored the request and applied its own default.
        task["maxRetries"] = int((state / "server-max-retries").read_text())
    elif task.get("maxRetries") == 0:
        # Zero is a default value, and JSON responses leave default values out.
        del task["maxRetries"]
    print(json.dumps(job))
elif verb == ["run", "jobs", "execute"]:
    if (state / "simulate-chunked-logs.json").exists():
        cfg = json.loads((state / "simulate-chunked-logs.json").read_text())
        job_doc = json.loads((state / "job.json").read_text())
        container = job_doc["spec"]["template"]["spec"]["template"]["spec"]["containers"][0]
        cmd = [*container["command"], *container["args"]]
        rc, chunk_count = simulate_submitted_command(
            cmd,
            project=cfg["project"],
            log_name_base="run",
            chunk_lines=cfg["chunk_lines"],
        )
        write_atomic(state / "task-result.json", json.dumps({{"exitCode": rc}}))
        states_path = state / "states.json"
        with locked(states_path):
            write_atomic(
                states_path,
                json.dumps(["RUNNING"] * max(2, chunk_count) + ["SUCCEEDED" if rc == 0 else "FAILED"]),
            )
    metadata = {{"name": argv[3] + "-x7k2p", "creationTimestamp": "2026-11-11T00:00:00Z"}}
    print(json.dumps({{"metadata": metadata, "status": {{}}}}))
elif argv[:4] == ["run", "jobs", "executions", "describe"]:
    answer_slowly()
    if not (jobs / argv[4].rsplit("-", 1)[0]).exists():
        refuse(f"NOT_FOUND: execution {{argv[4]}} does not exist")
    name = next_of("states", ["PENDING", "RUNNING", "SUCCEEDED"])
    status = {{
        "PENDING": {{}},
        "RUNNING": {{"runningCount": 1, "conditions": [{{"type": "Completed", "status": "Unknown"}}]}},
        "SUCCEEDED": {{"succeededCount": 1, "conditions": [{{"type": "Completed", "status": "True"}}]}},
        "FAILED": {{
            "failedCount": 1,
            "conditions": [
                {{"type": "Started", "status": "True"}},
                {{"type": "Completed", "status": "False", "message": "Task failed."}},
            ],
        }},
        "CANCELLED": {{
            "cancelledCount": 1,
            "conditions": [{{"type": "Completed", "status": "False", "message": "Cancelled."}}],
        }},
    }}[name]
    print(json.dumps({{"metadata": {{"name": argv[4]}}, "status": status}}))
elif argv[:5] == ["run", "jobs", "executions", "tasks", "list"]:
    result = (
        json.loads((state / "task-result.json").read_text())
        if (state / "task-result.json").exists()
        else {{}}
    )
    print(json.dumps([{{"status": {{"lastAttemptResult": result}}}}]))
"""

FAKE_DOCKER = """\
#!{python}
from contextlib import contextmanager
import fcntl, json, os, re, sys, time
from pathlib import Path

state = Path(os.environ["FAKE_STATE"])
argv = sys.argv[1:]


@contextmanager
def locked(path):
    with open(path.with_name(f".{{path.name}}.lock"), "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def write_atomic(path, text):
    temporary = path.with_name(f"{{path.name}}.{{os.getpid()}}.tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def write_bytes_atomic(path, data):
    temporary = path.with_name(f"{{path.name}}.{{os.getpid()}}.tmp")
    temporary.write_bytes(data)
    temporary.replace(path)


def append_line(path, line):
    with locked(path):
        existing = path.read_text(encoding="utf-8") if path.exists() else ""
        write_atomic(path, f"{{existing}}{{line}}\\n")


record = {{"argv": argv, "config": os.environ.get("DOCKER_CONFIG")}}
if argv[0] == "login":
    record["token"] = sys.stdin.read()
    record["config_is_private_directory"] = (
        os.path.isdir(record["config"]) and oct(os.stat(record["config"]).st_mode)[-3:] == "700"
    )
append_line(state / "docker.log", json.dumps(record))


# The daemon's image store: each tag and the ID of the image it names.  Its build cache:
# entries oldest first, each with its size.  Several executors call the tool at once, so a
# change to either holds the daemon's lock.
class Daemon:
    def __enter__(self):
        self.lock = open(state / "daemon.lock", "a")
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        return self

    def __exit__(self, *exc):
        self.lock.close()

    def load(self, name, default):
        path = state / name
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default

    def store(self, name, value):
        write_atomic(state / name, json.dumps(value))


def built(tag, image):
    with Daemon() as daemon:
        images = daemon.load("images.json", {{}})
        if tag is not None:
            images[tag] = image
        daemon.store("images.json", images)
        cache = daemon.load("build-cache.json", [])
        size = int((state / "cache-entry-size").read_text()) if (state / "cache-entry-size").exists() else 1
        cache.append({{"id": image + "-" + str(len(cache)), "size": size}})
        daemon.store("build-cache.json", cache)


def fail(message):
    sys.stderr.write("Error response from daemon: " + message + "\\n")
    raise SystemExit(1)


if argv[0] == "login":
    # Docker answers every login into a plain configuration file with this warning.
    sys.stderr.write(
        "\\nWARNING! Your credentials are stored unencrypted in '"
        + record["config"] + "/config.json'.\\n"
        "Configure a credential helper to remove this warning.\\n\\n"
    )
    if (state / "login-fails").exists():
        sys.stderr.write("Error response from daemon: login denied for this account\\n")
        raise SystemExit(1)
if argv[0] == "build" and argv[-1] == "-":
    write_bytes_atomic(state / "context.tar", sys.stdin.buffer.read())
    built(argv[argv.index("-t") + 1], "cd" * 32)
    print("sha256:" + "cd" * 32)
elif argv[0] == "build":
    # The toolchain's ID follows its Dockerfile's content, which a test changes by naming it.
    toolchain = state / "toolchain-id"
    image = toolchain.read_text() if toolchain.exists() else "ab" * 32
    built(None, image)
    print("sha256:" + image)
elif argv[0] == "tag":
    with Daemon() as daemon:
        images = daemon.load("images.json", {{}})
        source = images.get(argv[1], argv[1] if re.fullmatch("[0-9a-f]{{64}}", argv[1]) else None)
        if source is None:
            fail("No such image: " + argv[1])
        images[argv[2]] = source
        daemon.store("images.json", images)
elif argv[:2] == ["image", "ls"]:
    with Daemon() as daemon:
        for tag in sorted(daemon.load("images.json", {{}})):
            print(tag)
elif argv[0] == "rmi":
    force = "-f" in argv[1:]
    failed = False
    with Daemon() as daemon:
        images = daemon.load("images.json", {{}})
        refused = daemon.load("rmi-fails.json", [])
        # The images that containers use, by ID.
        used = daemon.load("containers.json", [])
        for tag in [word for word in argv[1:] if not word.startswith("-")]:
            if any(tag.startswith(prefix) for prefix in refused):
                sys.stderr.write("Error response from daemon: cannot remove " + tag + "\\n")
                failed = True
            elif tag not in images:
                sys.stderr.write("Error response from daemon: No such image: " + tag + "\\n")
                failed = True
            elif (
                not force
                and images[tag] in used
                and [other for other, image in images.items() if image == images[tag]] == [tag]
            ):
                sys.stderr.write(
                    "Error response from daemon: conflict: unable to remove repository "
                    "reference \\"" + tag + "\\" (must force) - container 0123456789ab is "
                    "using its referenced image " + images[tag][:12] + "\\n"
                )
                failed = True
            else:
                del images[tag]
        daemon.store("images.json", images)
    raise SystemExit(1 if failed else 0)
elif argv[:2] == ["builder", "prune"]:
    if (state / "prune-fails").exists():
        fail("build cache prune failed")
    (limit,) = [int(word.split("=", 1)[1]) for word in argv if word.startswith("--max-used-space=")]
    with Daemon() as daemon:
        cache = daemon.load("build-cache.json", [])
        while cache and sum(entry["size"] for entry in cache) > limit:
            cache.pop(0)
        daemon.store("build-cache.json", cache)
elif argv[:2] == ["image", "inspect"]:
    repository = argv[-1].rsplit(":", 1)[0]
    print(json.dumps([repository + "@sha256:" + "12" * 32]))
elif argv[0] == "push":
    # A test holds this executor's push of its job image while the file it names exists.
    held = os.environ.get("FAKE_HOLD_JOB_PUSH")
    if held and "/run:" in argv[-1]:
        (state / "job-push-held").touch()
        deadline = time.monotonic() + 20
        while os.path.exists(held) and time.monotonic() < deadline:
            time.sleep(0.01)
    with Daemon() as daemon:
        if argv[-1] not in daemon.load("images.json", {{}}):
            fail("An image does not exist locally with the tag: " + argv[-1])
    # Identical sources build identical images, so every push is the image above, whatever
    # its tag, as one image held under several tags in the registry.
    registry = state / "registry.json"
    with locked(registry):
        tags = json.loads(registry.read_text(encoding="utf-8")) if registry.exists() else {{}}
        tags[argv[-1]] = "sha256:" + "12" * 32
        write_atomic(registry, json.dumps(tags))
"""

PROJECT = "example-project"
REGION = "us-central1"
REGISTRY = f"{REGION}-docker.pkg.dev/{PROJECT}/agcoord-overflow"
RUNNER = f"runner@{PROJECT}.iam.gserviceaccount.com"
RUN_ID = "check-0123456789ab"
#: The name of one executor's attempt at the run: the run ID and a token of its own.
ATTEMPT = re.compile(rf"{RUN_ID}-[0-9a-f]{{8}}")
JOB_IMAGE_DIGEST = f"{REGISTRY}/run@sha256:" + "12" * 32
TOOLCHAIN_IMAGE = f"{REGISTRY}/toolchain:" + ("ab" * 32)[:24]
MEMORY = 3 * 1024**3
#: The private key material of every key the fake ``gcloud`` creates.  No output may show it.
PRIVATE_KEY = (
    "-----BEGIN PRIVATE KEY-----\nFAKEPRIVATEKEYMATERIALNEVERPRINTED\n-----END PRIVATE KEY-----\n"
)
#: What the real gcloud prints on standard error while it works, even with --quiet.
GCLOUD_PROGRESS = (
    "Creating Cloud Run job [agcoord-run]... Done.\n"
    "To execute this job, use: gcloud run jobs execute agcoord-run\n"
    "View details: https://console.cloud.google.com/run/jobs?project=123456789012\n"
)
ADMISSION_ONLY = {
    "backend": None,
    "kind": "generic",
    "mode": "admission-only",
    "unit": "admission-unit",
}
CONTRACT = {
    "jobs": ADMISSION_ONLY,
    "cpu": {"backend": "cgroup-v2", "kind": "cpu", "mode": "required", "unit": "logical-cpu"},
    "memory": {"backend": "cgroup-v2", "kind": "memory", "mode": "required", "unit": "bytes"},
}
RESOURCES = {"jobs": 1, "cpu": 4, "memory": MEMORY}


#: How the broker ends a worker it stops: it signals the worker's process group with SIGTERM on
#: every pass of its loop, and with SIGKILL once this long has passed since the first signal.
BROKER_STOP_PASS_SECONDS = 0.025
BROKER_STOP_GRACE_SECONDS = 2.0


@dataclass(frozen=True)
class Stop:
    """How an executor ended when the broker stopped it."""

    returncode: int
    #: Seconds from the broker's first signal until the executor itself ended.
    seconds: float
    #: Whether the broker's SIGKILL reached the executor while it was still running.
    killed: bool


def entry(identity: str, text: str, log: str = "batch_task_logs") -> dict[str, str]:
    """Return one Cloud Logging entry whose time follows from the last digit of its ID."""
    return {
        "insertId": identity,
        "timestamp": f"2026-11-11T00:00:0{identity[-1]}Z",
        "logName": f"projects/{PROJECT}/logs/{log}",
        "textPayload": text,
    }


class Cloud:
    """One executor's view of the fake cloud, with a repository that opted in to overflow."""

    def __init__(self, tmp_path: Path, executor: str) -> None:
        self.executor = executor
        self.state = tmp_path / "state"
        self.state.mkdir()
        self.bin = tmp_path / "bin"
        self.bin.mkdir()
        # The state directory the broker gives its executors, owned by the test.
        self.broker_state = tmp_path / "broker-state"
        self.broker_state.mkdir(mode=0o700)
        for name, body in (("gcloud", FAKE_GCLOUD), ("docker", FAKE_DOCKER)):
            path = self.bin / name
            path.write_text(
                body.format(
                    python=sys.executable, progress=GCLOUD_PROGRESS, private_key=PRIVATE_KEY
                ),
                encoding="utf-8",
            )
            path.chmod(0o755)
        self.repository = tmp_path / "repository"
        self.repository.mkdir()
        self._git("init", "-q", "-b", "main")
        self._git("config", "user.name", "AGCoord test")
        self._git("config", "user.email", "agcoord@example.invalid")
        (self.repository / ".agcoord").mkdir()
        (self.repository / ".agcoord" / "Dockerfile").write_text("FROM scratch\n")
        (self.repository / ".agcoord" / "overflow.json").write_text(
            json.dumps({"dockerfile": ".agcoord/Dockerfile"})
        )
        (self.repository / ".gitignore").write_text("secret.env\n")
        (self.repository / "tracked.txt").write_text("tracked\n")
        self._git("add", ".")
        self._git("commit", "-q", "-m", "initial")
        (self.repository / "secret.env").write_text("TOKEN=never-leaves\n")

    def _git(self, *arguments: str) -> None:
        subprocess.run(["git", "-C", str(self.repository), *arguments], check=True)

    @contextmanager
    def _daemon_lock(self) -> Iterator[None]:
        with open(self.state / "daemon.lock", "a", encoding="utf-8") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def answer(self, name: str, answers: list[object]) -> None:
        """Make the fake ``gcloud`` give these answers in turn; the last one repeats."""
        path = self.state / f"{name}.json"
        with _locked(path):
            _write_text_atomic(path, json.dumps(answers))

    def answer_for_job(
        self,
        index: int,
        *,
        states: list[str],
        events: list[list[str]] = (),
        logs: list[list[dict[str, str]]] = (),
        cancelled: list[str] = (),
        status: dict[str, object] | None = None,
        task: dict[str, object] | None = None,
        task_answers: list[object] = (),
        task_errors: list[str | None] = (),
        task_raw_stdout: list[str | None] = (),
        preparations: list[object] = (),
    ) -> None:
        """Answer for one Batch job alone: the ``index``-th the executor asks for, from 0.

        ``states`` are its states in turn, ``events`` the descriptions of its status events
        at each check of its state, and ``logs`` what each read of its output returns; the
        last answer of each repeats.  A job without answers of its own shares the ones
        given to :meth:`answer`.

        ``cancelled`` are its states in turn once it is asked to be cancelled (by default
        it is cancelled after one check that shows the cancellation in progress).
        ``status`` adds fields to the job's status and ``task`` to its task's, which is how
        a test gives a job the history of one that started.  ``task_answers`` are what
        each read of its task returns instead of a task, as they are.  ``task_errors`` are
        stderr messages for failing task reads (``{task}`` expands to the task path), and
        ``task_raw_stdout`` returns raw stdout for task reads.  ``preparations`` is the
        preparation evidence each read of it returns, ``None`` for none.
        """
        self.answer(f"states-{index}", states)
        if events:
            self.answer(f"events-{index}", list(events))
        if logs:
            self.answer(f"logs-{index}", list(logs))
        if cancelled:
            self.answer(f"cancelled-states-{index}", list(cancelled))
        if status is not None:
            self.answer(f"job-status-{index}", [status])
        if task is not None:
            self.answer(f"task-status-{index}", [task])
        if task_answers:
            self.answer(f"task-answer-{index}", list(task_answers))
        if task_errors:
            self.answer(f"task-error-{index}", list(task_errors))
        if task_raw_stdout:
            self.answer(f"task-raw-stdout-{index}", list(task_raw_stdout))
        if preparations:
            self.answer(f"preparations-{index}", list(preparations))

    def refuse_submissions(self, *refusals: str | None) -> None:
        """Refuse Batch submissions in turn with these messages; ``None`` accepts one.

        The last answer repeats, so end with ``None`` to accept the submissions after.
        """
        self.answer("submit-refusals", list(refusals))

    def simulate_chunked_logs(self, *, chunk_lines: int = 10) -> None:
        """Run the submitted container command and deliver its logs in out-of-order chunks."""
        _write_text_atomic(
            self.state / "simulate-chunked-logs.json",
            json.dumps({"project": PROJECT, "chunk_lines": chunk_lines}),
        )

    def fail_times(self, match: str, times: int) -> None:
        """Make the next ``times`` ``gcloud`` calls that contain ``match`` fail."""
        path = self.state / "gcloud-fails-times.json"
        with _locked(path):
            _write_text_atomic(path, json.dumps({"match": match, "times": times}))

    def fail_logging_reads(
        self,
        *,
        kind: str = "output",
        times: int = 1000,
        contains: str = "",
        error: str = "fake logging read failure",
    ) -> None:
        """Make matching ``gcloud logging read`` calls fail ``times`` times."""
        path = self.state / "logging-failures.json"
        with _locked(path):
            rules = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
            rules.append({"kind": kind, "times": times, "contains": contains, "error": error})
            _write_text_atomic(path, json.dumps(rules))

    def stop_signal_leaves_waits_uninterrupted(self) -> None:
        """From the ``submitted`` report on, let a SIGTERM leave the executor's waits running.

        That is the state of a stop signal that arrived just before the executor began a
        wait, made certain instead of left to timing; the stage stand-in describes how.
        """
        self.state.joinpath("stop-signal-off-main-thread").touch()

    def deliver_stop_in_subprocess_finalizer(self) -> None:
        """From ``submitted`` on, deliver SIGTERM inside ``subprocess.Popen.__del__``."""
        self.state.joinpath("stop-signal-in-finalizer").touch()

    def hold_logging_reads(self) -> None:
        """Keep every later ``gcloud logging read`` call running until released."""
        self.state.joinpath("hold-logging-read").touch()

    def release_logging_reads(self) -> None:
        """Let held ``gcloud logging read`` calls finish."""
        self.state.joinpath("hold-logging-read").unlink(missing_ok=True)

    def wait_until_logging_read_held(self, process: subprocess.Popen[str]) -> None:
        """Return once the executor is blocked inside a held ``gcloud logging read`` call."""
        held = self.state / "logging-read-held"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert process.poll() is None, process.communicate()
            if held.exists():
                return
            time.sleep(0.01)
        pytest.fail("the executor never reached a held gcloud logging read")

    def hold_job_deletions(self) -> None:
        """Keep every later deletion of a job in progress, with the job still there.

        Deleting a Batch job can take minutes, and the provider keeps the job, and its name,
        until it is done.  The deletion goes on, for at most 20 seconds, until
        :meth:`release_job_deletions`.
        """
        self.state.joinpath("hold-job-deletion").touch()

    def release_job_deletions(self) -> None:
        """Let held deletions of jobs finish."""
        self.state.joinpath("hold-job-deletion").unlink(missing_ok=True)

    def jobs(self) -> set[str]:
        """Return the names of the jobs that exist."""
        jobs = self.state / "jobs"
        return {path.name for path in jobs.iterdir()} if jobs.exists() else set()

    def job_tags(self) -> set[str]:
        """Return the job image tags the registry holds."""
        registry = self.state / "registry.json"
        tags = json.loads(registry.read_text()) if registry.exists() else {}
        return {tag for tag in tags if tag.startswith(f"{REGISTRY}/run:")}

    def job_images(self) -> list[str]:
        """Return the job image each attempt pushed, in order."""
        return [
            record["argv"][-1]
            for record in self.docker()
            if record["argv"][0] == "push" and record["argv"][-1].startswith(f"{REGISTRY}/run:")
        ]

    def job_image(self) -> str:
        """Return the job image of the one attempt a test ran."""
        (image,) = self.job_images()
        return image

    def job_names(self) -> list[str]:
        """Return the name of the job each attempt asked the provider for, in order."""
        names = self.state / "job-names.log"
        return names.read_text().splitlines() if names.exists() else []

    def job_name(self) -> str:
        """Return the job name of the one attempt a test ran."""
        (name,) = self.job_names()
        return name

    def wait_for_cleanup(self, image: str) -> None:
        """Return once the cleanup of the attempt that pushed ``image`` has finished.

        Taking the attempt's tag out of the registry is its last step.
        """
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            deleted = self.called("artifacts", "docker", "images", "delete", image)
            if deleted and image not in self.job_tags():
                return
            time.sleep(0.02)
        pytest.fail(f"the cleanup of {image} never finished")

    def local_images(self) -> set[str]:
        """Return the tags of the images this machine's container tool holds."""
        images = self.state / "images.json"
        return set(json.loads(images.read_text())) if images.exists() else set()

    def build_cache(self) -> list[dict[str, object]]:
        """Return the entries of this machine's build cache, oldest first."""
        cache = self.state / "build-cache.json"
        return json.loads(cache.read_text()) if cache.exists() else []

    def fill_build_cache(self, sizes: list[int]) -> None:
        """Put entries of these sizes in the build cache, oldest first."""
        with self._daemon_lock():
            _write_text_atomic(
                self.state / "build-cache.json",
                json.dumps(
                    [{"id": f"earlier-{index}", "size": size} for index, size in enumerate(sizes)]
                ),
            )

    def fail_build_cache_trims(self) -> None:
        """Make every later trim of the build cache fail."""
        self.state.joinpath("prune-fails").touch()

    def change_toolchain(self, image_id: str) -> None:
        """Make the next toolchain builds produce the image with this 64-digit ID."""
        _write_text_atomic(self.state / "toolchain-id", image_id)

    def refuse_removal(self, *prefixes: str) -> None:
        """Make the container tool fail to remove tags that start with one of ``prefixes``.

        The failures go on until :meth:`allow_removal`.
        """
        with self._daemon_lock():
            _write_text_atomic(self.state / "rmi-fails.json", json.dumps(list(prefixes)))

    def allow_removal(self) -> None:
        with self._daemon_lock():
            self.state.joinpath("rmi-fails.json").unlink(missing_ok=True)

    def run_container_from(self, tag: str) -> None:
        """Start a container from the image ``tag`` names, which it keeps in use."""
        with self._daemon_lock():
            images = json.loads(self.state.joinpath("images.json").read_text(encoding="utf-8"))
            _write_text_atomic(self.state / "containers.json", json.dumps([images[tag]]))

    def remove_containers(self) -> None:
        with self._daemon_lock():
            self.state.joinpath("containers.json").unlink(missing_ok=True)

    def provider_answers_state_checks_after(self, seconds: float) -> None:
        """Make every later check of the job's state take this long to be answered."""
        _write_text_atomic(self.state / "describe-delay", str(seconds))

    def repeat_the_stop_before_it_is_ignored(self) -> None:
        """Make the broker's next stop signal arrive just as the executor accepts the first.

        The executor ignores stop signals as the first step of handling a stop.  The signal
        that arrives in the few instructions before that cannot be sent on purpose, so the
        stage stand-in sends it from the step itself, which is the same moment made certain.
        """
        self.state.joinpath("repeat-stop-before-ignoring").touch()

    def wait_until_waiting_between_polls(
        self, process: subprocess.Popen[str], *, submissions: int = 1
    ) -> None:
        """Return once the executor has reported its job submitted and sleeps until its next poll.

        After the ``submitted`` report, the executor's main thread does nothing that blocks
        until it waits for its next check of the job, so a main thread asleep after that
        report is in that wait.  ``submissions`` counts the ``submitted`` reports of every
        attempt of the run so far, this one's included.
        """
        stages = self.state / "stages.log"
        main_thread = Path(f"/proc/{process.pid}/task/{process.pid}/stat")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert process.poll() is None, process.communicate()
            submitted = (
                stages.exists() and stages.read_text().split().count("submitted") >= submissions
            )
            # The state follows the command name, which may itself contain parentheses.
            if submitted and main_thread.read_text().rsplit(")", 1)[1].split()[0] == "S":
                return
            time.sleep(0.01)
        pytest.fail("the executor never waited between polls after submitting its job")

    def environment(self, **overrides: str) -> dict[str, str]:
        environment = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "HOME": os.environ.get("HOME", "/"),
            # The executor subprocess must import the package under test, and reports its
            # stages to a stand-in that accepts them.
            "PYTHONPATH": os.pathsep.join(
                [
                    str(Path(__file__).resolve().parent / "stage_stand_in"),
                    str(Path(agcoord.__file__).resolve().parents[1]),
                ]
            ),
            "FAKE_STATE": str(self.state),
            "AGCOORD_STATE_DIR": str(self.broker_state),
            "AGCOORD_RUN_ID": RUN_ID,
            "AGCOORD_OVERFLOW_POOL": "cloud",
            "AGCOORD_OVERFLOW_MAX_RUNTIME": "900",
            "AGCOORD_OVERFLOW_MAX_START_WAIT": "600",
            "AGCOORD_OVERFLOW_RESOURCES": json.dumps(RESOURCES),
            "AGCOORD_OVERFLOW_CONTRACT": json.dumps(CONTRACT),
        }
        environment.update(overrides)
        if environment.get('AGCOORD_OVERFLOW_READING') or os.environ.get('AGCOORD_OVERFLOW_READING'):
            environment['AGCOORD_OVERFLOW_PREPARATION'] = str(self.state/'preparation')
        return environment

    def command(self, *command: str, options: tuple[str, ...] = ()) -> list[str]:
        return [
            sys.executable,
            "-m",
            "agcoord",
            self.executor,
            f"--project={PROJECT}",
            f"--region={REGION}",
            f"--registry={REGISTRY}",
            f"--service-account={RUNNER}",
            "--poll-interval=0.02",
            *options,
            "--",
            *command,
        ]

    def start(
        self,
        *command: str,
        options: tuple[str, ...] = (),
        leader: bool = False,
        **overrides: str,
    ) -> subprocess.Popen[str]:
        """Start the executor; ``leader`` makes it lead its own process group, as it does
        under the broker, so that :meth:`stop_as_the_broker_does` can signal the group."""
        return subprocess.Popen(
            self.command(*command, options=options),
            cwd=self.repository,
            env=self.environment(**overrides),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=leader,
        )

    def stop_as_the_broker_does(
        self,
        process: subprocess.Popen[str],
        *,
        grace: float = BROKER_STOP_GRACE_SECONDS,
    ) -> Stop:
        """Replay the broker's stop of an executor that leads its own process group.

        The group is signalled with SIGTERM every pass, and with SIGKILL from ``grace``
        seconds after the first signal, until nothing of the group is left.  The group's
        remaining members are then gone too, like the broker's drain of a finished worker.
        """
        group = process.pid
        first = time.monotonic()
        ended: float | None = None
        killed = False
        while True:
            elapsed = time.monotonic() - first
            if ended is None and process.poll() is not None:
                ended = elapsed
            try:
                if elapsed >= grace:
                    killed = killed or ended is None
                    os.killpg(group, signal.SIGKILL)
                else:
                    os.killpg(group, signal.SIGTERM)
            except ProcessLookupError:
                break
            time.sleep(BROKER_STOP_PASS_SECONDS)
        assert process.returncode is not None or process.poll() is not None
        return Stop(process.returncode, elapsed if ended is None else ended, killed)

    def reap(self, process: subprocess.Popen[str]) -> None:
        """End an executor and everything it started, whatever the test reached."""
        if process.poll() is None:
            process.kill()
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        process.communicate()

    def run(
        self,
        *command: str,
        options: tuple[str, ...] = (),
        **overrides: str,
    ) -> subprocess.CompletedProcess[str]:
        process = self.start(*command, options=options, **overrides)
        stdout, stderr = process.communicate(timeout=60)
        return subprocess.CompletedProcess(process.args, process.returncode, stdout, stderr)

    def run_in_process(
        self,
        monkeypatch: pytest.MonkeyPatch,
        module: object,
        *command: str,
        options: tuple[str, ...] = (),
    ) -> int:
        """Run the executor's ``main`` in this process, so a test can replace its parts.

        The environment, working directory, signal handlers, and signal wakeup file it
        changes are restored afterwards.
        """
        for name in ("AGCOORD_STATE_DIR", "AGCOORD_RUN_KIND"):
            monkeypatch.delenv(name, raising=False)
        for name, value in self.environment().items():
            monkeypatch.setenv(name, value)
        monkeypatch.chdir(self.repository)
        handlers = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGINT)}
        wakeup = signal.set_wakeup_fd(-1)
        signal.set_wakeup_fd(wakeup)
        try:
            return module.main(self.command(*command, options=options)[4:])
        finally:
            for number, handler in handlers.items():
                signal.signal(number, handler)
            signal.set_wakeup_fd(wakeup)

    def _log(self, name: str) -> list[dict[str, object]]:
        path = self.state / f"{name}.log"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines()]

    def gcloud(self) -> list[list[str]]:
        return [record["argv"] for record in self._log("gcloud")]

    def docker(self) -> list[dict[str, object]]:
        return self._log("docker")

    def job(self) -> dict[str, object]:
        """Return the job definition the executor sent, whichever service it was for."""
        return json.loads(self.state.joinpath("job.json").read_text())

    def batch_submissions(self) -> list[dict[str, object]]:
        """Return the definition of each Batch job the executor asked for, in order."""
        return [
            json.loads(record["stdin"])
            for record in self._log("gcloud")
            if record["argv"][:3] == ["batch", "jobs", "submit"]
        ]

    def called(self, *prefix: str) -> list[list[str]]:
        return [call for call in self.gcloud() if call[: len(prefix)] == list(prefix)]

    def wait_for_gcloud(self, *prefix: str) -> list[str]:
        """Return the first matching call, waiting for cleanup that runs detached."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            calls = self.called(*prefix)
            if calls:
                return calls[0]
            time.sleep(0.02)
        pytest.fail(f"gcloud was never asked to {' '.join(prefix)}")
