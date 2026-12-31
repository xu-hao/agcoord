"""Overflow executor that runs a placed job on a Google Cloud Batch machine.

Configure it as a pool's executor::

    "executor": ["agc", "overflow-gcp-batch",
                 "--project", "my-project", "--region", "us-central1",
                 "--registry", "us-central1-docker.pkg.dev/my-project/agcoord-overflow",
                 "--service-account", "agcoord-overflow-runner@my-project.iam.gserviceaccount.com"]

The broker starts it in the job's checkout as ``agc overflow-gcp-batch OPTIONS -- COMMAND``.
It builds the job's image here, pushes it to the project's own Artifact Registry
repository, and submits one Batch job whose machine exists only for this run.  It relays
the job's output from Cloud Logging and exits with the command's status.  The machine
pulls the image with its own Google Cloud identity; it never holds forge credentials.

``--machine-type`` and ``--machine-family`` name the machines to try, in the order given.
Batch itself takes one machine type per job, so the order is kept here: the image is pushed
once, and a job whose machine cannot be had is cancelled.  Only when the cancelled job's
whole history shows that its task never started is the next machine type asked for; a job
that started is never replaced, so the command runs once.

Everything Google Cloud does is asked for through the operator's ``gcloud`` login.  The
project, repository, and service account are what the Terraform module in
``packaging/terraform/gcp-overflow`` provisions.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import sys
import time
from typing import Sequence

from agcoord.overflow_gcp import (
    ACCOUNT_HELP,
    ACCOUNT_OPTION,
    CloudJobOutput,
    ExecutorLostContact,
    Gcloud,
    LIVE_LOG_MAX_PAGES,
    LIVE_LOG_READ_SECONDS,
    LOG_DRAIN_REQUEST_SECONDS,
    LOG_DRAIN_SECONDS,
    LOST_CONTACT_CHECKS,
    LogRelay,
    Registry,
    StageReports,
    drain_job_output,
    follow_job,
    provider_run_limit,
    publish_job_image,
    resource_name,
    stop_remote_job,
)
from agcoord.overflow_gcp_executor_key import (
    CREATE_EXECUTOR_KEY_COMMAND,
    create_executor_key_main,
)
from agcoord.overflow_gcp_key import (
    CREATE_COMMAND,
    CREDENTIALS_ENV,
    DEFAULT_KEY,
    KEY_OPTION,
    create_main,
    passed_environment,
)
from agcoord.overflow_gcp_machines import (
    MACHINE_FAMILIES,
    MIB,
    catalog_shapes,
    smallest_shape,
)
from agcoord.overflow_image import (
    BuildContextError,
    EXIT_BUILD_CONTEXT_FAILED,
    EXIT_NOT_STARTED,
    EXIT_NO_VERDICT,
    EXIT_RUNTIME_EXCEEDED,
    ExecutorError,
    HOST_PLACEMENT_SHAPE,
    Placement,
    PlacementRefused,
    Stopped,
    attempt_name,
    build_toolchain,
    command_line,
    container_command,
    container_environment,
    container_security_options,
    container_tool,
    ignore_stop_signals,
    load_repository_config,
    placement,
    report_stage,
    repository_root,
    run_detached,
    stop_on_signals,
)
from agcoord import overflow_memory
from agcoord.overflow_local_images import LocalImages, add_build_cache_option


#: Batch reports its own failures, as opposed to the command's, with exit codes from here.
BATCH_RESERVED = 50000
#: The reserved code for a task that ran past ``maxRunDuration``.
BATCH_RUNTIME_EXCEEDED = 50005
#: Budget for optional post-finish memory telemetry (always collected after output drain).
TELEMETRY_SECONDS = 5.0
#: Per-request timeout for reading Batch preparation evidence from Cloud Logging.
PREPARATION_REQUEST_SECONDS = 30.0
#: Bounded retry count when reading Batch preparation evidence after a failed job.
PREPARATION_ATTEMPTS = 3
#: Timeout for describing a Batch task's status events and exit codes.
TASK_DESCRIBE_SECONDS = 30.0
FINISHED = {"SUCCEEDED", "FAILED", "CANCELLED", "DELETION_IN_PROGRESS"}
#: The states in which a job waits for its machine.  Fallback gives up a job only from
#: these: a state Batch does not name confirms nothing.
WAITING = frozenset({"QUEUED", "SCHEDULED"})
#: The task states that say the task was executed.
EXECUTED = frozenset({"RUNNING", "SUCCEEDED", "FAILED"})
#: The task states that do not mean a VM was assigned or the task ran.
UNEXECUTED_TASK_STATES = frozenset({"PENDING", "UNEXECUTED"})
#: Final job states that are consistent with a job ending before its task was created.
UNCREATED_TASK_JOB_STATES = frozenset({"CANCELLED", "FAILED"})
#: Seconds a machine type that is not the last one to try may take to start a machine,
#: counted from its job's submission.  A judgement, not a measurement: it is meant to be
#: longer than a machine usually takes to start, so that machines about to start are kept.
DEFAULT_FALLBACK_WAIT = 180.0
#: Reads of a cancelled job's history before its start counts as unconfirmed.
HISTORY_READS = 3
#: A Compute Engine machine type name: predefined (``c3d-highcpu-8``) or custom.
MACHINE_TYPE = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)+")
#: What Compute Engine says when a zone has no machine of the type left to give.
_STOCKOUT = re.compile(r"ZONE_RESOURCE_POOL_EXHAUSTED|does not have enough resources", re.IGNORECASE)
#: The quota a status event names, as ``Quota 'C3_CPUS' exceeded`` or ``[Quota: C3_CPUS,``.
_QUOTA = re.compile(r"\bQuota:? '?([A-Z][A-Z0-9_]*)'?")
#: The CPU quotas that count one machine family: ``CPUS_PER_VM_FAMILY`` and the likes of
#: ``C3_CPUS``.  ``CPUS``, ``CPUS_ALL_REGIONS``, and ``IN_USE_ADDRESSES`` are no family's own.
_FAMILY_QUOTA = re.compile(r"CPUS_PER_VM_FAMILY|[A-Z][0-9]+[A-Z]?_CPUS")
#: A run duration of no time at all, as Batch writes it.
_NO_DURATION = re.compile(r"0+(?:\.0+)?s")
#: The state a status event names when the job or its task started.
_RUNNING = re.compile(r"\bRUNNING\b")
#: The state a status event names while the job is queued before scheduling.
_QUEUED = re.compile(r"\bQUEUED\b")
#: States in a job status event that show the job left ``QUEUED`` or had a task assigned.
_LEFT_QUEUED = re.compile(r"\b(?:SCHEDULED|RUNNING|SUCCEEDED|ASSIGNED)\b")
#: What ``gcloud batch tasks describe`` says when Batch never created the task.
_TASK_NOT_FOUND = re.compile(
    r"\bNOT_FOUND\b|Could not fetch resource:.*\bnot found\b|\bResource\b.*\bwas not found\b",
    re.IGNORECASE,
)
#: What a refused submission says when the machine type, not the job, is what was refused.
_MACHINE_REFUSED = re.compile(
    r"machine[ _]?type|quota(?! project)|RESOURCE_EXHAUSTED|ZONE_RESOURCE_POOL_EXHAUSTED"
    r"|does not have enough resources",
    re.IGNORECASE,
)
#: What a refused submission says when it is the caller that was refused, whatever the machine.
_CALLER_REFUSED = re.compile(r"PERMISSION_DENIED|UNAUTHENTICATED")


def _parse_task_count(value: object) -> int | None:
    """Return a non-negative task count from Batch JSON, or ``None`` if unreadable."""
    if value is None or value == "":
        return 0
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _is_task_not_found(error: ExecutorError) -> bool:
    """Say whether ``gcloud batch tasks describe`` failed because the task does not exist."""
    message = str(error)
    return (
        _CALLER_REFUSED.search(message) is None
        and _TASK_NOT_FOUND.search(message) is not None
    )


@dataclass(frozen=True)
class BatchOptions:
    region: str
    service_account: str | None
    machine_type: str | None
    spot: bool
    passed_environment: Sequence[str]
    poll_interval: float
    privileged: bool = False


def machine_label(machine_type: str | None) -> str:
    """Name one machine to try in a log line."""
    return machine_type or "Batch's own choice of machine type"


SHAPES_COMMAND = "shapes"
_SHAPES_BYTES = re.compile(r"(\d+)\s*(|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)", re.IGNORECASE)
_SHAPES_BYTES_SCALE = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3, "t": 1024**4}


def broker_placement_machine(placed: Placement) -> str | None:
    """Return the concrete Compute Engine machine type in ``placed.placement_shape``, if any.

    The broker sets ``AGCOORD_PLACEMENT_SHAPE=host`` on pools that omit ``shapes``; that
    synthesized pass-through name is not a Compute Engine machine type and is ignored here.
    Any other non-empty value must be a valid Compute Engine machine type name.
    """
    selected = placed.placement_shape
    if not selected or selected == HOST_PLACEMENT_SHAPE:
        return None
    if not MACHINE_TYPE.fullmatch(selected):
        raise PlacementRefused(
            f"AGCOORD_PLACEMENT_SHAPE {selected!r} is not a Compute Engine machine type name, "
            "such as c3d-standard-8"
        )
    return selected


def machine_candidates(
    specs: Sequence[tuple[str, str]],
    fallback_auto: bool,
    placed: Placement,
) -> list[str | None]:
    """Return the machine types to try for this job, in priority order.

    When the broker selected a discrete placement shape (``AGCOORD_PLACEMENT_SHAPE`` other
    than ``"host"``), that concrete machine type is tried first before any configured
    ``--machine-type`` or ``--machine-family`` fallbacks.

    ``specs`` holds ``("type", NAME)`` and ``("family", FAMILY)`` in the order they were
    given.  A family stands for its smallest machine type that holds the job's CPU and
    memory claims, and one with no machine type that large is left out.  A machine type
    named twice is tried once.  ``None`` leaves the choice to Batch: it is the only
    candidate when nothing was named (and no discrete shape was selected by the broker),
    and the last one with ``fallback_auto``.
    """
    broker_machine = broker_placement_machine(placed)
    if not specs and broker_machine is None:
        return [None]
    cpus = placed.machine_cpus()
    memory = placed.machine_memory()
    claim = f"{cpus or 1} CPUs and {-(-(memory or 0) // MIB)} MiB of memory"
    candidates: list[str | None] = []
    if broker_machine is not None:
        candidates.append(broker_machine)
    for kind, name in specs:
        if kind == "family":
            shape = smallest_shape(name, cpus, memory)
            if shape is None:
                _say(f"machine family {name} has no machine type with {claim}; leaving it out")
                continue
            name = shape.name
        if name not in candidates:
            candidates.append(name)
    if fallback_auto:
        candidates.append(None)
    if not candidates:
        raise PlacementRefused(
            f"no configured machine family has a machine type with {claim}, which this job claims"
        )
    return candidates


def machine_shortage(events: Sequence[str]) -> str | None:
    """Return why Batch cannot get this machine type now, when its status events say so.

    A zone with no machine of the type left and an exhausted quota of the machine's family
    are both particular to the machine type, so another one may start at once.  A quota that
    is no family's own, such as ``CPUS_ALL_REGIONS`` or ``IN_USE_ADDRESSES``, is not: the
    next machine type may meet it too, so it is left to the fallback wait.
    """
    for description in events:
        if _STOCKOUT.search(description):
            return "Batch reported a zone without that machine type available"
        for quota in _QUOTA.findall(description):
            if _FAMILY_QUOTA.fullmatch(quota):
                return f"its machine-family quota {quota} is exhausted"
    return None


def machine_refused(error: str) -> bool:
    """Say whether a refused submission names the machine type, its quota, or its capacity.

    A refused login or permission is the same for every machine type, so it never counts.
    """
    return _CALLER_REFUSED.search(error) is None and _MACHINE_REFUSED.search(error) is not None


class NextMachine(Exception):
    """The job of the machine type being tried is deleted without having started."""


def job_config(
    *,
    image: str,
    command: Sequence[str],
    placed: Placement,
    options: BatchOptions,
    log_token: str | None = None,
) -> dict[str, object]:
    """Return the Batch job that runs one command in one container on one machine."""
    wrapped_command = container_command(
        command, cpus=placed.machine_cpus(), log_token=log_token
    )
    container: dict[str, object] = {
        "imageUri": image,
        # The first word replaces the image's entrypoint and the rest are its arguments, so
        # the command runs exactly as submitted whatever the toolchain image declares.
        "entrypoint": wrapped_command[0],
        "commands": wrapped_command[1:],
    }
    container_options = list(container_security_options())
    if (options.privileged or placed.privileged) and "--privileged" not in container_options:
        container_options.append("--privileged")
    container_options.extend(placed.limits.run_options())
    if container_options:
        container["options"] = " ".join(container_options)
    runnable: dict[str, object] = {"container": container}
    variables = container_environment(os.environ, options.passed_environment, placed.limits)
    if variables:
        runnable["environment"] = {"variables": variables}

    compute: dict[str, int] = {}
    cpus = placed.machine_cpus()
    if cpus is not None:
        compute["cpuMilli"] = cpus * 1000
    memory = placed.machine_memory()
    if memory is not None:
        compute["memoryMib"] = -(-memory // MIB)

    task: dict[str, object] = {
        "runnables": [runnable],
        # The machine itself stops the task shortly after the pool's runtime, so a lost
        # broker or executor cannot leave it billing, while the broker, which counts from
        # the running report, still ends the job first.
        "maxRunDuration": f"{provider_run_limit(placed.max_start_wait, placed.max_runtime)}s",
        # A retry would run the command a second time without the broker knowing.
        "maxRetryCount": 0,
    }
    if overflow_memory.enabled() and placed.limits.memory is not None:
        attempt = os.environ["AGCOORD_OVERFLOW_ATTEMPT"]
        limit = placed.limits.memory
        container["options"] = str(container.get("options", "")) + f" --cgroup-parent={overflow_memory.unit(attempt)}"
        # The VM writes start evidence before the container runnable is eligible.
        # Failure of this *preparation step* never impersonates a command verdict.
        prepare = "( " + overflow_memory.batch_script("prepare", attempt, limit) + " ) >/dev/null; status=$?\n"
        for_ready = json.dumps({'logging.googleapis.com/labels': {'agcoord-preparation': attempt},
                               'agcoord_preparation': {'attempt': attempt, 'prepared': True}})
        for_refusal = json.dumps({'logging.googleapis.com/labels': {'agcoord-preparation': attempt},
                                 'agcoord_preparation': {'attempt': attempt, 'prepared': False}})
        prepare += ("if [ \"$status\" = 0 ]; then printf '%s\\n' " + shlex.quote(for_ready)
                    + "; else printf '%s\\n' " + shlex.quote(for_refusal) + '; fi\nexit "$status"')
        read = overflow_memory.batch_script("read", attempt, limit)
        remove = overflow_memory.batch_script("remove", attempt, limit)
        final = ("value=$(" + read + "); read_status=$?\n" + remove + " || true\n"
                 + "[ \"$read_status\" = 0 ] || exit 0\n"
                 + "printf '%s%s%s\\n' '{\"logging.googleapis.com/labels\":{\"agcoord-reading\":\""
                 + attempt + "\"},\"agcoord_memory\":' \"$value\" '}'")
        task["runnables"] = [{"script": {"text": prepare}}, runnable,
            {"alwaysRun": True, "labels": {"agcoord-reading": attempt}, "script": {"text": final}}]
    if compute:
        task["computeResource"] = compute

    policy: dict[str, object] = {
        "provisioningModel": "SPOT" if options.spot else "STANDARD",
    }
    if options.machine_type:
        policy["machineType"] = options.machine_type
    allocation: dict[str, object] = {
        "instances": [{"policy": policy}],
        "location": {"allowedLocations": [f"regions/{options.region}"]},
    }
    if options.service_account:
        allocation["serviceAccount"] = {"email": options.service_account}

    return {
        "taskGroups": [{"taskCount": 1, "taskSpec": task}],
        "allocationPolicy": allocation,
        "logsPolicy": {"destination": "CLOUD_LOGGING"},
        "labels": {"agcoord-run": resource_name("run", placed.run_id)},
    }


class BatchJob(CloudJobOutput):
    """One submitted Batch job: its state, its output, and its verdict."""

    def __init__(self, gcloud: Gcloud, region: str, name: str) -> None:
        super().__init__()
        self.gcloud = gcloud
        self.region = region
        self.name = name
        self.path = f"projects/{gcloud.project}/locations/{region}/jobs/{name}"
        self.uid = ""
        self.runtime_exceeded = False
        #: The job's status at the last check of its state, and what its status events said.
        self.status: dict[str, object] = {}
        self.events: list[str] = []
        self._observed_preparations: list[object] = []
        self._observed_memories: list[object] = []

    def _observe_entry(self, entry: dict[str, object]) -> None:
        """Capture structured preparation and memory entries already relayed from Cloud Logging."""
        attempt = os.environ.get("AGCOORD_OVERFLOW_ATTEMPT")
        if not attempt:
            return
        labels = entry.get("labels")
        payload = entry.get("jsonPayload")
        if not isinstance(labels, dict) or not isinstance(payload, dict):
            return
        if labels.get("agcoord-preparation") == attempt and "agcoord_preparation" in payload:
            self._observed_preparations.append(payload["agcoord_preparation"])
        if labels.get("agcoord-reading") == attempt and "agcoord_memory" in payload:
            self._observed_memories.append(payload["agcoord_memory"])

    def observed_preparation(self) -> bool | None:
        """Return preparation evidence already seen in relayed logs, or ``None`` if unseen."""
        if not self._observed_preparations:
            return None
        if len(self._observed_preparations) != 1:
            raise ExecutorError("ambiguous Batch preparation evidence")
        return overflow_memory.preparation(self._observed_preparations[0])

    def observed_memory_reading(self, limit: int) -> bool:
        """Write a memory reading already seen in relayed logs, returning whether one was seen."""
        if not self._observed_memories:
            return False
        if len(self._observed_memories) != 1:
            raise ExecutorError("duplicate Batch memory results")
        overflow_memory.write(self._observed_memories[0], limit)
        return True

    def submit(self, config: dict[str, object]) -> None:
        try:
            job = self.gcloud.json(
                "batch",
                "jobs",
                "submit",
                self.name,
                f"--location={self.region}",
                "--config=-",
                stdin=json.dumps(config),
            )
        except ExecutorError as exc:
            if "returned output that is not JSON" in str(exc):
                raise ExecutorLostContact(str(exc)) from exc
            raise
        if not isinstance(job, dict) or not job.get("uid"):
            raise ExecutorLostContact("Batch accepted the job without returning its identity")
        self.uid = str(job["uid"])
        self.output = LogRelay(
            self.gcloud,
            f'labels.job_uid="{self.uid}" AND log_id("batch_task_logs")',
            str(job.get("createTime") or ""),
            log_token=self.log_token,
            request_timeout=LIVE_LOG_READ_SECONDS,
            on_entry=self._observe_entry,
        )

    def state(self, *, timeout: float | None = None) -> str:
        job = self.gcloud.json("batch", "jobs", "describe", self.path, timeout=timeout)
        if not isinstance(job, dict):
            raise ExecutorError("Batch returned an invalid job")
        status = job.get("status")
        self.status = status if isinstance(status, dict) else {}
        self.events = [
            str(event["description"])
            for event in self.status.get("statusEvents") or []
            if isinstance(event, dict) and event.get("description")
        ]
        return str(self.status.get("state") or "STATE_UNSPECIFIED")

    def _task_events(
        self, *, complete: bool = False
    ) -> tuple[dict[str, object], list[dict[str, object]]]:
        """Return the status of the job's task and its status events.

        ``complete`` refuses an answer that is not a task with a status, for a reader
        that concludes something from what the status leaves out.
        """
        task = self.gcloud.json(
            "batch",
            "tasks",
            "describe",
            f"{self.path}/taskGroups/group0/tasks/0",
            timeout=TASK_DESCRIBE_SECONDS,
        )
        if complete and not (isinstance(task, dict) and isinstance(task.get("status"), dict)):
            raise ExecutorError("Batch returned a task without its status")
        status = (task.get("status") if isinstance(task, dict) else None) or {}
        events = status.get("statusEvents") if isinstance(status, dict) else None
        return (
            status if isinstance(status, dict) else {},
            [event for event in events or [] if isinstance(event, dict)],
        )

    def execution_codes(self) -> list[int]:
        """Return the exit code of each finished execution of the task."""
        return [
            event["taskExecution"]["exitCode"]
            for event in self._task_events()[1]
            if isinstance(event.get("taskExecution"), dict)
            and isinstance(event["taskExecution"].get("exitCode"), int)
        ]

    def _uncreated_task_blocker(self, job_state: str) -> str | None:
        """Return why ``self.status`` fails to prove the job never left ``QUEUED``, or ``None``.

        A "not found" response from ``gcloud batch tasks describe`` proves the task never
        started only when the job's own status independently proves it stayed in ``QUEUED``
        until it ended.  Missing or unreadable ``statusEvents``, a ``SCHEDULED``/``RUNNING``/
        ``SUCCEEDED``/``ASSIGNED`` event, allocated instances, or unexpected task-group
        counts all refuse the fallback so a command can never run twice.
        """
        if job_state not in UNCREATED_TASK_JOB_STATES:
            return f"the job state is {job_state}"
        raw_events = self.status.get("statusEvents")
        if not isinstance(raw_events, list) or not raw_events:
            return "the job status has no statusEvents"
        saw_queued = False
        for event in raw_events:
            if not isinstance(event, dict):
                return "the job status has an unreadable statusEvent"
            description = event.get("description")
            if not isinstance(description, str) or not description.strip():
                return "the job status has an unreadable statusEvent"
            if event.get("taskExecution") is not None:
                return "a status event of the job has a task execution"
            task_state = event.get("taskState")
            if task_state not in {None, "", "STATE_UNSPECIFIED", *UNEXECUTED_TASK_STATES}:
                return f"a status event of the job names task state {task_state}"
            left = _LEFT_QUEUED.search(description)
            if left is not None:
                return f"a status event of the job names {left.group(0)}"
            if _QUEUED.search(description):
                saw_queued = True
        if not saw_queued:
            return "the job status history does not show it stayed in QUEUED"
        groups = self.status.get("taskGroups")
        if groups is not None:
            if not isinstance(groups, dict):
                return "the job status has unreadable taskGroups"
            for group in groups.values():
                if not isinstance(group, dict):
                    return "the job status has an unreadable taskGroup"
                if group.get("instances"):
                    return "the job status lists allocated instances"
                counts = group.get("counts")
                if counts is not None:
                    if not isinstance(counts, dict):
                        return "the job status has unreadable task counts"
                    for task_state, count in counts.items():
                        parsed = _parse_task_count(count)
                        if parsed is None:
                            return f"the job has an unreadable count for task state {task_state}"
                        if parsed > 0 and task_state not in UNEXECUTED_TASK_STATES:
                            return f"the job counts a task as {task_state}"
        return None

    def start_evidence(self) -> str | None:
        """Return what shows that the job's task ever started, or ``None`` when nothing does.

        The job and its task are read afresh and their whole history counts, not only the
        state they are in: time the job spent running, a status event of either that names
        ``RUNNING``, a task that is or was running or finished, and any execution of the
        task, with an exit code or without.  A "not found" task counts as never created
        only when the job's own status proves it never left ``QUEUED`` (a final cancelled
        or failed state with readable ``statusEvents`` showing ``QUEUED`` and no
        ``SCHEDULED``/``RUNNING``/``SUCCEEDED``/``ASSIGNED`` event, no non-zero
        ``runDuration``, no allocated instances, and no unexpected task-group counts).
        Any other read failure, or a read that returns no status, raises, because it shows
        nothing either way.
        """
        job_state = self.state()
        if not self.status:
            raise ExecutorError("Batch returned a job without its status")
        if job_state in {"RUNNING", "SUCCEEDED"}:
            return f"the job is {job_state}"
        raw_duration = self.status.get("runDuration")
        if raw_duration is not None and raw_duration != "":
            duration = str(raw_duration)
            if not isinstance(raw_duration, str) or not _NO_DURATION.fullmatch(duration):
                return f"the job ran for {duration}"
        if any(_RUNNING.search(description) for description in self.events):
            return "a status event of the job names RUNNING"
        groups = self.status.get("taskGroups")
        for group in (groups.values() if isinstance(groups, dict) else ()):
            counts = group.get("counts") if isinstance(group, dict) else None
            for state, count in (counts.items() if isinstance(counts, dict) else ()):
                if state in EXECUTED and _parse_task_count(count) != 0:
                    return f"the job counts a task as {state}"
        try:
            status, events = self._task_events(complete=True)
        except ExecutorError as error:
            if _is_task_not_found(error):
                blocker = self._uncreated_task_blocker(job_state)
                if blocker is None:
                    return None
                raise ExecutorError(
                    f"task was not found and the job status does not prove it never left "
                    f"QUEUED ({blocker}): {error}"
                ) from error
            raise
        if status.get("state") in EXECUTED:
            return f"the task is {status['state']}"
        for event in events:
            if event.get("taskState") in EXECUTED:
                return f"a status event of the task names {event['taskState']}"
            if event.get("taskExecution") is not None:
                return "the task has an execution"
            if _RUNNING.search(str(event.get("description") or "")):
                return "a status event of the task names RUNNING"
        return None

    def exit_status(self, *, started: bool = True) -> int:
        """Return the command's exit status, or report why Batch produced no verdict."""
        self.runtime_exceeded = False
        codes = self.execution_codes()
        if not codes:
            raise ExecutorError("the Batch job failed without running the command")
        code = codes[-1]
        if code == BATCH_RUNTIME_EXCEEDED:
            self.runtime_exceeded = True
            if not started:
                _say("the job reached the pool's runtime limit before starting")
                return EXIT_NOT_STARTED
            _say("the job was stopped at the pool's runtime limit")
            return EXIT_RUNTIME_EXCEEDED
        if code >= BATCH_RESERVED:
            raise ExecutorError(
                f"Batch could not complete the job (reserved exit code {code}), "
                "for example because its machine was preempted"
            )
        if code == 0:
            raise ExecutorLostContact("the Batch job failed although its command succeeded")
        return code

    def preparation(self, *, timeout: float = PREPARATION_REQUEST_SECONDS) -> bool | None:
        observed = self.observed_preparation()
        if observed is not None:
            return observed
        attempt = os.environ["AGCOORD_OVERFLOW_ATTEMPT"]
        # Omit slow jsonPayload existence predicates; filter on indexed labels and validate in Python.
        query = (
            f'labels.job_uid="{self.uid}" AND log_id("batch_task_logs") '
            f'AND labels."agcoord-preparation"="{attempt}"'
        )
        if self.output is not None:
            query += f' AND timestamp>="{self.output.since}"'
        entries = self.gcloud.json(
            "logging",
            "read",
            query,
            "--order=asc",
            "--limit=10",
            timeout=timeout,
        )
        if entries is None:
            return None
        if not isinstance(entries, list):
            raise ExecutorError("invalid Batch preparation results")
        records = [
            e["jsonPayload"]["agcoord_preparation"]
            for e in entries
            if isinstance(e, dict)
            and isinstance(e.get("labels"), dict)
            and e["labels"].get("agcoord-preparation") == attempt
            and isinstance(e.get("jsonPayload"), dict)
            and "agcoord_preparation" in e["jsonPayload"]
        ]
        if not records:
            return None
        if len(records) != 1:
            raise ExecutorError("ambiguous Batch preparation evidence")
        return overflow_memory.preparation(records[0])

    def memory_reading(self, limit: int, *, timeout: float = TELEMETRY_SECONDS) -> bool:
        if self.observed_memory_reading(limit):
            return True
        attempt = os.environ["AGCOORD_OVERFLOW_ATTEMPT"]
        entries = self.gcloud.json(
            "logging",
            "read",
            f'labels.job_uid="{self.uid}" AND log_id("batch_task_logs") AND labels."agcoord-reading"="{attempt}" AND jsonPayload.agcoord_memory:*',
            "--order=asc",
            timeout=timeout,
        )
        if entries is None:
            return False
        if not isinstance(entries, list):
            raise ExecutorError("invalid Batch memory results")
        readings = [
            e["jsonPayload"]["agcoord_memory"]
            for e in entries
            if isinstance(e, dict)
            and isinstance(e.get("labels"), dict)
            and e["labels"].get("agcoord-reading") == attempt
            and isinstance(e.get("jsonPayload"), dict)
            and "agcoord_memory" in e["jsonPayload"]
        ]
        if not readings:
            return False
        if len(readings) != 1:
            raise ExecutorError("duplicate Batch memory results")
        overflow_memory.write(readings[0], limit)
        return True

    def delete_command(self) -> list[str]:
        return self.gcloud.command("batch", "jobs", "delete", self.path)

    def cancel(self) -> None:
        """Ask Batch to cancel the job.

        Batch stops the job's task if it runs and keeps the cancelled job, with its history,
        until the job is deleted.
        """
        self.gcloud.run("batch", "jobs", "cancel", self.path)

    def delete(self) -> None:
        """Ask Batch to delete the job."""
        self.gcloud.run("batch", "jobs", "delete", self.path)


def _say(message: str) -> None:
    print(f"agc overflow-gcp-batch: {message}", file=sys.stderr, flush=True)


class _MachineType(argparse.Action):
    """Record ``--machine-type`` and ``--machine-family`` values in the order they are given."""

    kind = "type"

    def check(self, name: str) -> None:
        if not MACHINE_TYPE.fullmatch(name):
            raise argparse.ArgumentError(
                self,
                f"{name!r} is not a Compute Engine machine type name, such as c3d-highcpu-8",
            )

    def __call__(self, parser, namespace, values, option_string=None) -> None:
        name = str(values)
        self.check(name)
        machines = list(getattr(namespace, self.dest) or [])
        machines.append((self.kind, name))
        setattr(namespace, self.dest, machines)


class _MachineFamily(_MachineType):
    kind = "family"

    def check(self, name: str) -> None:
        if name not in MACHINE_FAMILIES:
            raise argparse.ArgumentError(
                self,
                f"unknown machine family {name!r} (choose from {', '.join(sorted(MACHINE_FAMILIES))})",
            )


def _fallback_wait(text: str) -> float:
    try:
        seconds = float(text)
    except ValueError:
        seconds = math.nan
    if not (math.isfinite(seconds) and seconds > 0):
        raise argparse.ArgumentTypeError(f"{text!r} is not a positive number of seconds")
    return seconds


def _positive_cpu_limit(text: str) -> int:
    value = text.strip()
    if not value.isdigit() or int(value) < 1:
        raise argparse.ArgumentTypeError(f"{text!r} is not a positive whole CPU count")
    return int(value)


def _positive_memory_limit(text: str) -> int:
    match = _SHAPES_BYTES.fullmatch(text.strip())
    if match is None:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a byte count with an optional K, M, G, or T suffix"
        )
    amount = int(match.group(1)) * _SHAPES_BYTES_SCALE[match.group(2)[:1].lower()]
    if amount < 1:
        raise argparse.ArgumentTypeError(f"{text!r} must be a positive byte count")
    return amount


def _shapes_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=f"agc overflow-gcp-batch {SHAPES_COMMAND}",
        description=(
            "Emit a ready-to-merge provider-neutral shapes JSON array for config.json "
            "overflow_pools from one or more Compute Engine machine families or series."
        ),
    )
    parser.add_argument(
        "--machine-family",
        action=_MachineFamily,
        dest="machines",
        required=True,
        metavar="FAMILY",
        help="Compute Engine machine family (such as c3d-standard) or series (such as c3d); "
        "repeat to include multiple families in preference order",
    )
    parser.add_argument(
        "--spot",
        action="store_true",
        help="score shapes using Spot relative vCPU and memory weights",
    )
    parser.add_argument(
        "--max-cpu",
        type=_positive_cpu_limit,
        default=None,
        metavar="CPUS",
        help="exclude shapes with more than CPUS vCPUs",
    )
    parser.add_argument(
        "--max-memory",
        type=_positive_memory_limit,
        default=None,
        metavar="SIZE",
        help="exclude shapes with more than SIZE bytes of memory (accepts K, M, G, or T suffix)",
    )
    return parser


def shapes_main(arguments: Sequence[str]) -> int:
    """Run ``agc overflow-gcp-batch shapes`` and write the JSON array to stdout."""
    parser = _shapes_parser()
    args = parser.parse_args(arguments)
    families = [name for _kind, name in (args.machines or ())]
    generated = catalog_shapes(
        families,
        spot=args.spot,
        max_cpu=args.max_cpu,
        max_memory=args.max_memory,
    )
    if not generated:
        print(
            f"agc overflow-gcp-batch {SHAPES_COMMAND}: error: no machine shapes in "
            f"{', '.join(families)} fit the requested --max-cpu / --max-memory bounds",
            file=sys.stderr,
        )
        return 2
    print(json.dumps(generated, indent=2))
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agc overflow-gcp-batch",
        description=(
            "AGCoord overflow executor: run a placed job on a Google Cloud Batch "
            "machine that exists only for that run."
        ),
        epilog=(
            "To emit a discrete shapes JSON catalog for config.json, run "
            f"agc overflow-gcp-batch {SHAPES_COMMAND} --help. "
            "To create this workstation's result-cache client key, run "
            f"agc overflow-gcp-batch {CREATE_COMMAND} --help. To create a key for the "
            "service account a pool acts as, run "
            f"agc overflow-gcp-batch {CREATE_EXECUTOR_KEY_COMMAND} --help."
        ),
    )
    parser.add_argument("--project", required=True, help="Google Cloud project ID")
    parser.add_argument(ACCOUNT_OPTION, metavar="ACCOUNT", help=ACCOUNT_HELP)
    parser.add_argument("--region", required=True, help="region of the job, such as us-central1")
    parser.add_argument(
        "--registry",
        required=True,
        metavar="PREFIX",
        help="image path prefix, LOCATION-docker.pkg.dev/PROJECT/REPOSITORY",
    )
    parser.add_argument(
        "--service-account",
        metavar="EMAIL",
        help="identity of the job's machine (default: the Compute Engine default)",
    )
    parser.add_argument(
        "--machine-type",
        action=_MachineType,
        dest="machines",
        metavar="NAME",
        help="Compute Engine machine type (default: Batch chooses one that fits the claim); "
        "repeat it, or mix it with --machine-family, to list machine types to try in that "
        "order when the one before cannot be had",
    )
    parser.add_argument(
        "--machine-family",
        action=_MachineFamily,
        dest="machines",
        metavar="FAMILY",
        help="Compute Engine machine family, such as c3d-highcpu, or series, such as c3d: "
        "each job gets its smallest machine type that holds the job's CPU and memory claims "
        "(repeatable, in order with --machine-type)",
    )
    parser.add_argument(
        "--fallback-auto",
        action="store_true",
        help="after the listed machine types, let Batch choose one that fits the claim",
    )
    parser.add_argument(
        "--fallback-wait",
        type=_fallback_wait,
        default=DEFAULT_FALLBACK_WAIT,
        metavar="SECONDS",
        help="seconds a machine type that is not the last to try may take to start a machine "
        f"before the next one is tried (default: {DEFAULT_FALLBACK_WAIT:g})",
    )
    parser.add_argument(
        "--spot",
        action="store_true",
        help="use a Spot machine: cheaper, but it can be preempted, which ends the job "
        "without a verdict",
    )
    parser.add_argument("--runtime", help="local container tool (default: docker, else podman)")
    parser.add_argument(
        "--privileged",
        action="store_true",
        help="run the container with --privileged (also enabled when AGCOORD_OVERFLOW_PRIVILEGED=1)",
    )
    parser.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="NAME",
        help="pass this environment variable into the container (repeatable)",
    )
    parser.add_argument(
        KEY_OPTION,
        metavar="PATH",
        help=(
            "this workstation's result-cache client key, which jobs that run on this "
            f"machine receive as {CREDENTIALS_ENV} (default: ~/{DEFAULT_KEY}); it never "
            "reaches a job placed here"
        ),
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=5.0,
        metavar="SECONDS",
        help="seconds between checks of the job's state and output (default: 5)",
    )
    add_build_cache_option(parser)
    overflow_memory.add_declaration(parser)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def main(arguments: Sequence[str] | None = None) -> int:
    selected = list(sys.argv[1:] if arguments is None else arguments)
    if selected[:1] == [SHAPES_COMMAND]:
        return shapes_main(selected[1:])
    if selected[:1] == [CREATE_COMMAND]:
        return create_main("overflow-gcp-batch", selected[1:])
    if selected[:1] == [CREATE_EXECUTOR_KEY_COMMAND]:
        return create_executor_key_main("overflow-gcp-batch", selected[1:])
    parser = _parser()
    args = parser.parse_args(selected)
    if args.fallback_auto and not args.machines:
        parser.error(
            "--fallback-auto needs a --machine-type or --machine-family to fall back from"
        )
    cleanup: list[list[str]] = []
    images: LocalImages | None = None
    job: BatchJob | None = None
    submitted = False
    started = False
    # Why the job being tried was asked to be cancelled, once it was.  From then on its
    # end is judged by its whole history: the cancellation may have reached it running.
    cancel_reason: str | None = None
    declared = overflow_memory.protocol()
    measured = False
    try:
        stops = stop_on_signals()
        overflow_memory.clear()
        overflow_memory.record_preparation(False)
        command = command_line(args.command)
        placed = placement(os.environ)
        # Refused here, before anything is built, when no listed machine holds the claim.
        candidates = machine_candidates(args.machines or (), args.fallback_auto, placed)
        measured = overflow_memory.enabled() and placed.limits.memory is not None
        root = repository_root(Path.cwd())
        config = load_repository_config(root)
        tool = container_tool(args.runtime)
        gcloud = Gcloud(args.project, args.account)
        registry = Registry(args.registry, tool, gcloud)
        options = BatchOptions(
            region=args.region,
            service_account=args.service_account,
            machine_type=candidates[0],
            spot=args.spot,
            passed_environment=passed_environment(args.env, _say),
            poll_interval=max(args.poll_interval, 0.01),
            privileged=args.privileged or placed.privileged,
        )

        attempt = attempt_name(placed.run_id)
        images = LocalImages.for_placement(
            tool,
            os.environ,
            repositories=registry.local_repositories(),
            build_cache_limit=args.build_cache_limit,
            say=_say,
        )
        with images.in_use() as in_use:
            toolchain = build_toolchain(tool, root, config, in_use)
            reference, count = publish_job_image(
                registry,
                root,
                config,
                toolchain,
                attempt,
                cleanup,
                images,
                exact_head=placed.exact_head,
            )
        _say(f"pushed the job image, built from {count} source files")
        stages = StageReports(report_stage, _say, LOST_CONTACT_CHECKS)
        stages.once("image-pushed")

        # Whether Batch has shown the job being tried as running, which ends its fallback,
        # and when that job was submitted.
        ran = False
        waiting_since = time.monotonic()

        def submit_from(index: int) -> int:
            """Submit the job on the first machine type from ``index`` on that Batch accepts.

            Return the index of that machine type.  The first job has the attempt's name, as
            the only job of a run without fallback does, and each later one adds its index.
            """
            nonlocal job, submitted, cancel_reason, ran, waiting_since
            while True:
                name = attempt if index == 0 else f"{attempt}-f{index}"
                job = BatchJob(gcloud, args.region, resource_name("agcoord", name))
                cancel_reason = None
                # Kept to the end, whatever becomes of the job: deleting a job that was never
                # created, or is already deleted, does nothing.
                cleanup.append(job.delete_command())
                try:
                    job.submit(
                        job_config(
                            image=reference,
                            command=command,
                            placed=placed,
                            options=replace(options, machine_type=candidates[index]),
                            log_token=job.log_token,
                        )
                    )
                except ExecutorLostContact:
                    raise
                except ExecutorError as error:
                    # A refusal that names the machine created no job, so nothing can have
                    # started.  Anything else, such as a refused login, ends the attempt.
                    if index + 1 == len(candidates) or not machine_refused(str(error)):
                        raise
                    _say(
                        f"Batch refused {machine_label(candidates[index])} ({error}); "
                        f"falling back to {machine_label(candidates[index + 1])}"
                    )
                    index += 1
                    continue
                submitted = True
                ran = False
                waiting_since = time.monotonic()
                overflow_memory.record_preparation(True)
                on = f" on {machine_label(candidates[index])}" if len(candidates) > 1 else ""
                _say(f"submitted Batch job {job.name}{on}; waiting for a machine")
                return index

        trying = submit_from(0)
        initial_shape = broker_placement_machine(placed)

        def active_fallback_shape() -> str | None:
            """Return the concrete launched shape when fallback changed the broker's shape."""
            chosen = candidates[trying]
            if chosen is None:
                return None
            if initial_shape is not None and chosen != initial_shape:
                return chosen
            return None

        stages.submitted(shape=active_fallback_shape())
        # Batch pulls the job's image from the registry, so its local copy can go.
        images.tidy()

        command_status = None
        completion_accepted = False
        refused = False
        preparation_ready = None if measured else True
        relayed_on_poll = False
        live_relay_failing = False

        def relay_live(*, timeout: float | None = None, max_pages: int | None = LIVE_LOG_MAX_PAGES) -> int:
            nonlocal live_relay_failing
            try:
                count = job.relay_output(timeout=timeout, max_pages=max_pages)
            except ExecutorError as error:
                if not live_relay_failing:
                    _say(
                        f"temporarily unable to read job output from Cloud Logging ({error}); "
                        "will retry and catch up"
                    )
                    live_relay_failing = True
                return 0
            if live_relay_failing:
                _say("resumed reading job output from Cloud Logging")
                live_relay_failing = False
            return count

        def resolve_preparation() -> bool | None:
            if preparation_ready is not None:
                return preparation_ready
            last_error: Exception | None = None
            try:
                observed_prep = job.observed_preparation()
            except (ExecutorError, OSError, ValueError) as error:
                _say(f"preparation evidence unavailable: {error}")
                return None
            if observed_prep is not None:
                return observed_prep
            for attempt_index in range(PREPARATION_ATTEMPTS):
                try:
                    # First try a fast output page read; the preparation step runs first and
                    # its structured record is often already present in batch_task_logs.
                    try:
                        job.relay_output(timeout=PREPARATION_REQUEST_SECONDS, max_pages=1)
                    except ExecutorError:
                        pass
                    observed_prep = job.observed_preparation()
                    if observed_prep is not None:
                        return observed_prep
                    result = job.preparation(timeout=PREPARATION_REQUEST_SECONDS)
                    if result is not None:
                        return result
                except (ExecutorError, OSError, ValueError) as error:
                    last_error = error
                    if attempt_index + 1 < PREPARATION_ATTEMPTS:
                        _say(f"preparation evidence read failed ({error}); retrying")
                if attempt_index + 1 < PREPARATION_ATTEMPTS:
                    stops.sleep(min(options.poll_interval, 1.0))
            if last_error is not None:
                _say(f"preparation evidence unavailable: {last_error}")
            return None

        def note_state(observed: str) -> None:
            nonlocal started, preparation_ready, relayed_on_poll
            fallback_shape = active_fallback_shape()
            stages.submitted(shape=fallback_shape)
            if observed == "SCHEDULED":
                stages.once("scheduled", shape=fallback_shape)
            if measured and observed == "RUNNING" and preparation_ready is None:
                try:
                    preparation_ready = job.observed_preparation()
                    if preparation_ready is None:
                        relay_live(timeout=LIVE_LOG_READ_SECONDS)
                        relayed_on_poll = True
                        preparation_ready = job.observed_preparation()
                    if preparation_ready is None:
                        preparation_ready = job.preparation(timeout=LIVE_LOG_READ_SECONDS)
                except (ExecutorError, OSError, ValueError):
                    pass
            if observed in {"RUNNING", "SUCCEEDED"} and (not measured or preparation_ready is True):
                started = True
                try:
                    stages.running(shape=fallback_shape)
                except ExecutorLostContact:
                    # A finished job still has output to drain, so its refusal waits for
                    # the report that settle makes.
                    if observed not in FINISHED:
                        raise

        def settle(observed: str) -> None:
            """Decide the command's verdict once Batch finished the job, and report it.

            Every placement reports ``command-finished`` with the verdict before the job's
            remaining output is drained, so the broker gives the drain its collection grace
            instead of stopping it at the pool's runtime bound.  Raises when there is no
            verdict; the caller still drains the output first.
            """
            nonlocal started, command_status, completion_accepted, refused
            if observed not in {"SUCCEEDED", "FAILED"}:
                raise ExecutorError(f"the Batch job ended as {observed} without a verdict")
            if measured:
                prepared = True if observed == "SUCCEEDED" else resolve_preparation()
                if prepared is False:
                    overflow_memory.unavailable("Batch VM could not prepare memory measurement")
                    refused = True
                    command_status = EXIT_NOT_STARTED
                    return
                if prepared is None:
                    raise ExecutorLostContact("Batch ended without preparation evidence; no command verdict")
                # Missing evidence is never permission to repeat a command.
                started = True
                command_status = 0 if observed == "SUCCEEDED" else job.exit_status(started=True)
            else:
                was_started = started
                command_status = 0 if observed == "SUCCEEDED" else job.exit_status(started=was_started)
                if getattr(job, "runtime_exceeded", False):
                    if not was_started and declared:
                        overflow_memory.record_preparation(False)
                        refused = True
                    return
                started = True
            if getattr(job, "runtime_exceeded", False):
                return
            stages.running(shape=active_fallback_shape())
            if not stages.running_accepted:
                raise ExecutorLostContact(
                    "the broker did not accept that the job is running, "
                    "so there is no command verdict"
                )
            completion_accepted = report_stage("command-finished", _say, exit_status=command_status)

        def cancellation_end(asked: bool) -> str:
            """Return the state the job being cancelled comes to rest in.

            ``asked`` says that Batch accepted the cancellation, so the job is waited for
            until it is no longer waiting, running, being cancelled, or in a state Batch
            does not name.  Otherwise the job is waited for only while Batch shows a
            cancellation in progress.  A job seen ``RUNNING`` on the way has started,
            whatever its history says once it is cancelled.
            """
            nonlocal ran
            failures = 0
            while True:
                try:
                    current = job.state()
                except ExecutorError as error:
                    failures += 1
                    if failures >= LOST_CONTACT_CHECKS:
                        raise ExecutorLostContact(
                            f"lost contact with the job being cancelled: {error}"
                        ) from error
                else:
                    failures = 0
                    if current == "RUNNING" and not ran:
                        ran = True
                        note_state(current)
                    if current != "CANCELLATION_IN_PROGRESS" and not (
                        asked and current in WAITING | {"RUNNING", "STATE_UNSPECIFIED"}
                    ):
                        return current
                stops.sleep(options.poll_interval)

        def never_started(tried: str, cancelled: bool) -> bool:
            """Say whether the ended job's whole history shows that its task never started.

            A job that was cancelled here and whose history cannot be read, or shows a
            start, ends the attempt without a verdict: the cancellation may have stopped a
            running command, so nothing may run it again.
            """
            # What the executor saw itself needs no history to confirm it.
            evidence = "Batch showed it RUNNING" if ran else None
            for read in range(0 if ran else HISTORY_READS):
                try:
                    evidence = job.start_evidence()
                    if evidence is None and measured and job.preparation() is not None:
                        evidence = "its machine reported the preparation step"
                    break
                except (ExecutorError, OSError, ValueError) as error:
                    if not cancelled:
                        _say(f"cannot read the history of the job on {tried} ({error}); following it")
                        return False
                    if read == HISTORY_READS - 1:
                        raise ExecutorLostContact(
                            f"cannot confirm that the cancelled job on {tried} never started "
                            f"({error}); no other machine type is tried"
                        ) from error
                    stops.sleep(options.poll_interval)
            if evidence is not None and cancelled:
                raise ExecutorLostContact(
                    f"the job on {tried} started before its cancellation took effect "
                    f"({evidence}); no other machine type is tried"
                )
            return evidence is None

        def give_up(reason: str, observed: str) -> str:
            """Replace the job being tried by the next machine type, if it never started.

            Raise :class:`NextMachine` once the job is known never to have started and to
            be unable to start.  Otherwise return the newest state Batch showed, for the job
            to be followed on from.

            A waiting job is cancelled first and awaited until it is cancelled, because a
            job can start between a read of its state and anything done about it; a
            cancelled job stays in Batch, so its history then says for certain whether its
            task started.  A job that failed by itself is judged by the same history, and
            on a measured placement only by the evidence of its own preparation step.
            """
            nonlocal ran, submitted, cancel_reason
            tried = machine_label(candidates[trying])
            try:
                current = job.state()
            except ExecutorError as error:
                _say(f"cannot read the state of the job on {tried} ({error}); following it")
                return observed
            if current in {"RUNNING", "SUCCEEDED"}:
                ran = True
                _say(f"the job on {tried} started after all ({reason}); following it")
                return current
            asked = False
            if current in WAITING:
                cancel_reason = reason
                try:
                    job.cancel()
                    asked = True
                except ExecutorError as error:
                    _say(f"cannot cancel the job on {tried} ({error})")
            if cancel_reason is not None:
                current = cancellation_end(asked)
                if current == "DELETION_IN_PROGRESS":
                    # Deleted by someone else, so its history is gone with it.
                    raise ExecutorLostContact(
                        f"the job on {tried} was deleted while it was being cancelled; "
                        "no other machine type is tried"
                    )
            cancelled = cancel_reason is not None and current == "CANCELLED"
            failed = current == "FAILED" and not measured
            if not (cancelled or failed) or not never_started(tried, cancel_reason is not None):
                if current in {"RUNNING", "SUCCEEDED"}:
                    ran = True
                return current
            try:
                job.delete()
            except ExecutorError as error:
                # The job can no longer start, and its deletion is still in the cleanup.
                _say(f"cannot delete Batch job {job.name} yet ({error}); the cleanup deletes it")
            submitted = False
            overflow_memory.record_preparation(False)
            _say(
                f"falling back from {tried} ({reason}) to "
                f"{machine_label(candidates[trying + 1])}; Batch job {job.name} never started"
            )
            raise NextMachine()

        def watch(observed: str) -> None:
            """Give up a machine type that cannot be had while another is left to try."""
            nonlocal ran, relayed_on_poll
            relayed_on_poll = False
            if observed in {"RUNNING", "SUCCEEDED"}:
                ran = True
            reason = None
            if cancel_reason is not None and observed in {"CANCELLATION_IN_PROGRESS", "CANCELLED"}:
                # A cancellation that was asked for earlier has taken effect after all.
                reason = cancel_reason
            elif not ran and trying + 1 < len(candidates):
                if observed in WAITING:
                    reason = machine_shortage(job.events)
                    if reason is None and time.monotonic() - waiting_since >= args.fallback_wait:
                        reason = f"no machine started within {args.fallback_wait:g} seconds"
                elif observed == "FAILED" and not measured:
                    reason = "the job failed before it started"
            if reason is not None:
                # The state read while giving up is newer than the one this poll saw.
                observed = give_up(reason, observed)
            note_state(observed)

        def poll_relay() -> int:
            nonlocal relayed_on_poll
            if relayed_on_poll:
                relayed_on_poll = False
                return 0
            return relay_live() if job.log_poll_due() else 0

        while True:
            job.start_log_polls(options.poll_interval)
            try:
                state = follow_job(
                    state=job.state,
                    relay=poll_relay,
                    finished=FINISHED,
                    poll_interval=options.poll_interval,
                    sleep=stops.sleep,
                    say=_say,
                    has_pending=job.has_pending_output,
                    has_more=job.has_more_output,
                    flush=job.flush_output,
                    on_state=watch,
                    drain_finished=False,
                )
            except NextMachine:
                trying = submit_from(trying + 1)
                stages.submitted(shape=active_fallback_shape())
                preparation_ready = None if measured else True
                live_relay_failing = False
                relayed_on_poll = False
                continue
            break
        verdict_error: ExecutorError | None = None
        try:
            settle(state)
        except ExecutorError as error:
            verdict_error = error
        runtime_exceeded = getattr(job, "runtime_exceeded", False)
        # The job's remaining output is drained whatever became of the verdict and of its
        # report to the broker, under its own multi-minute budget.  Optional memory
        # telemetry comes afterwards under its separate five-second budget, so a slow
        # memory query never skips output.
        drain_job_output(
            relay=lambda req_timeout, deadline: job.relay_output(
                timeout=req_timeout, deadline=deadline
            ),
            poll_interval=options.poll_interval,
            sleep=stops.sleep,
            say=_say,
            has_pending=job.has_pending_output,
            has_more=job.has_more_output,
            flush=job.flush_output,
            read_command=job.output_read_command,
            # Waited for only once the broker knows the verdict: the drain then runs under its
            # collection grace, and a job without one may never have run its command.
            output_missing=lambda: completion_accepted and not job.has_command_output(),
            budget=LOG_DRAIN_SECONDS,
            request_timeout=LOG_DRAIN_REQUEST_SECONDS,
        )
        if verdict_error is not None:
            raise verdict_error
        status = command_status
        if measured and not refused and not runtime_exceeded:
            if completion_accepted:
                memory_deadline = time.monotonic() + TELEMETRY_SECONDS
                sampled = False
                for read_attempt in range(LOST_CONTACT_CHECKS):
                    remaining = memory_deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    try:
                        sampled = job.memory_reading(placed.limits.memory, timeout=remaining)
                    except (ExecutorError, OSError, ValueError) as error:
                        _say(f"telemetry unavailable: {error}")
                        break
                    if sampled or read_attempt == LOST_CONTACT_CHECKS - 1:
                        break
                    pause = min(options.poll_interval, 1.0)
                    if memory_deadline - time.monotonic() <= pause:
                        break
                    stops.sleep(pause)
                if not sampled:
                    _say("Batch ended without its final parent memory reading; no sample recorded")
            else:
                _say("broker did not accept the command verdict; optional telemetry skipped")

    except Stopped:
        ignore_stop_signals()
        # The job is deleted first: that is what stops the machine.
        confirmed_not_started = stop_remote_job(
            list(reversed(cleanup)),
            started=started,
            unstarted_at_provider=(
                (
                    # A job that was asked to be cancelled may have started since, and a
                    # state that still shows it waiting does not say that it did not.
                    lambda timeout: cancel_reason is None
                    and job.state(timeout=timeout) in {"STATE_UNSPECIFIED", "QUEUED", "SCHEDULED"}
                )
                if submitted and job is not None
                else None
            ),
        )
        if job is not None and job.flush_output():
            _say("remote output had missing sequence numbers; remaining lines were written in sequence order")
        if images is not None:
            images.tidy_detached()
        if confirmed_not_started:
            overflow_memory.record_preparation(False)
            _say("stopped before the Batch job started")
            return EXIT_NOT_STARTED if overflow_memory.refused() or not overflow_memory.protocol() else EXIT_NO_VERDICT
        return 128 + signal.SIGTERM
    except BuildContextError as error:
        if declared:
            overflow_memory.record_preparation(False)
        _say(str(error))
        run_detached(list(reversed(cleanup)))
        if images is not None:
            images.tidy()
        return EXIT_BUILD_CONTEXT_FAILED
    except PlacementRefused as error:
        _say(str(error))
        run_detached(list(reversed(cleanup)))
        if images is not None:
            images.tidy()
        return EXIT_NO_VERDICT
    except ExecutorLostContact as error:
        if declared:
            overflow_memory.record_preparation(True)
        if job is not None and job.flush_output():
            _say("remote output had missing sequence numbers; remaining lines were written in sequence order")
        _say(str(error))
        run_detached(list(reversed(cleanup)))
        if images is not None:
            images.tidy()
        return EXIT_NO_VERDICT
    except ExecutorError as error:
        _say(str(error))
        run_detached(list(reversed(cleanup)))
        if images is not None:
            images.tidy()
        if declared:
            if not submitted or (not started and not measured):
                overflow_memory.record_preparation(False)
                return EXIT_NOT_STARTED
            return EXIT_NOT_STARTED if not started and overflow_memory.refused() else EXIT_NO_VERDICT
        return EXIT_NO_VERDICT if started else EXIT_NOT_STARTED
    run_detached(list(reversed(cleanup)))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
