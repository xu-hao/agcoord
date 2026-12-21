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

Everything Google Cloud does is asked for through the operator's ``gcloud`` login.  The
project, repository, and service account are what the Terraform module in
``packaging/terraform/gcp-overflow`` provisions.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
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
    LOG_DRAIN_READS,
    LOST_CONTACT_CHECKS,
    LogRelay,
    Registry,
    StageReports,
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
from agcoord.overflow_image import (
    EXIT_NOT_STARTED,
    EXIT_NO_VERDICT,
    EXIT_RUNTIME_EXCEEDED,
    ExecutorError,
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


MIB = 1024 * 1024
#: Batch reports its own failures, as opposed to the command's, with exit codes from here.
BATCH_RESERVED = 50000
#: The reserved code for a task that ran past ``maxRunDuration``.
BATCH_RUNTIME_EXCEEDED = 50005
TELEMETRY_SECONDS = 5.0
FINISHED = {"SUCCEEDED", "FAILED", "CANCELLED", "DELETION_IN_PROGRESS"}


@dataclass(frozen=True)
class BatchOptions:
    region: str
    service_account: str | None
    machine_type: str | None
    spot: bool
    passed_environment: Sequence[str]
    poll_interval: float
    privileged: bool = False


def job_config(
    *,
    image: str,
    command: Sequence[str],
    placed: Placement,
    options: BatchOptions,
    log_token: str | None = None,
) -> dict[str, object]:
    """Return the Batch job that runs one command in one container on one machine."""
    wrapped_command = container_command(command, log_token=log_token)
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
            request_timeout=TELEMETRY_SECONDS,
        )

    def state(self, *, timeout: float | None = None) -> str:
        job = self.gcloud.json("batch", "jobs", "describe", self.path, timeout=timeout)
        if not isinstance(job, dict):
            raise ExecutorError("Batch returned an invalid job")
        return str((job.get("status") or {}).get("state") or "STATE_UNSPECIFIED")

    def exit_status(self, *, started: bool = True) -> int:
        """Return the command's exit status, or report why Batch produced no verdict."""
        self.runtime_exceeded = False
        task = self.gcloud.json(
            "batch", "tasks", "describe", f"{self.path}/taskGroups/group0/tasks/0", timeout=TELEMETRY_SECONDS
        )
        events = ((task or {}).get("status") or {}).get("statusEvents") or []
        codes = [
            event["taskExecution"]["exitCode"]
            for event in events
            if isinstance(event.get("taskExecution"), dict)
            and isinstance(event["taskExecution"].get("exitCode"), int)
        ]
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

    def preparation(self, *, timeout: float = TELEMETRY_SECONDS) -> bool | None:
        attempt = os.environ['AGCOORD_OVERFLOW_ATTEMPT']
        entries = self.gcloud.json('logging', 'read',
            f'labels.job_uid="{self.uid}" AND log_id("batch_task_logs") AND labels."agcoord-preparation"="{attempt}" AND jsonPayload.agcoord_preparation:*',
            '--order=asc', timeout=timeout)
        if entries is None:
            return None
        if not isinstance(entries, list):
            raise ExecutorError('invalid Batch preparation results')
        records = [e['jsonPayload']['agcoord_preparation'] for e in entries
                   if isinstance(e, dict) and e.get('labels', {}).get('agcoord-preparation') == attempt
                   and isinstance(e.get('jsonPayload'), dict) and 'agcoord_preparation' in e['jsonPayload']]
        if not records:
            return None
        if len(records) != 1:
            raise ExecutorError('ambiguous Batch preparation evidence')
        return overflow_memory.preparation(records[0])

    def memory_reading(self, limit: int, *, timeout: float = TELEMETRY_SECONDS) -> bool:
        attempt = os.environ["AGCOORD_OVERFLOW_ATTEMPT"]
        entries = self.gcloud.json("logging", "read",
            f'labels.job_uid="{self.uid}" AND log_id("batch_task_logs") AND labels."agcoord-reading"="{attempt}" AND jsonPayload.agcoord_memory:*', "--order=asc", timeout=timeout)
        if entries is None:
            return False
        if not isinstance(entries, list):
            raise ExecutorError("invalid Batch memory results")
        readings = [e["jsonPayload"]["agcoord_memory"] for e in entries
                    if isinstance(e, dict) and e.get("labels", {}).get("agcoord-reading") == attempt
                    and isinstance(e.get("jsonPayload"), dict) and "agcoord_memory" in e["jsonPayload"]]
        if not readings:
            return False
        if len(readings) != 1:
            raise ExecutorError("duplicate Batch memory results")
        overflow_memory.write(readings[0], limit)
        return True

    def delete_command(self) -> list[str]:
        return self.gcloud.command("batch", "jobs", "delete", self.path)


def _say(message: str) -> None:
    print(f"agc overflow-gcp-batch: {message}", file=sys.stderr, flush=True)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agc overflow-gcp-batch",
        description=(
            "AGCoord overflow executor: run a placed job on a Google Cloud Batch "
            "machine that exists only for that run."
        ),
        epilog=(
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
        help="Compute Engine machine type (default: Batch chooses one that fits the claim)",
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
    if selected[:1] == [CREATE_COMMAND]:
        return create_main("overflow-gcp-batch", selected[1:])
    if selected[:1] == [CREATE_EXECUTOR_KEY_COMMAND]:
        return create_executor_key_main("overflow-gcp-batch", selected[1:])
    args = _parser().parse_args(selected)
    cleanup: list[list[str]] = []
    images: LocalImages | None = None
    job: BatchJob | None = None
    submitted = False
    started = False
    declared = overflow_memory.protocol()
    measured = False
    stops = stop_on_signals()
    try:
        overflow_memory.clear()
        overflow_memory.record_preparation(False)
        command = command_line(args.command)
        placed = placement(os.environ)
        measured = overflow_memory.enabled() and placed.limits.memory is not None
        root = repository_root(Path.cwd())
        config = load_repository_config(root)
        tool = container_tool(args.runtime)
        gcloud = Gcloud(args.project, args.account)
        registry = Registry(args.registry, tool, gcloud)
        options = BatchOptions(
            region=args.region,
            service_account=args.service_account,
            machine_type=args.machine_type,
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
        with images.in_use():
            toolchain = build_toolchain(tool, root, config)
            reference, count = publish_job_image(
                registry, root, config, toolchain, attempt, cleanup, images
            )
        _say(f"pushed the job image, built from {count} source files")
        stages = StageReports(report_stage, _say, LOST_CONTACT_CHECKS)
        stages.once("image-pushed")

        job = BatchJob(gcloud, args.region, resource_name("agcoord", attempt))
        cleanup.append(job.delete_command())
        job.submit(
            job_config(
                image=reference,
                command=command,
                placed=placed,
                options=options,
                log_token=job.log_token,
            )
        )
        submitted = True
        overflow_memory.record_preparation(True)
        _say(f"submitted Batch job {job.name}; waiting for a machine")
        stages.submitted()
        # Batch pulls the job's image from the registry, so its local copy can go.
        images.tidy()

        command_status = None
        completion_accepted = False
        refused = False
        telemetry_deadline = None
        preparation_ready = None if measured else True

        def note_state(observed: str) -> None:
            nonlocal started, command_status, completion_accepted, refused, telemetry_deadline, preparation_ready
            stages.submitted()
            if observed == "SCHEDULED":
                stages.once("scheduled")
            if measured and observed == "RUNNING" and preparation_ready is None:
                try:
                    preparation_ready = job.preparation()
                except (ExecutorError, OSError, ValueError):
                    pass
            if observed in {"RUNNING", "SUCCEEDED"} and (not measured or preparation_ready is True):
                started = True
                stages.running()
            if declared and observed in {"SUCCEEDED", "FAILED"} and command_status is None:
                telemetry_deadline = time.monotonic() + TELEMETRY_SECONDS
                if measured:
                    try:
                        prepared = True if observed == "SUCCEEDED" else (preparation_ready if preparation_ready is not None else job.preparation(timeout=TELEMETRY_SECONDS))
                    except (ExecutorError, OSError, ValueError) as error:
                        _say(f"preparation evidence unavailable: {error}")
                        prepared = None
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
                        if not was_started:
                            overflow_memory.record_preparation(False)
                            refused = True
                        return
                    started = True
                if getattr(job, "runtime_exceeded", False):
                    return
                stages.running()
                completion_accepted = report_stage("command-finished", _say, exit_status=command_status)

        state = follow_job(
            state=job.state,
            relay=job.relay_output,
            finished=FINISHED,
            poll_interval=options.poll_interval,
            sleep=stops.sleep,
            say=_say,
            has_pending=job.has_pending_output,
            flush=job.flush_output,
            on_state=note_state,
            drain_finished=not declared,
        )
        if declared and command_status is None:
            note_state(state)
        if command_status is not None:
            status = command_status
        elif state == "SUCCEEDED":
            status = 0
        elif state == "FAILED":
            status = job.exit_status(started=started)
        else:
            raise ExecutorError(f"the Batch job ended as {state} without a verdict")
        if declared and not refused and (completion_accepted or getattr(job, "runtime_exceeded", False)):
            # The broker already knows the command verdict (or Batch stopped the job at
            # its runtime limit). Logs and optional memory telemetry share five seconds,
            # including requests, and cannot consume the job's runtime.
            deadline = telemetry_deadline
            collect_memory = measured and not getattr(job, "runtime_exceeded", False)
            sampled = not collect_memory
            for read_attempt in range(LOST_CONTACT_CHECKS):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                printed = 0
                try:
                    if not sampled:
                        sampled = job.memory_reading(placed.limits.memory, timeout=remaining)
                    remaining = deadline - time.monotonic()
                    if remaining > 0 and job.output is not None:
                        printed = job.output.relay(timeout=remaining)
                except (ExecutorError, OSError, ValueError) as error:
                    _say(f"telemetry unavailable: {error}")
                    break
                if (
                    sampled
                    and read_attempt >= LOG_DRAIN_READS
                    and printed == 0
                    and not job.has_pending_output()
                ) or read_attempt == LOST_CONTACT_CHECKS - 1:
                    break
                pause = min(options.poll_interval, 1.0)
                if deadline - time.monotonic() <= pause:
                    break
                stops.sleep(pause)
            if not sampled:
                _say("Batch ended without its final parent memory reading; no sample recorded")
            if job.flush_output():
                _say("remote output had missing sequence numbers; remaining lines were written in sequence order")
        elif declared and not refused:
            _say("broker did not accept the command verdict; optional telemetry skipped")
            if job.flush_output():
                _say("remote output had missing sequence numbers; remaining lines were written in sequence order")

    except Stopped:
        ignore_stop_signals()
        # The job is deleted first: that is what stops the machine.
        confirmed_not_started = stop_remote_job(
            list(reversed(cleanup)),
            started=started,
            unstarted_at_provider=(
                (
                    lambda timeout: job.state(timeout=timeout)
                    in {"STATE_UNSPECIFIED", "QUEUED", "SCHEDULED"}
                )
                if submitted and job is not None
                else None
            ),
        )
        if images is not None:
            images.tidy_detached()
        if confirmed_not_started:
            overflow_memory.record_preparation(False)
            _say("stopped before the Batch job started")
            return EXIT_NOT_STARTED if overflow_memory.refused() or not overflow_memory.protocol() else EXIT_NO_VERDICT
        return 128 + signal.SIGTERM
    except PlacementRefused as error:
        _say(str(error))
        run_detached(list(reversed(cleanup)))
        if images is not None:
            images.tidy()
        return EXIT_NO_VERDICT
    except ExecutorLostContact as error:
        if declared:
            overflow_memory.record_preparation(True)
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
