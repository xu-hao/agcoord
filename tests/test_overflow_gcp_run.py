"""Behavior of the Google Cloud Run overflow executor against a test-owned cloud.

The fake cloud is described in ``gcp_fakes``.  The executor itself runs as the real
``python -m agcoord overflow-gcp-run`` subprocess the broker would start.  Nothing here
contacts a cloud API: running a real Cloud Run job is a benchmark, not a test.
"""

from __future__ import annotations

from collections.abc import Iterator
import json
from pathlib import Path
import signal
import subprocess

import pytest

from agcoord.log_subscription import subscribe
from agcoord.overflow_gcp_run import GIB, MIB, run_size
from agcoord.overflow_image import ContainerLimits, ExecutorError, Placement
from gcp_fakes import (
    ADMISSION_ONLY,
    ATTEMPT,
    BROKER_STOP_GRACE_SECONDS,
    CONTRACT,
    GCLOUD_PROGRESS,
    JOB_IMAGE_DIGEST,
    PROJECT,
    REGION,
    REGISTRY,
    RESOURCES,
    RUN_ID,
    RUNNER,
    TOOLCHAIN_IMAGE,
    Cloud,
    entry,
)


def execution(cloud: Cloud) -> str:
    """Return the execution of the one attempt a test ran."""
    return f"{cloud.job_name()}-x7k2p"


STDOUT = "run.googleapis.com%2Fstdout"
STDERR = "run.googleapis.com%2Fstderr"
SYSTEM = "run.googleapis.com%2Fvarlog%2Fsystem"


@pytest.fixture
def cloud(tmp_path: Path) -> Cloud:
    return Cloud(tmp_path, "overflow-gcp-run")


@pytest.fixture
def open_log(cloud: Cloud) -> Iterator[None]:
    """A reader has the job's log open, so the executor reads it at each poll."""
    with subscribe(cloud.broker_state, RUN_ID):
        yield


def _task(cloud: Cloud) -> dict[str, object]:
    return cloud.job()["spec"]["template"]["spec"]["template"]["spec"]


def test_the_command_runs_once_as_one_cloud_run_job_sized_to_the_claim(cloud: Cloud):
    cloud.answer(
        "logs",
        [
            [],
            [entry("a1", "collected 3 items", STDOUT), entry("a2", "a warning", STDERR)],
            # Cloud Logging returns an entry again when the next read starts at its time.
            [entry("a2", "a warning", STDERR), entry("a3", "3 passed", STDOUT)],
            [entry("a4", "Container called exit(0).", SYSTEM)],
            [],
        ],
    )

    completed = cloud.run("python", "-m", "pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    # The command's two streams reach the job's log as its output; what Cloud Run itself
    # says about the job is kept apart from it.
    assert completed.stdout == "collected 3 items\na warning\n3 passed\n"
    assert "Container called exit(0)." in completed.stderr

    job = cloud.job()
    assert job["apiVersion"] == "run.googleapis.com/v1"
    assert job["kind"] == "Job"
    # The job and its image are named after this attempt at the run: the run ID and a
    # token of the attempt's own.
    attempt = job["metadata"]["name"].removeprefix("agcoord-")
    assert ATTEMPT.fullmatch(attempt), job["metadata"]["name"]
    import re

    from agcoord.overflow_image import container_command

    assert job["spec"]["template"]["spec"]["taskCount"] == 1
    spec = _task(cloud)
    token_match = re.search(r"-v t='([0-9a-f]+)'", spec["containers"][0]["args"][1])
    assert token_match is not None
    expected_wrapped = container_command(
        ["python", "-m", "pytest", "-q"], cpus=4, log_token=token_match.group(1)
    )
    assert spec == {
        # Cloud Run never runs the command a second time.  It stops the command only after
        # the pool's 600-second start wait, its 900-second runtime, and a minute, so the
        # broker always ends it first.
        "maxRetries": 0,
        "timeoutSeconds": 1560,
        "serviceAccountName": RUNNER,
        "containers": [
            {
                # The job runs exactly the image that was built for it.
                "image": JOB_IMAGE_DIGEST,
                "command": [expected_wrapped[0]],
                "args": expected_wrapped[1:],
                "resources": {"limits": {"cpu": "4", "memory": "3072Mi"}},
            }
        ],
    }

    (replace,) = cloud.called("run", "jobs", "replace")
    assert replace[3].endswith(".yaml") and f"--region={REGION}" in replace
    # The definition file is temporary and holds nothing after the job is created.
    assert not Path(replace[3]).exists()
    (execute,) = cloud.called("run", "jobs", "execute")
    assert execute[3] == f"agcoord-{attempt}" and "--async" in execute
    read = cloud.called("logging", "read")[0][2]
    assert 'resource.type="cloud_run_job"' in read
    assert f'labels."run.googleapis.com/execution_name"="{execution(cloud)}"' in read
    assert f'resource.labels.location="{REGION}"' in read

    pushes = [record for record in cloud.docker() if record["argv"][0] == "push"]
    image = f"{REGISTRY}/run:{attempt}"
    assert [record["argv"][-1] for record in pushes] == [TOOLCHAIN_IMAGE, image]

    # Nothing of the job is left behind, and a finished execution is not cancelled.
    assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == f"agcoord-{attempt}"
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == image
    cloud.wait_for_cleanup(image)
    assert cloud.jobs() == set()
    assert cloud.job_tags() == set()
    assert cloud.called("run", "jobs", "executions", "cancel") == []


def test_a_failing_command_exit_status_is_the_executor_exit_status(cloud: Cloud):
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("task-result.json").write_text(
        json.dumps({"exitCode": 3, "status": {"code": 2, "message": "The container exited."}})
    )

    completed = cloud.run("false")

    assert completed.returncode == 3, completed.stderr
    (tasks,) = cloud.called("run", "jobs", "executions", "tasks", "list")
    assert f"--execution={execution(cloud)}" in tasks


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (
            {"termSignal": 9, "status": {"code": 8, "message": "Memory limit exceeded."}},
            "terminated with signal 9; Memory limit exceeded.",
        ),
        ({"status": {"code": 4, "message": "The task timed out."}}, "The task timed out."),
        # Without any detail from the task, the execution's own explanation is used.
        ({}, "Task failed."),
        # A failed execution whose command reports success is still not a pass.
        ({"exitCode": 0}, "Task failed."),
    ],
)
def test_a_job_cloud_run_ended_without_an_exit_status_is_no_verdict(
    cloud: Cloud,
    result: dict[str, object],
    expected: str,
):
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("task-result.json").write_text(json.dumps(result))

    completed = cloud.run("true")

    assert completed.returncode == 125
    assert "without an exit status from the command" in completed.stderr
    assert expected in completed.stderr


def test_a_cancelled_execution_is_no_verdict(cloud: Cloud):
    cloud.answer("states", ["RUNNING", "CANCELLED"])

    completed = cloud.run("true")

    assert completed.returncode == 125
    assert "ended as CANCELLED without a verdict" in completed.stderr


def _placed(cpus: int | None, memory: int | None, tmpfs: int | None) -> Placement:
    resources = {"jobs": 1}
    if cpus is not None:
        resources["cpu"] = cpus
    if memory is not None:
        resources["memory"] = memory
    return Placement(
        run_id=RUN_ID,
        max_runtime=900,
        max_start_wait=600,
        resources=resources,
        limits=ContainerLimits(cpus=cpus, memory=memory, tmpfs=tmpfs),
    )


@pytest.mark.parametrize(
    ("cpus", "memory", "tmpfs", "expected_cpus", "expected_mib"),
    [
        # No claim at all: the smallest size, with the most memory it allows.
        (None, None, None, 1, 4096),
        # Cloud Run has no 3-CPU size.
        (3, None, None, 4, 16384),
        (2, 1 * GIB, None, 2, 1024),
        # Four CPUs come with at least 2 GiB.
        (4, 1 * GIB, None, 4, 2048),
        # Memory can force more CPUs than were claimed.
        (1, 6 * GIB, None, 2, 6144),
        # Scratch space is held in memory, so it is added to the memory claim.
        (2, 2 * GIB, 1 * GIB, 2, 3072),
        (2, None, 1 * GIB, 2, 8192),
        (8, 31 * GIB, 1 * GIB, 8, 32768),
        (1, 300 * MIB, None, 1, 512),
    ],
)
def test_the_smallest_cloud_run_size_that_holds_the_claim_is_chosen(
    cpus: int | None,
    memory: int | None,
    tmpfs: int | None,
    expected_cpus: int,
    expected_mib: int,
):
    size = run_size(_placed(cpus, memory, tmpfs))

    assert (size.cpus, size.memory_mib) == (expected_cpus, expected_mib)


@pytest.mark.parametrize(
    ("cpus", "memory", "tmpfs"),
    [(9, None, None), (16, 8 * GIB, None), (8, 32 * GIB, 1 * GIB), (1, 33 * GIB, None)],
)
def test_a_claim_no_cloud_run_size_holds_is_refused(
    cpus: int,
    memory: int | None,
    tmpfs: int | None,
):
    with pytest.raises(ExecutorError, match="at most 8 CPUs and 32 GiB"):
        run_size(_placed(cpus, memory, tmpfs))


def test_a_job_too_large_for_cloud_run_is_refused_before_anything_is_built(cloud: Cloud):
    completed = cloud.run(
        "true",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({"jobs": 1, "cpu": 16, "memory": 8 * GIB}),
    )

    assert completed.returncode == 125
    assert "Cloud Run runs at most 8 CPUs and 32 GiB" in completed.stderr
    assert "this job claims 16 CPUs" in completed.stderr
    assert cloud.docker() == []
    assert cloud.gcloud() == []


@pytest.mark.parametrize("executable", [False, None])
def test_a_scratch_claim_becomes_sized_in_memory_scratch_space(cloud: Cloud, executable):
    contract = dict(CONTRACT)
    contract["tmpfs"] = {"backend": "cgroup-v2", "kind": "tmpfs", "mode": "required", "unit": "bytes"}
    if executable is not None:
        contract["tmpfs"]["exec"] = executable

    completed = cloud.run(
        "true",
        options=("--env=CI", "--env=TMPDIR", "--env=TMP", "--env=TEMP"),
        CI="1", TMPDIR="/host/scratch", TMP="/host/tmp", TEMP="/host/temp",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "tmpfs": 512 * MIB}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract),
    )

    assert completed.returncode == 0, completed.stderr
    task = _task(cloud)
    assert task["volumes"] == [
        {"name": "scratch", "emptyDir": {"medium": "Memory", "sizeLimit": "512Mi"}}
    ]
    (container,) = task["containers"]
    assert container["volumeMounts"] == [{"name": "scratch", "mountPath": "/tmp"}]
    assert {entry["name"]: entry["value"] for entry in container["env"]} == {
        "CI": "1", "TMPDIR": "/tmp", "TMP": "/tmp", "TEMP": "/tmp"
    }
    assert len(container["env"]) == 4
    # The scratch space is paid for out of the container's memory.
    assert container["resources"]["limits"] == {"cpu": "4", "memory": "3584Mi"}


@pytest.mark.parametrize("mode", ["required", "best-effort"])
def test_cloud_run_cannot_guarantee_executable_scratch(cloud: Cloud, mode):
    completed = cloud.run(
        "true",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "scratch": 512 * MIB}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps({
            **CONTRACT,
            "scratch": {"backend": "cgroup-v2", "kind": "tmpfs", "mode": mode, "unit": "bytes", "exec": True},
        }),
    )

    if mode == "required":
        assert completed.returncode == 125
        assert "executable scratch" in completed.stderr
        assert cloud.docker() == []
        assert cloud.gcloud() == []
    else:
        assert completed.returncode == 0, completed.stderr
        task = _task(cloud)
        assert "volumes" not in task
        assert "volumeMounts" not in task["containers"][0]
        assert "env" not in task["containers"][0]


@pytest.mark.parametrize(
    ("name", "kind"),
    [("pids", "processes"), ("tmpfs_inodes", "inodes"), ("disk", "storage")],
)
def test_a_required_claim_cloud_run_cannot_enforce_is_refused_before_anything_is_built(
    cloud: Cloud,
    name: str,
    kind: str,
):
    contract = dict(CONTRACT)
    contract[name] = {"backend": "cgroup-v2", "kind": kind, "mode": "required", "unit": "x"}

    completed = cloud.run(
        "true",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, name: 100}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract),
    )

    assert completed.returncode == 125
    assert f"required claim {name} of kind {kind} cannot be enforced in a Cloud Run job" in (
        completed.stderr
    )
    assert cloud.docker() == []
    assert cloud.gcloud() == []


def test_a_best_effort_claim_cloud_run_cannot_enforce_is_skipped(cloud: Cloud):
    contract = dict(CONTRACT)
    contract["pids"] = {
        "backend": "cgroup-v2",
        "kind": "processes",
        "mode": "best-effort",
        "unit": "processes",
    }

    completed = cloud.run(
        "true",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "pids": 100}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract),
    )

    assert completed.returncode == 0, completed.stderr


def test_claims_without_enforcement_still_size_the_job(cloud: Cloud):
    contract = {name: ADMISSION_ONLY for name in RESOURCES}

    completed = cloud.run("true", AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract))

    assert completed.returncode == 0, completed.stderr
    (container,) = _task(cloud)["containers"]
    assert container["resources"]["limits"] == {"cpu": "4", "memory": "3072Mi"}


def test_a_job_cloud_run_would_retry_is_never_executed(cloud: Cloud):
    cloud.state.joinpath("server-max-retries").write_text("3")

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert "Cloud Run would retry the job 3 times" in completed.stderr
    assert cloud.called("run", "jobs", "execute") == []
    assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()


def test_a_line_the_command_printed_as_json_is_relayed_as_json(cloud: Cloud):
    structured = entry("a1", "", STDOUT)
    del structured["textPayload"]
    structured["jsonPayload"] = {"event": "done", "passed": 3}
    cloud.answer("logs", [[structured], []])

    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == '{"event":"done","passed":3}\n'


def test_passed_environment_and_an_omitted_service_account(cloud: Cloud):
    command = [
        argument
        for argument in cloud.command("true", options=("--env=CI", "--env=UNSET"))
        if not argument.startswith("--service-account")
    ]

    completed = subprocess.run(
        command,
        cwd=cloud.repository,
        env=cloud.environment(CI="1"),
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert completed.returncode == 0, completed.stderr
    task = _task(cloud)
    assert "serviceAccountName" not in task
    assert task["containers"][0]["env"] == [{"name": "CI", "value": "1"}]


def test_the_workstation_credentials_variable_never_reaches_the_job(cloud: Cloud):
    key = "/home/operator/.config/agcoord/result-cache-client.json"
    completed = cloud.run(
        "true",
        options=(
            "--env=CI",
            "--env=GOOGLE_APPLICATION_CREDENTIALS",
            "--result-cache-key",
            "/home/operator/keys/other.json",
        ),
        CI="1",
        GOOGLE_APPLICATION_CREDENTIALS=key,
    )

    assert completed.returncode == 0, completed.stderr
    task = _task(cloud)
    assert task["containers"][0]["env"] == [{"name": "CI", "value": "1"}]
    assert task["serviceAccountName"] == RUNNER
    sent = json.dumps(cloud.job())
    assert key not in sent and "other.json" not in sent
    assert "GOOGLE_APPLICATION_CREDENTIALS is not passed" in completed.stderr


def test_a_job_that_cannot_be_created_is_not_started_and_leaves_no_image(cloud: Cloud):
    cloud.state.joinpath("gcloud-fails").write_text("replace")

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert "run jobs replace failed: ERROR: (gcloud) fake gcloud failure" in completed.stderr
    assert cloud.called("run", "jobs", "execute") == []
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()


@pytest.mark.parametrize("terminal_state", ["FAILED", "CANCELLED"])
def test_a_cloud_run_execution_that_ends_before_running_reports_not_started(
    cloud: Cloud,
    terminal_state: str,
):
    cloud.answer("states", ["PENDING", terminal_state])

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()


@pytest.mark.usefixtures("open_log")
def test_stopping_the_executor_cancels_the_execution_and_deletes_the_job(cloud: Cloud):
    cloud.answer("states", ["RUNNING"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        # Cancelling the execution is what stops the container.
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
        calls = cloud.gcloud()
        cancel = calls.index(cloud.called("run", "jobs", "executions", "cancel")[0])
        delete = calls.index(cloud.called("run", "jobs", "delete")[0])
        assert cancel < delete
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


@pytest.mark.usefixtures("open_log")
def test_stopping_the_executor_before_cloud_run_starts_reports_not_started(cloud: Cloud):
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def test_stopping_during_poll_sleep_checks_remote_state_before_reporting_not_started(cloud: Cloud):
    cloud.answer("states", ["RUNNING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def test_a_stop_signal_that_leaves_the_wait_between_polls_running_still_ends_it(cloud: Cloud):
    # A stop signal that arrives just before the executor starts waiting for its next poll
    # does not interrupt that wait; the stand-in puts every SIGTERM in that position.
    cloud.stop_signal_leaves_waits_uninterrupted()
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert "stopped before the Cloud Run execution started" in process.stderr.read()
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


@pytest.mark.usefixtures("open_log")
def test_a_stop_signal_delivered_in_subprocess_finalizer_still_reports_not_started(cloud: Cloud):
    cloud.deliver_stop_in_subprocess_finalizer()
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        stderr = process.stderr.read()
        assert "stopped before the Cloud Run execution started" in stderr
        assert "Traceback" not in stderr
        assert "Exception ignored" not in stderr
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        cloud.reap(process)


@pytest.mark.usefixtures("open_log")
def test_a_stop_signal_that_leaves_an_in_flight_gcloud_wait_running_still_ends_it(cloud: Cloud):
    cloud.stop_signal_leaves_waits_uninterrupted()
    cloud.hold_logging_reads()
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_until_logging_read_held(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert "stopped before the Cloud Run execution started" in process.stderr.read()
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        cloud.release_logging_reads()
        cloud.reap(process)


def test_stopping_fails_closed_when_final_prestart_state_check_fails(cloud: Cloud):
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)
        cloud.fail_times("describe", 5)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
        assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def _run_cleanup_was_requested(cloud: Cloud) -> None:
    assert cloud.wait_for_gcloud("run", "jobs", "executions", "cancel")[4] == execution(cloud)
    assert cloud.wait_for_gcloud("run", "jobs", "delete")[3] == cloud.job_name()
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == cloud.job_image()


def test_a_stop_whose_state_check_never_answers_hands_off_the_cleanup_within_the_grace(
    cloud: Cloud,
):
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",), leader=True)
    try:
        cloud.wait_until_waiting_between_polls(process)
        cloud.provider_answers_state_checks_after(600)

        stop = cloud.stop_as_the_broker_does(process)

        # The executor gives up on the check in time to end by itself, failing closed: it
        # cannot say that nothing started, so the run is not requeued.
        assert not stop.killed
        assert stop.returncode == 128 + signal.SIGTERM
        assert stop.seconds < BROKER_STOP_GRACE_SECONDS
        _run_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_a_kill_during_the_state_check_does_not_leave_the_execution_behind(cloud: Cloud):
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",), leader=True)
    try:
        cloud.wait_until_waiting_between_polls(process)
        cloud.provider_answers_state_checks_after(600)

        # A broker that kills sooner than the executor's own bound ends it mid-check.
        stop = cloud.stop_as_the_broker_does(process, grace=0.3)

        assert stop.killed
        assert stop.returncode == -signal.SIGKILL
        _run_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_a_state_check_answered_within_the_stop_budget_keeps_the_not_started_verdict(
    cloud: Cloud,
):
    cloud.answer("states", ["PENDING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",), leader=True)
    try:
        cloud.wait_until_waiting_between_polls(process)
        # Slower than a second, as a `gcloud` that is slow to start can be, and still in time.
        cloud.provider_answers_state_checks_after(1.3)

        stop = cloud.stop_as_the_broker_does(process)

        assert not stop.killed
        assert stop.returncode == 123
        _run_cleanup_was_requested(cloud)
        # The execution is read before it is cancelled: its state is gone afterwards.
        calls = cloud.gcloud()
        assert max(
            calls.index(call) for call in cloud.called("run", "jobs", "executions", "describe")
        ) < calls.index(cloud.called("run", "jobs", "executions", "cancel")[0])
    finally:
        cloud.reap(process)


def test_a_repeated_stop_signal_cannot_end_the_executor_before_it_hands_off_cleanup(
    cloud: Cloud,
):
    cloud.repeat_the_stop_before_it_is_ignored()
    cloud.answer("states", ["RUNNING"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        assert "Traceback" not in process.stderr.read()
        _run_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_the_project_is_named_on_every_cloud_call(cloud: Cloud):
    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    assert all(f"--project={PROJECT}" in call for call in cloud.gcloud())


def test_gcloud_progress_reports_stay_out_of_the_job_log(cloud: Cloud):
    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    # The executor's standard error is the job's log.  What gcloud says while it works
    # is not about the job, and its console links name the project.
    assert cloud.gcloud()
    for line in GCLOUD_PROGRESS.splitlines():
        assert line not in completed.stderr
    assert "console.cloud.google.com" not in completed.stderr


def test_buffered_stdout_flushed_after_later_stderr_is_not_dropped(cloud: Cloud):
    unbuffered_stderr = {
        "insertId": "err-1",
        "timestamp": "2026-11-11T00:00:25Z",
        "receiveTimestamp": "2026-11-11T00:00:26Z",
        "logName": f"projects/{PROJECT}/logs/{STDERR}",
        "textPayload": "progress on stderr",
    }
    buffered_stdout = {
        "insertId": "out-1",
        "timestamp": "2026-11-11T00:00:03Z",
        "receiveTimestamp": "2026-11-11T00:00:45Z",
        "logName": f"projects/{PROJECT}/logs/{STDOUT}",
        "textPayload": "buffered stdout from start of run",
    }
    cloud.answer("states", ["RUNNING", "RUNNING", "SUCCEEDED"])
    cloud.answer("logs", [[unbuffered_stderr], [buffered_stdout], []])

    completed = cloud.run("python", "-m", "pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert "progress on stderr\n" in completed.stdout
    assert "buffered stdout from start of run\n" in completed.stdout


@pytest.mark.parametrize(
    ("options", "overrides"),
    [
        ((), {"AGCOORD_OVERFLOW_PRIVILEGED": "1"}),
        (("--privileged",), {}),
        (("--privileged",), {"AGCOORD_OVERFLOW_PRIVILEGED": "0"}),
    ],
)
def test_privileged_placement_or_flag_fails_closed_before_building_or_pushing(
    cloud: Cloud,
    options: tuple[str, ...],
    overrides: dict[str, str],
):
    completed = cloud.run("true", options=options, **overrides)

    assert completed.returncode == 125
    assert "privileged" in completed.stderr
    assert cloud.docker() == []
    assert cloud.gcloud() == []


def test_unprivileged_overflow_env_zero_runs_normally_on_cloud_run(cloud: Cloud):
    completed = cloud.run("true", AGCOORD_OVERFLOW_PRIVILEGED="0")

    assert completed.returncode == 0, completed.stderr


def test_chunked_interleaved_output_matches_local_row_emission_order(
    cloud: Cloud, tmp_path: Path
):
    import sys

    program = (
        "import sys\n"
        "print('=== HEADER: 40 entries follow ===', flush=True)\n"
        "print('', flush=True)\n"
        "for i in range(1, 41):\n"
        "    stream = sys.stderr if i % 2 == 0 else sys.stdout\n"
        "    print(f'entry {i:02d}', file=stream, flush=True)\n"
        "print('LONG:' + 'x' * 9000, flush=True)\n"
        "print('=== FOOTER ===', file=sys.stderr, flush=True)\n"
    )
    local_log = tmp_path / "local.log"
    with local_log.open("wb") as combined:
        subprocess.run(
            [sys.executable, "-c", program],
            stdout=combined,
            stderr=combined,
            check=True,
        )
    expected = local_log.read_text(encoding="utf-8")

    cloud.simulate_chunked_logs(chunk_lines=10)
    completed = cloud.run(sys.executable, "-c", program)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == expected


def test_cloud_run_reports_each_stage_once_and_running_until_accepted(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
):
    from agcoord import overflow_gcp_run

    cloud.answer("states", ["PENDING", "RUNNING", "RUNNING", "RUNNING", "SUCCEEDED"])
    reports: list[str] = []
    refusals = [1]

    def recorder(stage: str, say, *, exit_status: int | None = None) -> bool:
        reports.append(stage)
        if stage == "running" and refusals[0] > 0:
            refusals[0] -= 1
            return False
        return True

    monkeypatch.setattr(overflow_gcp_run, "report_stage", recorder)

    assert cloud.run_in_process(monkeypatch, overflow_gcp_run, "true") == 0

    # Cloud Run has no scheduling stage to observe.  The verdict is reported once the
    # execution finished, before its remaining output is drained.
    assert reports == ["image-pushed", "submitted", "running", "running", "command-finished"]


def test_a_requeued_attempt_runs_while_the_cleanup_of_the_attempt_before_it_still_runs(
    cloud: Cloud,
):
    # The broker places a job that did not start again under the same run ID as soon as its
    # executor exits.  The first attempt is stopped while its execution is pending, and its
    # cleanup is held in the job's deletion.
    cloud.answer("states", ["PENDING"])
    first = cloud.start("true")
    second = None
    try:
        cloud.wait_until_waiting_between_polls(first)
        cloud.hold_job_deletions()
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=10) == 123
        cloud.wait_for_gcloud("run", "jobs", "delete")

        second = cloud.start("true")
        cloud.wait_until_waiting_between_polls(second, submissions=2)
        _first_job, second_job = cloud.job_names()
        first_image, second_image = cloud.job_images()

        cloud.release_job_deletions()
        cloud.wait_for_cleanup(first_image)
        # The first attempt's cleanup removed its own job and image tag and nothing else,
        # although the two attempts' images are one image in the registry.
        assert cloud.jobs() == {second_job}
        assert cloud.job_tags() == {second_image}

        cloud.answer("states", ["RUNNING", "SUCCEEDED"])
        assert second.wait(timeout=10) == 0, second.communicate()
        cloud.wait_for_cleanup(second_image)
        assert cloud.jobs() == set()
        assert cloud.job_tags() == set()
    finally:
        cloud.release_job_deletions()
        for process in (first, second):
            if process is not None:
                if process.poll() is None:
                    process.kill()
                process.communicate()


def test_cloud_run_reports_its_verdict_before_draining_the_output(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_run

    events: list[tuple[str, object]] = []
    monkeypatch.setattr(
        overflow_gcp_run,
        "report_stage",
        lambda stage, say, *, exit_status=None: (events.append((stage, exit_status)), True)[1],
    )
    original = overflow_gcp.Gcloud.json

    def recording_json(self, *arguments, **kwargs):
        if arguments[:2] == ("logging", "read"):
            events.append(("logging-read", None))
        return original(self, *arguments, **kwargs)

    monkeypatch.setattr(overflow_gcp.Gcloud, "json", recording_json)
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("task-result.json").write_text(json.dumps({"exitCode": 3}))
    cloud.answer(
        "logs", [[], [entry("a1", "late line one", STDOUT), entry("a2", "late line two", STDOUT)], []]
    )

    rc = cloud.run_in_process(monkeypatch, overflow_gcp_run, "false")
    captured = capsys.readouterr()

    assert rc == 3, captured.err
    assert captured.out == "late line one\nlate line two\n"
    finished = events.index(("command-finished", 3))
    # The drain runs after the broker knows the verdict, under its collection grace.
    assert ("logging-read", None) in events[finished + 1 :]


# With two reports allowed, the last refusal comes once the execution finished.  With the
# production limit, the execution finishes while refused reports are still allowed.
@pytest.mark.parametrize("allowed_reports", [2, None], ids=["limit-reached", "below-limit"])
@pytest.mark.parametrize("final_state", ["FAILED", "SUCCEEDED"])
def test_cloud_run_drains_a_finished_job_when_the_broker_refuses_running(
    cloud: Cloud,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    final_state: str,
    allowed_reports: int | None,
):
    from agcoord import overflow_gcp_run

    reports: list[str] = []

    def recorder(stage: str, say, *, exit_status: int | None = None) -> bool:
        reports.append(stage)
        # As the broker does: it takes no verdict for a job it never recorded as running.
        return stage not in {"running", "command-finished"}

    monkeypatch.setattr(overflow_gcp_run, "report_stage", recorder)
    if allowed_reports is not None:
        monkeypatch.setattr(overflow_gcp_run, "LOST_CONTACT_CHECKS", allowed_reports)
    cloud.answer("states", ["RUNNING", final_state])
    cloud.state.joinpath("task-result.json").write_text(json.dumps({"exitCode": 3}))
    cloud.answer(
        "logs", [[], [entry("a1", "late line one", STDOUT), entry("a2", "late line two", STDOUT)], []]
    )

    rc = cloud.run_in_process(monkeypatch, overflow_gcp_run, "false")
    captured = capsys.readouterr()

    assert captured.out == "late line one\nlate line two\n", captured.err
    assert rc == 125, captured.err
    assert "the broker did not accept that the job is running" in captured.err
    assert "command-finished" not in reports
    cloud.wait_for_gcloud("run", "jobs", "delete")
