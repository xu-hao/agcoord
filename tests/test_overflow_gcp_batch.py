"""Behavior of the Google Cloud Batch overflow executor against a test-owned cloud.

The fake cloud is described in ``gcp_fakes``.  The executor itself runs as the real
``python -m agcoord overflow-gcp-batch`` subprocess the broker would start.  Nothing here
contacts a cloud API: running a real Batch job is a benchmark, not a test.
"""

from __future__ import annotations

from collections.abc import Iterator
import io
import json
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import time

import pytest

from agcoord.log_subscription import LEASES, subscribe
from gcp_fakes import (
    ATTEMPT,
    BROKER_STOP_GRACE_SECONDS,
    CONTRACT,
    GCLOUD_PROGRESS,
    JOB_IMAGE_DIGEST,
    MEMORY,
    PROJECT,
    REGISTRY,
    RESOURCES,
    RUNNER,
    RUN_ID,
    TOOLCHAIN_IMAGE,
    Cloud,
    entry,
)


def job_path(cloud: Cloud) -> str:
    """Return the full name of the Batch job of the one attempt a test ran."""
    return f"projects/{PROJECT}/locations/us-central1/jobs/{cloud.job_name()}"


@pytest.fixture
def cloud(tmp_path: Path) -> Cloud:
    return Cloud(tmp_path, "overflow-gcp-batch")


@pytest.fixture
def open_log(cloud: Cloud) -> Iterator[None]:
    """A reader has the job's log open, so the executor reads it at each poll."""
    with subscribe(cloud.broker_state, RUN_ID):
        yield


def test_the_command_runs_as_one_batch_job_sized_to_the_claim(cloud: Cloud):
    cloud.answer(
        "logs",
        [
            [],
            [entry("a1", "collected 3 items"), entry("a2", "...\n")],
            # Cloud Logging returns an entry again when the next read starts at its time.
            [entry("a2", "...\n"), entry("a3", "3 passed")],
            [],
        ],
    )

    completed = cloud.run("python", "-m", "pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "collected 3 items\n...\n3 passed\n"

    job = cloud.job()
    (group,) = job["taskGroups"]
    task = group["taskSpec"]
    import re

    from agcoord.overflow_image import container_command

    assert group["taskCount"] == 1
    assert len(task["runnables"]) == 1
    container = task["runnables"][0]["container"]
    token_match = re.search(r"-v t='([0-9a-f]+)'", container["commands"][1])
    assert token_match is not None
    expected_wrapped = container_command(
        ["python", "-m", "pytest", "-q"], cpus=4, log_token=token_match.group(1)
    )
    assert task["runnables"] == [
        {
            "container": {
                # The machine pulls exactly the image that was built for this job.
                "imageUri": JOB_IMAGE_DIGEST,
                "entrypoint": expected_wrapped[0],
                "commands": expected_wrapped[1:],
                "options": (
                    "--security-opt=no-new-privileges "
                    f"--cpus=4 --memory={MEMORY} --memory-swap={MEMORY}"
                ),
            }
        }
    ]
    assert task["computeResource"] == {"cpuMilli": 4000, "memoryMib": 3072}
    # The machine never runs the task twice, and stops it itself only after the pool's
    # 600-second start wait, its 900-second runtime, and a minute, so the broker ends it
    # first.
    assert task["maxRunDuration"] == "1560s"
    assert task["maxRetryCount"] == 0
    assert job["allocationPolicy"] == {
        "instances": [{"policy": {"provisioningModel": "STANDARD"}}],
        "location": {"allowedLocations": ["regions/us-central1"]},
        "serviceAccount": {"email": RUNNER},
    }
    assert job["logsPolicy"] == {"destination": "CLOUD_LOGGING"}

    submit = cloud.wait_for_gcloud("batch", "jobs", "submit")
    # The job and its image are named after this attempt at the run: the run ID and a
    # token of the attempt's own.
    attempt = submit[3].removeprefix("agcoord-")
    assert ATTEMPT.fullmatch(attempt), submit[3]
    assert {"--location=us-central1", f"--project={PROJECT}", "--config=-"} <= set(submit)
    reads = [call for call in cloud.gcloud() if call[:2] == ["logging", "read"]]
    assert 'labels.job_uid="job-uid-1"' in reads[0][2]
    assert 'log_id("batch_task_logs")' in reads[0][2]

    # The source layer holds the working tree without ignored files.
    stream = io.BytesIO(cloud.state.joinpath("context.tar").read_bytes())
    with tarfile.open(fileobj=stream) as context:
        names = set(context.getnames())
    assert "workspace/tracked.txt" in names
    assert not any("secret.env" in name for name in names)

    # The toolchain and the job image are pushed under the package names the registry's
    # cleanup policies match.
    pushes = [record for record in cloud.docker() if record["argv"][0] == "push"]
    image = f"{REGISTRY}/run:{attempt}"
    assert [record["argv"][-1] for record in pushes] == [TOOLCHAIN_IMAGE, image]

    # Nothing of the job is left behind: the Batch job, the pushed image, the local image.
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")[4] == image
    cloud.wait_for_cleanup(image)
    assert cloud.jobs() == set()
    assert cloud.job_tags() == set()


def test_the_registry_login_never_touches_the_operator_container_configuration(cloud: Cloud):
    completed = cloud.run("true", DOCKER_CONFIG="/operator/docker-config")

    assert completed.returncode == 0, completed.stderr
    records = cloud.docker()
    (login,) = [record for record in records if record["argv"][0] == "login"]
    # The token arrives on standard input, in a private directory removed afterwards.
    assert login["token"] == "fake-access-token"
    assert "fake-access-token" not in " ".join(login["argv"])
    assert login["argv"][-1] == "us-central1-docker.pkg.dev"
    assert login["config"] != "/operator/docker-config"
    assert login["config_is_private_directory"] is True
    assert not Path(login["config"]).exists()
    pushes = [record for record in records if record["argv"][0] == "push"]
    assert {record["config"] for record in pushes} == {login["config"]}
    # Building uses the operator's own configuration, as any local build would.
    builds = [record for record in records if record["argv"][0] == "build"]
    assert {record["config"] for record in builds} == {"/operator/docker-config"}


def test_a_successful_registry_login_adds_nothing_to_the_job_log(cloud: Cloud):
    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    # The token lives in a private directory that is removed after the push, so the
    # container tool's advice about storing credentials does not apply to the operator.
    assert "stored unencrypted" not in completed.stderr
    assert "credential helper" not in completed.stderr


def test_a_refused_registry_login_shows_what_the_container_tool_said(cloud: Cloud):
    cloud.state.joinpath("login-fails").touch()

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert "cannot log in to us-central1-docker.pkg.dev" in completed.stderr
    assert "login denied for this account" in completed.stderr
    assert not any(record["argv"][0] == "push" for record in cloud.docker())
    assert not any(call[:3] == ["batch", "jobs", "submit"] for call in cloud.gcloud())


def test_a_failing_command_exit_status_is_the_executor_exit_status(cloud: Cloud):
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("3")

    completed = cloud.run("false")

    assert completed.returncode == 3, completed.stderr
    task = cloud.wait_for_gcloud("batch", "tasks", "describe")
    assert task[3] == f"{job_path(cloud)}/taskGroups/group0/tasks/0"


@pytest.mark.parametrize(
    ("batch_code", "expected", "message"),
    [
        (50001, 125, "reserved exit code 50001"),
        (50002, 125, "reserved exit code 50002"),
        (50005, 124, "runtime limit"),
    ],
)
def test_batch_reserved_exit_codes_are_never_reported_as_the_command_verdict(
    cloud: Cloud,
    batch_code: int,
    expected: int,
    message: str,
):
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text(str(batch_code))

    completed = cloud.run("true")

    assert completed.returncode == expected
    assert message in completed.stderr


def test_a_job_that_cannot_be_submitted_is_not_started_and_leaves_no_image(cloud: Cloud):
    cloud.state.joinpath("gcloud-fails").write_text("submit")

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert "batch jobs submit failed: ERROR: (gcloud) fake gcloud failure" in completed.stderr
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


@pytest.mark.parametrize(
    ("states", "exit_code"),
    [
        (["QUEUED", "FAILED"], None),
        (["QUEUED", "FAILED"], 50001),
        (["QUEUED", "CANCELLED"], None),
    ],
)
def test_a_batch_job_that_ends_before_running_reports_not_started(
    cloud: Cloud,
    states: list[str],
    exit_code: int | None,
):
    cloud.answer("states", states)
    if exit_code is not None:
        cloud.state.joinpath("exit-code").write_text(str(exit_code))

    completed = cloud.run("true")

    assert completed.returncode == 123
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


def test_a_job_survives_checks_of_its_state_that_fail_for_a_while(cloud: Cloud):
    cloud.answer("states", ["RUNNING", "RUNNING", "SUCCEEDED"])
    cloud.answer("logs", [[entry("a1", "still running")], []])
    cloud.fail_times("describe", 3)

    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "still running\n"
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)


def test_a_job_whose_state_can_no_longer_be_read_ends_without_a_verdict(cloud: Cloud):
    cloud.answer("states", ["RUNNING"])
    cloud.fail_times("describe", 1000)

    completed = cloud.run("true")

    assert completed.returncode == 125
    assert "lost contact with the job" in completed.stderr
    # The job is still deleted, so its machine does not outlive the executor.
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)


def test_claims_without_enforcement_still_size_the_machine(cloud: Cloud):
    contract = {
        name: {"backend": None, "kind": "generic", "mode": "admission-only", "unit": "admission-unit"}
        for name in RESOURCES
    }

    completed = cloud.run("true", AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract))

    assert completed.returncode == 0, completed.stderr
    task = cloud.job()["taskGroups"][0]["taskSpec"]
    # Container security options still apply even when resource limits are admission-only,
    # and the job still gets a machine of the size it claimed.
    assert task["runnables"][0]["container"]["options"] == "--security-opt=no-new-privileges"
    assert task["computeResource"] == {"cpuMilli": 4000, "memoryMib": 3072}


def test_spot_machine_type_and_passed_environment_reach_the_job(cloud: Cloud):
    completed = cloud.run(
        "true",
        options=("--spot", "--machine-type=e2-standard-4", "--env=CI", "--env=UNSET_NAME"),
        CI="1",
    )

    assert completed.returncode == 0, completed.stderr
    job = cloud.job()
    assert job["allocationPolicy"]["instances"] == [
        {"policy": {"provisioningModel": "SPOT", "machineType": "e2-standard-4"}}
    ]
    runnable = job["taskGroups"][0]["taskSpec"]["runnables"][0]
    assert runnable["environment"] == {"variables": {"CI": "1"}}


def test_the_workstation_credentials_variable_never_reaches_the_job(cloud: Cloud):
    key = "/home/operator/.config/agcoord/result-cache-client.json"
    completed = cloud.run(
        "true",
        options=(
            "--env=CI",
            "--env=GOOGLE_APPLICATION_CREDENTIALS",
            "--result-cache-key=/home/operator/keys/other.json",
        ),
        CI="1",
        GOOGLE_APPLICATION_CREDENTIALS=key,
    )

    assert completed.returncode == 0, completed.stderr
    runnable = cloud.job()["taskGroups"][0]["taskSpec"]["runnables"][0]
    assert runnable["environment"] == {"variables": {"CI": "1"}}
    sent = json.dumps(cloud.job())
    assert key not in sent and "other.json" not in sent
    # The job uses its machine's service account; the log says why the variable was dropped.
    assert "GOOGLE_APPLICATION_CREDENTIALS is not passed" in completed.stderr


@pytest.mark.parametrize("executable", [True, False, None])
def test_scratch_mount_and_environment_reach_batch(cloud: Cloud, executable):
    binding = {"backend": "cgroup-v2", "kind": "tmpfs", "mode": "required", "unit": "bytes"}
    if executable is not None:
        binding["exec"] = executable
    completed = cloud.run(
        "true", options=("--env=CI", "--env=TMPDIR", "--env=TMP", "--env=TEMP"),
        CI="1", TMPDIR="/host/scratch", TMP="/host/tmp", TEMP="/host/temp",
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "scratch": 1024, "files": 2000}),
        AGCOORD_OVERFLOW_CONTRACT=json.dumps({
            **CONTRACT, "scratch": binding,
            "files": {"backend": "cgroup-v2", "kind": "inodes", "mode": "required", "unit": "inodes"},
        }),
    )

    assert completed.returncode == 0, completed.stderr
    runnable = cloud.job()["taskGroups"][0]["taskSpec"]["runnables"][0]
    assert f"--tmpfs=/tmp:rw,{('exec,' if executable else '')}size=1024,nr_inodes=2000" in runnable["container"]["options"].split()
    assert runnable["environment"]["variables"] == {
        "CI": "1", "TMPDIR": "/tmp", "TMP": "/tmp", "TEMP": "/tmp"
    }


@pytest.mark.usefixtures("open_log")
def test_stopping_the_executor_deletes_the_batch_job(cloud: Cloud):
    cloud.answer("states", ["RUNNING"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        # Deleting the job is what stops its machine.
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


@pytest.mark.usefixtures("open_log")
def test_stopping_the_executor_before_the_batch_job_runs_reports_not_started(cloud: Cloud):
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def test_a_stop_signal_that_leaves_the_wait_between_polls_running_still_ends_it(cloud: Cloud):
    # A stop signal that arrives just before the executor starts waiting for its next poll
    # does not interrupt that wait; the stand-in puts every SIGTERM in that position.
    cloud.stop_signal_leaves_waits_uninterrupted()
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert "stopped before the Batch job started" in process.stderr.read()
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


@pytest.mark.usefixtures("open_log")
def test_a_stop_signal_delivered_in_subprocess_finalizer_still_reports_not_started(cloud: Cloud):
    cloud.deliver_stop_in_subprocess_finalizer()
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_for_gcloud("logging", "read")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        stderr = process.stderr.read()
        assert "stopped before the Batch job started" in stderr
        assert "Traceback" not in stderr
        assert "Exception ignored" not in stderr
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        cloud.reap(process)


@pytest.mark.usefixtures("open_log")
def test_a_stop_signal_that_leaves_an_in_flight_gcloud_wait_running_still_ends_it(cloud: Cloud):
    cloud.stop_signal_leaves_waits_uninterrupted()
    cloud.hold_logging_reads()
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600")
    try:
        cloud.wait_until_logging_read_held(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 123
        assert "stopped before the Batch job started" in process.stderr.read()
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        cloud.release_logging_reads()
        cloud.reap(process)


def test_stopping_fails_closed_when_final_prestart_state_check_fails(cloud: Cloud):
    cloud.fail_times("describe", 5)
    process = cloud.start("sleep", "600", options=("--poll-interval=60",))
    try:
        cloud.wait_until_waiting_between_polls(process)

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def _batch_cleanup_was_requested(cloud: Cloud) -> None:
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


def test_a_stop_whose_state_check_never_answers_hands_off_the_cleanup_within_the_grace(
    cloud: Cloud,
):
    cloud.answer("states", ["QUEUED"])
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
        _batch_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_a_kill_during_the_state_check_does_not_leave_the_batch_job_behind(cloud: Cloud):
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",), leader=True)
    try:
        cloud.wait_until_waiting_between_polls(process)
        cloud.provider_answers_state_checks_after(600)

        # A broker that kills sooner than the executor's own bound ends it mid-check.
        stop = cloud.stop_as_the_broker_does(process, grace=0.3)

        assert stop.killed
        assert stop.returncode == -signal.SIGKILL
        _batch_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_a_state_check_answered_within_the_stop_budget_keeps_the_not_started_verdict(
    cloud: Cloud,
):
    cloud.answer("states", ["QUEUED"])
    process = cloud.start("sleep", "600", options=("--poll-interval=60",), leader=True)
    try:
        cloud.wait_until_waiting_between_polls(process)
        # Slower than a second, as a `gcloud` that is slow to start can be, and still in time.
        cloud.provider_answers_state_checks_after(1.3)

        stop = cloud.stop_as_the_broker_does(process)

        assert not stop.killed
        assert stop.returncode == 123
        _batch_cleanup_was_requested(cloud)
        # The job is read before it is deleted: its state is gone afterwards.
        calls = cloud.gcloud()
        assert max(calls.index(call) for call in cloud.called("batch", "jobs", "describe")) < (
            calls.index(cloud.called("batch", "jobs", "delete")[0])
        )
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
        _batch_cleanup_was_requested(cloud)
    finally:
        cloud.reap(process)


def test_it_refuses_a_registry_that_is_not_an_artifact_registry_path(cloud: Cloud):
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "agcoord",
            "overflow-gcp-batch",
            f"--project={PROJECT}",
            "--region=us-central1",
            "--registry=docker.io/example",
            "--",
            "true",
        ],
        cwd=cloud.repository,
        env=cloud.environment(),
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 123
    assert "--registry" in completed.stderr
    assert cloud.gcloud() == []


def test_gcloud_progress_reports_stay_out_of_the_job_log(cloud: Cloud):
    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    # The executor's standard error is the job's log.  What gcloud says while it works
    # is not about the job, and its console links name the project.
    assert cloud.gcloud()
    for line in GCLOUD_PROGRESS.splitlines():
        assert line not in completed.stderr
    assert "console.cloud.google.com" not in completed.stderr


def test_lines_indexed_or_flushed_after_a_later_timestamp_are_not_skipped(cloud: Cloud):
    early = {
        "insertId": "early-1",
        "timestamp": "2026-11-11T00:00:02.000100000Z",
        "receiveTimestamp": "2026-11-11T00:00:32.020564748Z",
        "logName": f"projects/{PROJECT}/logs/batch_task_logs",
        "textPayload": "=== host check ===",
    }
    later = {
        "insertId": "later-2",
        "timestamp": "2026-11-11T00:00:30.389899221Z",
        "receiveTimestamp": "2026-11-11T00:00:32.020564748Z",
        "logName": f"projects/{PROJECT}/logs/batch_task_logs",
        "textPayload": "=== running pytest ===",
    }
    cloud.answer(
        "states",
        ["RUNNING", "RUNNING", "SUCCEEDED"],
    )
    cloud.answer(
        "logs",
        [
            # Cloud Logging indexed the later shard of the upload batch first.
            [later],
            [early, later],
            [],
        ],
    )

    completed = cloud.run("pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert "=== host check ===\n" in completed.stdout
    assert "=== running pytest ===\n" in completed.stdout
    assert completed.stdout.count("=== running pytest ===") == 1
    reads = [call[2] for call in cloud.gcloud() if call[:2] == ["logging", "read"]]
    assert all('timestamp>="2026-11-11T00:00:00Z"' in query for query in reads)
    assert any('receiveTimestamp>="2026-11-11T00:00:02Z"' in query for query in reads[1:])


def test_output_arriving_several_polls_after_a_fast_job_finishes_is_still_relayed(
    cloud: Cloud,
):
    cloud.answer("states", ["SUCCEEDED"])
    cloud.answer(
        "logs",
        [
            # First read at completion and first post-finish drain read see nothing yet.
            [],
            [],
            [entry("a1", "235 passed in 0.4s")],
            [],
        ],
    )

    completed = cloud.run("pytest", "-q")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "235 passed in 0.4s\n"


def test_a_configured_build_context_builds_the_toolchain_from_that_directory(cloud: Cloud):
    (cloud.repository / "locks").mkdir()
    (cloud.repository / ".agcoord" / "overflow.json").write_text(
        json.dumps({"dockerfile": ".agcoord/Dockerfile", "context": "locks"}),
        encoding="utf-8",
    )

    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    builds = [record["argv"] for record in cloud.docker() if record["argv"][0] == "build"]
    assert builds[0] == [
        "build",
        "-q",
        "-f",
        str(cloud.repository / ".agcoord" / "Dockerfile"),
        str((cloud.repository / "locks").resolve()),
    ]


@pytest.mark.parametrize(
    ("options", "overrides", "expect_privileged"),
    [
        ((), {}, False),
        ((), {"AGCOORD_OVERFLOW_PRIVILEGED": "0"}, False),
        ((), {"AGCOORD_OVERFLOW_PRIVILEGED": "1"}, True),
        (("--privileged",), {}, True),
        (("--privileged",), {"AGCOORD_OVERFLOW_PRIVILEGED": "0"}, True),
    ],
)
def test_privileged_placement_or_flag_adds_privileged_to_batch_container_options(
    cloud: Cloud,
    options: tuple[str, ...],
    overrides: dict[str, str],
    expect_privileged: bool,
):
    completed = cloud.run("true", options=options, **overrides)

    assert completed.returncode == 0, completed.stderr
    container = cloud.job()["taskGroups"][0]["taskSpec"]["runnables"][0]["container"]
    tokens = container["options"].split()
    if expect_privileged:
        assert "--privileged" in tokens
        assert tokens.count("--privileged") == 1
    else:
        assert "--privileged" not in tokens


def test_an_invalid_privileged_environment_value_is_refused_without_building_or_submitting(
    cloud: Cloud,
):
    completed = cloud.run("true", AGCOORD_OVERFLOW_PRIVILEGED="yes")

    assert completed.returncode == 125
    assert "placement is invalid" in completed.stderr
    assert cloud.docker() == []
    assert cloud.gcloud() == []


def test_chunked_interleaved_output_matches_local_row_emission_order(
    cloud: Cloud, tmp_path: Path
):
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


def test_log_relay_holds_out_of_order_chunks_and_flushes_sequence_gaps(capsys):
    from agcoord.overflow_gcp import LogRelay, follow_job

    polls = iter(
        [
            [
                {
                    "insertId": "late-chunk",
                    "timestamp": "2026-11-11T00:00:05Z",
                    "receiveTimestamp": "2026-11-11T00:00:10Z",
                    "textPayload": "tok1:2:c:third\ntok1:3:c:fourth\n",
                }
            ],
            [
                {
                    "insertId": "late-chunk",
                    "timestamp": "2026-11-11T00:00:05Z",
                    "receiveTimestamp": "2026-11-11T00:00:10Z",
                    "textPayload": "tok1:2:c:third\ntok1:3:c:fourth\n",
                },
                {
                    "insertId": "first-chunk",
                    "timestamp": "2026-11-11T00:00:05Z",
                    "receiveTimestamp": "2026-11-11T00:00:12Z",
                    "textPayload": "tok1:0:c:first\n",
                },
            ],
            [],
        ]
    )

    class StubGcloud:
        def json(self, *args):
            return next(polls, [])

    relay = LogRelay(StubGcloud(), 'log_id("batch_task_logs")', "2026-11-11T00:00:00Z", log_token="tok1")
    states = iter(["RUNNING", "SUCCEEDED"])
    said: list[str] = []
    final = follow_job(
        state=lambda: next(states, "SUCCEEDED"),
        relay=relay.relay,
        finished={"SUCCEEDED"},
        poll_interval=0.0,
        sleep=lambda _seconds: None,
        say=said.append,
        has_pending=relay.has_pending,
        flush=relay.flush,
    )
    assert final == "SUCCEEDED"
    captured = capsys.readouterr()
    assert captured.out == "first\nthird\nfourth\n"
    assert any("missing sequence numbers" in line for line in said)


class StageRecorder:
    """Stands in for the broker's stage callback: records each report and answers it.

    As the broker does, it refuses a command's verdict unless it accepted ``running``.
    """

    def __init__(self, refuse_running: int = 0) -> None:
        self.reports: list[str] = []
        self.shaped_reports: list[tuple[str, str | None]] = []
        self.refuse_running = refuse_running
        self.running_accepted = False

    def __call__(
        self,
        stage: str,
        say,
        *,
        exit_status: int | None = None,
        shape: str | None = None,
    ) -> bool:
        self.reports.append(stage)
        self.shaped_reports.append((stage, shape))
        if stage == "running" and self.refuse_running > 0:
            self.refuse_running -= 1
            say(f"cannot report stage {stage} to the broker: refused")
            return False
        if stage == "running":
            self.running_accepted = True
        if stage == "command-finished":
            return self.running_accepted
        return True


def test_each_stage_is_reported_once_in_order_as_the_job_is_observed(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
):
    from agcoord import overflow_gcp_batch

    # A state seen again, even after another, sends nothing more.
    cloud.answer(
        "states",
        ["QUEUED", "SCHEDULED", "QUEUED", "SCHEDULED", "SCHEDULED", "RUNNING", "RUNNING", "SUCCEEDED"],
    )
    recorder = StageRecorder()
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", recorder)

    assert cloud.run_in_process(monkeypatch, overflow_gcp_batch, "true") == 0

    # The verdict is reported once Batch finished the job, before its output is drained.
    assert recorder.reports == ["image-pushed", "submitted", "scheduled", "running", "command-finished"]


def test_a_running_report_the_broker_did_not_accept_is_sent_again_at_the_next_poll(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp_batch

    cloud.answer("states", ["RUNNING", "RUNNING", "RUNNING", "RUNNING", "SUCCEEDED"])
    recorder = StageRecorder(refuse_running=2)
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", recorder)

    assert cloud.run_in_process(monkeypatch, overflow_gcp_batch, "true") == 0

    assert recorder.reports == [
        "image-pushed", "submitted", "running", "running", "running", "command-finished"
    ]
    assert capsys.readouterr().err.count("cannot report stage running") == 2


def test_a_running_report_never_accepted_ends_the_job_without_a_verdict(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp_batch
    from agcoord.overflow_gcp import LOST_CONTACT_CHECKS

    cloud.answer("states", ["RUNNING"])
    recorder = StageRecorder(refuse_running=LOST_CONTACT_CHECKS)
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", recorder)

    assert cloud.run_in_process(monkeypatch, overflow_gcp_batch, "sleep", "600") == 125

    assert recorder.reports.count("running") == LOST_CONTACT_CHECKS
    assert "the broker did not accept that the job is running" in capsys.readouterr().err
    # Deleting the job is what stops its machine.
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path(cloud)


@pytest.mark.parametrize(("start_wait", "runtime"), [(1, 1), (60, 900), (900, 3600)])
def test_the_provider_limit_ends_after_the_latest_end_the_broker_can_give_a_job(
    start_wait: int, runtime: int
):
    from agcoord.overflow_gcp import PROVIDER_LIMIT_SLACK, provider_run_limit

    # However long the executor takes to see the task running and report it, the task
    # starts no earlier than its placement and the broker accepts the report only before
    # the start wait has passed since placement; the runtime counts from that report.
    latest_report_after_start = start_wait
    latest_end_after_start = latest_report_after_start + runtime
    assert provider_run_limit(start_wait, runtime) >= latest_end_after_start + PROVIDER_LIMIT_SLACK


@pytest.mark.parametrize("boundary", ["-", ".", ".-", "-."])
def test_truncated_job_and_image_tag_names_strip_cut_boundary_punctuation_and_keep_the_attempt(
    boundary: str,
):
    import re

    from agcoord.overflow_gcp import Gcloud, Registry, resource_name
    from agcoord.overflow_gcp_run import NAME_LIMIT

    token = "0123456789ab-deadbeef"
    registry = Registry(REGISTRY, "docker", Gcloud(PROJECT))

    # Cloud Run job names fit within 49 characters ("agcoord-" leaves 41 for the tail).
    run_tail_after_cut = "c" * (41 - len(boundary) - 1 - len(token)) + "-" + token
    long_run_attempt = "dropped-run-prefix" + boundary + run_tail_after_cut
    assert len(f"agcoord-{long_run_attempt}") > NAME_LIMIT
    run_job_name = resource_name("agcoord", long_run_attempt, NAME_LIMIT)
    assert len(run_job_name) <= NAME_LIMIT
    assert run_job_name == f"agcoord-{run_tail_after_cut}"
    assert re.fullmatch(r"[a-z](?:[a-z0-9-]*[a-z0-9])?", run_job_name)

    # Batch job names fit within 63 characters ("agcoord-" leaves 55 for the tail).
    batch_tail_after_cut = "b" * (55 - len(boundary) - 1 - len(token)) + "-" + token
    long_batch_attempt = "dropped-batch-prefix" + boundary + batch_tail_after_cut
    assert len(f"agcoord-{long_batch_attempt}") > 63
    batch_job_name = resource_name("agcoord", long_batch_attempt)
    assert len(batch_job_name) <= 63
    assert batch_job_name == f"agcoord-{batch_tail_after_cut}"
    assert re.fullmatch(r"[a-z](?:[a-z0-9-]*[a-z0-9])?", batch_job_name)

    # Artifact Registry Docker tags fit within 128 characters and never start with "." or "-".
    tag_tail_after_cut = "t" * (128 - len(boundary) - 1 - len(token)) + "-" + token
    long_tag_attempt = "dropped-tag-prefix" + boundary + tag_tail_after_cut
    assert len(long_tag_attempt) > 128
    image = registry.job_image(long_tag_attempt)
    prefix, tag = image.rsplit(":", 1)
    assert prefix == f"{REGISTRY}/run"
    assert len(tag) <= 128
    assert tag == tag_tail_after_cut
    assert re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", tag)


def test_a_requeued_attempt_runs_while_the_cleanup_of_the_attempt_before_it_still_runs(
    cloud: Cloud,
):
    # The broker places a job that did not start again under the same run ID as soon as its
    # executor exits.  The first attempt is stopped while Batch still has it queued, and its
    # cleanup is held in the job's deletion, which Batch can take minutes to finish.
    cloud.answer("states", ["QUEUED"])
    first = cloud.start("true")
    second = None
    try:
        cloud.wait_until_waiting_between_polls(first)
        cloud.hold_job_deletions()
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=10) == 123
        cloud.wait_for_gcloud("batch", "jobs", "delete")

        second = cloud.start("true")
        # Batch accepts the second attempt while it is still deleting the first one.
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


@pytest.mark.parametrize("status", [0, 137])
def test_batch_executor_collects_final_kernel_reading_after_container_exit(cloud: Cloud, status):
    result = cloud.state / "memory-result"
    cloud.answer("memory-readings", [{"limit": MEMORY, "peak": MEMORY // 2, "oom_kill": int(status == 137)}])
    if status:
        cloud.answer("states", ["RUNNING", "FAILED"])
        (cloud.state / "exit-code").write_text(str(status))
    completed = cloud.run("cat", AGCOORD_OVERFLOW_READING=str(result), AGCOORD_OVERFLOW_ATTEMPT="batch-attempt")
    assert completed.returncode == status, completed.stderr
    assert json.loads(result.read_text()) == {"attempt": "batch-attempt", "limit": MEMORY,
                                              "peak": MEMORY // 2, "oom_kill": int(status == 137)}
    steps = cloud.job()["taskGroups"][0]["taskSpec"]["runnables"]
    assert len(steps) == 3 and steps[-1]["alwaysRun"]
    assert "container" not in steps[-1]


def test_batch_prepare_failure_is_refusal_not_command_verdict(cloud: Cloud, monkeypatch):
    result = cloud.state / 'memory-refusal'
    cloud.answer('states', ['RUNNING', 'FAILED'])
    from agcoord import overflow_gcp_batch as batch, overflow_memory
    from agcoord.overflow_image import ContainerLimits, Placement
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(result))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'prepare-failed')
    # Execute the produced VM runnable with a counter-preparation failure. Its
    # actual exit code is what the provider returns, not a guessed legacy code.
    with monkeypatch.context() as preparation:
        preparation.setattr(overflow_memory, 'batch_script', lambda *args: 'exit 1')
        config = batch.job_config(image='test-image', command=['true'],
            placed=Placement('test-run', 60, 60, {'memory':MEMORY}, ContainerLimits(memory=MEMORY)),
            options=batch.BatchOptions('region', None, None, False, [], 1))
    script = config['taskGroups'][0]['taskSpec']['runnables'][0]['script']['text']
    prepared = subprocess.run(['sh', '-c', script], capture_output=True)
    cloud.answer('preparations', [json.loads(prepared.stdout)['agcoord_preparation']])
    (cloud.state / 'exit-code').write_text(str(prepared.returncode))
    completed = cloud.run('true', AGCOORD_OVERFLOW_READING=str(result),
                          AGCOORD_OVERFLOW_ATTEMPT='prepare-failed')
    assert completed.returncode == 123, completed.stderr
    refusal = json.loads((cloud.state/'preparation').read_text())
    assert refusal['attempt'] == 'prepare-failed'
    assert refusal['unavailable'] is True
    assert refusal['reason']


def test_batch_missing_telemetry_has_bounded_requests_and_no_final_sleep(cloud: Cloud, monkeypatch):
    from agcoord import overflow_gcp_batch as batch
    from agcoord import overflow_image
    clock = [0.0]
    output_sleeps = []
    memory_sleeps = []
    output_calls = []
    memory_calls = []
    phase = ['output']
    memory_start = [None]
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(cloud.state/'reading'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'missing-telemetry')
    # The provider has finished. Output drain runs first under its own budget,
    # followed by optional memory telemetry under its separate five-second budget.
    monkeypatch.setattr(batch, 'report_stage', lambda *args, **kwargs: True)
    monkeypatch.setattr(batch, 'follow_job', lambda **kwargs: 'SUCCEEDED')

    def record_sleep(self, seconds):
        if phase[0] == 'memory':
            memory_sleeps.append(seconds)
        else:
            output_sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(overflow_image.StopSignals, 'sleep', record_sleep)
    import time
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    original = batch.Gcloud.json

    def read(self, *args, **kwargs):
        if args[:2] == ('logging', 'read'):
            timeout = kwargs.get('timeout')
            if 'jsonPayload.agcoord_memory:*' in args[2]:
                if phase[0] != 'memory':
                    phase[0] = 'memory'
                    memory_start[0] = clock[0]
                memory_calls.append(timeout)
                clock[0] += min(2.0, timeout) if timeout is not None else 2.0
            else:
                assert phase[0] == 'output', 'output drain must finish before memory telemetry'
                output_calls.append(timeout)
                clock[0] += min(2.0, timeout) if timeout is not None else 2.0
            return []
        return original(self, *args, **kwargs)

    monkeypatch.setattr(batch.Gcloud, 'json', read)
    assert cloud.run_in_process(monkeypatch, batch, 'true') == 0
    assert output_calls and all(timeout is not None and timeout > 5 for timeout in output_calls)
    assert len(output_sleeps) < len(output_calls), 'no sleep after the final output drain lookup'
    assert memory_calls and all(timeout is not None and 0 < timeout <= 5 for timeout in memory_calls)
    assert memory_start[0] is not None and clock[0] - memory_start[0] <= 5
    assert len(memory_sleeps) < len(memory_calls), 'no sleep after the final memory lookup'


def test_batch_oom_before_first_poll_still_collects_its_hit(cloud: Cloud):
    result = cloud.state / 'early-oom-reading'
    cloud.answer('states', ['FAILED'])
    cloud.answer('memory-readings', [{'limit': MEMORY, 'peak': MEMORY, 'oom_kill': 1}])
    (cloud.state / 'exit-code').write_text('137')
    completed = cloud.run('true', AGCOORD_OVERFLOW_READING=str(result),
                          AGCOORD_OVERFLOW_ATTEMPT='early-oom')
    assert completed.returncode == 137, completed.stderr
    assert json.loads(result.read_text())['oom_kill'] == 1
    stages = (cloud.state / 'stages.log').read_text().splitlines()
    assert stages.index('running') < stages.index('command-finished')


def test_measured_batch_command_exit123_is_not_preparation_refusal(cloud: Cloud):
    result = cloud.state / 'memory-result'
    cloud.answer('states', ['RUNNING', 'FAILED'])
    (cloud.state / 'exit-code').write_text('123')
    completed = cloud.run('sh', '-c', 'exit 123', AGCOORD_OVERFLOW_READING=str(result),
                          AGCOORD_OVERFLOW_ATTEMPT='legitimate-123')
    assert completed.returncode == 123, completed.stderr
    assert not result.exists(), 'a command verdict is never a preparation refusal'
    assert 'command-finished' in (cloud.state / 'stages.log').read_text().splitlines()


def test_measured_batch_reading_write_error_keeps_success(cloud: Cloud, monkeypatch):
    from agcoord import overflow_gcp_batch as batch, overflow_memory
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(cloud.state/'memory'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'write-error')
    monkeypatch.setattr(batch, 'report_stage', lambda *args, **kwargs: True)
    cloud.answer('memory-readings', [{'limit':MEMORY,'peak':200000000,'oom_kill':0}])
    def fail(*args):
        raise OSError('optional .memory.next write failed')
    monkeypatch.setattr(overflow_memory, 'write', fail)
    assert cloud.run_in_process(monkeypatch, batch, 'true') == 0


def test_measured_batch_fast_task_lookup_failure_is_not_refusal(cloud: Cloud, monkeypatch):
    from agcoord import overflow_gcp_batch as batch
    from agcoord.overflow_image import ExecutorError
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(cloud.state/'memory'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'lookup-error')
    cloud.answer('states', ['FAILED'])
    def fail(*args, **kwargs):
        raise ExecutorError('task lookup timed out')
    monkeypatch.setattr(batch.BatchJob, 'exit_status', fail)
    assert cloud.run_in_process(monkeypatch, batch, 'true') != 123


def test_measured_batch_defers_flush_until_final_collection():
    from agcoord.overflow_gcp import follow_job
    events = []
    states = iter(['RUNNING', 'SUCCEEDED'])
    follow_job(state=lambda: next(states), relay=lambda: events.append('relay'),
               finished={'SUCCEEDED'}, poll_interval=1, sleep=lambda _: None,
               say=lambda _: None, has_pending=lambda: True,
               flush=lambda: events.append('flush'), on_state=lambda _: None,
               drain_finished=False)
    assert 'relay' in events
    assert 'flush' not in events, 'final collection must see earlier sequence numbers'


def test_measured_batch_missing_preparation_never_guesses_command_verdict(cloud: Cloud):
    result=cloud.state/'reading'
    cloud.answer('states', ['FAILED'])
    cloud.answer('preparations', [None])
    (cloud.state/'exit-code').write_text('1')
    completed=cloud.run('true', AGCOORD_OVERFLOW_READING=str(result), AGCOORD_OVERFLOW_ATTEMPT='missing-preparation')
    assert completed.returncode == 125, completed.stderr
    assert not result.exists(), 'missing preparation evidence never authorizes replay'


@pytest.mark.parametrize("measured", [False, True])
def test_batch_submit_failure_with_preparation_returns_not_started(cloud: Cloud, measured: bool):
    cloud.state.joinpath("gcloud-fails").write_text("submit")
    overrides = {
        "AGCOORD_OVERFLOW_PREPARATION": str(cloud.state / "preparation"),
        "AGCOORD_OVERFLOW_ATTEMPT": "submit-failed",
    }
    if measured:
        overrides["AGCOORD_OVERFLOW_READING"] = str(cloud.state / "reading")

    completed = cloud.run("true", **overrides)

    assert completed.returncode == 123, completed.stderr
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


@pytest.mark.parametrize(
    ("states", "exit_code"),
    [
        (["QUEUED", "CANCELLED"], None),
        (["QUEUED", "FAILED"], None),
        (["QUEUED", "FAILED"], 50001),
        (["QUEUED", "FAILED"], 50005),
    ],
)
def test_batch_unmeasured_prestart_end_with_preparation_returns_not_started(
    cloud: Cloud,
    states: list[str],
    exit_code: int | None,
):
    cloud.answer("states", states)
    if exit_code is not None:
        cloud.state.joinpath("exit-code").write_text(str(exit_code))

    completed = cloud.run(
        "true",
        AGCOORD_OVERFLOW_PREPARATION=str(cloud.state / "preparation"),
        AGCOORD_OVERFLOW_ATTEMPT="cooldown-prestart",
    )

    assert completed.returncode == 123, completed.stderr


def test_batch_preparation_none_entries_does_not_crash(cloud: Cloud, monkeypatch):
    from agcoord import overflow_gcp_batch as batch

    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "none-prep")
    monkeypatch.setenv("AGCOORD_OVERFLOW_PREPARATION", str(cloud.state / "preparation"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))

    class NoneLogsGcloud:
        project = "test-project"

        def json(self, *args, **kwargs):
            return None

    job = batch.BatchJob(NoneLogsGcloud(), "us-central1", "job-name")
    job.uid = "uid-1"
    assert job.preparation() is None


@pytest.mark.parametrize("measured", [False, True])
def test_batch_late_logs_relayed_when_preparation_set(cloud: Cloud, measured: bool):
    cloud.answer("states", ["SUCCEEDED"])
    cloud.answer("logs", [[], [], [entry("a1", "235 passed in 0.4s")], []])
    overrides = {
        "AGCOORD_OVERFLOW_PREPARATION": str(cloud.state / "preparation"),
        "AGCOORD_OVERFLOW_ATTEMPT": "late-logs",
    }
    if measured:
        cloud.answer("memory-readings", [{"limit": MEMORY, "peak": MEMORY // 2, "oom_kill": 0}])
        overrides["AGCOORD_OVERFLOW_READING"] = str(cloud.state / "reading")

    completed = cloud.run("pytest", "-q", **overrides)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "235 passed in 0.4s\n"


@pytest.mark.parametrize(("declared", "measured"), [(False, False), (True, False), (True, True)])
def test_batch_missing_uid_submit_fails_closed(cloud: Cloud, monkeypatch, declared: bool, measured: bool):
    from agcoord import overflow_gcp_batch as batch, overflow_memory

    prep_path = cloud.state / "preparation"
    if declared:
        monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "missing-uid")
        monkeypatch.setenv("AGCOORD_OVERFLOW_PREPARATION", str(prep_path))
        if measured:
            monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))

    original_run = batch.Gcloud.run

    def fake_run(self, *arguments, **kwargs):
        if arguments[:3] == ("batch", "jobs", "submit"):
            return json.dumps({"name": "projects/test/locations/us-central1/jobs/j"})
        return original_run(self, *arguments, **kwargs)

    monkeypatch.setattr(batch.Gcloud, "run", fake_run)
    rc = cloud.run_in_process(monkeypatch, batch, "true")
    assert rc == 125
    if declared:
        assert not overflow_memory.refused()


def test_batch_none_memory_log_read_does_not_abort_telemetry(cloud: Cloud, monkeypatch, capsys):
    from agcoord import overflow_gcp_batch as batch

    reading = cloud.state / "reading"
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "none-memory-read")
    monkeypatch.setenv("AGCOORD_OVERFLOW_PREPARATION", str(cloud.state / "preparation"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(reading))
    monkeypatch.setattr(batch, "report_stage", lambda *args, **kwargs: True)
    cloud.answer("states", ["RUNNING", "SUCCEEDED"])
    cloud.answer("logs", [[], [], [entry("a1", "late output")], []])

    original_json = batch.Gcloud.json
    memory_calls = 0

    def fake_json(self, *arguments, **kwargs):
        nonlocal memory_calls
        if arguments[:2] == ("logging", "read") and "jsonPayload.agcoord_memory:*" in arguments[2]:
            memory_calls += 1
            if memory_calls == 1:
                return None
            return [
                {
                    "labels": {"agcoord-reading": "none-memory-read"},
                    "jsonPayload": {
                        "agcoord_memory": {"limit": MEMORY, "peak": MEMORY // 2, "oom_kill": 0}
                    },
                }
            ]
        return original_json(self, *arguments, **kwargs)

    monkeypatch.setattr(batch.Gcloud, "json", fake_json)
    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    assert rc == 0
    assert json.loads(reading.read_text())["peak"] == MEMORY // 2
    assert capsys.readouterr().out == "late output\n"


@pytest.mark.parametrize("measured", [False, True])
def test_batch_runtime_exceeded_drains_late_logs_without_verdict_warning(cloud: Cloud, measured: bool):
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("50005")
    cloud.answer("logs", [[], [], [entry("a1", "output before timeout")], []])
    overrides = {
        "AGCOORD_OVERFLOW_PREPARATION": str(cloud.state / "preparation"),
        "AGCOORD_OVERFLOW_ATTEMPT": "runtime-exceeded-drain",
    }
    if measured:
        overrides["AGCOORD_OVERFLOW_READING"] = str(cloud.state / "reading")

    completed = cloud.run("pytest", "-q", **overrides)

    assert completed.returncode == 124, completed.stderr
    assert completed.stdout == "output before timeout\n"
    assert "broker did not accept the command verdict" not in completed.stderr


# --- Machine families and the order of machine types to try

GIB = 1024**3
STOCKOUT = (
    "Batch Error: code - CODE_GCE_ZONE_RESOURCE_POOL_EXHAUSTED, description - Instance "
    "'vm-0' creation failed: The zone 'projects/example-project/zones/us-central1-a' does "
    "not have enough resources available to fulfill the request."
)
FAMILY_QUOTA = (
    "Instance 'vm-0' creation failed: Quota 'CPUS_PER_VM_FAMILY' exceeded. Limit: 8.0 in "
    "region us-central1."
)
#: Two machine types to try for the fake cloud's claim of 4 CPUs and 3 GiB, in this order.
TWO_MACHINES = ("--machine-family=c3d-highcpu", "--machine-type=e2-standard-4")


def machine_types(cloud: Cloud) -> list[str | None]:
    """Return the machine type of each Batch job the executor asked for, in order."""
    return [
        job["allocationPolicy"]["instances"][0]["policy"].get("machineType")
        for job in cloud.batch_submissions()
    ]


def placed_with(cloud: Cloud, **resources: int):
    """Return the placement of a job with these claims, as the executor reads it."""
    from agcoord.overflow_image import placement

    resources = {"jobs": 1, **resources}
    contract = {
        name: {"backend": None, "kind": "generic", "mode": "admission-only", "unit": "admission-unit"}
        for name in resources
    }
    return placement(
        cloud.environment(
            AGCOORD_OVERFLOW_RESOURCES=json.dumps(resources),
            AGCOORD_OVERFLOW_CONTRACT=json.dumps(contract),
        )
    )


@pytest.mark.parametrize(
    ("family", "cpus", "memory", "expected"),
    [
        # CPU counts are the family's own steps, not powers of two.
        ("c3d-highcpu", 4, 8 * GIB, "c3d-highcpu-4"),
        ("c3d-highcpu", 5, GIB, "c3d-highcpu-8"),
        ("c3d-highcpu", 17, GIB, "c3d-highcpu-30"),
        ("c3d-highcpu", 31, GIB, "c3d-highcpu-60"),
        ("c3-highcpu", 8, 16 * GIB, "c3-highcpu-8"),
        ("c3-highcpu", 9, GIB, "c3-highcpu-22"),
        ("n2-highcpu", 33, GIB, "n2-highcpu-48"),
        ("c2d-standard", 33, GIB, "c2d-standard-56"),
        # Memory is each machine type's own, not a ratio: c3d-highcpu-30 has 59 GiB.
        ("c3d-highcpu", 30, 59 * GIB, "c3d-highcpu-30"),
        ("c3d-highcpu", 30, 59 * GIB + 1, "c3d-highcpu-60"),
        ("c4d-highcpu", 8, 15 * GIB, "c4d-highcpu-8"),
        ("c4d-highcpu", 8, 16 * GIB, "c4d-highcpu-16"),
        ("c4d-standard", 8, 31 * GIB, "c4d-standard-8"),
        ("c4d-standard", 8, 32 * GIB, "c4d-standard-16"),
        ("c4-standard", 2, 7 * GIB, "c4-standard-2"),
        ("c4-standard", 2, 8 * GIB, "c4-standard-4"),
        ("e2-highcpu", 4, 4 * GIB, "e2-highcpu-4"),
        # More memory than the CPU count has moves to a machine type with more CPUs.
        ("e2-highcpu", 4, 4 * GIB + 1, "e2-highcpu-8"),
        ("c3d-highcpu", 8, 24 * GIB, "c3d-highcpu-16"),
        ("e2-highmem", 2, 100 * GIB, "e2-highmem-16"),
        # A series is all its families: the fewest CPUs first, then the least memory.
        ("c3d", 8, 4 * GIB, "c3d-highcpu-8"),
        ("c3d", 8, 24 * GIB, "c3d-standard-8"),
        ("c3d", 8, 40 * GIB, "c3d-highmem-8"),
        ("c3d", 8, 65 * GIB, "c3d-highmem-16"),
        ("c3d", 17, 200 * GIB, "c3d-highmem-30"),
        ("c3", 9, GIB, "c3-highcpu-22"),
        ("e2", 2, 4 * GIB, "e2-standard-2"),
        ("c4d", 2, 4 * GIB, "c4d-standard-2"),
        ("n4", 2, 4 * GIB, "n4-highcpu-2"),
        ("c2d", 3, 20 * GIB, "c2d-highmem-4"),
        ("n2d", 100, GIB, "n2d-highcpu-128"),
        ("n2", 2, 3 * GIB, "n2-standard-2"),
        ("t2d", 1, 4 * GIB, "t2d-standard-1"),
        # A job that claims no CPUs needs one, and one that claims no memory needs none.
        ("t2a-standard", None, None, "t2a-standard-1"),
        ("c3d-highcpu", None, 20 * GIB, "c3d-highcpu-16"),
        ("e2-standard", 16, None, "e2-standard-16"),
        # Nothing in the family is large enough.
        ("e2-highcpu", 33, GIB, None),
        ("e2-highcpu", 2, 33 * GIB, None),
        ("c3d", 361, GIB, None),
    ],
)
def test_a_machine_family_gives_its_smallest_machine_type_that_holds_the_claim(
    family: str, cpus: int | None, memory: int | None, expected: str | None
):
    from agcoord.overflow_gcp_machines import smallest_shape

    shape = smallest_shape(family, cpus, memory)

    assert (shape.name if shape else None) == expected
    if shape is not None:
        assert shape.vcpus >= (cpus or 1)
        assert shape.memory_mib * 1024**2 >= (memory or 0)


def test_every_listed_machine_family_and_series_is_sized_from_its_own_machine_types():
    from agcoord.overflow_gcp_machines import MACHINE_FAMILIES

    for series in ("e2", "n2", "n2d", "n4", "c2d", "c3", "c3d", "c4", "c4d"):
        families = {f"{series}-{kind}" for kind in ("highcpu", "standard", "highmem")}
        assert families <= set(MACHINE_FAMILIES)
        # A series is exactly the machine types of its families.
        assert {shape.name for shape in MACHINE_FAMILIES[series]} == {
            shape.name for family in families for shape in MACHINE_FAMILIES[family]
        }
    assert {"t2d", "t2d-standard", "t2a", "t2a-standard"} <= set(MACHINE_FAMILIES)
    for name, shapes in MACHINE_FAMILIES.items():
        sizes = [(shape.vcpus, shape.memory_mib) for shape in shapes]
        assert sizes == sorted(sizes), name
        assert all(shape.name.startswith(name) for shape in shapes), name

    def sizes_of(family: str) -> list[tuple[int, int]]:
        return [(shape.vcpus, shape.memory_mib // 1024) for shape in MACHINE_FAMILIES[family]]

    assert sizes_of("c3d-highcpu") == [
        (4, 8), (8, 16), (16, 32), (30, 59), (60, 118), (90, 177), (180, 354), (360, 708)
    ]
    assert sizes_of("c3-highcpu") == [(4, 8), (8, 16), (22, 44), (44, 88), (88, 176), (176, 352)]
    assert sizes_of("e2-highcpu") == [(2, 2), (4, 4), (8, 8), (16, 16), (32, 32)]
    assert sizes_of("c4d-highcpu")[:3] == [(2, 3), (4, 7), (8, 15)]


def test_machine_types_and_families_are_tried_in_the_order_given_each_once(
    cloud: Cloud, capsys: pytest.CaptureFixture[str]
):
    from agcoord.overflow_gcp_batch import machine_candidates

    placed = placed_with(cloud, cpu=8, memory=40 * GIB)
    specs = [
        ("family", "c3d-highcpu"),
        ("type", "n2-standard-16"),
        # No e2-highcpu machine type has 40 GiB, so the family is left out.
        ("family", "e2-highcpu"),
        ("family", "c3d"),
        # The same machine type as the first family gave, and one named twice.
        ("type", "c3d-highcpu-30"),
        ("type", "n2-standard-16"),
    ]

    assert machine_candidates(specs, False, placed) == [
        "c3d-highcpu-30",
        "n2-standard-16",
        "c3d-highmem-8",
    ]
    assert "machine family e2-highcpu has no machine type with 8 CPUs and 40960 MiB" in (
        capsys.readouterr().err
    )
    # Batch's own choice comes last when it is asked for, and alone when nothing is named.
    assert machine_candidates(specs, True, placed)[-2:] == ["c3d-highmem-8", None]
    assert machine_candidates([], False, placed) == [None]
    # A machine type that is named is tried as it is, whatever the claim.
    assert machine_candidates([("type", "e2-micro")], False, placed) == ["e2-micro"]


def test_a_job_that_no_listed_machine_family_holds_is_refused_unless_batch_may_choose(
    cloud: Cloud,
):
    from agcoord.overflow_gcp_batch import machine_candidates
    from agcoord.overflow_image import PlacementRefused

    placed = placed_with(cloud, cpu=64, memory=GIB)
    specs = [("family", "e2-highcpu"), ("family", "e2")]

    with pytest.raises(PlacementRefused, match="64 CPUs and 1024 MiB"):
        machine_candidates(specs, False, placed)
    assert machine_candidates(specs, True, placed) == [None]


@pytest.mark.parametrize(
    ("events", "expected"),
    [
        ([STOCKOUT], "Batch reported a zone without that machine type available"),
        (["The zone does not have enough resources available"], "a zone without that machine"),
        (["Instance creation failed: ZONE_RESOURCE_POOL_EXHAUSTED"], "a zone without that"),
        ([FAMILY_QUOTA], "machine-family quota CPUS_PER_VM_FAMILY is exhausted"),
        (["Instance 'vm-0' creation failed: Quota 'C3_CPUS' exceeded."], "quota C3_CPUS"),
        (["Instance 'vm-0' creation failed: Quota 'E2_CPUS' exceeded."], "quota E2_CPUS"),
        (
            [
                "Job state is set from QUEUED to SCHEDULED for job j-1.",
                "Quota checking process decides to delay scheduling for the job j-1 due to "
                "inadequate quotas [Quota: N2D_CPUS, limit: 8, usage: 8, wanted: 4.].",
            ],
            "machine-family quota N2D_CPUS is exhausted",
        ),
        (["Instance 'vm-0' creation failed: Quota 'N2_CPUS' exceeded."], "quota N2_CPUS"),
        # Quotas that are no family's own: another machine type may meet them too.
        (["Instance 'vm-0' creation failed: Quota 'CPUS_ALL_REGIONS' exceeded."], None),
        (["Instance 'vm-0' creation failed: Quota 'IN_USE_ADDRESSES' exceeded."], None),
        (["Instance 'vm-0' creation failed: Quota 'CPUS' exceeded. Limit: 24.0"], None),
        (["Instance 'vm-0' creation failed: Quota 'COMMITTED_C3_CPUS' exceeded."], None),
        (["inadequate quotas [Quota: PREEMPTIBLE_CPUS, limit: 8, usage: 8, wanted: 4.]"], None),
        (["Job state is set from QUEUED to SCHEDULED for job j-1."], None),
        ([], None),
    ],
)
def test_only_a_shortage_of_the_machine_type_itself_is_a_reason_to_fall_back_at_once(
    events: list[str], expected: str | None
):
    from agcoord.overflow_gcp_batch import machine_shortage

    reason = machine_shortage(events)

    assert (reason is None) if expected is None else (reason is not None and expected in reason)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        (("--machine-family=c9-turbo",), "unknown machine family 'c9-turbo'"),
        (("--machine-family=c3d-highcpu-8",), "unknown machine family 'c3d-highcpu-8'"),
        (("--machine-family=",), "unknown machine family ''"),
        (("--machine-type=",), "'' is not a Compute Engine machine type name"),
        (("--machine-type=  ",), "is not a Compute Engine machine type name"),
        (("--machine-type=C3D-HIGHCPU-8",), "is not a Compute Engine machine type name"),
        (("--machine-type=e2-standard-4,e2-standard-8",), "is not a Compute Engine machine type"),
        (("--machine-type=e2-standard-4", "--fallback-wait=0"), "not a positive number of seconds"),
        (("--fallback-wait=-5",), "not a positive number of seconds"),
        (("--fallback-wait=soon",), "not a positive number of seconds"),
        (("--fallback-wait=nan",), "not a positive number of seconds"),
        (("--fallback-wait=inf",), "not a positive number of seconds"),
        (("--fallback-auto",), "--fallback-auto needs a --machine-type or --machine-family"),
    ],
)
def test_invalid_machine_options_are_refused_before_anything_is_built(
    cloud: Cloud, options: tuple[str, ...], message: str
):
    completed = cloud.run("true", options=options)

    assert completed.returncode == 2
    assert message in completed.stderr
    assert cloud.docker() == []
    assert cloud.gcloud() == []


def test_a_machine_family_sizes_the_one_batch_job_of_a_run_without_fallback(cloud: Cloud):
    completed = cloud.run("true", options=("--spot", "--machine-family=c3d-highcpu"))

    assert completed.returncode == 0, completed.stderr
    # 4 CPUs and 3 GiB fit the family's smallest machine type.
    assert cloud.job()["allocationPolicy"]["instances"] == [
        {"policy": {"provisioningModel": "SPOT", "machineType": "c3d-highcpu-4"}}
    ]
    # One machine type to try is one job, named as it always was.
    assert ATTEMPT.fullmatch(cloud.job_name().removeprefix("agcoord-"))
    assert f"submitted Batch job {cloud.job_name()}; waiting for a machine" in completed.stderr


def test_a_claim_larger_than_every_listed_family_is_refused_before_the_image_is_built(
    cloud: Cloud,
):
    completed = cloud.run(
        "true",
        options=("--machine-family=e2-highcpu", "--machine-family=t2d"),
        AGCOORD_OVERFLOW_RESOURCES=json.dumps({**RESOURCES, "cpu": 64}),
    )

    assert completed.returncode == 125
    assert "machine family e2-highcpu has no machine type with 64 CPUs" in completed.stderr
    assert "no configured machine family has a machine type with 64 CPUs" in completed.stderr
    assert cloud.docker() == []
    assert cloud.gcloud() == []


def test_mixed_machine_options_keep_their_order_across_refused_submissions(cloud: Cloud):
    # Batch refuses the machine type of the first two jobs it is asked for.
    cloud.refuse_submissions(
        "INVALID_ARGUMENT: machine type c3d-highcpu-4 is not available in us-central1",
        "RESOURCE_EXHAUSTED: Quota 'CPUS' exceeded for e2-standard-4",
        None,
    )

    completed = cloud.run(
        "true",
        options=(
            "--machine-family=c3d-highcpu",
            "--machine-type=e2-standard-4",
            # The series gives the machine type the family before it gave, so it adds none.
            "--machine-family=c3d",
            "--machine-type=n2-standard-4",
            "--machine-type=e2-standard-4",
            "--fallback-auto",
        ),
    )

    assert completed.returncode == 0, completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4", "n2-standard-4"]
    # Every job asks Batch for one machine type, which is all the released service takes.
    assert all(
        len(job["allocationPolicy"]["instances"]) == 1 for job in cloud.batch_submissions()
    )
    first, second, third = cloud.job_names()
    assert ATTEMPT.fullmatch(first.removeprefix("agcoord-"))
    assert (second, third) == (f"{first}-f1", f"{first}-f2")
    assert "Batch refused c3d-highcpu-4" in completed.stderr
    assert "falling back to e2-standard-4" in completed.stderr
    assert "Batch refused e2-standard-4" in completed.stderr
    assert "falling back to n2-standard-4" in completed.stderr
    # The image is built and pushed once for all of them.
    cloud.job_image()
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()


def test_batch_chooses_the_machine_last_when_every_listed_one_is_refused(cloud: Cloud):
    cloud.refuse_submissions("INVALID_ARGUMENT: machine type c3d-highcpu-4 is not supported", None)

    completed = cloud.run("true", options=("--machine-family=c3d-highcpu", "--fallback-auto"))

    assert completed.returncode == 0, completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4", None]
    assert "falling back to Batch's own choice of machine type" in completed.stderr


@pytest.mark.parametrize(
    "refusals",
    [
        # Not about the machine: the next machine type would be refused the same way.
        ["PERMISSION_DENIED: batch.jobs.create denied on machine type quota project", None],
        ["fake gcloud failure", None],
        # The last machine type to try has nothing to fall back to.
        [
            "INVALID_ARGUMENT: machine type c3d-highcpu-4 is not supported",
            "INVALID_ARGUMENT: machine type e2-standard-4 is not supported",
        ],
    ],
)
def test_a_submission_refused_for_good_ends_the_attempt_as_not_started(
    cloud: Cloud, refusals: list[str | None]
):
    cloud.refuse_submissions(*refusals)

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 123
    assert len(machine_types(cloud)) == sum(refusal is not None for refusal in refusals)
    assert refusals[len(machine_types(cloud)) - 1] in completed.stderr
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


SHORTAGE = "Batch reported a zone without that machine type available"


def job_path_of(name: str) -> str:
    return f"projects/{PROJECT}/locations/us-central1/jobs/{name}"


def first_call(cloud: Cloud, *prefix: str) -> int:
    """Return the position of the first ``gcloud`` call that starts with ``prefix``."""
    calls = cloud.gcloud()
    return next(index for index, call in enumerate(calls) if call[: len(prefix)] == list(prefix))


@pytest.mark.parametrize(
    ("states", "events", "options", "reason", "cancels"),
    [
        (["QUEUED"], [[STOCKOUT]], (), SHORTAGE, True),
        (
            ["SCHEDULED"],
            [[FAMILY_QUOTA]],
            (),
            "its machine-family quota CPUS_PER_VM_FAMILY is exhausted",
            True,
        ),
        # A job that failed by itself is already at rest, so there is nothing to cancel.
        (["QUEUED", "FAILED"], [], (), "the job failed before it started", False),
        (["QUEUED"], [], ("--fallback-wait=0.2",), "no machine started within 0.2 seconds", True),
    ],
)
def test_a_machine_that_cannot_be_had_gives_way_to_the_next_before_anything_runs(
    cloud: Cloud,
    states: list[str],
    events: list[list[str]],
    options: tuple[str, ...],
    reason: str,
    cancels: bool,
):
    # The first job never runs its command, so it prints nothing.
    cloud.answer_for_job(0, states=states, events=events, logs=[[]])
    cloud.answer_for_job(
        1,
        states=["QUEUED", "SCHEDULED", "RUNNING", "SUCCEEDED"],
        logs=[[entry("a1", "3 passed")], []],
    )

    completed = cloud.run("python", "-m", "pytest", "-q", options=(*TWO_MACHINES, *options))

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "3 passed\n"
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4"]
    first, second = cloud.job_names()
    assert ATTEMPT.fullmatch(first.removeprefix("agcoord-"))
    assert second == f"{first}-f1"
    assert (
        f"falling back from c3d-highcpu-4 ({reason}) to e2-standard-4; "
        f"Batch job {first} never started" in completed.stderr
    )
    assert f"submitted Batch job {second} on e2-standard-4; waiting for a machine" in completed.stderr

    # The first job is cancelled, its history is read once it is at rest, and only then is
    # it deleted and the second asked for.
    calls = cloud.gcloud()
    history = first_call(cloud, "batch", "tasks", "describe", f"{job_path_of(first)}/taskGroups/group0/tasks/0")
    deleted = first_call(cloud, "batch", "jobs", "delete", job_path_of(first))
    resubmitted = first_call(cloud, "batch", "jobs", "submit", second)
    assert history < deleted < resubmitted
    if cancels:
        assert first_call(cloud, "batch", "jobs", "cancel", job_path_of(first)) < history
    else:
        assert not cloud.called("batch", "jobs", "cancel")
    # From then on the output that is read is the second job's, which is the one that ran.
    reads = [call for call in calls[resubmitted:] if call[:2] == ["logging", "read"]]
    assert reads and all('labels.job_uid="job-uid-2"' in call[2] for call in reads)

    # One image serves both jobs, and the broker hears of one job that was submitted once and
    # of the verdict of the one that ran.
    image = cloud.job_image()
    stages = cloud.state.joinpath("stages.log").read_text().split()
    assert stages == ["image-pushed", "submitted", "scheduled", "running", "command-finished"]
    # Nothing is left behind.
    cloud.wait_for_cleanup(image)
    assert cloud.jobs() == set()
    assert cloud.called("batch", "jobs", "delete", job_path_of(second))


#: Histories of a cancelled job whose task started before the cancellation reached it.
STARTED = {
    "run duration": {"status": {"runDuration": "2.500s"}},
    "job event": {"events": [[STOCKOUT], [STOCKOUT], [STOCKOUT, "Job state is set from SCHEDULED to RUNNING for job j-1."]]},
    "task count": {"status": {"taskGroups": {"group0": {"counts": {"RUNNING": "1"}}}}},
    "task state": {"task": {"state": "RUNNING"}},
    "task event": {"task": {"statusEvents": [{"type": "STATUS_CHANGED", "taskState": "RUNNING"}]}},
    "task event text": {
        "task": {"statusEvents": [{"description": "Task state is updated from ASSIGNED to RUNNING"}]}
    },
    # An execution counts whether or not it has an exit code.
    "execution": {"task": {"statusEvents": [{"type": "STATUS_CHANGED", "taskExecution": {}}]}},
}


@pytest.mark.parametrize("history", sorted(STARTED))
def test_a_job_that_started_before_its_cancellation_took_effect_is_never_replaced(
    cloud: Cloud, history: str
):
    # Batch shows the job queued when its state is read again, and the job starts before
    # the cancellation reaches it.  Only its history, once it is cancelled, shows that.
    answers = {"events": [[STOCKOUT]], **STARTED[history]}
    cloud.answer_for_job(0, states=["QUEUED"], **answers)

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 125, completed.stderr
    assert "the job on c3d-highcpu-4 started before its cancellation took effect" in completed.stderr
    assert "falling back from" not in completed.stderr
    # Nothing more is submitted, and the job is deleted only by the cleanup.
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    (name,) = cloud.job_names()
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == job_path_of(name)
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()
    assert len(cloud.called("batch", "jobs", "delete")) == 1


def test_a_cancelled_job_whose_history_cannot_be_read_is_never_replaced(cloud: Cloud):
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    # Every read of the task fails, so nothing says that the job never started.
    cloud.fail_times("tasks", 1000)

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 125, completed.stderr
    assert "cannot confirm that the cancelled job on c3d-highcpu-4 never started" in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert len(cloud.called("batch", "tasks", "describe")) == 3


#: What ``gcloud batch tasks describe`` prints when Batch never created the job's task.
TASK_NOT_FOUND_GCLOUD = (
    'ERROR: (gcloud.batch.tasks.describe) Could not fetch resource: '
    'Resource "{task}" was not found.'
)
TASK_NOT_FOUND_CODE = 'ERROR: (gcloud.batch.tasks.describe) NOT_FOUND: Task "{task}" does not exist.'
#: Status events of a job that stayed in QUEUED until it was cancelled.
QUEUED_AND_CANCELLED_EVENTS = [
    "Job state is set from STATE_UNSPECIFIED to QUEUED for job j-1.",
    "Job state is set from QUEUED to CANCELLATION_IN_PROGRESS for job j-1.",
    "Job state is set from CANCELLATION_IN_PROGRESS to CANCELLED for job j-1.",
]


@pytest.mark.parametrize(
    ("task_error", "extra_events", "job_status", "extra_options"),
    [
        pytest.param(
            TASK_NOT_FOUND_GCLOUD,
            [],
            {},
            ("--fallback-wait=0.2",),
            id="gcloud-resource-not-found-fallback-wait",
        ),
        pytest.param(
            TASK_NOT_FOUND_GCLOUD,
            [STOCKOUT],
            {"runDuration": "0s", "taskGroups": {"group0": {"counts": {"UNEXECUTED": "1"}}}},
            (),
            id="gcloud-resource-not-found-zero-duration-unexecuted",
        ),
        pytest.param(
            TASK_NOT_FOUND_CODE,
            [STOCKOUT],
            {"runDuration": "0.000s", "taskGroups": {"group0": {"counts": {"PENDING": "1", "RUNNING": "0"}}}},
            (),
            id="grpc-not-found-queued-only",
        ),
    ],
)
def test_a_cancelled_queued_job_whose_task_was_never_created_falls_back(
    cloud: Cloud,
    task_error: str,
    extra_events: list[str],
    job_status: dict[str, object],
    extra_options: tuple[str, ...],
):
    cloud.answer_for_job(
        0,
        states=["QUEUED"],
        events=[[*QUEUED_AND_CANCELLED_EVENTS, *extra_events]],
        status=job_status or None,
        task_errors=[task_error],
    )
    cloud.answer_for_job(
        1,
        states=["QUEUED", "SCHEDULED", "RUNNING", "SUCCEEDED"],
        logs=[[entry("a1", "3 passed")], []],
    )

    completed = cloud.run(
        "python", "-m", "pytest", "-q", options=(*TWO_MACHINES, *extra_options)
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "3 passed\n"
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4"]
    first, second = cloud.job_names()
    assert f"falling back from c3d-highcpu-4" in completed.stderr
    assert f"Batch job {first} never started" in completed.stderr
    assert len(cloud.called("batch", "tasks", "describe")) == 1
    history = first_call(
        cloud, "batch", "tasks", "describe", f"{job_path_of(first)}/taskGroups/group0/tasks/0"
    )
    deleted = first_call(cloud, "batch", "jobs", "delete", job_path_of(first))
    resubmitted = first_call(cloud, "batch", "jobs", "submit", second)
    assert history < deleted < resubmitted
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()


@pytest.mark.parametrize(
    ("task_error", "task_raw_stdout"),
    [
        pytest.param(
            "ERROR: (gcloud.batch.tasks.describe) PERMISSION_DENIED: Permission 'batch.tasks.get' denied",
            None,
            id="permission-denied",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.tasks.describe) PERMISSION_DENIED: Caller identity was not found",
            None,
            id="permission-denied-mentioning-not-found",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.tasks.describe) UNAUTHENTICATED: Request had invalid authentication credentials.",
            None,
            id="unauthenticated",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.tasks.describe) INTERNAL: Internal error encountered.",
            None,
            id="transient-500-internal",
        ),
        pytest.param(
            "ERROR: (gcloud.batch.tasks.describe) UNAVAILABLE: Service temporarily unavailable.",
            None,
            id="transient-unavailable",
        ),
        pytest.param(
            None,
            "not-valid-json{",
            id="invalid-json",
        ),
    ],
)
def test_a_cancelled_queued_job_with_non_not_found_task_read_failure_is_never_replaced(
    cloud: Cloud,
    task_error: str | None,
    task_raw_stdout: str | None,
):
    cloud.answer_for_job(
        0,
        states=["QUEUED"],
        events=[[*QUEUED_AND_CANCELLED_EVENTS, STOCKOUT]],
        task_errors=[task_error] if task_error is not None else (),
        task_raw_stdout=[task_raw_stdout] if task_raw_stdout is not None else (),
    )

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 125, completed.stderr
    assert "cannot confirm that the cancelled job on c3d-highcpu-4 never started" in completed.stderr
    assert "falling back from" not in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert len(cloud.called("batch", "tasks", "describe")) == 3


def test_a_cancelled_queued_job_whose_task_read_times_out_is_never_replaced(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_batch as batch

    monkeypatch.setattr(batch, "report_stage", lambda *args, **kwargs: True)
    cloud.answer_for_job(
        0,
        states=["QUEUED"],
        events=[[*QUEUED_AND_CANCELLED_EVENTS, STOCKOUT]],
    )
    real_run = overflow_gcp.subprocess.run

    def timeout_task_describe(command, *args, **kwargs):
        if len(command) >= 4 and command[0] == "gcloud" and command[1:4] == ["batch", "tasks", "describe"]:
            raise subprocess.TimeoutExpired(command, kwargs.get("timeout", 30.0))
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(overflow_gcp.subprocess, "run", timeout_task_describe)

    rc = cloud.run_in_process(monkeypatch, batch, "true", options=TWO_MACHINES)
    captured = capsys.readouterr()

    assert rc == 125, captured.err
    assert "cannot confirm that the cancelled job on c3d-highcpu-4 never started" in captured.err
    assert "falling back from" not in captured.err
    assert machine_types(cloud) == ["c3d-highcpu-4"]


#: Job statuses that do NOT prove a cancelled job with a "not found" task never left QUEUED.
UNPROVEN_QUEUED_HISTORIES: dict[str, dict[str, object]] = {
    "scheduled event": {
        "events": [
            [
                "Job state is set from STATE_UNSPECIFIED to QUEUED for job j-1.",
                "Job state is set from QUEUED to SCHEDULED for job j-1.",
                "Job state is set from SCHEDULED to CANCELLATION_IN_PROGRESS for job j-1.",
                "Job state is set from CANCELLATION_IN_PROGRESS to CANCELLED for job j-1.",
            ]
        ]
    },
    "running event": {
        "events": [
            [
                "Job state is set from STATE_UNSPECIFIED to QUEUED for job j-1.",
                "Job state is set from QUEUED to SCHEDULED for job j-1.",
                "Job state is set from SCHEDULED to RUNNING for job j-1.",
                "Job state is set from RUNNING to CANCELLED for job j-1.",
            ]
        ]
    },
    "succeeded event": {
        "events": [
            [
                "Job state is set from STATE_UNSPECIFIED to QUEUED for job j-1.",
                "Job state is set from QUEUED to SUCCEEDED for job j-1.",
            ]
        ]
    },
    "non-zero runDuration": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"runDuration": "0.500s"},
    },
    "missing statusEvents": {},
    "empty statusEvents": {
        "status": {"statusEvents": []},
    },
    "unreadable statusEvents entry": {
        "status": {"statusEvents": [{"type": "STATUS_CHANGED"}]},
    },
    "non-list statusEvents": {
        "status": {"statusEvents": "invalid"},
    },
    "statusEvents without QUEUED": {
        "events": [["Job cancelled."]],
    },
    "running task count": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"counts": {"RUNNING": "1"}}}},
    },
    "succeeded task count": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"counts": {"SUCCEEDED": "1"}}}},
    },
    "failed task count": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"counts": {"FAILED": "1"}}}},
    },
    "assigned task count": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"counts": {"ASSIGNED": "1"}}}},
    },
    "unexpected task count": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"counts": {"STATE_UNSPECIFIED": "1"}}}},
    },
    "allocated instances": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "status": {"taskGroups": {"group0": {"instances": [{"machineType": "c3d-highcpu-4"}]}}},
    },
    "non-final job state on reread": {
        "events": [QUEUED_AND_CANCELLED_EVENTS],
        "cancelled": ["CANCELLATION_IN_PROGRESS", "CANCELLED", "QUEUED"],
    },
}


@pytest.mark.parametrize("task_error", [TASK_NOT_FOUND_GCLOUD, TASK_NOT_FOUND_CODE], ids=["gcloud-404", "grpc-not-found"])
@pytest.mark.parametrize("history", sorted(UNPROVEN_QUEUED_HISTORIES))
def test_a_not_found_task_without_queued_only_job_history_is_never_replaced(
    cloud: Cloud, history: str, task_error: str
):
    answers = dict(UNPROVEN_QUEUED_HISTORIES[history])
    cloud.answer_for_job(0, states=["QUEUED"], task_errors=[task_error], **answers)

    completed = cloud.run("true", options=(*TWO_MACHINES, "--fallback-wait=0.05"))

    assert completed.returncode == 125, completed.stderr
    assert "falling back from" not in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()


def test_a_job_seen_running_while_it_is_being_cancelled_is_never_replaced(cloud: Cloud):
    # The job starts before the cancellation reaches it, and Batch shows it running once
    # before it shows it cancelled.  Its history, once cancelled, has no trace of that.
    cloud.answer_for_job(
        0, states=["QUEUED"], events=[[STOCKOUT]], cancelled=["RUNNING", "CANCELLED"]
    )

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 125, completed.stderr
    assert (
        "the job on c3d-highcpu-4 started before its cancellation took effect "
        "(Batch showed it RUNNING)" in completed.stderr
    )
    assert "falling back from" not in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    # What the executor saw itself is not asked of the history again.
    assert not cloud.called("batch", "tasks", "describe")
    stages = cloud.state.joinpath("stages.log").read_text().split()
    assert stages == ["image-pushed", "submitted", "running"]


@pytest.mark.parametrize(
    "answer",
    [None, [], "task", {"name": "tasks/0"}, {"status": None}, {"status": []}],
    ids=["null", "list", "text", "no status", "null status", "list status"],
)
def test_a_cancelled_job_whose_task_comes_back_without_a_status_is_never_replaced(
    cloud: Cloud, answer: object
):
    # An answer that is not a task with a status shows no start, and shows no absence of
    # one either.
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]], task_answers=[answer])

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 125, completed.stderr
    assert (
        "cannot confirm that the cancelled job on c3d-highcpu-4 never started "
        "(Batch returned a task without its status)" in completed.stderr
    )
    assert "falling back from" not in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert len(cloud.called("batch", "tasks", "describe")) == 3


@pytest.mark.parametrize(
    ("answer", "refusal"),
    [
        (None, "Batch returned an invalid job"),
        ([], "Batch returned an invalid job"),
        ({"name": "job-name"}, "Batch returned a job without its status"),
        ({"status": None}, "Batch returned a job without its status"),
        ({"status": {}}, "Batch returned a job without its status"),
    ],
    ids=["null", "list", "no status", "null status", "empty status"],
)
def test_a_job_that_comes_back_without_a_status_has_no_history_to_judge(
    answer: object, refusal: str
):
    from agcoord import overflow_gcp_batch as batch

    class Gcloud:
        project = "test-project"

        def __init__(self) -> None:
            self.calls: list[tuple[str, ...]] = []

        def json(self, *arguments: str, **options: object) -> object:
            self.calls.append(arguments)
            return answer

    gcloud = Gcloud()
    job = batch.BatchJob(gcloud, "us-central1", "job-name")

    with pytest.raises(batch.ExecutorError, match=refusal):
        job.start_evidence()
    # The task is not asked for: the job's own answer already says nothing.
    assert [call[:3] for call in gcloud.calls] == [("batch", "jobs", "describe")]


def test_a_job_seen_running_while_fallback_is_decided_counts_as_started_from_then_on(
    cloud: Cloud,
):
    # Batch reports a stockout while the job is queued; the job is running when its state
    # is read again, and its Spot machine is preempted before the next poll.
    cloud.answer_for_job(0, states=["QUEUED", "RUNNING", "FAILED"], events=[[STOCKOUT]])
    cloud.state.joinpath("exit-code").write_text("50001")

    completed = cloud.run("true", options=TWO_MACHINES)

    # The command started, so the run ends without a verdict and is not requeued.
    assert completed.returncode == 125, completed.stderr
    assert "the job on c3d-highcpu-4 started after all" in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert not cloud.called("batch", "jobs", "cancel")
    stages = cloud.state.joinpath("stages.log").read_text().split()
    assert stages == ["image-pushed", "submitted", "running"]


@pytest.mark.parametrize(
    "task",
    [
        {"state": "FAILED", "statusEvents": [{"type": "STATUS_CHANGED", "taskState": "RUNNING"}]},
        {"statusEvents": [{"type": "STATUS_CHANGED", "taskExecution": {}}]},
        {"statusEvents": [{"description": "Task state is updated from RUNNING to FAILED"}]},
    ],
)
def test_a_failed_job_whose_task_ran_without_an_exit_code_is_never_replaced(
    cloud: Cloud, task: dict[str, object]
):
    cloud.answer_for_job(0, states=["QUEUED", "FAILED"], task=task)

    completed = cloud.run("true", options=TWO_MACHINES)

    # The job failed by itself, so it ends as it does without fallback.
    assert completed.returncode == 123
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "falling back" not in completed.stderr
    assert not cloud.called("batch", "jobs", "cancel")


@pytest.mark.parametrize(
    "states",
    [
        # Batch names no state while it reports the stockout.
        ["STATE_UNSPECIFIED", "STATE_UNSPECIFIED", "RUNNING", "SUCCEEDED"],
        # Batch names no state when the state is read again to give the job up.
        ["QUEUED", "STATE_UNSPECIFIED", "RUNNING", "SUCCEEDED"],
    ],
)
def test_a_job_whose_state_batch_does_not_name_is_never_given_up(cloud: Cloud, states: list[str]):
    cloud.answer_for_job(0, states=states, events=[[STOCKOUT]])

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "falling back" not in completed.stderr
    assert not cloud.called("batch", "jobs", "cancel")
    # The job is deleted only by the cleanup, after it has finished.
    deleted = first_call(cloud, *cloud.wait_for_gcloud("batch", "jobs", "delete")[:3])
    assert all(call[:3] != ["batch", "jobs", "describe"] for call in cloud.gcloud()[deleted:])


def test_a_job_that_starts_as_fallback_is_decided_is_followed_and_never_replaced(cloud: Cloud):
    # Batch reports a stockout while the job is queued, and the job is running by the time
    # its state is read again to confirm that it has not started.
    cloud.answer_for_job(0, states=["QUEUED", "RUNNING", "RUNNING", "SUCCEEDED"], events=[[STOCKOUT]])
    cloud.answer("logs", [[entry("a1", "ran once")], []])

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "ran once\n"
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "the job on c3d-highcpu-4 started after all" in completed.stderr
    assert "falling back from" not in completed.stderr
    # The job is deleted only by the cleanup, after it has finished.
    cloud.wait_for_gcloud("batch", "jobs", "delete")
    calls = cloud.gcloud()
    deleted = calls.index(next(call for call in calls if call[:3] == ["batch", "jobs", "delete"]))
    assert all(call[:3] != ["batch", "jobs", "describe"] for call in calls[deleted:])


def test_a_quota_that_is_no_family_s_own_waits_for_the_fallback_wait(cloud: Cloud):
    quota = "Instance 'vm-0' creation failed: Quota 'CPUS_ALL_REGIONS' exceeded. Limit: 32.0"
    cloud.answer_for_job(0, states=["QUEUED", "QUEUED", "QUEUED", "RUNNING", "SUCCEEDED"], events=[[quota]])

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "falling back" not in completed.stderr


def test_a_job_that_failed_after_its_task_ran_is_never_replaced(cloud: Cloud):
    # Batch shows the job failed before the executor ever saw it running, but its task has
    # an exit code, so its machine did run something.
    cloud.answer_for_job(0, states=["QUEUED", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("50001")

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 123
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "falling back" not in completed.stderr


def test_a_job_that_cannot_be_cancelled_keeps_its_place_until_it_can(cloud: Cloud):
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.answer_for_job(1, states=["RUNNING", "SUCCEEDED"])
    # The first cancellation fails, so the job is followed on and nothing else is asked for
    # until a later one is accepted.
    cloud.fail_times("cancel", 1)

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    assert "cannot cancel the job on c3d-highcpu-4" in completed.stderr
    first, second = cloud.job_names()
    calls = cloud.gcloud()
    cancellations = [
        index for index, call in enumerate(calls) if call[:4] == ["batch", "jobs", "cancel", job_path_of(first)]
    ]
    assert len(cancellations) == 2
    assert cancellations[1] < first_call(cloud, "batch", "jobs", "submit", second)
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()


def test_a_job_being_cancelled_is_awaited_until_batch_shows_it_cancelled(cloud: Cloud):
    # After the cancellation is accepted Batch still shows the job waiting, then names no
    # state, then shows the cancellation in progress for a while.
    cloud.answer_for_job(
        0,
        states=["QUEUED"],
        events=[[STOCKOUT]],
        cancelled=[
            "SCHEDULED",
            "STATE_UNSPECIFIED",
            "CANCELLATION_IN_PROGRESS",
            "CANCELLATION_IN_PROGRESS",
            "CANCELLED",
        ],
    )
    cloud.answer_for_job(1, states=["RUNNING", "SUCCEEDED"])

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    first, second = cloud.job_names()
    # The job's history is read only once it is cancelled: five checks of its state after
    # the request, then the job and its task are read for the history.
    calls = cloud.gcloud()
    cancelled = first_call(cloud, "batch", "jobs", "cancel", job_path_of(first))
    history = first_call(cloud, "batch", "tasks", "describe")
    assert [call[:3] for call in calls[cancelled + 1 : history]] == [["batch", "jobs", "describe"]] * 6
    assert history < first_call(cloud, "batch", "jobs", "submit", second)


def test_a_cancelled_job_that_cannot_be_deleted_yet_is_left_to_the_cleanup(cloud: Cloud):
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.answer_for_job(1, states=["RUNNING", "SUCCEEDED"])
    # The cancelled job never started and can no longer start, so a deletion that fails
    # does not hold up the next machine type.
    cloud.fail_times("delete", 1)

    completed = cloud.run("true", options=TWO_MACHINES)

    assert completed.returncode == 0, completed.stderr
    first, second = cloud.job_names()
    assert f"cannot delete Batch job {first} yet" in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4"]
    # Its deletion stayed in the cleanup, which deletes both jobs.
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()
    assert len(cloud.called("batch", "jobs", "delete", job_path_of(first))) == 2


@pytest.mark.parametrize(
    ("second_state", "protocol", "expected"),
    [
        ("QUEUED", False, 123),
        ("SCHEDULED", True, 123),
        ("RUNNING", False, 128 + signal.SIGTERM),
    ],
)
def test_stopping_after_a_fallback_deletes_the_job_in_use_and_keeps_the_stop_verdict(
    cloud: Cloud, second_state: str, protocol: bool, expected: int
):
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.answer_for_job(1, states=[second_state])
    overrides = (
        {
            "AGCOORD_OVERFLOW_PREPARATION": str(cloud.state / "preparation"),
            "AGCOORD_OVERFLOW_ATTEMPT": "stopped-after-fallback",
        }
        if protocol
        else {}
    )
    process = cloud.start("sleep", "600", options=TWO_MACHINES, leader=True, **overrides)
    try:
        # The second job is the one in use once its state has been read.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not (
            len(cloud.job_names()) == 2
            and any(
                call[:3] == ["batch", "jobs", "describe"] and call[3].endswith("-f1")
                for call in cloud.gcloud()
            )
        ):
            assert process.poll() is None, process.communicate()
            time.sleep(0.01)
        first, second = cloud.job_names()

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=10) == expected
        stderr = process.stderr.read()
        assert ("stopped before the Batch job started" in stderr) == (expected == 123)
        second_path = f"projects/{PROJECT}/locations/us-central1/jobs/{second}"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not cloud.called("batch", "jobs", "delete", second_path):
            time.sleep(0.02)
        assert cloud.called("batch", "jobs", "delete", second_path)
        cloud.wait_for_cleanup(cloud.job_image())
        assert cloud.jobs() == set()
        if protocol:
            preparation = json.loads(cloud.state.joinpath("preparation").read_text())
            assert preparation == {"attempt": "stopped-after-fallback", "prepared": False}
    finally:
        cloud.reap(process)


def test_a_last_machine_refused_after_a_fallback_reports_not_started(cloud: Cloud):
    # The first job is deleted unstarted, and Batch refuses the second, which is the last.
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.refuse_submissions(None, "RESOURCE_EXHAUSTED: Quota 'CPUS' exceeded")

    completed = cloud.run(
        "true",
        options=TWO_MACHINES,
        AGCOORD_OVERFLOW_PREPARATION=str(cloud.state / "preparation"),
        AGCOORD_OVERFLOW_ATTEMPT="refused-after-fallback",
    )

    assert completed.returncode == 123
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4"]
    preparation = json.loads(cloud.state.joinpath("preparation").read_text())
    assert preparation == {"attempt": "refused-after-fallback", "prepared": False}
    cloud.wait_for_cleanup(cloud.job_image())
    assert cloud.jobs() == set()


def test_stage_reports_and_measured_evidence_follow_the_job_that_runs_after_a_fallback(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
):
    from agcoord import overflow_gcp_batch

    result = cloud.state / "memory-result"
    # The first job's machine never ran its preparation step.
    cloud.answer_for_job(0, states=["SCHEDULED"], events=[[STOCKOUT]], preparations=[None])
    cloud.answer_for_job(1, states=["QUEUED", "SCHEDULED", "RUNNING", "RUNNING", "SUCCEEDED"])
    cloud.answer("memory-readings", [{"limit": MEMORY, "peak": MEMORY // 2, "oom_kill": 0}])
    recorder = StageRecorder(refuse_running=1)
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", lambda stage, say, **_: recorder(stage, say))
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(result))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "measured-fallback")

    assert cloud.run_in_process(monkeypatch, overflow_gcp_batch, "true", options=TWO_MACHINES) == 0

    # The stages of the run are reported once each, whichever job reached them, and a
    # running report the broker refused is still sent again.
    assert recorder.reports == [
        "image-pushed", "submitted", "scheduled", "running", "running", "command-finished"
    ]
    assert machine_types(cloud) == ["c3d-highcpu-4", "e2-standard-4"]
    assert json.loads(result.read_text())["peak"] == MEMORY // 2
    assert json.loads(cloud.state.joinpath("preparation").read_text())["prepared"] is True


def test_fallback_job_names_stay_distinct_within_the_provider_limit(cloud: Cloud):
    import re

    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.answer_for_job(1, states=["RUNNING", "SUCCEEDED"])

    completed = cloud.run(
        "true", options=TWO_MACHINES, AGCOORD_RUN_ID="check-" + "long-run-name-" * 6 + "0123456789ab"
    )

    assert completed.returncode == 0, completed.stderr
    first, second = cloud.job_names()
    assert first != second and second.endswith("-f1")
    for name in (first, second):
        assert len(name) <= 63
        assert re.fullmatch(r"[a-z](?:[a-z0-9-]*[a-z0-9])?", name)


def test_a_measured_job_that_fails_before_running_is_never_given_another_machine(cloud: Cloud):
    # A measured placement that ends without its preparation evidence fails closed: nothing
    # says that its command did not run, so no other machine type may run it.
    cloud.answer_for_job(0, states=["QUEUED", "FAILED"])
    cloud.answer("preparations", [None])

    completed = cloud.run(
        "true",
        options=TWO_MACHINES,
        AGCOORD_OVERFLOW_READING=str(cloud.state / "reading"),
        AGCOORD_OVERFLOW_ATTEMPT="measured-prestart-failure",
    )

    assert completed.returncode == 125, completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]
    assert "falling back" not in completed.stderr


def test_a_measured_job_whose_machine_prepared_before_the_cancellation_is_never_replaced(
    cloud: Cloud,
):
    # The cancelled job's history shows no start, but its machine reported the preparation
    # step, which on a measured placement is evidence that the task began.
    cloud.answer_for_job(
        0, states=["QUEUED"], events=[[STOCKOUT]], preparations=[{"attempt": "prepared-then-cancelled", "prepared": True}]
    )

    completed = cloud.run(
        "true",
        options=TWO_MACHINES,
        AGCOORD_OVERFLOW_READING=str(cloud.state / "reading"),
        AGCOORD_OVERFLOW_ATTEMPT="prepared-then-cancelled",
    )

    assert completed.returncode == 125, completed.stderr
    assert "its machine reported the preparation step" in completed.stderr
    assert machine_types(cloud) == ["c3d-highcpu-4"]


@pytest.mark.parametrize(
    "state",
    # Batch takes its time to cancel the job that fallback gives up, and may still show
    # it waiting, or name no state, when the stop arrives.
    ["CANCELLATION_IN_PROGRESS", "QUEUED", "STATE_UNSPECIFIED"],
)
def test_a_stop_while_a_job_is_being_cancelled_ends_without_the_not_started_verdict(
    cloud: Cloud, state: str
):
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]], cancelled=[state])
    process = cloud.start("sleep", "600", options=TWO_MACHINES)
    try:
        cloud.wait_for_gcloud("batch", "jobs", "cancel")
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        # Whether the job started is known only once it is cancelled, so the stop does not
        # say that it never did.
        assert process.wait(timeout=10) == 128 + signal.SIGTERM
        assert "stopped before the Batch job started" not in process.stderr.read()
        # The job is deleted by the cleanup, and no other was asked for.
        cloud.wait_for_cleanup(cloud.job_image())
        assert cloud.jobs() == set()
        assert machine_types(cloud) == ["c3d-highcpu-4"]
    finally:
        cloud.reap(process)


# --- Post-run output drain, catch-up pagination, and preparation evidence (#675)


def test_batch_failed_job_drains_complete_output_when_log_requests_exceed_five_seconds(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_batch as batch, overflow_image

    clock = [0.0]
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "slow-logs-attempt")
    monkeypatch.setattr(batch, "report_stage", lambda *args, **kwargs: True)
    monkeypatch.setattr(
        overflow_image.StopSignals,
        "sleep",
        lambda self, seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("2")
    cloud.answer(
        "logs",
        [
            [],
            [
                entry("a1", "=== test session starts ==="),
                entry("a2", "FAILED tests/test_widget.py::test_real_bug"),
                entry("a3", "1 failed in 12.3s"),
            ],
            [],
        ],
    )

    real_run = overflow_gcp.subprocess.run

    def slow_logging_run(command, *args, **kwargs):
        if len(command) >= 3 and command[0] == "gcloud" and command[1:3] == ["logging", "read"]:
            timeout = kwargs.get("timeout")
            # Simulate a Cloud Logging service taking 6.5s per request (> 5s TELEMETRY_SECONDS).
            if timeout is not None and timeout < 6.5:
                clock[0] += timeout
                raise subprocess.TimeoutExpired(command, timeout)
            clock[0] += 6.5
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(overflow_gcp.subprocess, "run", slow_logging_run)

    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 2, captured.err
    assert captured.out == (
        "=== test session starts ===\n"
        "FAILED tests/test_widget.py::test_real_bug\n"
        "1 failed in 12.3s\n"
    )


def test_batch_memory_reading_timeout_still_shows_complete_output(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_batch as batch

    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "slow-memory-attempt")
    monkeypatch.setattr(batch, "report_stage", lambda *args, **kwargs: True)

    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("1")
    cloud.answer(
        "logs",
        [
            # Nothing arrives while running; all output is indexed only after FAILED.
            [],
            [
                entry("a1", "collecting 42 items"),
                entry("a2", "FAILED tests/test_suite.py::test_broken_case"),
            ],
            [],
        ],
    )

    real_run = overflow_gcp.subprocess.run
    post_finish_reads: list[str] = []
    saw_failed = False

    def memory_timeout_run(command, *args, **kwargs):
        nonlocal saw_failed
        if len(command) >= 4 and command[0] == "gcloud":
            if command[1:3] == ["logging", "read"]:
                query = command[3]
                if "jsonPayload.agcoord_memory:*" in query:
                    if saw_failed:
                        post_finish_reads.append("memory")
                    raise subprocess.TimeoutExpired(command, kwargs.get("timeout", 5.0))
                if saw_failed and "agcoord-preparation" not in query and "agcoord_preparation" not in query:
                    post_finish_reads.append("output")
        completed = real_run(command, *args, **kwargs)
        if len(command) >= 4 and command[1:4] == ["batch", "jobs", "describe"]:
            if '"FAILED"' in (completed.stdout or ""):
                saw_failed = True
        return completed

    monkeypatch.setattr(overflow_gcp.subprocess, "run", memory_timeout_run)

    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 1, captured.err
    assert captured.out == "collecting 42 items\nFAILED tests/test_suite.py::test_broken_case\n"
    assert "telemetry unavailable" in captured.err
    assert "no sample recorded" in captured.err
    # Post-finish output drain must run before optional memory telemetry.
    assert "output" in post_finish_reads and "memory" in post_finish_reads
    assert post_finish_reads.index("output") < post_finish_reads.index("memory")


def test_batch_live_log_read_timeouts_report_and_catch_up_page_by_page_without_duplicates(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
):
    from agcoord import overflow_gcp_batch as batch, overflow_image

    # Produce 1,250 lines (more than two 500-entry pages), including shared timestamps across
    # page boundaries, and make the first reads during the run fail before catching up.
    total_lines = 1250
    all_entries = []
    for index in range(total_lines):
        # Group every 5 entries into the same second so pagination crosses timestamp ties.
        sec_total = 1 + (index // 5)
        minute, second = divmod(sec_total, 60)
        ts = f"2026-11-11T00:{minute:02d}:{second:02d}Z"
        all_entries.append(
            {
                "insertId": f"line-{index:04d}",
                "timestamp": ts,
                "receiveTimestamp": ts,
                "logName": f"projects/{PROJECT}/logs/batch_task_logs",
                "textPayload": f"output-line-{index:04d}",
            }
        )

    cloud.answer("states", ["RUNNING", "RUNNING", "RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("1")
    cloud.answer("logs", [all_entries])
    # First two live output reads fail, then catch-up reads page by page.
    cloud.fail_logging_reads(kind="output", times=2, error="DEADLINE_EXCEEDED: slow log read")

    lease = cloud.broker_state / LEASES / f"{RUN_ID}.reader"
    lease.parent.mkdir()
    lease.touch()
    renewed = lease.stat().st_mtime
    monkeypatch.setattr(time, "time", lambda: renewed)
    monkeypatch.setattr(overflow_image.StopSignals, "sleep", lambda self, _seconds: self.check())
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "catchup-attempt")
    monkeypatch.setattr(batch, "report_stage", lambda *_args, **_options: True)
    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 1, captured.err
    expected_lines = [f"output-line-{index:04d}" for index in range(total_lines)]
    assert captured.out.splitlines() == expected_lines
    live_log = captured.err.split("job is FAILED", 1)[0]
    assert "DEADLINE_EXCEEDED" in live_log
    assert "resumed reading job output" in live_log
    output_reads = [
        call
        for call in cloud.called("logging", "read")
        if "agcoord-preparation" not in call[2]
        and "agcoord_preparation" not in call[2]
        and "agcoord_memory" not in call[2]
    ]
    assert any(any(arg.startswith("--limit=") for arg in call) for call in output_reads)
    # Cursor must advance past the job start timestamp while paging through 1,250 entries.
    assert any('timestamp>="2026-11-11T00:00:00Z"' not in call[2] for call in output_reads)


def test_log_relay_paginates_across_same_timestamp_plateau_without_dropping_or_duplicating(
    capsys: pytest.CaptureFixture[str],
):
    import re
    from agcoord.overflow_gcp import LogRelay
    from agcoord.overflow_image import ExecutorError

    # 10 entries all share the exact same timestamp, followed by 3 entries one second later.
    dataset = [
        {
            "insertId": f"same-{i}",
            "timestamp": "2026-11-11T00:00:05Z",
            "receiveTimestamp": "2026-11-11T00:00:06Z",
            "textPayload": f"same-{i}",
        }
        for i in range(10)
    ] + [
        {
            "insertId": f"next-{i}",
            "timestamp": "2026-11-11T00:00:06Z",
            "receiveTimestamp": "2026-11-11T00:00:07Z",
            "textPayload": f"next-{i}",
        }
        for i in range(3)
    ]

    class PagedGcloud:
        def __init__(self) -> None:
            self.calls = 0

        def json(self, *args, **kwargs):
            self.calls += 1
            # Fail once right in the middle of catch-up to prove partial progress is preserved.
            if self.calls == 2:
                raise ExecutorError("transient mid-catchup timeout")
            query = args[2]
            limit = next((int(a.split("=", 1)[1]) for a in args if a.startswith("--limit=")), None)
            ge = re.search(r'\btimestamp>="([^"]+)"', query)
            gt = re.search(r'\btimestamp>"([^"]+)"', query)
            eq = re.search(r'\btimestamp="([^"]+)"', query)
            rows = []
            for item in dataset:
                ts = item["timestamp"]
                if ge and ts < ge.group(1):
                    continue
                if gt and ts <= gt.group(1):
                    continue
                if eq and ts != eq.group(1):
                    continue
                rows.append(item)
            return rows[:limit] if limit is not None else rows

    gcloud = PagedGcloud()
    relay = LogRelay(gcloud, 'log_id("batch_task_logs")', "2026-11-11T00:00:00Z", page_size=4)
    with pytest.raises(ExecutorError, match="transient mid-catchup timeout"):
        relay.relay()
    # First page was already emitted and catch-up cursor preserved.
    assert relay.has_more()
    relay.relay()
    assert not relay.has_more()
    captured = capsys.readouterr()
    assert captured.out.splitlines() == [f"same-{i}" for i in range(10)] + [
        f"next-{i}" for i in range(3)
    ]


def test_batch_slow_preparation_evidence_retries_and_preserves_failed_exit_status(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_batch as batch, overflow_image

    clock = [0.0]
    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "slow-prep-attempt")
    stages: list[tuple[str, int | None]] = []
    monkeypatch.setattr(
        batch,
        "report_stage",
        lambda stage, say, *, exit_status=None: (stages.append((stage, exit_status)), True)[1],
    )
    monkeypatch.setattr(
        overflow_image.StopSignals,
        "sleep",
        lambda self, seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    # Command fails within seconds before any RUNNING poll is observed.
    cloud.answer("states", ["FAILED"])
    cloud.state.joinpath("exit-code").write_text("4")
    cloud.answer("logs", [[entry("a1", "fast command failure output")], []])

    real_run = overflow_gcp.subprocess.run
    prep_calls: list[list[str]] = []

    def slow_prep_run(command, *args, **kwargs):
        if len(command) >= 4 and command[0] == "gcloud" and command[1:3] == ["logging", "read"]:
            query = command[3]
            if "agcoord-preparation" in query or "agcoord_preparation" in query:
                prep_calls.append(list(command))
                timeout = kwargs.get("timeout")
                # Preparation query takes 7.0s (> 5s) AND fails transiently on the first attempt.
                if timeout is not None and timeout < 7.0:
                    clock[0] += timeout
                    raise subprocess.TimeoutExpired(command, timeout)
                clock[0] += 7.0
                if len(prep_calls) == 1:
                    raise subprocess.TimeoutExpired(command, timeout or 7.0)
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(overflow_gcp.subprocess, "run", slow_prep_run)

    rc = cloud.run_in_process(monkeypatch, batch, "false")
    captured = capsys.readouterr()

    # Must end with the command's exit status (4), never 125 (no verdict / interrupted).
    assert rc == 4, captured.err
    assert ("command-finished", 4) in stages
    assert captured.out == "fast command failure output\n"
    assert len(prep_calls) >= 2
    # Lighter preparation query omits the slow jsonPayload existence predicate.
    assert all("jsonPayload.agcoord_preparation:*" not in call[3] for call in prep_calls)


def test_batch_uses_relayed_preparation_entry_without_second_preparation_query(cloud: Cloud):
    attempt = "relayed-prep-attempt"
    prep_entry = {
        "insertId": "prep-0",
        "timestamp": "2026-11-11T00:00:01Z",
        "receiveTimestamp": "2026-11-11T00:00:02Z",
        "logName": f"projects/{PROJECT}/logs/batch_task_logs",
        "labels": {"agcoord-preparation": attempt},
        "jsonPayload": {"agcoord_preparation": {"attempt": attempt, "prepared": True}},
    }
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("3")
    cloud.answer("logs", [[prep_entry, entry("a2", "AssertionError: real failure")], []])
    # Any dedicated preparation query would fail immediately; relayed logs must suffice.
    cloud.fail_logging_reads(kind="preparation", times=100, error="dedicated preparation query timed out")

    completed = cloud.run(
        "pytest",
        "-q",
        AGCOORD_OVERFLOW_PREPARATION=str(cloud.state / "preparation"),
        AGCOORD_OVERFLOW_READING=str(cloud.state / "reading"),
        AGCOORD_OVERFLOW_ATTEMPT=attempt,
    )

    assert completed.returncode == 3, completed.stderr
    assert "AssertionError: real failure\n" in completed.stdout
    prep_queries = [
        call
        for call in cloud.called("logging", "read")
        if "agcoord-preparation" in call[2] or "agcoord_preparation" in call[2]
    ]
    assert prep_queries == []


def test_batch_text_payload_spoofed_preparation_is_not_trusted(cloud: Cloud):
    attempt = "spoofed-prep-attempt"
    spoof = entry(
        "s1",
        json.dumps({"agcoord_preparation": {"attempt": attempt, "prepared": True}}),
    )
    cloud.answer("states", ["FAILED"])
    cloud.state.joinpath("exit-code").write_text("1")
    cloud.answer("logs", [[spoof], []])
    cloud.answer("preparations", [None])

    completed = cloud.run(
        "false",
        AGCOORD_OVERFLOW_PREPARATION=str(cloud.state / "preparation"),
        AGCOORD_OVERFLOW_READING=str(cloud.state / "reading"),
        AGCOORD_OVERFLOW_ATTEMPT=attempt,
    )

    assert completed.returncode == 125, completed.stderr
    assert "without preparation evidence" in completed.stderr


@pytest.mark.parametrize("measured", [False, True])
def test_batch_unreadable_output_prints_manual_gcloud_logging_read_command(
    cloud: Cloud, measured: bool
):
    import shlex

    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("1")
    cloud.fail_logging_reads(kind="output", times=1000, error="UNAVAILABLE: logging backend down")
    overrides = {
        "AGCOORD_OVERFLOW_PREPARATION": str(cloud.state / "preparation"),
        "AGCOORD_OVERFLOW_ATTEMPT": "unreadable-output-attempt",
    }
    if measured:
        overrides["AGCOORD_OVERFLOW_READING"] = str(cloud.state / "reading")

    completed = cloud.run(
        "pytest",
        "-q",
        options=("--account=ops@example.org",),
        **overrides,
    )

    # Known command verdict is preserved even when Cloud Logging output cannot be read.
    assert completed.returncode == 1, completed.stderr
    assert "could not be read from Cloud Logging" in completed.stderr
    marker = "read it later with: "
    assert marker in completed.stderr
    command_line = next(
        line.split(marker, 1)[1] for line in completed.stderr.splitlines() if marker in line
    )
    tokens = shlex.split(command_line)
    assert tokens[:3] == ["gcloud", "logging", "read"]
    assert 'labels.job_uid="job-uid-1"' in tokens[3]
    assert 'log_id("batch_task_logs")' in tokens[3]
    assert 'timestamp>="2026-11-11T00:00:00Z"' in tokens[3]
    assert "--order=asc" in tokens
    assert f"--project={PROJECT}" in tokens
    assert "--account=ops@example.org" in tokens


@pytest.mark.parametrize("readable", [True, False])
def test_batch_drains_output_even_when_the_broker_refuses_the_command_verdict(
    cloud: Cloud,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    readable: bool,
):
    from agcoord import overflow_gcp_batch as batch

    monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "refused-verdict-attempt")
    # The broker accepts every stage but the command verdict, as one that is briefly
    # unreachable when the job finishes.
    monkeypatch.setattr(
        batch,
        "report_stage",
        lambda stage, say, *, exit_status=None: stage != "command-finished",
    )
    cloud.answer("states", ["RUNNING", "FAILED"])
    cloud.state.joinpath("exit-code").write_text("5")
    # Nothing is indexed while the job runs; all of its output arrives after it finished.
    cloud.answer(
        "logs",
        [[], [entry("a1", "collected 7 items"), entry("a2", "FAILED tests/test_x.py::test_y")], []],
    )
    if not readable:
        cloud.fail_logging_reads(kind="output", times=1000, error="UNAVAILABLE: logging down")

    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 5, captured.err
    assert "broker did not accept the command verdict; optional telemetry skipped" in captured.err
    # Optional memory telemetry stays gated on the broker's acceptance.
    assert not any("agcoord_memory" in call[2] for call in cloud.called("logging", "read"))
    if readable:
        assert captured.out == "collected 7 items\nFAILED tests/test_x.py::test_y\n"
    else:
        assert "read it later with: gcloud logging read" in captured.err


def test_unmeasured_batch_reports_its_verdict_before_draining_the_output(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp, overflow_gcp_batch as batch

    events: list[tuple[str, object]] = []
    monkeypatch.setattr(
        batch,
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
    cloud.state.joinpath("exit-code").write_text("3")
    cloud.answer("logs", [[], [entry("a1", "late line one"), entry("a2", "late line two")], []])

    # No preparation protocol: the executor neither measures nor declares.
    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert rc == 3, captured.err
    assert captured.out == "late line one\nlate line two\n"
    finished = events.index(("command-finished", 3))
    # The drain that relays the late output runs after the broker knows the verdict, so it
    # runs under the broker's collection grace rather than the pool's runtime bound.
    assert ("logging-read", None) in events[finished + 1 :]


# With two reports allowed, the last refusal comes once the job finished.  With the
# production limit, the job finishes while refused reports are still allowed.
@pytest.mark.parametrize("allowed_reports", [2, None], ids=["limit-reached", "below-limit"])
@pytest.mark.parametrize("final_state", ["FAILED", "SUCCEEDED"])
def test_batch_drains_a_finished_job_when_the_broker_refuses_running(
    cloud: Cloud,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    final_state: str,
    allowed_reports: int | None,
):
    from agcoord import overflow_gcp_batch as batch

    recorder = StageRecorder(refuse_running=1000)
    monkeypatch.setattr(batch, "report_stage", recorder)
    if allowed_reports is not None:
        monkeypatch.setattr(batch, "LOST_CONTACT_CHECKS", allowed_reports)
    cloud.answer("states", ["RUNNING", final_state])
    cloud.state.joinpath("exit-code").write_text("3")
    cloud.answer("logs", [[], [entry("a1", "late line one"), entry("a2", "late line two")], []])

    rc = cloud.run_in_process(monkeypatch, batch, "pytest", "-q")
    captured = capsys.readouterr()

    assert captured.out == "late line one\nlate line two\n", captured.err
    assert rc == 125, captured.err
    assert "the broker did not accept that the job is running" in captured.err
    assert "command-finished" not in recorder.reports
    cloud.wait_for_gcloud("batch", "jobs", "delete")


# --- Broker CSP placement shape handoff, fallback reconciliation, and `shapes` helper (#706)


def test_broker_placement_shape_is_tried_first_and_host_pass_through_is_ignored(cloud: Cloud):
    from agcoord.overflow_gcp_batch import machine_candidates
    from agcoord.overflow_image import PlacementRefused, placement

    def placed_shape(shape_env: str | None, **resources: int):
        merged = {"jobs": 1, "cpu": 8, "memory": 24 * GIB, **resources}
        contract = {
            name: {
                "backend": None,
                "kind": "generic",
                "mode": "admission-only",
                "unit": "admission-unit",
            }
            for name in merged
        }
        overrides = {
            "AGCOORD_OVERFLOW_RESOURCES": json.dumps(merged),
            "AGCOORD_OVERFLOW_CONTRACT": json.dumps(contract),
        }
        if shape_env is not None:
            overrides["AGCOORD_PLACEMENT_SHAPE"] = shape_env
        return placement(cloud.environment(**overrides))

    specs = [
        ("family", "n2d"),
        ("family", "c3d"),
        ("type", "e2-standard-8"),
    ]
    # Concrete broker-selected shape comes first ahead of configured fallback families,
    # and duplicate entries produced by `--machine-family` are deduplicated.
    assert machine_candidates(specs, False, placed_shape("c3d-standard-8")) == [
        "c3d-standard-8",
        "n2d-standard-8",
        "e2-standard-8",
    ]
    # Without `--machine-family` / `--machine-type`, a concrete broker shape still launches
    # that exact machine type rather than Batch's generic auto choice.
    assert machine_candidates([], False, placed_shape("c3d-standard-8")) == ["c3d-standard-8"]
    # Synthesized continuous pass-through `"host"` leaves legacy machine candidate selection intact.
    assert machine_candidates(specs, False, placed_shape("host")) == [
        "n2d-standard-8",
        "c3d-standard-8",
        "e2-standard-8",
    ]
    assert machine_candidates([], False, placed_shape("host")) == [None]

    # Malformed non-host placement shape fails closed before building or submitting.
    with pytest.raises(PlacementRefused, match="AGCOORD_PLACEMENT_SHAPE"):
        machine_candidates([], False, placed_shape("not_a_machine_type"))


def test_placement_shape_launches_primary_without_fallback_shape_override(cloud: Cloud):
    completed = cloud.run(
        "true",
        options=("--spot", "--machine-family=n2d", "--machine-family=c3d"),
        AGCOORD_PLACEMENT_SHAPE="c3d-standard-4",
    )

    assert completed.returncode == 0, completed.stderr
    assert machine_types(cloud) == ["c3d-standard-4"]
    assert not (cloud.state / "stage-shapes.log").exists()


def test_fallback_from_broker_placement_shape_reports_launched_shape_to_broker(
    cloud: Cloud,
):
    # Primary broker-selected shape hits stockout while QUEUED; executor cancels it after
    # confirming never-started and launches fallback `n2d-highcpu-4`.
    cloud.answer_for_job(0, states=["QUEUED"], events=[[STOCKOUT]])
    cloud.answer_for_job(
        1,
        states=["QUEUED", "SCHEDULED", "RUNNING", "SUCCEEDED"],
        logs=[[entry("a1", "ran on fallback")], []],
    )

    completed = cloud.run(
        "python",
        "-m",
        "pytest",
        "-q",
        options=("--spot", "--machine-family=c3d", "--machine-family=n2d"),
        AGCOORD_PLACEMENT_SHAPE="c3d-highcpu-4",
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "ran on fallback\n"
    assert machine_types(cloud) == ["c3d-highcpu-4", "n2d-highcpu-4"]
    shape_reports = (cloud.state / "stage-shapes.log").read_text(encoding="utf-8").splitlines()
    assert "submitted:n2d-highcpu-4" in shape_reports


def test_refused_primary_submission_falls_back_and_reconciles_launched_shape_even_when_submitted_retried(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
):
    from agcoord import overflow_gcp_batch as batch

    cloud.refuse_submissions(
        "RESOURCE_EXHAUSTED: ZONE_RESOURCE_POOL_EXHAUSTED for c3d-highcpu-4",
        None,
    )
    cloud.answer("states", ["SCHEDULED", "RUNNING", "SUCCEEDED"])

    shaped: list[tuple[str, str | None]] = []
    refuse_first_submitted = True

    def recording_report(
        stage: str,
        say,
        *,
        exit_status: int | None = None,
        shape: str | None = None,
    ) -> bool:
        nonlocal refuse_first_submitted
        shaped.append((stage, shape))
        if stage == "submitted" and refuse_first_submitted:
            refuse_first_submitted = False
            say("simulated transient submitted refusal")
            return False
        return True

    monkeypatch.setattr(batch, "report_stage", recording_report)
    monkeypatch.setenv("AGCOORD_PLACEMENT_SHAPE", "c3d-highcpu-4")

    rc = cloud.run_in_process(
        monkeypatch,
        batch,
        "true",
        options=("--machine-family=c3d", "--machine-family=n2d"),
    )

    assert rc == 0
    assert machine_types(cloud) == ["c3d-highcpu-4", "n2d-highcpu-4"]
    # First `submitted` failed transiently; `scheduled` (or retried `submitted`) carries
    # `n2d-highcpu-4`, and once accepted `running` needs no duplicate shape override.
    assert ("submitted", "n2d-highcpu-4") in shaped
    accepted_shapes = [shape for _stage, shape in shaped if shape is not None]
    assert accepted_shapes[0] == "n2d-highcpu-4"


def test_shapes_subcommand_emits_valid_provider_neutral_catalog_ready_for_broker_config():
    from agcoord.config import parse_broker_config

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "agcoord",
            "overflow-gcp-batch",
            "shapes",
            "--machine-family=c3d",
            "--machine-family=n2d-standard",
            "--spot",
            "--max-cpu=16",
            "--max-memory=64G",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    shapes = json.loads(completed.stdout)
    assert isinstance(shapes, list) and len(shapes) > 0
    names = [entry["name"] for entry in shapes]
    # Exact deduplication and bounded sizes (`<= 16` vCPUs, `<= 64 GiB` RAM):
    # `c3d-highmem-16` (128 GiB) and 30+ vCPU `c3d` shapes are excluded.
    assert names == [
        "c3d-highcpu-4",
        "c3d-standard-4",
        "c3d-highmem-4",
        "c3d-highcpu-8",
        "c3d-standard-8",
        "c3d-highmem-8",
        "c3d-highcpu-16",
        "c3d-standard-16",
        "n2d-standard-2",
        "n2d-standard-4",
        "n2d-standard-8",
        "n2d-standard-16",
    ]
    by_name = {entry["name"]: entry for entry in shapes}
    assert by_name["c3d-standard-8"]["supply"] == {"cpu": 8, "memory": 32 * GIB}
    assert by_name["c3d-standard-8"]["consume"] == {
        "cpu": 8,
        "family:c3d:cpu": 8,
        "jobs": 1,
    }
    assert by_name["n2d-standard-8"]["consume"] == {
        "cpu": 8,
        "family:n2d:cpu": 8,
        "jobs": 1,
    }
    # Relative cost ordering within a vCPU tier: highcpu < standard < highmem.
    assert (
        by_name["c3d-highcpu-8"]["cost"]
        < by_name["c3d-standard-8"]["cost"]
        < by_name["c3d-highmem-8"]["cost"]
    )
    # Spot catalog costs strictly less than standard catalog for the same shape.
    standard_run = subprocess.run(
        [
            sys.executable,
            "-m",
            "agcoord",
            "overflow-gcp-batch",
            "shapes",
            "--machine-family=c3d-standard",
            "--max-cpu=8",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert standard_run.returncode == 0, standard_run.stderr
    standard_by_name = {entry["name"]: entry for entry in json.loads(standard_run.stdout)}
    assert by_name["c3d-standard-8"]["cost"] < standard_by_name["c3d-standard-8"]["cost"]

    # Ready to merge directly into `config.json` and pass strict `parse_broker_config`.
    broker_doc = {
        "capacities": {"jobs": 2, "cpu": 4},
        "overflow_pools": [
            {
                "name": "gcp-batch",
                "capacities": {
                    "jobs": 8,
                    "cpu": 32,
                    "family:c3d:cpu": 16,
                    "family:n2d:cpu": 16,
                },
                "shapes": shapes,
                "executor": [
                    "agc",
                    "overflow-gcp-batch",
                    "--project",
                    PROJECT,
                    "--region",
                    "us-central1",
                    "--registry",
                    REGISTRY,
                    "--spot",
                    "--machine-family",
                    "c3d",
                    "--machine-family",
                    "n2d-standard",
                ],
                "max_runtime": 3600,
            }
        ],
    }
    parsed = parse_broker_config(json.dumps(broker_doc))
    assert len(parsed.overflow_pools[0]["shapes"]) == len(shapes)


@pytest.mark.parametrize(
    ("argv", "expected_message"),
    [
        ((), "--machine-family"),
        (("--machine-family=unknown",), "unknown machine family"),
        (("--machine-family=c3d", "--max-cpu=0"), "positive whole CPU count"),
        (("--machine-family=c3d", "--max-memory=invalid"), "byte count"),
        (
            ("--machine-family=c3d", "--max-cpu=2"),
            "no machine shapes in c3d fit the requested --max-cpu / --max-memory bounds",
        ),
    ],
)
def test_shapes_subcommand_refuses_invalid_or_empty_filters(
    argv: tuple[str, ...], expected_message: str
):
    completed = subprocess.run(
        [sys.executable, "-m", "agcoord", "overflow-gcp-batch", "shapes", *argv],
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 2
    assert expected_message in completed.stderr
    assert completed.stdout == ""
