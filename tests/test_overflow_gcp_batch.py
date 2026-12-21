"""Behavior of the Google Cloud Batch overflow executor against a test-owned cloud.

The fake cloud is described in ``gcp_fakes``.  The executor itself runs as the real
``python -m agcoord overflow-gcp-batch`` subprocess the broker would start.  Nothing here
contacts a cloud API: running a real Batch job is a benchmark, not a test.
"""

from __future__ import annotations

import io
import json
from pathlib import Path
import signal
import subprocess
import sys
import tarfile

import pytest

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
    expected_wrapped = container_command(["python", "-m", "pytest", "-q"], log_token=token_match.group(1))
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
    """Stands in for the broker's stage callback: records each report and answers it."""

    def __init__(self, refuse_running: int = 0) -> None:
        self.reports: list[str] = []
        self.refuse_running = refuse_running

    def __call__(self, stage: str, say) -> bool:
        self.reports.append(stage)
        if stage == "running" and self.refuse_running > 0:
            self.refuse_running -= 1
            say(f"cannot report stage {stage} to the broker: refused")
            return False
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

    assert recorder.reports == ["image-pushed", "submitted", "scheduled", "running"]


def test_a_running_report_the_broker_did_not_accept_is_sent_again_at_the_next_poll(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from agcoord import overflow_gcp_batch

    cloud.answer("states", ["RUNNING", "RUNNING", "RUNNING", "RUNNING", "SUCCEEDED"])
    recorder = StageRecorder(refuse_running=2)
    monkeypatch.setattr(overflow_gcp_batch, "report_stage", recorder)

    assert cloud.run_in_process(monkeypatch, overflow_gcp_batch, "true") == 0

    assert recorder.reports == ["image-pushed", "submitted", "running", "running", "running"]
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
    sleeps = []
    calls = []
    monkeypatch.setenv('AGCOORD_OVERFLOW_READING', str(cloud.state/'reading'))
    monkeypatch.setenv('AGCOORD_OVERFLOW_ATTEMPT', 'missing-telemetry')
    # The provider has finished. Only the telemetry collection budget advances here.
    monkeypatch.setattr(batch, 'report_stage', lambda *args, **kwargs: True)
    monkeypatch.setattr(batch, 'follow_job', lambda **kwargs: 'SUCCEEDED')
    monkeypatch.setattr(overflow_image.StopSignals, 'sleep', lambda self, seconds: (sleeps.append(seconds), clock.__setitem__(0, clock[0]+seconds)))
    import time
    monkeypatch.setattr(time, 'monotonic', lambda: clock[0])
    original = batch.Gcloud.json
    def read(self, *args, **kwargs):
        if args[:2] == ('logging', 'read'):
            timeout = kwargs.get('timeout')
            calls.append(timeout)
            clock[0] += min(2.0, timeout) if timeout is not None else 2.0
            return []
        return original(self, *args, **kwargs)
    monkeypatch.setattr(batch.Gcloud, 'json', read)
    assert cloud.run_in_process(monkeypatch, batch, 'true') == 0
    assert calls and all(timeout is not None and 0 < timeout <= 5 for timeout in calls)
    assert clock[0] <= 5
    assert len(sleeps) < len(calls), 'no sleep after the final lookup'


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


@pytest.mark.parametrize("declared", [False, True])
@pytest.mark.parametrize("measured", [False, True])
def test_batch_missing_uid_submit_fails_closed(cloud: Cloud, monkeypatch, declared: bool, measured: bool):
    from agcoord import overflow_gcp_batch as batch, overflow_memory

    prep_path = cloud.state / "preparation"
    if declared:
        monkeypatch.setenv("AGCOORD_OVERFLOW_ATTEMPT", "missing-uid")
        monkeypatch.setenv("AGCOORD_OVERFLOW_PREPARATION", str(prep_path))
        if measured:
            monkeypatch.setenv("AGCOORD_OVERFLOW_READING", str(cloud.state / "reading"))
    elif measured:
        return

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
