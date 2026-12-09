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
    BROKER_STOP_GRACE_SECONDS,
    CONTRACT,
    GCLOUD_PROGRESS,
    JOB_IMAGE,
    JOB_IMAGE_DIGEST,
    MEMORY,
    PROJECT,
    RESOURCES,
    RUN_ID,
    RUNNER,
    TOOLCHAIN_IMAGE,
    Cloud,
    entry,
)


JOB = f"projects/{PROJECT}/locations/us-central1/jobs/agcoord-{RUN_ID}"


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
    assert submit[3] == f"agcoord-{RUN_ID}"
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
    assert [record["argv"][-1] for record in pushes] == [TOOLCHAIN_IMAGE, JOB_IMAGE]

    # Nothing of the job is left behind: the Batch job, the pushed image, the local image.
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
    deleted = cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    assert deleted[4] == JOB_IMAGE
    assert "--delete-tags" in deleted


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
    assert task[3] == f"{JOB}/taskGroups/group0/tasks/0"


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
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
    assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")


def test_a_job_survives_checks_of_its_state_that_fail_for_a_while(cloud: Cloud):
    cloud.answer("states", ["RUNNING", "RUNNING", "SUCCEEDED"])
    cloud.answer("logs", [[entry("a1", "still running")], []])
    cloud.fail_times("describe", 3)

    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == "still running\n"
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB


def test_a_job_whose_state_can_no_longer_be_read_ends_without_a_verdict(cloud: Cloud):
    cloud.answer("states", ["RUNNING"])
    cloud.fail_times("describe", 1000)

    completed = cloud.run("true")

    assert completed.returncode == 125
    assert "lost contact with the job" in completed.stderr
    # The job is still deleted, so its machine does not outlive the executor.
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB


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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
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
        assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
        assert cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate()


def _batch_cleanup_was_requested(cloud: Cloud) -> None:
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB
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
    assert cloud.wait_for_gcloud("batch", "jobs", "delete")[3] == JOB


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
