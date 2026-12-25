"""Behavior of the images the overflow executors leave on this machine, and of its build cache.

An executor builds a placed job's images in this machine's container tool.  The tests use the
fake cloud of ``gcp_fakes``, whose container tool keeps an image store and a build cache, and
run each executor as the real subprocess the broker would start.
"""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import time

import pytest

from gcp_fakes import REGISTRY, Cloud


OTHER_REGISTRY = "europe-west1-docker.pkg.dev/other-project/agcoord-overflow"
FIRST_TOOLCHAIN = "ab" * 32
SECOND_TOOLCHAIN = "ef" * 32
THIRD_TOOLCHAIN = "01" * 32
#: The first state of a job the pool has accepted but not started, and the states that end it.
WAITING = {"overflow-gcp-batch": ["QUEUED"], "overflow-gcp-run": ["PENDING"]}
FINISHING = ["RUNNING", "SUCCEEDED"]


@pytest.fixture
def cloud(tmp_path: Path) -> Cloud:
    return Cloud(tmp_path, "overflow-gcp-batch")


@pytest.fixture(params=["overflow-gcp-batch", "overflow-gcp-run"])
def each_cloud(request: pytest.FixtureRequest, tmp_path: Path) -> Cloud:
    """Each Google Cloud executor in turn: they remove the job's image at their own step."""
    return Cloud(tmp_path, request.param)


def toolchain(image_id: str, registry: str = REGISTRY) -> set[str]:
    """Return the local tags of the toolchain with this ID that a pool's registry is sent."""
    return {f"agcoord-toolchain:{image_id[:24]}", f"{registry}/toolchain:{image_id[:24]}"}


def job_images(cloud: Cloud) -> set[str]:
    return {tag for tag in cloud.local_images() if tag.startswith(f"{REGISTRY}/run:")}


def passes(completed: subprocess.CompletedProcess[str]) -> subprocess.CompletedProcess[str]:
    assert completed.returncode == 0, completed.stderr
    return completed


def test_the_job_image_leaves_this_machine_once_the_pool_has_accepted_the_job(
    each_cloud: Cloud,
):
    cloud = each_cloud
    cloud.answer("states", WAITING[cloud.executor])
    process = cloud.start("true")
    try:
        cloud.wait_until_waiting_between_polls(process)
        # The pool pulls the job's image from its registry, so only the toolchain stays here,
        # while the job still waits to start.
        deadline = time.monotonic() + 10
        while job_images(cloud):
            assert time.monotonic() < deadline, cloud.local_images()
            time.sleep(0.01)
        assert process.poll() is None, process.communicate()

        assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)
        assert cloud.job_tags() == {cloud.job_image()}

        cloud.answer("states", FINISHING)
        assert process.wait(timeout=10) == 0, process.communicate()
    finally:
        cloud.reap(process)
    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


def test_a_superseded_toolchain_leaves_this_machine_once_its_successor_is_pushed(cloud: Cloud):
    passes(cloud.run("true"))
    cloud.change_toolchain(SECOND_TOOLCHAIN)

    passes(cloud.run("true"))

    assert cloud.local_images() == toolchain(SECOND_TOOLCHAIN)


def test_each_pool_and_repository_keeps_its_own_current_toolchain(cloud: Cloud, tmp_path: Path):
    passes(cloud.run("true"))
    cloud.change_toolchain(SECOND_TOOLCHAIN)
    passes(cloud.run("true", options=(f"--registry={OTHER_REGISTRY}",), AGCOORD_OVERFLOW_POOL="other"))
    # Another repository sends its own toolchain to the first pool.
    other = tmp_path / "other-repository"
    subprocess.run(["git", "clone", "-q", str(cloud.repository), str(other)], check=True)
    cloud.change_toolchain(THIRD_TOOLCHAIN)
    passes(
        subprocess.run(
            cloud.command("true"),
            cwd=other,
            env=cloud.environment(),
            capture_output=True,
            text=True,
            timeout=60,
        )
    )

    assert cloud.local_images() == (
        toolchain(FIRST_TOOLCHAIN)
        | toolchain(SECOND_TOOLCHAIN, OTHER_REGISTRY)
        | toolchain(THIRD_TOOLCHAIN)
    )

    # The first pool's next toolchain from the first repository supersedes only that
    # repository's toolchain there.
    cloud.change_toolchain(SECOND_TOOLCHAIN)
    passes(cloud.run("true"))

    assert cloud.local_images() == (
        toolchain(SECOND_TOOLCHAIN)
        | toolchain(SECOND_TOOLCHAIN, OTHER_REGISTRY)
        | toolchain(THIRD_TOOLCHAIN)
    )


def test_the_build_cache_is_trimmed_to_its_cap_oldest_first_after_a_build(cloud: Cloud):
    cloud.fill_build_cache([4, 3, 2])

    passes(cloud.run("true", options=("--build-cache-limit=6",)))

    # The two builds added an entry each, for 11 in all; the oldest go until 6 or less is left.
    assert [entry["size"] for entry in cloud.build_cache()] == [2, 1, 1]


def test_the_build_cache_cap_is_20_gib_by_default(cloud: Cloud):
    cloud.fill_build_cache([20 * 1024**3, 1])

    passes(cloud.run("true"))

    assert [entry["size"] for entry in cloud.build_cache()] == [1, 1, 1]


def test_a_failed_removal_leaves_the_row_passing_and_is_tried_again_after_the_next_build(
    cloud: Cloud,
):
    cloud.refuse_removal(f"{REGISTRY}/run:")

    first = passes(cloud.run("true"))

    assert "cannot remove" in first.stderr
    (left,) = job_images(cloud)

    cloud.allow_removal()
    passes(cloud.run("true"))

    assert left not in cloud.local_images()
    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


def test_an_image_a_container_uses_stays_until_the_container_is_gone(cloud: Cloud):
    passes(cloud.run("true"))
    cloud.run_container_from(f"agcoord-toolchain:{FIRST_TOOLCHAIN[:24]}")
    cloud.change_toolchain(SECOND_TOOLCHAIN)

    completed = passes(cloud.run("true"))

    # The superseded toolchain loses every tag but the last, which the container holds.
    kept = cloud.local_images() - toolchain(SECOND_TOOLCHAIN)
    assert len(kept) == 1 and kept <= toolchain(FIRST_TOOLCHAIN)
    assert "is using its referenced image" in completed.stderr

    cloud.remove_containers()
    passes(cloud.run("true"))

    assert cloud.local_images() == toolchain(SECOND_TOOLCHAIN)


def test_images_another_job_still_needs_stay_until_that_job_is_done_with_them(
    cloud: Cloud, tmp_path: Path
):
    hold = tmp_path / "hold-job-push"
    hold.touch()
    second = cloud.start("true", FAKE_HOLD_JOB_PUSH=str(hold))
    try:
        held = cloud.state / "job-push-held"
        deadline = time.monotonic() + 10
        while not held.exists():
            assert time.monotonic() < deadline, second.communicate()
            time.sleep(0.01)

        # A job that finishes while the other still pushes its image leaves every image to
        # it: its own, and the one that is still being pushed.
        passes(cloud.run("true"))
        assert len(job_images(cloud)) == 2

        hold.unlink()
        assert second.wait(timeout=20) == 0, second.communicate()
    finally:
        hold.unlink(missing_ok=True)
        cloud.reap(second)
    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


#: The word in the ``gcloud`` call by which each executor hands the pool its job.
SUBMISSION = {"overflow-gcp-batch": "submit", "overflow-gcp-run": "replace"}


def test_a_job_the_pool_refused_leaves_no_job_image_behind(each_cloud: Cloud):
    cloud = each_cloud
    cloud.state.joinpath("gcloud-fails").write_text(SUBMISSION[cloud.executor])

    completed = cloud.run("true")

    assert completed.returncode == 123, completed.stderr
    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


def test_a_job_stopped_before_the_pool_accepted_it_leaves_no_job_image_behind(
    each_cloud: Cloud, tmp_path: Path
):
    cloud = each_cloud
    hold = tmp_path / "hold-job-push"
    hold.touch()
    process = cloud.start("true", leader=True, FAKE_HOLD_JOB_PUSH=str(hold))
    try:
        held = cloud.state / "job-push-held"
        deadline = time.monotonic() + 10
        while not held.exists():
            assert time.monotonic() < deadline, process.communicate()
            time.sleep(0.01)
        assert len(job_images(cloud)) == 1

        stop = cloud.stop_as_the_broker_does(process)

        assert stop.returncode == 123 and not stop.killed
        # The stopped executor leaves the removal to a process of its own, which outlives the
        # broker's kill of the executor's process group.
        deadline = time.monotonic() + 10
        while job_images(cloud):
            assert time.monotonic() < deadline, cloud.local_images()
            time.sleep(0.01)
        assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)
    finally:
        hold.unlink(missing_ok=True)
        cloud.reap(process)


def test_a_failed_trim_of_the_build_cache_leaves_the_row_passing(cloud: Cloud):
    cloud.fail_build_cache_trims()

    completed = passes(cloud.run("true"))

    assert "cannot trim the build cache" in completed.stderr
    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


def test_the_toolchain_of_a_repository_that_is_gone_is_current_no_longer(
    cloud: Cloud, tmp_path: Path
):
    other = tmp_path / "other-repository"
    subprocess.run(["git", "clone", "-q", str(cloud.repository), str(other)], check=True)
    cloud.change_toolchain(SECOND_TOOLCHAIN)
    passes(
        subprocess.run(
            cloud.command("true"),
            cwd=other,
            env=cloud.environment(),
            capture_output=True,
            text=True,
            timeout=60,
        )
    )
    shutil.rmtree(other)
    cloud.change_toolchain(FIRST_TOOLCHAIN)

    passes(cloud.run("true"))

    assert cloud.local_images() == toolchain(FIRST_TOOLCHAIN)


def test_an_executor_that_cannot_open_the_images_lock_stops_before_it_builds(each_cloud: Cloud):
    cloud = each_cloud
    # A directory in the lock file's place cannot be opened for writing, not even by root.
    lock = cloud.broker_state / "overflow-images" / "images.lock"
    lock.mkdir(parents=True)

    completed = cloud.run("true")

    # Not started, so the job keeps its place in the queue.
    assert completed.returncode == 123, completed.stderr
    assert f"cannot hold {lock}" in completed.stderr
    assert [call["argv"] for call in cloud.docker() if call["argv"][0] in ("build", "push")] == []
    assert cloud.jobs() == set()
