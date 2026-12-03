"""Which Google account a Google Cloud overflow executor acts as.

Each pool's executor may name the ``gcloud`` account it acts as, so pools in projects that
belong to different Google accounts run side by side, and switching ``gcloud``'s active
account moves no pool.  Both executors run as real subprocesses against the fake ``gcloud``
described in ``gcp_fakes``; nothing here contacts a cloud API.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from gcp_fakes import Cloud


ACCOUNT = "--account=pool-b@example.com"


@pytest.fixture(params=["overflow-gcp-batch", "overflow-gcp-run"])
def cloud(request: pytest.FixtureRequest, tmp_path: Path) -> Cloud:
    return Cloud(tmp_path, request.param)


def _calls_after_cleanup(cloud: Cloud) -> list[list[str]]:
    # Removing the job's image is the last gcloud call of the detached cleanup.
    cloud.wait_for_gcloud("artifacts", "docker", "images", "delete")
    return cloud.gcloud()


def test_every_gcloud_call_acts_as_the_named_account(cloud: Cloud):
    completed = cloud.run("true", options=(ACCOUNT,))

    assert completed.returncode == 0, completed.stderr
    calls = _calls_after_cleanup(cloud)
    # The registry token, the job itself, reading its output, and the cleanup after it.
    assert ["auth", "print-access-token"] in [call[:2] for call in calls]
    assert [call for call in calls if ACCOUNT not in call] == []


def test_without_an_account_gcloud_acts_as_its_active_account(cloud: Cloud):
    completed = cloud.run("true")

    assert completed.returncode == 0, completed.stderr
    calls = _calls_after_cleanup(cloud)
    assert [call for call in calls if any(word.startswith("--account") for word in call)] == []
