"""A queued job reports each way it could start, and which pool is reserved for it."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord.resources import reservation_summary, waiting_summary
from agcoord.tui import _detail, _modal_detail

from conftest import RunningCoordinator, caller_environment, wait_for
from test_overflow_budget import _make_git_checkout, _write_executor


def _option(pool: str, *missing: str, shape: str = "host") -> dict:
    return {"pool": pool, "shape": shape, "missing": list(missing)}


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ([], None),
        # `blocked_by` already says everything about a job that can only run here.
        ([_option("local", "cpu")], None),
        ([_option("cloud", "cpu", "jobs")], "shortest cloud/host needs cpu, jobs (1 option)"),
        (
            [
                _option("local", "cpu", "memory"),
                _option("cloud", "family:a:cpu", shape="a-8"),
                _option("other", "cpu"),
            ],
            "shortest cloud/a-8 needs family:a:cpu (3 options)",
        ),
        (
            [_option("local", "cpu", "memory", "jobs"), _option("cloud", "cpu", "budget")],
            "every option needs cpu; shortest cloud/host needs budget (2 options)",
        ),
        (
            [_option("local", "repository:r:active:x"), _option("cloud", "repository:r:active:x")],
            "every option needs repository:r:active:x; "
            "shortest local/host needs nothing else (2 options)",
        ),
        (
            [_option("local", "cpu"), _option("cloud")],
            "shortest cloud/host needs nothing (2 options)",
        ),
    ],
)
def test_the_summary_collapses_what_every_option_needs(options, expected):
    assert waiting_summary({"blocked_by_options": options}) == expected


def test_rows_of_an_earlier_broker_have_no_summary():
    assert waiting_summary({"blocked_by": ["resource:cpu"]}) is None
    assert reservation_summary({"blocked_by": ["resource:cpu"]}) is None


def test_show_and_the_tui_render_the_options_and_the_reservation(tmp_path: Path):
    checkout = _make_git_checkout(tmp_path)
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    pool = {
        "capacities": {"cpu": 4, "jobs": 4},
        "executor": [str(_write_executor(tmp_path / "executor"))],
        "max_runtime": 600,
    }
    (state_dir / "config.json").write_text(
        json.dumps(
            {
                # A stand-in for a job that has waited long enough.
                "reserve_after": 0,
                "overflow_pools": [{"name": "east", **pool}, {"name": "west", **pool}],
            }
        ),
        encoding="utf-8",
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 4, "cpu": 1})
    client = running.start()
    release = tmp_path / "release"

    def submit(label: str, cpu: int, runtimes: list[str] | None = None) -> str:
        script = (
            "import pathlib, sys, time\n"
            "pathlib.Path(sys.argv[1]).touch()\n"
            "while not pathlib.Path(sys.argv[2]).exists(): time.sleep(0.02)\n"
        )
        return client.submit(
            [sys.executable, "-c", script, str(tmp_path / label), str(release)],
            checkout=str(checkout),
            label=label,
            resources={"cpu": cpu},
            overflow=True,
            runtimes=runtimes,
            environment=caller_environment(),
        )

    def shown(run_id: str) -> str:
        return subprocess.run(
            [sys.executable, "-m", "agcoord", "show", "--state-dir", str(state_dir), run_id],
            check=True,
            capture_output=True,
            text=True,
            env=caller_environment(),
            timeout=30,
        ).stdout

    try:
        for name in ("east", "west"):
            submit(f"on-{name}", 3, [name])
            wait_for((tmp_path / f"on-{name}").exists, f"{name} never took its job")
        wide = submit("wide", 4)
        wait_for(
            lambda: client.status(wide)["reservation"] == {"pool": "east", "shape": "host"},
            "the waiting job reserved no pool",
        )
        row = client.status(wide)
        assert row["blocked_by"] == ["resource:cpu"]
        assert row["blocked_by_options"] == [_option("east", "cpu"), _option("west", "cpu")]
        options = "every option needs cpu; shortest east/host needs nothing else (2 options)"
        assert (
            f"Blocked by: resource:cpu\nOptions: {options}\nReserved: east/host\n" in shown(wide)
        )
        compact = _detail(row)
        assert f"blocked: resource:cpu · options: {options} · reserved: east/host" in compact
        assert len(compact.splitlines()) == 10
        assert f"Options: {options}\nReserved: east/host\n" in _modal_detail(row)

        # The CPU left in the reserved pool stays free for the waiting job.
        small = submit("small", 1, ["east"])
        wait_for(
            lambda: f"reservation:east:{wide}" in client.status(small)["blocked_by"],
            "the later job was not held back",
        )
        assert f"shortest east/host needs reservation:{wide} (1 option)" in shown(small)
        release.touch()
        for run_id in (wide, small):
            wait_for(
                lambda run_id=run_id: client.status(run_id)["status"] == "passed",
                "a waiting job did not run once its pool drained",
            )
        assert "Options:" not in shown(wide)
    finally:
        release.touch()
        running.stop()
