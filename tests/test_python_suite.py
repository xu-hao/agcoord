"""`scripts/run-python-suite` runs every test, and reuses a result only while its inputs hold."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

from agcoord import CoordinatorClient, __version__
from conftest import NATIVE_BROKER_ENV, ROOT, RunningCoordinator, wait_for


PYPROJECT = """\
[build-system]
requires = ["flit_core>=3.12,<4"]
build-backend = "flit_core.buildapi"

[project]
name = "agcoord"
version = "1.0"
description = "A small suite"
dependencies = []

[project.optional-dependencies]
test = ["pytest", "pytest-telescope", "pytest-xdist"]

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["src"]

[tool.pytest_telescope]
env = ["AGCOORD_TEST_HOST_IDENTITY", "AGCOORD_TEST_NATIVE_BROKER"]

[tool.pytest_telescope.execution]
mode = "batch"

[tool.pytest_telescope.suites.python]
root = "."
config = "pyproject.toml"
test_roots = ["tests"]

[tool.pytest_telescope.bundles.broker]
inputs = ["target/python-suite/agcoord-broker"]

[tool.pytest_telescope.dependency_graph.overrides."tests/test_broker.py"]
bundles = ["broker"]

[tool.pytest_telescope.dependency_graph.overrides."tests/test_host.py"]
telescoped = false
"""
PURE = """\
import agcoord


def test_pure():
    assert agcoord.__file__
"""
BROKER = """\
import os
from pathlib import Path


def test_broker():
    broker = Path(__file__).parents[1] / os.environ["AGCOORD_TEST_NATIVE_BROKER"]
    assert broker.read_text().startswith("built from")
"""
HOST = """\
def test_host():
    pass
"""
# A stand-in for cargo whose binaries hold the Rust source, as a build's do.
CARGO = """\
#!/bin/sh
mkdir -p target/debug
for name in agcoord-broker agcoord-image; do
    { printf 'built from '; cat native/main.rs; } >"target/debug/$name"
done
"""
COMPILING_CARGO = """\
#!/bin/sh
mkdir -p target/debug
for name in agcoord-broker agcoord-image; do
    cc -g -Wl,--build-id=sha1 -o "target/debug/$name" "$PWD/native/main.c" || exit
done
"""
STRIP = """\
#!/bin/sh
exec cp "$4" "$3"
"""


class SmallCheckout:
    """A checkout with three small test modules, driven by this repository's real runner."""

    def __init__(self, root: Path) -> None:
        self.root = root / "checkout"
        self.programs = root / "programs"
        self.report = root / "report.json"
        self.programs.mkdir()
        self.write("pyproject.toml", PYPROJECT)
        self.write("native/main.rs", "one")
        self.write("tests/test_pure.py", PURE)
        self.write("tests/test_broker.py", BROKER)
        self.write("tests/test_host.py", HOST)
        shutil.copytree(
            ROOT / "src" / "agcoord",
            self.root / "src" / "agcoord",
            ignore=shutil.ignore_patterns("__pycache__"),
        )
        (self.root / "scripts").mkdir()
        shutil.copy2(ROOT / "scripts" / "check-conformance", self.root / "scripts")
        shutil.copy2(ROOT / "scripts" / "run-python-suite", self.root / "scripts")
        self.program("cargo", CARGO)
        self.program("strip", STRIP)

    def write(self, name: str, text: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def program(self, name: str, text: str) -> None:
        path = self.programs / name
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def environment(self) -> dict[str, str]:
        environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith("PYTEST_") and name not in (NATIVE_BROKER_ENV, "PYTHONPATH")
        }
        environment["PATH"] = f"{self.programs}{os.pathsep}{environment['PATH']}"
        return environment

    def command(self, *arguments: str) -> list[str]:
        runner = str(self.root / "scripts" / "run-python-suite")
        return [sys.executable, runner, "--report", str(self.report), *arguments]

    def move_to_next_release_line(self) -> None:
        """Set this checkout's client version as the first release of a new line does."""
        package = self.root / "src" / "agcoord" / "__init__.py"
        major, minor = __version__.split(".")[:2]
        text = package.read_text(encoding="utf-8")
        moved = text.replace(f'"{__version__}"', f'"{major}.{int(minor) + 1}.0"')
        assert moved != text
        package.write_text(moved, encoding="utf-8")

    def run(self, *arguments: str, **overrides: str) -> subprocess.CompletedProcess[str]:
        self.report.unlink(missing_ok=True)
        return subprocess.run(
            self.command(*arguments),
            cwd=self.root,
            env=self.environment() | overrides,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )

    def outcomes(self) -> dict[str, str]:
        units = json.loads(self.report.read_text(encoding="utf-8"))["units"]
        return {Path(unit["file"]).stem.removeprefix("test_"): unit["outcome"] for unit in units}


@pytest.fixture
def checkout(tmp_path: Path) -> SmallCheckout:
    return SmallCheckout(tmp_path)


def _bubblewrap_works() -> bool:
    bwrap = shutil.which("bwrap")
    return bwrap is not None and (
        subprocess.run(
            [bwrap, "--unshare-user", "--unshare-pid", "--ro-bind", "/", "/", "true"],
            capture_output=True,
            check=False,
        ).returncode
        == 0
    )


needs_bubblewrap = pytest.mark.skipif(
    not _bubblewrap_works(), reason="bubblewrap user namespaces unavailable"
)


@needs_bubblewrap
def test_a_module_waits_for_the_processes_its_last_test_left_finishing(
    checkout: SmallCheckout,
) -> None:
    checkout.write(
        "tests/test_pure.py",
        "import subprocess\n\n\ndef test_pure():\n"
        "    subprocess.Popen(['sleep', '1'], start_new_session=True)\n",
    )

    refused = checkout.run()
    assert refused.returncode == 1, refused.stdout
    assert (
        "tests/test_pure.py has no result: worker left descendant processes running"
        in refused.stdout
    )

    shutil.copy2(ROOT / "tests" / "session_processes.py", checkout.root / "tests")
    checkout.write(
        "tests/conftest.py", "from session_processes import pytest_sessionfinish  # noqa: F401\n"
    )
    waited = checkout.run()
    assert waited.returncode == 0, waited.stdout
    assert checkout.outcomes()["pure"] == "executed"


@needs_bubblewrap
def test_a_result_is_reused_until_one_of_its_inputs_changes(checkout: SmallCheckout) -> None:
    executed = {"pure": "executed", "broker": "executed", "host": "executed"}
    cold = checkout.run()
    assert cold.returncode == 0, cold.stdout
    assert checkout.outcomes() == executed

    warm = checkout.run()
    assert warm.returncode == 0, warm.stdout
    assert checkout.outcomes() == {"pure": "reused", "broker": "reused", "host": "executed"}
    assert "3 tests: 1 executed, 2 reused, 0 failed" in warm.stdout

    checkout.write("native/main.rs", "two")
    rust = checkout.run()
    assert rust.returncode == 0, rust.stdout
    assert checkout.outcomes() == {"pure": "reused", "broker": "executed", "host": "executed"}

    package = checkout.root / "src" / "agcoord" / "__init__.py"
    package.write_text(package.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    source = checkout.run()
    assert source.returncode == 0, source.stdout
    assert checkout.outcomes()["pure"] == "executed"


@needs_bubblewrap
def test_checkouts_at_different_paths_share_results(tmp_path: Path) -> None:
    for name, expected in (("first", "executed"), ("second", "reused")):
        (tmp_path / name).mkdir()
        checkout = SmallCheckout(tmp_path / name)
        # A real program and the real strip: debug information names the checkout's path.
        checkout.program("cargo", COMPILING_CARGO)
        (checkout.programs / "strip").unlink()
        checkout.write("native/main.c", "int main(void) { return 0; }\n")
        checkout.write(
            "tests/test_broker.py",
            "import os\nfrom pathlib import Path\nimport subprocess\n\n\ndef test_broker():\n"
            "    root = Path(__file__).parents[1]\n"
            "    subprocess.run([root / os.environ['AGCOORD_TEST_NATIVE_BROKER']], check=True)\n",
        )
        completed = checkout.run()
        assert completed.returncode == 0, completed.stdout
        assert checkout.outcomes()["pure"] == expected
        assert checkout.outcomes()["broker"] == expected


@needs_bubblewrap
def test_a_test_that_skips_inside_the_sandbox_refuses_the_suite(checkout: SmallCheckout) -> None:
    checkout.write(
        "tests/test_pure.py", "import pytest\n\n\ndef test_pure():\n    pytest.skip('no socket')\n"
    )

    for _ in range(2):
        completed = checkout.run()
        assert completed.returncode == 1, completed.stdout
        assert "tests/test_pure.py: 1 tests skipped inside the sandbox" in completed.stdout


@needs_bubblewrap
def test_a_sandboxed_failure_fails_the_suite_and_shows_its_output(checkout: SmallCheckout) -> None:
    checkout.write("tests/test_pure.py", "def test_pure():\n    assert 'left' == 'right'\n")

    completed = checkout.run()

    assert completed.returncode == 1, completed.stdout
    assert re.search(r"call failed at tests/test_pure.py:2: AssertionError", completed.stdout)
    assert "assert 'left' == 'right'" in completed.stdout


@pytest.mark.parametrize("failing", [False, True])
def test_a_host_that_cannot_sandbox_runs_every_test_as_plain_pytest(
    checkout: SmallCheckout, failing: bool
) -> None:
    checkout.program(
        "bwrap", "#!/bin/sh\necho 'bwrap: setting up uid map: Permission denied' >&2\nexit 1\n"
    )
    checkout.write(
        "tests/test_broker.py", f"def test_broker():\n    assert not {failing}\n"
    )

    completed = checkout.run()

    assert completed.returncode == int(failing), completed.stdout
    assert "this host cannot sandbox tests" in completed.stdout
    assert ("1 failed, 2 passed" if failing else "3 passed") in completed.stdout


def test_a_plain_session_tests_this_checkout_whatever_the_caller_exports(
    checkout: SmallCheckout, tmp_path: Path
) -> None:
    other = tmp_path / "other"
    (other / "agcoord").mkdir(parents=True)
    (other / "agcoord" / "__init__.py").touch()
    checkout.write(
        "tests/test_pure.py",
        "from pathlib import Path\nimport subprocess\nimport sys\n\n\ndef test_pure():\n"
        "    command = [sys.executable, '-c', 'import agcoord; print(agcoord.__file__)']\n"
        "    child = subprocess.run(command, check=True, capture_output=True, text=True)\n"
        "    assert Path(child.stdout).is_relative_to(Path(__file__).parents[1])\n",
    )

    completed = checkout.run(
        "--plain",
        PYTHONPATH=str(other),
        PYTEST_ADDOPTS="--collect-only",
        AGCOORD_TEST_NATIVE_BROKER=str(tmp_path / "stale-broker"),
    )

    assert completed.returncode == 0, completed.stdout
    assert "3 passed" in completed.stdout


def test_a_broker_that_does_not_build_refuses_the_suite(checkout: SmallCheckout) -> None:
    checkout.program("cargo", "#!/bin/sh\nexit 101\n")

    completed = checkout.run()

    assert completed.returncode == 1
    assert "python suite refused: cargo could not build" in completed.stdout
    assert not checkout.report.exists()


def test_an_undeclared_broker_test_refuses_the_suite_before_building_the_broker(
    checkout: SmallCheckout,
) -> None:
    marker = checkout.root / "cargo-ran"
    checkout.program("cargo", f"#!/bin/sh\ntouch {str(marker)!r}\nexit 101\n")
    checkout.write("tests/test_missing_bundle.py", BROKER)

    completed = checkout.run()

    assert completed.returncode == 1
    assert "python suite refused:" in completed.stdout
    assert 'bundles = ["broker"]' in completed.stdout
    assert "tests/test_missing_bundle.py::test_broker" in completed.stdout
    assert not marker.exists()
    assert not checkout.report.exists()


def _run_admitted(
    client: CoordinatorClient, checkout: SmallCheckout, *arguments: str, cpu: int
) -> tuple[int, str]:
    """Run the suite as an admitted job that claims ``cpu``; return its exit status and log."""
    for command in (
        ["init", "-q", "-b", "main"],
        ["add", "."],
        ["-c", "user.name=Suite", "-c", "user.email=suite@example.invalid", "commit", "-qm", "one"],
    ):
        subprocess.run(["git", "-C", str(checkout.root), *command], check=True)
    run_id = client.submit(
        checkout.command(*arguments),
        checkout=str(checkout.root),
        label="small Python suite",
        resources={"cpu": cpu},
        environment=checkout.environment(),
    )

    def finished() -> dict[str, object] | None:
        row = client.status(run_id)
        return row if row["status"] not in ("queued", "running") else None

    row = wait_for(finished, "the admitted suite did not finish", timeout=300)
    return row["exit_status"], client.read_log(run_id)["text"]


@needs_bubblewrap
@pytest.mark.parametrize(
    ("next_line", "workers"),
    [pytest.param(False, 2, id="same-line"), pytest.param(True, 1, id="next-line")],
)
def test_an_admitted_suite_keeps_to_its_cpu_claim_on_either_release_line(
    checkout: SmallCheckout, tmp_path: Path, next_line: bool, workers: int
) -> None:
    if next_line:
        checkout.move_to_next_release_line()
    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 1, "cpu": 2})
    client = running.start()
    try:
        status, log = _run_admitted(client, checkout, "--workers", "4", cpu=2)
    finally:
        running.stop()

    assert status == 0, log
    assert f"--workers {workers} " in log
    assert ("another release line" in log) == next_line
    assert checkout.outcomes() == {"pure": "executed", "broker": "executed", "host": "executed"}


@pytest.mark.parametrize("failure", ["unknown-run", "stopped-broker", "missing-broker"])
def test_a_lease_that_fails_for_any_other_reason_refuses_the_suite(
    checkout: SmallCheckout, tmp_path: Path, failure: str
) -> None:
    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 1, "cpu": 2})
    running.start()
    try:
        if failure != "unknown-run":
            running.stop()
        if failure == "missing-broker":
            # A broker nobody can identify is not known to be on another release line.
            checkout.move_to_next_release_line()
            config = running.paths.state_dir / "config.json"
            document = json.loads(config.read_text(encoding="utf-8"))
            document["native_broker"]["path"] = str(tmp_path / "absent-broker")
            config.write_text(json.dumps(document), encoding="utf-8")
        completed = checkout.run(
            AGCOORD_RUN_ID="check-0123456789ab",
            AGCOORD_RUN_KIND="check",
            AGCOORD_STATE_DIR=str(running.paths.state_dir),
        )
    finally:
        running.stop()

    assert completed.returncode == 1, completed.stdout
    assert "python suite refused: cannot lease CPU workers" in completed.stdout
    assert not checkout.report.exists()
