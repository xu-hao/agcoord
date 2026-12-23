"""This repository's configured gate tests the gate tree, whatever its submitter's environment."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tomllib

import pytest

from conftest import NATIVE_BROKER_ENV, ROOT


# Stand-ins for the Python suite's runner, cargo, the documentation check and the conformance
# checker. Each records its step and arguments in `GATE_STEPS` and fails when `FAILING_STEP` names
# it, so the gate's order and its refusal on a failed step are observable without a Rust
# workspace. The runner's also records which package and broker the gate hands it.
SUITE_STUB = """\
import json
import os
from pathlib import Path
import sys

import agcoord

with open(os.environ["GATE_STEPS"], "a") as steps:
    steps.write(" ".join(["run-python-suite", *sys.argv[1:]]) + "\\n")
Path("observed.json").write_text(
    json.dumps({"package": agcoord.__file__, "broker": os.environ.get("%s")})
)
sys.exit(1 if os.environ["FAILING_STEP"] == "run-python-suite" else 0)
""" % NATIVE_BROKER_ENV
CARGO_STUB = """\
#!/bin/sh
printf '%s %s\\n' "$1" "$*" >>"$GATE_STEPS"
printf '%s %s\\n' "$PYTHONPATH" "${NATIVE_BROKER_ENV-unset}" >>"$GATE_STEPS.environment"
[ "$1" = "$FAILING_STEP" ] && exit 1
exit 0
""".replace("NATIVE_BROKER_ENV", NATIVE_BROKER_ENV)
CONFORMANCE_STUB = """\
import os
import sys

with open(os.environ["GATE_STEPS"], "a") as steps:
    steps.write(" ".join(["check-conformance", *sys.argv[1:]]) + "\\n")
sys.exit(1 if os.environ["FAILING_STEP"] == "check-conformance" else 0)
"""
DOCS_STUB = """\
import os
import sys

with open(os.environ["GATE_STEPS"], "a") as steps:
    steps.write(" ".join(["check-docs", *sys.argv[1:]]) + "\\n")
sys.exit(1 if os.environ["FAILING_STEP"] == "check-docs" else 0)
"""


def _configured_gate_command() -> list[str]:
    command = tomllib.loads((ROOT / "agcoord.toml").read_text())["gate"]["command"]
    return shlex.split(command) if isinstance(command, str) else list(command)


def _package(source: Path) -> Path:
    """Write the smallest importable package, with the plugin module pytest loads from it."""
    package = source / "agcoord"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "pytest_xdist.py").write_text("")
    return package


def _gate_tree(tmp_path: Path) -> tuple[Path, Path, dict[str, str]]:
    """A gate tree beside another checkout and a submitter's prebuilt broker.

    `cargo` on the gate's PATH and the tree's documentation check, conformance checker and
    Python suite runner are stand-ins that record each step in `steps`.
    """
    gate_tree = tmp_path / "gate-tree"
    gate_package = _package(gate_tree / "src")
    (gate_tree / "scripts").mkdir()
    (gate_tree / "scripts" / "check-conformance").write_text(CONFORMANCE_STUB)
    (gate_tree / "scripts" / "check-docs").write_text(DOCS_STUB)
    (gate_tree / "scripts" / "run-python-suite").write_text(SUITE_STUB)
    _package(tmp_path / "other-checkout" / "src")
    prebuilt = tmp_path / "other-checkout" / "agcoord-broker"
    prebuilt.write_text("")
    stubs = tmp_path / "bin"
    stubs.mkdir()
    (stubs / "cargo").write_text(CARGO_STUB)
    (stubs / "cargo").chmod(0o755)

    environment = {
        name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")
    }
    environment.update(
        {
            "PATH": os.pathsep.join(
                [
                    str(stubs),
                    str(Path(sys.executable).parent),
                    environment.get("PATH", os.defpath),
                ]
            ),
            "PYTHONPATH": str(tmp_path / "other-checkout" / "src"),
            NATIVE_BROKER_ENV: str(prebuilt),
            "GATE_STEPS": str(tmp_path / "steps"),
            "FAILING_STEP": "",
        }
    )
    return gate_tree, gate_package, environment


def _run_gate(gate_tree: Path, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        _configured_gate_command(),
        cwd=gate_tree,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _steps(tmp_path: Path) -> list[list[str]]:
    steps = tmp_path / "steps"
    if not steps.exists():
        return []
    return [line.split() for line in steps.read_text().splitlines()]


def test_the_configured_gate_ignores_a_submitters_prebuilt_broker_and_other_checkout(
    tmp_path: Path,
) -> None:
    gate_tree, gate_package, environment = _gate_tree(tmp_path)

    completed = _run_gate(gate_tree, environment)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    observed = json.loads((gate_tree / "observed.json").read_text())
    assert observed == {"package": str(gate_package / "__init__.py"), "broker": None}
    cargo_environments = (tmp_path / "steps.environment").read_text().splitlines()
    assert cargo_environments == [f"{gate_tree / 'src'} unset"] * 3


def test_the_configured_gate_runs_cheap_checks_before_the_suites(tmp_path: Path) -> None:
    gate_tree, _, environment = _gate_tree(tmp_path)

    completed = _run_gate(gate_tree, environment)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    steps = _steps(tmp_path)
    assert [step[0] for step in steps] == [
        "fmt",
        "check-docs",
        "clippy",
        "check-conformance",
        "run-python-suite",
        "test",
    ]
    fmt, docs, clippy, conformance, suite, native = steps
    assert suite[1:] == []
    assert docs[1:] == []
    assert fmt[2:] == ["--all", "--check"]
    assert "--all-targets" in clippy and clippy[-3:] == ["--", "-D", "warnings"]
    assert conformance[1:] == ["--coverage-only"]
    assert "--workspace" in native and native[-1] == "--test-threads=1"


@pytest.mark.parametrize(
    "failing", ["fmt", "check-docs", "clippy", "check-conformance", "run-python-suite"]
)
def test_a_failing_step_refuses_the_gate_without_running_later_steps(
    tmp_path: Path, failing: str
) -> None:
    order = ["fmt", "check-docs", "clippy", "check-conformance", "run-python-suite", "test"]
    gate_tree, _, environment = _gate_tree(tmp_path)
    environment["FAILING_STEP"] = failing

    completed = _run_gate(gate_tree, environment)

    assert completed.returncode != 0
    assert [step[0] for step in _steps(tmp_path)] == order[: order.index(failing) + 1]
