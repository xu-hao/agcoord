"""This repository's configured gate tests the gate tree, whatever its submitter's environment."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tomllib

from conftest import NATIVE_BROKER_ENV, ROOT


PROBE = """\
import json
import os
from pathlib import Path

import agcoord


def test_record_what_the_gate_tests():
    Path("observed.json").write_text(
        json.dumps({"package": agcoord.__file__, "broker": os.environ.get("%s")})
    )
""" % NATIVE_BROKER_ENV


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


def test_the_configured_gate_ignores_a_submitters_prebuilt_broker_and_other_checkout(
    tmp_path: Path,
) -> None:
    gate_tree = tmp_path / "gate-tree"
    gate_package = _package(gate_tree / "src")
    (gate_tree / "tests").mkdir()
    (gate_tree / "tests" / "test_probe.py").write_text(PROBE)
    _package(tmp_path / "other-checkout" / "src")
    prebuilt = tmp_path / "other-checkout" / "agcoord-broker"
    prebuilt.write_text("")

    environment = {
        name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")
    }
    environment.update(
        {
            "PATH": os.pathsep.join(
                [str(Path(sys.executable).parent), environment.get("PATH", os.defpath)]
            ),
            "PYTHONPATH": str(tmp_path / "other-checkout" / "src"),
            NATIVE_BROKER_ENV: str(prebuilt),
        }
    )

    completed = subprocess.run(
        _configured_gate_command(),
        cwd=gate_tree,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    observed = json.loads((gate_tree / "observed.json").read_text())
    assert observed == {"package": str(gate_package / "__init__.py"), "broker": None}
