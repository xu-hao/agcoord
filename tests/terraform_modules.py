"""Running Terraform against AGCoord's modules for their static and mock-provider checks.

The checks need the ``terraform`` executable (1.7 or later for ``terraform test`` mocks) and a
provider download, so they are opt-in: set ``AGCOORD_TEST_TERRAFORM=1``.  They never contact a
cloud API and never read credentials.  Applying a module to a real project is an operator
action, not a test.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess

import pytest


MODULES = Path(__file__).resolve().parents[1] / "packaging" / "terraform"

needs_terraform = pytest.mark.skipif(
    os.environ.get("AGCOORD_TEST_TERRAFORM") != "1",
    reason="set AGCOORD_TEST_TERRAFORM=1 to check the Terraform modules",
)


def terraform(*arguments: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    executable = shutil.which("terraform")
    assert executable is not None, "AGCOORD_TEST_TERRAFORM=1 requires terraform on PATH"
    environment = {
        name: value
        for name, value in os.environ.items()
        # Validation must not depend on, or be able to use, anyone's cloud credentials.
        if not name.startswith(("GOOGLE_", "CLOUDSDK_", "TF_VAR_"))
    }
    environment["TF_IN_AUTOMATION"] = "1"
    return subprocess.run(
        [executable, *arguments],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        timeout=600,
    )


def initialised_copy(name: str, tmp_path: Path) -> Path:
    """Copy one module, so the provider download never lands in the repository, and init it."""
    module = tmp_path / name
    shutil.copytree(MODULES / name, module, ignore=shutil.ignore_patterns(".terraform*"))
    initialised = terraform("init", "-backend=false", "-input=false", "-no-color", cwd=module)
    assert initialised.returncode == 0, initialised.stdout + initialised.stderr
    return module


def run_terraform_test(module: Path, name: str, text: str) -> None:
    """Run one ``terraform test`` file against an initialised module copy."""
    (module / "tests").mkdir(exist_ok=True)
    (module / "tests" / f"{name}.tftest.hcl").write_text(text)
    tested = terraform("test", "-no-color", cwd=module)
    assert tested.returncode == 0, tested.stdout + tested.stderr


def module_files(name: str) -> set[str]:
    return {path.name for path in (MODULES / name).rglob("*") if path.is_file()}
