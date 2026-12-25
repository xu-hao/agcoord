from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "conformance" / "manifest-v4.json"
CHECKER = ROOT / "scripts" / "check-conformance"


def _run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(CHECKER), *arguments],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


def _write_manifest(tmp_path: Path, document: dict[str, object]) -> Path:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_versioned_conformance_manifest_passes_its_public_validator():
    completed = _run("--validate-only")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == (
        "conformance manifest v4 passed: 49 behaviors, 1 intentional difference"
    )
    assert completed.stderr == ""


def test_public_checker_lists_both_implementation_selector_sets():
    completed = _run("--list-selectors")

    assert completed.returncode == 0, completed.stderr
    selectors = json.loads(completed.stdout)
    assert set(selectors) == {"rust_native"}
    assert len(selectors["rust_native"]) == 148
    assert (
        "scheduler::starting_owner_refuses_ordinary_commands_and_readiness_until_serving_is_published"
        in selectors["rust_native"]
    )
    assert (
        "scheduler::learned_claims_land_waits_for_a_fresh_measurement_before_publication"
        in selectors["rust_native"]
    )
    assert "scheduler::invalid_cgroup_tmpfs_policy_refuses_at_submission" in selectors["rust_native"]
    assert (
        "client_compatibility::python_public_commands_keep_the_protocol_five_json_contract"
        in selectors["rust_native"]
    )
    assert (
        "scheduler::snapshots_and_log_reads_do_not_pay_for_terminal_history"
        in selectors["rust_native"]
    )


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (
            lambda document: document.update(manifest_version=1),
            "manifest_version must be exactly 4",
        ),
        (
            lambda document: document["required_domains"].pop(),
            "required_domains must exactly match",
        ),
        (
            lambda document: document.update(
                behaviors=[
                    behavior
                    for behavior in document["behaviors"]
                    if behavior["domain"] != "no_unverified_enforcement"
                ]
            ),
            "do not cover domains: no_unverified_enforcement",
        ),
        (
            lambda document: document["behaviors"][0]["tests"].update(
                rust_native=[]
            ),
            "rust_native must be a non-empty unique string list",
        ),
        (
            lambda document: document["behaviors"][0]["tests"].update(
                rust_native=["scheduler::not a test"]
            ),
            "invalid selector",
        ),
        (
            lambda document: document["behaviors"][0]["tests"].update(
                python_reference=["tests/test_queue.py::test_anything"]
            ),
            "unknown python_reference",
        ),
        (
            lambda document: document.update(undeclared=True),
            "unknown undeclared",
        ),
    ],
)
def test_conformance_validator_fails_closed_for_incomplete_contracts(
    tmp_path: Path,
    mutate,
    message: str,
):
    document = copy.deepcopy(json.loads(MANIFEST.read_text(encoding="utf-8")))
    mutate(document)
    manifest = _write_manifest(tmp_path, document)

    completed = _run("--manifest", str(manifest), "--validate-only")

    assert completed.returncode == 1
    assert completed.stdout == ""
    assert completed.stderr.startswith("conformance refused: ")
    assert message in completed.stderr
