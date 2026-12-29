from __future__ import annotations

import copy
import json
from pathlib import Path
import subprocess
import sys
import textwrap
import time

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
        "conformance manifest v4 passed: 50 behaviors, 1 intentional difference"
    )
    assert completed.stderr == ""


def test_public_checker_lists_both_implementation_selector_sets():
    completed = _run("--list-selectors")

    assert completed.returncode == 0, completed.stderr
    selectors = json.loads(completed.stdout)
    assert set(selectors) == {"rust_native"}
    assert len(selectors["rust_native"]) == 159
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


BASE_PYPROJECT = """\
[project]
name = "agcoord"
version = "0.0.0"

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["src"]

[tool.pytest_telescope]
env = ["AGCOORD_TEST_HOST_IDENTITY", "AGCOORD_TEST_NATIVE_BROKER"]

[tool.pytest_telescope.suites.python]
root = "."
config = "pyproject.toml"
test_roots = ["tests"]

[tool.pytest_telescope.bundles.broker]
inputs = ["target/python-suite/agcoord-broker"]

[tool.pytest_telescope.bundles.repository]
inputs = ["pyproject.toml"]
"""

STUB_CONFTEST = """\
import os
from pathlib import Path
import pytest

NATIVE_BROKER_ENV = "AGCOORD_TEST_NATIVE_BROKER"


def caller_environment() -> dict[str, str]:
    return dict(os.environ)


def native_broker_executable() -> Path:
    return Path(os.environ[NATIVE_BROKER_ENV])


class RunningCoordinator:
    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir

    def start(self) -> Path:
        return native_broker_executable()


@pytest.fixture
def coordinator(tmp_path: Path):
    return RunningCoordinator(tmp_path / "state")
"""


def _write_checkout(
    tmp_path: Path,
    files: dict[str, str],
    *,
    overrides_toml: str = "",
    extra_pyproject: str = "",
    include_conftest: bool = True,
) -> Path:
    root = tmp_path / "checkout"
    root.mkdir()
    pyproject = BASE_PYPROJECT
    if extra_pyproject:
        pyproject += "\n" + textwrap.dedent(extra_pyproject).lstrip()
    if overrides_toml:
        pyproject += (
            "\n[tool.pytest_telescope.dependency_graph.overrides]\n"
            + textwrap.dedent(overrides_toml).lstrip()
        )
    (root / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    if include_conftest and "tests/conftest.py" not in files:
        (root / "tests").mkdir(parents=True, exist_ok=True)
        (root / "tests" / "conftest.py").write_text(STUB_CONFTEST, encoding="utf-8")
    for rel, content in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(content).lstrip(), encoding="utf-8")
    return root


def test_real_test_tree_passes_broker_bundle_check_under_one_second():
    # Ensure the sandbox sees the repository's test modules rather than an empty tree.
    assert len(list((ROOT / "tests").glob("test_*.py"))) >= 50
    started = time.perf_counter()
    completed = _run("--broker-bundles-only")
    elapsed = time.perf_counter() - started

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "python broker bundle declarations passed"
    assert completed.stderr == ""
    assert elapsed < 1.0, f"broker bundle check took {elapsed:.3f}s (expected <1.0s)"


def test_positive_broker_bundle_declarations_and_pure_helpers_pass(tmp_path: Path):
    checkout = _write_checkout(
        tmp_path,
        {
            "tests/broker_helpers.py": """
                from conftest import RunningCoordinator, caller_environment

                def pure_helper() -> dict[str, str]:
                    return caller_environment()

                def start_broker(state_dir):
                    return RunningCoordinator(state_dir).start()
            """,
            "tests/test_declared_broker.py": """
                import os
                from agcoord.queue import CoordinatorClient
                from conftest import NATIVE_BROKER_ENV, RunningCoordinator, native_broker_executable
                from broker_helpers import start_broker

                def test_via_fixture(coordinator):
                    assert coordinator is not None

                def test_via_helpers_and_client(tmp_path):
                    assert native_broker_executable()
                    assert start_broker(tmp_path)
                    assert os.environ[NATIVE_BROKER_ENV]
                    RunningCoordinator(tmp_path)
                    CoordinatorClient(state_dir=tmp_path, autostart=False)
            """,
            "tests/test_inherited_bundle.py": """
                def test_via_derived_bundle(coordinator):
                    assert coordinator is not None
            """,
            "tests/test_pure_only.py": """
                from agcoord import cli
                from agcoord.queue import CoordinatorClient
                from conftest import NATIVE_BROKER_ENV, caller_environment
                from broker_helpers import pure_helper

                def _typed_only(client: CoordinatorClient) -> dict[str, str]:
                    env = pure_helper()
                    env[NATIVE_BROKER_ENV] = "stand-in"
                    return env

                def test_pure_double(monkeypatch):
                    class FakeClient:
                        pass

                    monkeypatch.setattr(cli, "CoordinatorClient", FakeClient)
                    assert caller_environment() is not None
            """,
        },
        extra_pyproject="""
            [tool.pytest_telescope.bundles.broker-with-repo]
            bundles = ["broker", "repository"]
        """,
        overrides_toml="""
            "tests/test_declared_broker.py" = { bundles = ["repository", "broker"] }
            "tests/test_inherited_bundle.py" = { bundles = ["broker-with-repo"] }
            "tests/test_pure_only.py" = { bundles = ["repository"] }
        """,
    )

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "python broker bundle declarations passed"


@pytest.mark.parametrize(
    ("test_source", "overrides_toml", "expected_fragment"),
    [
        pytest.param(
            """
            def test_requests_coordinator_fixture(coordinator):
                assert coordinator is not None
            """,
            "",
            "tests/test_missing.py::test_requests_coordinator_fixture",
            id="coordinator-fixture",
        ),
        pytest.param(
            """
            from conftest import native_broker_executable

            def test_calls_native_broker_executable():
                native_broker_executable()
            """,
            '"tests/test_missing.py" = { bundles = ["repository"] }',
            "tests/test_missing.py::test_calls_native_broker_executable",
            id="wrong-bundle-only-repository",
        ),
        pytest.param(
            """
            def test_local_import_running_coordinator(tmp_path):
                from conftest import RunningCoordinator

                RunningCoordinator(tmp_path)
            """,
            "",
            "tests/test_missing.py::test_local_import_running_coordinator",
            id="function-local-running-coordinator",
        ),
        pytest.param(
            """
            from agcoord.queue import CoordinatorClient

            def test_instantiates_coordinator_client(tmp_path):
                CoordinatorClient(state_dir=tmp_path, autostart=False)
            """,
            "",
            "instantiates CoordinatorClient",
            id="coordinator-client-call",
        ),
        pytest.param(
            """
            import os

            def test_reads_native_broker_env():
                os.environ.get("AGCOORD_TEST_NATIVE_BROKER")
            """,
            "",
            "reads AGCOORD_TEST_NATIVE_BROKER",
            id="reads-broker-env",
        ),
    ],
)
def test_missing_broker_bundle_refuses_validation(
    tmp_path: Path,
    test_source: str,
    overrides_toml: str,
    expected_fragment: str,
):
    checkout = _write_checkout(
        tmp_path,
        {"tests/test_missing.py": test_source},
        overrides_toml=overrides_toml,
    )

    completed = _run(
        "--root",
        str(checkout),
        "--manifest",
        str(MANIFEST),
        "--validate-only",
    )

    assert completed.returncode == 1
    assert completed.stdout == ""
    assert completed.stderr.startswith("conformance refused: ")
    assert 'bundles = ["broker"]' in completed.stderr
    assert "telescoped = false" in completed.stderr
    assert expected_fragment in completed.stderr


def test_telescoped_false_allows_module_and_per_test_host_execution(tmp_path: Path):
    checkout = _write_checkout(
        tmp_path,
        {
            "tests/test_host_module.py": """
                from conftest import RunningCoordinator

                def test_runs_on_host(tmp_path):
                    RunningCoordinator(tmp_path)
            """,
            "tests/test_mixed_module.py": """
                from conftest import RunningCoordinator

                def test_pure_case():
                    assert 2 + 2 == 4

                def test_single_host_case(tmp_path):
                    RunningCoordinator(tmp_path)
            """,
        },
        overrides_toml="""
            "tests/test_host_module.py" = { telescoped = false }
            "tests/test_mixed_module.py::test_single_host_case" = { telescoped = false }
        """,
    )

    passed = _run("--root", str(checkout), "--broker-bundles-only")
    assert passed.returncode == 0, passed.stderr

    # Adding a second broker-using test to test_mixed_module.py without its own override or a
    # module-level broker bundle must refuse naming that uncovered test.
    mixed = checkout / "tests" / "test_mixed_module.py"
    mixed.write_text(
        mixed.read_text(encoding="utf-8")
        + "\ndef test_uncovered_case(coordinator):\n    assert coordinator\n",
        encoding="utf-8",
    )

    refused = _run("--root", str(checkout), "--broker-bundles-only")
    assert refused.returncode == 1
    assert "tests/test_mixed_module.py::test_uncovered_case" in refused.stderr


@pytest.mark.parametrize(
    ("extra_files", "test_source", "expected_item"),
    [
        pytest.param(
            {
                "tests/conftest.py": STUB_CONFTEST
                + "\n@pytest.fixture\ndef workspace(coordinator):\n    return coordinator\n",
            },
            """
            def test_transitive_conftest_fixture(workspace):
                assert workspace is not None
            """,
            "tests/test_transitive.py::test_transitive_conftest_fixture",
            id="transitive-conftest-fixture",
        ),
        pytest.param(
            {
                "tests/helper_layer_a.py": """
                    from conftest import native_broker_executable

                    def stage_binary():
                        return native_broker_executable()
                """,
                "tests/helper_layer_b.py": """
                    import helper_layer_a

                    class Harness:
                        def boot(self):
                            return helper_layer_a.stage_binary()
                """,
            },
            """
            from helper_layer_b import Harness

            def test_transitive_helper_class():
                Harness().boot()
            """,
            "tests/test_transitive.py::test_transitive_helper_class",
            id="two-hop-helper-module-and-class",
        ),
        pytest.param(
            {
                "tests/shared_fixtures.py": """
                    import pytest
                    from conftest import RunningCoordinator

                    @pytest.fixture(name="live_spool")
                    def _live_spool_fixture(tmp_path):
                        return RunningCoordinator(tmp_path)
                """,
            },
            """
            from shared_fixtures import _live_spool_fixture  # noqa: F401

            def test_imported_named_fixture(live_spool):
                assert live_spool is not None
            """,
            "tests/test_transitive.py::test_imported_named_fixture",
            id="imported-named-fixture",
        ),
        pytest.param(
            {},
            """
            import pytest

            @pytest.mark.usefixtures("coordinator")
            class TestViaUsefixtures:
                def test_method_inherits_class_usefixtures(self):
                    assert True
            """,
            "tests/test_transitive.py::TestViaUsefixtures.test_method_inherits_class_usefixtures",
            id="class-usefixtures",
        ),
    ],
)
def test_transitive_helpers_and_fixtures_without_broker_bundle_are_refused(
    tmp_path: Path,
    extra_files: dict[str, str],
    test_source: str,
    expected_item: str,
):
    checkout = _write_checkout(
        tmp_path,
        {**extra_files, "tests/test_transitive.py": test_source},
    )

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 1
    assert expected_item in completed.stderr


@pytest.mark.parametrize(
    ("files", "expected_item"),
    [
        pytest.param(
            {
                "tests/test_override.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator(coordinator):
                        return coordinator

                    def test_module_same_name_fixture_override(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_override.py::test_module_same_name_fixture_override",
            id="module-same-name-fixture-override",
        ),
        pytest.param(
            {
                "tests/test_override.py": """
                    import pytest

                    class TestWrappedFixture:
                        @pytest.fixture
                        def coordinator(self, coordinator):
                            return coordinator

                        def test_class_same_name_fixture_override(self, coordinator):
                            assert coordinator is not None
                """,
            },
            "tests/test_override.py::TestWrappedFixture.test_class_same_name_fixture_override",
            id="class-same-name-fixture-override",
        ),
        pytest.param(
            {
                "tests/sub/conftest.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator(coordinator):
                        return coordinator
                """,
                "tests/sub/test_nested.py": """
                    def test_sub_conftest_same_name_override(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/sub/test_nested.py::test_sub_conftest_same_name_override",
            id="sub-conftest-same-name-fixture-override",
        ),
    ],
)
def test_same_name_fixture_overrides_walk_outer_scopes_instead_of_self_looping(
    tmp_path: Path,
    files: dict[str, str],
    expected_item: str,
):
    checkout = _write_checkout(tmp_path, files)

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 1
    assert expected_item in completed.stderr


def test_same_name_fixture_shadowing_without_outer_request_is_not_flagged(tmp_path: Path):
    checkout = _write_checkout(
        tmp_path,
        {
            "tests/test_shadowed.py": """
                import pytest

                @pytest.fixture
                def coordinator():
                    return "pure-double"

                def test_uses_pure_shadow(coordinator):
                    assert coordinator == "pure-double"
            """,
        },
    )

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 0, completed.stderr


@pytest.mark.parametrize(
    ("files", "should_pass", "expected_item"),
    [
        pytest.param(
            {
                "tests/test_aliased.py": """
                    import tests.conftest as cf

                    def test_aliased_conftest(tmp_path):
                        cf.RunningCoordinator(tmp_path)
                """,
            },
            False,
            "tests/test_aliased.py::test_aliased_conftest",
            id="aliased-tests-conftest",
        ),
        pytest.param(
            {
                "tests/sub/helper.py": """
                    from conftest import native_broker_executable

                    def boot():
                        return native_broker_executable()
                """,
                "tests/test_aliased.py": """
                    import tests.sub.helper as h

                    def test_aliased_sub_helper():
                        h.boot()
                """,
            },
            False,
            "tests/test_aliased.py::test_aliased_sub_helper",
            id="aliased-dotted-sub-helper",
        ),
        pytest.param(
            {
                "tests/test_aliased.py": """
                    import agcoord.queue as q

                    def test_aliased_queue_client(tmp_path):
                        q.CoordinatorClient(state_dir=tmp_path, autostart=False)
                """,
            },
            False,
            "tests/test_aliased.py::test_aliased_queue_client",
            id="aliased-agcoord-queue-client",
        ),
        pytest.param(
            {
                "tests/test_unrelated_alias.py": """
                    import agcoord.unrelated as u

                    def test_unrelated_module_client_name():
                        u.CoordinatorClient()
                """,
            },
            True,
            "",
            id="aliased-unrelated-module-not-flagged",
        ),
    ],
)
def test_aliased_dotted_imports_resolve_exact_target_module(
    tmp_path: Path,
    files: dict[str, str],
    should_pass: bool,
    expected_item: str,
):
    checkout = _write_checkout(tmp_path, files)

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    if should_pass:
        assert completed.returncode == 0, completed.stderr
    else:
        assert completed.returncode == 1
        assert expected_item in completed.stderr


@pytest.mark.parametrize(
    ("extra_pyproject", "overrides_toml", "test_source", "should_pass", "expected_item"),
    [
        pytest.param(
            "",
            '"tests/test_marks.py" = { telescoped = false }',
            """
            import pytest

            @pytest.mark.telescope(inputs=["pyproject.toml"])
            def test_inner_inputs_marker_opts_into_scoping(coordinator):
                assert coordinator is not None
            """,
            False,
            "tests/test_marks.py::test_inner_inputs_marker_opts_into_scoping",
            id="inner-inputs-overrides-file-telescoped-false",
        ),
        pytest.param(
            "",
            '"tests/test_marks.py" = { telescoped = false }',
            """
            import pytest

            @pytest.mark.telescope(bundles=["repository"])
            def test_inner_non_broker_bundle_opts_into_scoping(coordinator):
                assert coordinator is not None
            """,
            False,
            "tests/test_marks.py::test_inner_non_broker_bundle_opts_into_scoping",
            id="inner-non-broker-bundle-overrides-file-telescoped-false",
        ),
        pytest.param(
            """
            [tool.pytest_telescope.dependency_graph]
            default_scoped = false
            """,
            "",
            """
            import pytest

            pytestmark = pytest.mark.telescope(inputs=["pyproject.toml"])

            def test_module_scoping_marker_overrides_default_unscoped(coordinator):
                assert coordinator is not None
            """,
            False,
            "tests/test_marks.py::test_module_scoping_marker_overrides_default_unscoped",
            id="module-scoping-marker-overrides-default-scoped-false",
        ),
        pytest.param(
            "",
            '"tests/test_marks.py" = { telescoped = false }',
            """
            import pytest

            @pytest.mark.parametrize(
                "mode",
                [
                    "host",
                    pytest.param("scoped", marks=pytest.mark.telescope(telescoped=True)),
                ],
            )
            def test_param_mark_opts_single_case_into_scoping(coordinator, mode):
                assert coordinator is not None and mode
            """,
            False,
            "tests/test_marks.py::test_param_mark_opts_single_case_into_scoping",
            id="pytest-param-telescoped-true-inside-untelescoped-file",
        ),
        pytest.param(
            "",
            "",
            """
            import pytest

            @pytest.mark.parametrize(
                "mode",
                [
                    pytest.param("host", marks=pytest.mark.telescope(telescoped=False)),
                    "still-scoped",
                ],
            )
            def test_partial_param_opt_out_leaves_sibling_uncovered(coordinator, mode):
                assert coordinator is not None and mode
            """,
            False,
            "tests/test_marks.py::test_partial_param_opt_out_leaves_sibling_uncovered",
            id="pytest-param-partial-telescoped-false",
        ),
        pytest.param(
            "",
            "",
            """
            import pytest

            @pytest.mark.parametrize(
                "mode",
                [
                    pytest.param("host", marks=pytest.mark.telescope(telescoped=False)),
                    pytest.param("bundled", marks=pytest.mark.telescope(bundles=["broker"])),
                ],
            )
            def test_all_param_cases_covered(coordinator, mode):
                assert coordinator is not None and mode
            """,
            True,
            "",
            id="pytest-param-every-case-covered",
        ),
        pytest.param(
            "",
            '"tests/test_marks.py::<module>" = { bundles = ["broker"] }',
            """
            def test_invalid_module_override_key_does_not_cover(coordinator):
                assert coordinator is not None
            """,
            False,
            "tests/test_marks.py::test_invalid_module_override_key_does_not_cover",
            id="module-override-key-ignored",
        ),
    ],
)
def test_telescope_marker_scoping_precedence_and_param_marks(
    tmp_path: Path,
    extra_pyproject: str,
    overrides_toml: str,
    test_source: str,
    should_pass: bool,
    expected_item: str,
):
    checkout = _write_checkout(
        tmp_path,
        {"tests/test_marks.py": test_source},
        extra_pyproject=extra_pyproject,
        overrides_toml=overrides_toml,
    )

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    if should_pass:
        assert completed.returncode == 0, completed.stderr
    else:
        assert completed.returncode == 1
        assert expected_item in completed.stderr


@pytest.mark.parametrize(
    ("files", "expected_item"),
    [
        pytest.param(
            {
                "tests/test_compound.py": """
                    import sys

                    if sys.platform == "linux":
                        from conftest import RunningCoordinator

                        def test_inside_if_block(tmp_path):
                            RunningCoordinator(tmp_path)
                """,
            },
            "tests/test_compound.py::test_inside_if_block",
            id="top-level-if-block",
        ),
        pytest.param(
            {
                "tests/broker_fallback.py": """
                    from conftest import native_broker_executable

                    def start_helper():
                        return native_broker_executable()
                """,
                "tests/test_compound.py": """
                    try:
                        from missing_optional_helper import start_helper
                    except ImportError:
                        from broker_fallback import start_helper

                    def test_try_except_import_fallback():
                        start_helper()
                """,
            },
            "tests/test_compound.py::test_try_except_import_fallback",
            id="top-level-try-except-import",
        ),
        pytest.param(
            {
                "tests/test_compound.py": """
                    import contextlib
                    import pytest

                    with contextlib.nullcontext():
                        @pytest.fixture
                        def wrapped_coord(coordinator):
                            return coordinator

                        def test_inside_with_block(wrapped_coord):
                            assert wrapped_coord is not None
                """,
            },
            "tests/test_compound.py::test_inside_with_block",
            id="top-level-with-block",
        ),
        pytest.param(
            {
                "tests/test_compound.py": """
                    import sys

                    match sys.platform:
                        case "linux":
                            from conftest import RunningCoordinator

                            def test_inside_match_case(tmp_path):
                                RunningCoordinator(tmp_path)
                """,
            },
            "tests/test_compound.py::test_inside_match_case",
            id="top-level-match-block",
        ),
        pytest.param(
            {
                "tests/test_compound.py": """
                    for _ in (0,):
                        from conftest import native_broker_executable

                        def test_inside_for_loop():
                            native_broker_executable()
                """,
            },
            "tests/test_compound.py::test_inside_for_loop",
            id="top-level-for-block",
        ),
        pytest.param(
            {
                "tests/test_compound.py": """
                    try:
                        pass
                    finally:
                        from conftest import RunningCoordinator

                        def test_inside_try_finally(tmp_path):
                            RunningCoordinator(tmp_path)
                """,
            },
            "tests/test_compound.py::test_inside_try_finally",
            id="top-level-try-finally-block",
        ),
    ],
)
def test_top_level_compound_blocks_unwrap_imports_fixtures_and_tests(
    tmp_path: Path,
    files: dict[str, str],
    expected_item: str,
):
    checkout = _write_checkout(tmp_path, files)

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 1
    assert expected_item in completed.stderr


@pytest.mark.parametrize(
    ("files", "expected_item"),
    [
        pytest.param(
            {
                "tests/pure_helpers.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator():
                        return "pure-stand-in"
                """,
                "tests/test_fixture_resolution.py": """
                    import os

                    if os.environ.get("USE_PURE_FIXTURE"):
                        from pure_helpers import coordinator  # noqa: F401
                    else:
                        from conftest import coordinator  # noqa: F401

                    def test_multi_branch_fixture_import_keeps_broker_branch(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_multi_branch_fixture_import_keeps_broker_branch",
            id="multi-branch-fixture-import-pure-then-conftest",
        ),
        pytest.param(
            {
                "tests/pure_helpers.py": """
                    import pytest

                    @pytest.fixture
                    def custom_env():
                        return "pure-stand-in"
                """,
                "tests/broker_helpers.py": """
                    import pytest
                    from conftest import RunningCoordinator

                    @pytest.fixture
                    def custom_env(tmp_path):
                        return RunningCoordinator(tmp_path)
                """,
                "tests/test_fixture_resolution.py": """
                    import os

                    if os.environ.get("USE_PURE_FIXTURE"):
                        from pure_helpers import custom_env  # noqa: F401
                    else:
                        from broker_helpers import custom_env  # noqa: F401

                    def test_multi_branch_non_conftest_fixture_import(custom_env):
                        assert custom_env is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_multi_branch_non_conftest_fixture_import",
            id="multi-branch-non-conftest-fixture-import",
        ),
        pytest.param(
            {
                "tests/test_fixture_resolution.py": """
                    import os
                    import pytest

                    if os.environ.get("USE_PURE_FIXTURE"):
                        @pytest.fixture
                        def coordinator():
                            return "pure-stand-in"

                    def test_conditional_local_shadow_still_checks_conftest(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_conditional_local_shadow_still_checks_conftest",
            id="conditional-local-fixture-does-not-mask-conftest",
        ),
        pytest.param(
            {
                "tests/pure_helpers.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator():
                        return "pure-stand-in"
                """,
                "tests/test_fixture_resolution.py": """
                    import pytest
                    from pure_helpers import coordinator

                    @pytest.fixture
                    def coordinator(coordinator):  # noqa: F811
                        return coordinator

                    def test_shadowed_import_with_self_override_resolves_conftest(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_shadowed_import_with_self_override_resolves_conftest",
            id="shadowed-same-name-import-plus-self-override",
        ),
        pytest.param(
            {
                "tests/pure_plugin.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator():
                        return "pure-plugin"
                """,
                "tests/test_fixture_resolution.py": """
                    pytest_plugins = ["pure_plugin"]

                    def test_conftest_takes_precedence_over_pytest_plugins(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_conftest_takes_precedence_over_pytest_plugins",
            id="conftest-precedence-over-pytest-plugins-normal",
        ),
        pytest.param(
            {
                "tests/pure_plugin.py": """
                    import pytest

                    @pytest.fixture
                    def coordinator():
                        return "pure-plugin"
                """,
                "tests/test_fixture_resolution.py": """
                    import pytest

                    pytest_plugins = ["pure_plugin"]

                    @pytest.fixture
                    def coordinator(coordinator):
                        return coordinator

                    def test_conftest_precedence_over_pytest_plugins_on_self_override(coordinator):
                        assert coordinator is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_conftest_precedence_over_pytest_plugins_on_self_override",
            id="conftest-precedence-over-pytest-plugins-self-override",
        ),
        pytest.param(
            {
                "tests/broker_plugin.py": """
                    import pytest
                    from conftest import native_broker_executable

                    @pytest.fixture
                    def plugin_only_broker():
                        return native_broker_executable()
                """,
                "tests/test_fixture_resolution.py": """
                    pytest_plugins = ["broker_plugin"]

                    def test_pytest_plugins_broker_fixture_is_resolved(plugin_only_broker):
                        assert plugin_only_broker is not None
                """,
            },
            "tests/test_fixture_resolution.py::test_pytest_plugins_broker_fixture_is_resolved",
            id="pytest-plugins-broker-fixture",
        ),
        pytest.param(
            {
                "tests/sub/helper.py": """
                    from conftest import native_broker_executable

                    class Helper:
                        @staticmethod
                        def boot():
                            return native_broker_executable()
                """,
                "tests/test_fixture_resolution.py": """
                    import tests.sub.helper as h

                    def test_aliased_dotted_class_method_call():
                        h.Helper.boot()
                """,
            },
            "tests/test_fixture_resolution.py::test_aliased_dotted_class_method_call",
            id="aliased-dotted-class-method-call",
        ),
    ],
)
def test_multi_branch_fixture_imports_shadowing_and_conftest_plugin_precedence(
    tmp_path: Path,
    files: dict[str, str],
    expected_item: str,
):
    checkout = _write_checkout(tmp_path, files)

    completed = _run("--root", str(checkout), "--broker-bundles-only")

    assert completed.returncode == 1
    assert expected_item in completed.stderr
