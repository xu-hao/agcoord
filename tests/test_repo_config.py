"""Repository gate and resource defaults observed through the public ``agc`` command."""

from __future__ import annotations

from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

import pytest

from agcoord import cli
from agcoord.queue import CoordinatorError

from conftest import ROOT, RunningCoordinator, caller_environment, write_broker_config


POLICY = """\
[gate]
command = "python -m pytest -q -k 'not slow'"
docs_command = ["make", "docs"]
host_preflight_command = ["python3", "scripts/check_land.py"]
no_overflow = true
require_capabilities = ["userns"]

[gate.resources]
cpu = 4
memory = "8G"
tmpfs = { type = "bytes", requires = ["memory", "tmpfs_inodes"], max = "4G" }
tmpfs_inodes = { default = 524288, requires = ["tmpfs"] }

[run]
require_capabilities = ["kvm"]

[run.resources]
cpu = { type = "int", default = 2, min = 1, max = 8 }
memory = { type = "bytes", default = "1G", min = "512M" }
tmpfs = { type = "bytes", requires = ["memory", "tmpfs_inodes"] }
tmpfs_inodes = { default = 1000, requires = ["tmpfs"] }
"""

KIB = 1024
MIB = 1024**2
GIB = 1024**3


def _git(checkout: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(checkout), *arguments],
        check=True,
        capture_output=True,
        text=True,
    )


def _repository(path: Path, files: dict[str, str]) -> Path:
    path.mkdir(parents=True)
    subprocess.run(
        ["git", "init", "-b", "feature/example", str(path)],
        check=True,
        capture_output=True,
        text=True,
    )
    _git(path, "config", "user.name", "AGCoord test")
    _git(path, "config", "user.email", "agcoord@example.invalid")
    for name, text in {"tracked.txt": "clean\n", **files}.items():
        target = path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(path, "add", "-A")
    _git(path, "commit", "-m", "clean head")
    return path


@pytest.fixture
def submissions(monkeypatch):
    """Record what the CLI hands to the coordinator client."""
    recorded: list[dict] = []

    class Client:
        def __init__(self, **_options):
            pass

        def submit(self, command, **metadata):
            recorded.append({"command": list(command), **metadata})
            return "check-recorded"

        def submit_land(self, adapter, request, command, **metadata):
            recorded.append(
                {"command": list(command), "request": request, "kind": "land", **metadata}
            )
            return "land-recorded"

    monkeypatch.setattr(cli, "CoordinatorClient", Client)
    monkeypatch.setattr(cli, "follow", lambda _client, _run_id, *, out: 0)
    return recorded


def _submit(
    submissions: list[dict],
    verb: str,
    checkout: Path,
    *options: str,
) -> dict:
    argv = [verb] + (["7"] if verb == "land" else [])
    argv += ["--label", "policy check", "--checkout", str(checkout), *options]
    assert cli.run(cli.build_parser().parse_args(argv), out=StringIO()) == 0
    return submissions[-1]


def _repo_config(capsys, checkout: Path) -> dict:
    assert cli.main(["repo-config", "--checkout", str(checkout), "--json"]) == 0
    return json.loads(capsys.readouterr().out)


def _refusal(capsys, argv: list[str]) -> dict:
    assert cli.main(["--json", *argv]) == 2
    return json.loads(capsys.readouterr().err)


@pytest.mark.parametrize("verb", ["full", "land"])
def test_a_gate_without_a_command_takes_the_repository_gate(submissions, tmp_path, verb):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})

    entry = _submit(submissions, verb, checkout)

    assert entry["command"] == ["python", "-m", "pytest", "-q", "-k", "not slow"]
    assert entry["resources"] == {"cpu": 4, "memory": 8 * GIB}
    assert entry["overflow"] is False
    assert entry["require_capabilities"] == ["userns"]


@pytest.mark.parametrize("verb", ["full", "land"])
def test_an_explicit_gate_command_and_claims_replace_the_defaults(
    submissions, tmp_path, verb
):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})

    entry = _submit(
        submissions,
        verb,
        checkout,
        "--resource",
        "cpu=9",
        "--resource",
        "browser=1",
        "--require-capability",
        "kvm",
        "--require-capability",
        "userns",
        "--overflow",
        "--",
        "./gate.sh",
        "--",
        "-x",
    )

    assert entry["command"] == ["./gate.sh", "--", "-x"]
    assert entry["resources"] == {"browser": 1, "cpu": 9, "memory": 8 * GIB}
    assert entry["overflow"] is True
    assert entry["require_capabilities"] == ["userns", "kvm"]


def test_an_inline_script_replaces_the_repository_gate_command(submissions, tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})
    script = tmp_path / "gate.sh"
    script.write_text("true\n", encoding="utf-8")

    entry = _submit(submissions, "full", checkout, "--script", str(script))

    assert entry["command"] == ["bash", "-ec", "true\n"]
    assert entry["resources"] == {"cpu": 4, "memory": 8 * GIB}


@pytest.mark.parametrize("verb", ["run", "full", "land"])
def test_claiming_a_resource_fills_the_companion_default_it_requires(
    submissions, tmp_path, verb
):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})

    without = _submit(submissions, verb, checkout, "--", "true")
    claimed = _submit(
        submissions, verb, checkout, "--resource", f"tmpfs={GIB}", "--", "true"
    )
    chosen = _submit(
        submissions,
        verb,
        checkout,
        "--resource",
        f"tmpfs={GIB}",
        "--resource",
        "tmpfs_inodes=77",
        "--",
        "true",
    )

    inodes = 1000 if verb == "run" else 524288
    assert "tmpfs" not in without["resources"]
    assert "tmpfs_inodes" not in without["resources"]
    assert claimed["resources"]["tmpfs"] == GIB
    assert claimed["resources"]["tmpfs_inodes"] == inodes
    assert chosen["resources"]["tmpfs_inodes"] == 77


@pytest.mark.parametrize("verb", ["full", "land"])
def test_a_gate_submits_the_declared_gate_environment(submissions, capsys, tmp_path, verb):
    declared = _repository(
        tmp_path / "declared",
        {"agcoord.toml": "[gate]\ncommand = 'true'\nenvironment = ['PATH', 'HOME']\n"},
    )
    empty = _repository(
        tmp_path / "empty", {"agcoord.toml": "[gate]\ncommand = 'true'\nenvironment = []\n"}
    )
    undeclared = _repository(tmp_path / "undeclared", {"agcoord.toml": POLICY})

    assert list(_submit(submissions, verb, declared)["gate_environment"]) == ["HOME", "PATH"]
    # A command typed on the command line is still this repository's gate.
    typed = _submit(submissions, verb, declared, "--", "false")
    assert list(typed["gate_environment"]) == ["HOME", "PATH"]
    assert list(_submit(submissions, verb, empty)["gate_environment"]) == []
    assert _submit(submissions, verb, undeclared)["gate_environment"] is None
    assert "gate_environment" not in _submit(submissions, "run", declared, "--", "true")
    assert _repo_config(capsys, declared)["gate"]["environment"] == ["HOME", "PATH"]
    assert _repo_config(capsys, empty)["gate"]["environment"] == []
    assert _repo_config(capsys, undeclared)["gate"]["environment"] is None


def test_run_takes_run_defaults_and_never_the_gate_section(submissions, tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})

    entry = _submit(submissions, "run", checkout, "--", "true")

    assert entry["resources"] == {"cpu": 2, "memory": GIB}
    assert entry["overflow"] is None
    assert entry["require_capabilities"] == ["kvm"]


def test_each_section_limits_the_runtime_of_its_own_jobs(submissions, capsys, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {"agcoord.toml": "[run]\nmax_runtime = 900\n[gate]\nmax_runtime = 7200\n"},
    )
    undeclared = _repository(tmp_path / "undeclared", {"agcoord.toml": POLICY})

    for verb, limit in (("run", 900), ("full", 7200), ("land", 7200)):
        assert _submit(submissions, verb, checkout, "--", "true")["max_runtime"] == limit
        replaced = _submit(submissions, verb, checkout, "--max-runtime", "60", "--", "true")
        assert replaced["max_runtime"] == 60
        assert _submit(submissions, verb, undeclared, "--", "true")["max_runtime"] is None

    printed = _repo_config(capsys, checkout)
    assert printed["run"]["max_runtime"] == 900
    assert printed["gate"]["max_runtime"] == 7200
    assert _repo_config(capsys, undeclared)["gate"]["max_runtime"] is None


def test_run_never_takes_the_gate_command(submissions, capsys, tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})

    assert cli.main(["run", "--label", "no command", "--checkout", str(checkout)]) == 2

    assert "agc run needs a command after --" in capsys.readouterr().err
    assert submissions == []


@pytest.mark.parametrize("verb", ["full", "land"])
def test_a_gate_without_any_command_is_refused(submissions, capsys, tmp_path, verb):
    checkout = _repository(
        tmp_path / "checkout", {"agcoord.toml": "[gate.resources]\ncpu = 1\n"}
    )
    argv = [verb] + (["7"] if verb == "land" else [])
    argv += ["--label", "no command", "--checkout", str(checkout)]

    assert cli.main(argv) == 2

    assert f"agc {verb} needs a command after --" in capsys.readouterr().err
    assert submissions == []


@pytest.mark.parametrize(
    ("configured", "options", "expected"),
    [
        ("true", (), False),
        ("true", ("--overflow",), True),
        ("true", ("--no-overflow",), False),
        ("false", (), None),
        ("false", ("--no-overflow",), False),
    ],
)
@pytest.mark.parametrize("verb", ["run", "full", "land"])
def test_no_overflow_applies_only_when_neither_overflow_option_is_passed(
    submissions, tmp_path, verb, configured, options, expected
):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": (
                f"[gate]\nno_overflow = {configured}\n"
                f"[run]\nno_overflow = {configured}\n"
            )
        },
    )

    entry = _submit(submissions, verb, checkout, *options, "--", "true")

    assert entry["overflow"] is expected


def test_conditional_defaults_follow_their_dependencies(submissions, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": """\
[run.resources]
browser = {}
profile = { default = 3, requires = ["browser"] }
cache = { default = 5, requires = ["profile"] }
disk = { default = "1K", requires = ["inodes"] }
inodes = { default = 10, requires = ["disk"] }
"""
        },
    )

    idle = _submit(submissions, "run", checkout, "--", "true")
    triggered = _submit(
        submissions, "run", checkout, "--resource", "browser=1", "--", "true"
    )

    # Defaults that require only each other always apply together; the chain behind
    # an unclaimed resource stays out until that resource is claimed.
    assert idle["resources"] == {"disk": KIB, "inodes": 10}
    assert triggered["resources"] == {
        "browser": 1,
        "cache": 5,
        "disk": KIB,
        "inodes": 10,
        "profile": 3,
    }


@pytest.mark.parametrize(
    ("verb", "claims", "message"),
    [
        ("run", ("cpu=9",), "resource 'cpu' claims 9, above its maximum 8"),
        (
            "run",
            ("memory=1048576",),
            "resource 'memory' claims 1048576, below its minimum 536870912",
        ),
        ("full", (f"tmpfs={5 * GIB}",), "above its maximum 4294967296"),
        ("land", ("tmpfs_inodes=5",), "resource 'tmpfs_inodes' requires 'tmpfs'"),
        ("run", ("tmpfs_inodes=5",), "resource 'tmpfs_inodes' requires 'tmpfs'"),
    ],
)
def test_claims_outside_the_declared_rules_are_refused_before_submission(
    submissions, capsys, tmp_path, verb, claims, message
):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})
    argv = [verb] + (["7"] if verb == "land" else [])
    argv += ["--label", "refused", "--checkout", str(checkout)]
    for claim in claims:
        argv += ["--resource", claim]

    refused = _refusal(capsys, [*argv, "--", "true"])

    assert refused["code"] == "repo-config-resource-refused"
    assert message in refused["message"]
    assert str(checkout / "agcoord.toml") in refused["message"]
    assert submissions == []


@pytest.mark.parametrize(
    ("policy", "claims", "message"),
    [
        (
            "[run.resources]\ngpu = { required = true }\n",
            (),
            "resource 'gpu' is required; pass --resource gpu=UNITS",
        ),
        (
            "[run.resources]\ntmpfs = { requires = ['memory'] }\n",
            ("tmpfs=1",),
            "resource 'tmpfs' requires 'memory'; pass --resource memory=UNITS",
        ),
        (
            "[run.resources]\nshm = { required = true, default = 1, requires = ['gpu'] }\n",
            (),
            "resource 'shm' requires 'gpu'",
        ),
        (
            "[run]\nallow_undeclared_resources = false\n[run.resources]\ncpu = {}\n",
            ("cpu=1", "gpu=1"),
            "resource 'gpu' is not declared and allow_undeclared_resources is false",
        ),
        (
            "[run]\nallow_undeclared_resources = false\n",
            ("cpu=1",),
            "resource 'cpu' is not declared",
        ),
    ],
)
def test_required_dependent_and_undeclared_resources_are_enforced(
    submissions, capsys, tmp_path, policy, claims, message
):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": policy})
    argv = ["run", "--label", "refused", "--checkout", str(checkout)]
    for claim in claims:
        argv += ["--resource", claim]

    refused = _refusal(capsys, [*argv, "--", "true"])

    assert refused["code"] == "repo-config-resource-refused"
    assert message in refused["message"]
    assert submissions == []


def test_a_required_resource_is_satisfied_by_an_explicit_claim(submissions, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {"agcoord.toml": "[gate.resources]\ngpu = { required = true }\n"},
    )

    entry = _submit(
        submissions, "full", checkout, "--resource", "gpu=2", "--", "true"
    )

    assert entry["resources"] == {"gpu": 2}


def test_repo_config_json_prints_the_normalized_policy_offline(capsys, tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": POLICY})
    state_dir = tmp_path / "never-created"

    assert (
        cli.main(
            [
                "--state-dir",
                str(state_dir),
                "repo-config",
                "--checkout",
                str(checkout),
                "--json",
            ]
        )
        == 0
    )
    printed = json.loads(capsys.readouterr().out)

    assert not state_dir.exists()
    assert printed["root"] == str(checkout)
    assert printed["source"] == str(checkout / "agcoord.toml")
    assert printed["gate"]["command"] == [
        "python",
        "-m",
        "pytest",
        "-q",
        "-k",
        "not slow",
    ]
    assert printed["gate"]["docs_command"] == ["make", "docs"]
    assert printed["gate"]["host_preflight_command"] == [
        "python3",
        "scripts/check_land.py",
    ]
    assert printed["gate"]["no_overflow"] is True
    assert printed["gate"]["require_capabilities"] == ["userns"]
    assert printed["gate"]["resources"]["memory"] == {
        "type": "bytes",
        "required": False,
        "default": 8 * GIB,
        "min": None,
        "max": None,
        "requires": [],
    }
    assert printed["gate"]["resources"]["cpu"]["type"] == "int"
    assert printed["gate"]["resources"]["tmpfs"]["max"] == 4 * GIB
    assert printed["gate"]["resources"]["tmpfs"]["requires"] == [
        "memory",
        "tmpfs_inodes",
    ]
    assert printed["run"]["allow_undeclared_resources"] is True
    assert printed["run"]["no_overflow"] is None
    assert printed["run"]["resources"]["memory"]["min"] == 512 * MIB


def test_byte_strings_use_binary_suffixes_and_untyped_rules_infer_them(capsys, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": """\
[gate.resources]
plain = "4096"
k = "3K"
m = "3M"
g = "3G"
t = "3T"
inferred = { min = "1K", max = 4096 }
"""
        },
    )

    resources = _repo_config(capsys, checkout)["gate"]["resources"]

    assert {name: rule["default"] for name, rule in resources.items()} == {
        "plain": 4096,
        "k": 3 * KIB,
        "m": 3 * MIB,
        "g": 3 * GIB,
        "t": 3 * 1024 * GIB,
        "inferred": None,
    }
    assert resources["inferred"]["type"] == "bytes"
    assert resources["inferred"]["min"] == KIB


def test_repo_config_reports_a_repository_without_a_policy(capsys, tmp_path):
    checkout = _repository(tmp_path / "checkout", {})

    printed = _repo_config(capsys, checkout)

    assert printed["source"] is None
    assert printed["gate"]["command"] is None
    assert printed["gate"]["resources"] == {}
    assert printed["run"]["allow_undeclared_resources"] is True
    assert cli.main(["repo-config", "--checkout", str(checkout)]) == 0
    assert "declares no repository configuration" in capsys.readouterr().out


def test_a_repository_without_a_policy_submits_exactly_what_was_typed(
    submissions, tmp_path
):
    checkout = _repository(
        tmp_path / "checkout",
        {"pyproject.toml": "[project]\nname = 'plain'\n[tool.other]\nkey = 1\n"},
    )

    entry = _submit(submissions, "run", checkout, "--", "true")

    assert entry["resources"] == {}
    assert entry["overflow"] is None
    assert entry["require_capabilities"] == []


def test_pyproject_supplies_the_policy_only_without_agcoord_toml(capsys, tmp_path):
    pyproject = (
        "[project]\nname = 'sample'\n"
        "[tool.agcoord.gate]\ncommand = 'make check'\n"
        "[tool.agcoord.gate.resources]\ncpu = 3\n"
    )
    checkout = _repository(tmp_path / "checkout", {"pyproject.toml": pyproject})

    fallback = _repo_config(capsys, checkout)
    (checkout / "agcoord.toml").write_text("", encoding="utf-8")
    preferred = _repo_config(capsys, checkout)

    assert fallback["source"] == str(checkout / "pyproject.toml")
    assert fallback["gate"]["command"] == ["make", "check"]
    assert fallback["gate"]["resources"]["cpu"]["default"] == 3
    # Even an empty agcoord.toml is the declaration; the two are never merged.
    assert preferred["source"] == str(checkout / "agcoord.toml")
    assert preferred["gate"]["command"] is None
    assert preferred["gate"]["resources"] == {}


def test_the_policy_is_read_from_the_git_top_level(capsys, submissions, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": "[run.resources]\ncpu = { default = 3 }\n",
            "nested/deeper/agcoord.toml": "[run.resources]\ncpu = { default = 7 }\n",
        },
    )
    nested = checkout / "nested" / "deeper"

    printed = _repo_config(capsys, nested)
    entry = _submit(submissions, "run", nested, "--", "true")

    assert printed["root"] == str(checkout)
    assert entry["resources"] == {"cpu": 3}


def test_a_linked_worktree_reads_its_own_policy(capsys, tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {"agcoord.toml": "[gate]\ncommand = 'primary'\n"},
    )
    linked = tmp_path / "linked"
    _git(checkout, "worktree", "add", "-b", "feature/linked", str(linked))
    (linked / "agcoord.toml").write_text(
        "[gate]\ncommand = 'linked'\n", encoding="utf-8"
    )

    assert _repo_config(capsys, linked)["gate"]["command"] == ["linked"]


def test_outside_git_the_checkout_itself_holds_the_policy(
    capsys, monkeypatch, tmp_path
):
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    parent = tmp_path / "plain"
    child = parent / "child"
    child.mkdir(parents=True)
    (parent / "agcoord.toml").write_text(
        "[gate]\ncommand = 'parent'\n", encoding="utf-8"
    )

    assert _repo_config(capsys, parent)["gate"]["command"] == ["parent"]
    assert _repo_config(capsys, child)["source"] is None


@pytest.mark.parametrize(
    ("policy", "message"),
    [
        ("[gate\n", "is not valid TOML"),
        ("[gate]\ncommand = 'a'\ncommand = 'b'\n", "is not valid TOML"),
        ("surprise = 1\n", "top level has unknown keys: surprise"),
        ("gate = 1\n", "[gate] must be a table"),
        ("run = []\n", "[run] must be a table"),
        ("[gate]\ncomand = 'x'\n", "[gate] has unknown keys: comand"),
        ("[gate]\nallow_undeclared_resources = false\n", "unknown keys"),
        ("[run]\ncommand = 'x'\n", "[run] has unknown keys: command"),
        ("[gate]\ncommand = ''\n", "[gate] command must be a non-empty"),
        ("[gate]\ncommand = []\n", "[gate] command must be a non-empty"),
        ("[gate]\ncommand = ['', 'x']\n", "[gate] command must be a non-empty"),
        ("[gate]\ncommand = ['x', 1]\n", "[gate] command must be a non-empty"),
        ("[gate]\ncommand = 3\n", "[gate] command must be a non-empty"),
        ('[gate]\ncommand = ["x\\u0000"]\n', "[gate] command must be a non-empty"),
        ("[gate]\ncommand = \"say 'open\"\n", "[gate] command cannot be split"),
        ("[gate]\ndocs_command = []\n", "[gate] docs_command must be a non-empty"),
        (
            "[gate]\nhost_preflight_command = ''\n",
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            "[gate]\nhost_preflight_command = []\n",
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            "[gate]\nhost_preflight_command = ['', 'x']\n",
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            "[gate]\nhost_preflight_command = ['x', 1]\n",
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            "[gate]\nhost_preflight_command = 3\n",
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            '[gate]\nhost_preflight_command = ["x\\u0000"]\n',
            "[gate] host_preflight_command must be a non-empty",
        ),
        (
            "[gate]\nhost_preflight_command = \"say 'open\"\n",
            "[gate] host_preflight_command cannot be split",
        ),
        (
            "[gate]\nenvironment = ['_AGCOORD_LAND_HOST_PREFLIGHT_COMMAND']\n",
            "'_AGCOORD_LAND_HOST_PREFLIGHT_COMMAND' is set by AGCoord",
        ),
        (
            "[run]\nhost_preflight_command = ['true']\n",
            "[run] has unknown keys: host_preflight_command",
        ),
        ("[gate]\nno_overflow = 'yes'\n", "[gate] no_overflow must be a boolean"),
        ("[gate]\nenvironment = 'PATH'\n", "[gate] environment must be a list"),
        ("[gate]\nenvironment = ['PATH', 1]\n", "[gate] environment: 1 is not a valid"),
        ("[gate]\nenvironment = ['MY-VAR']\n", "'MY-VAR' is not a valid variable name"),
        ("[gate]\nenvironment = ['A=B']\n", "'A=B' is not a valid variable name"),
        ("[gate]\nenvironment = ['PATH', 'PATH']\n", "[gate] environment: names 'PATH' twice"),
        ("[gate]\nenvironment = ['TMPDIR']\n", "'TMPDIR' is set by AGCoord"),
        (
            "[gate]\nenvironment = ['AGCOORD_STATE_DIR']\n",
            "'AGCOORD_STATE_DIR' is set by AGCoord",
        ),
        (
            "[gate]\nenvironment = ['_AGCOORD_LAND_AVOID']\n",
            "'_AGCOORD_LAND_AVOID' is set by AGCoord",
        ),
        ("[run]\nmax_runtime = 0\n", "[run] max_runtime must be whole seconds"),
        ("[run]\nmax_runtime = '1h'\n", "[run] max_runtime must be whole seconds"),
        ("[gate]\nmax_runtime = 1.5\n", "[gate] max_runtime must be whole seconds"),
        ("[gate]\nmax_runtime = true\n", "[gate] max_runtime must be whole seconds"),
        ("[gate]\nmax_runtime = 2147483648\n", "from 1 to 2147483647"),
        ("[run]\ndocs_command = ['true']\n", "[run] has unknown keys: docs_command"),
        ("[run]\nno_overflow = 1\n", "[run] no_overflow must be a boolean"),
        (
            "[run]\nallow_undeclared_resources = 'no'\n",
            "[run] allow_undeclared_resources must be a boolean",
        ),
        ("[gate]\nrequire_capabilities = 'userns'\n", "must be a list of names"),
        ("[run]\nrequire_capabilities = ['Bad Name']\n", "require_capabilities"),
        ("[gate]\nresources = 1\n", "[gate.resources] must be a table"),
        ("[gate.resources]\nCPU = 1\n", "resource name 'CPU'"),
        ("[gate.resources]\ncpu = 0\n", "must be a positive integer"),
        ("[gate.resources]\ncpu = -1\n", "must be a positive integer"),
        ("[gate.resources]\ncpu = true\n", "must be a positive integer"),
        ("[gate.resources]\ncpu = 1.5\n", "must be a positive integer"),
        ("[gate.resources]\nmemory = '8GB'\n", "byte string"),
        ("[gate.resources]\nmemory = '8g'\n", "byte string"),
        ("[gate.resources]\nmemory = '1.5G'\n", "byte string"),
        ("[gate.resources]\nmemory = '0G'\n", "byte string"),
        ("[gate.resources]\nmemory = '9999999999T'\n", "byte string"),
        ("[run.resources]\ncpu = 2\n", "cpu must be a rule table"),
        ("[run.resources]\ncpu = { defalt = 2 }\n", "unknown keys: defalt"),
        ("[run.resources]\ncpu = { type = 'float' }\n", 'type must be "int" or "bytes"'),
        ("[run.resources]\ncpu = { type = 'int', default = '2' }\n", "positive integer"),
        ("[run.resources]\ncpu = { required = 'yes' }\n", "required must be a boolean"),
        ("[run.resources]\ncpu = { min = 0 }\n", "positive integer"),
        ("[run.resources]\ncpu = { min = 4, max = 2 }\n", "min 4 is above max 2"),
        ("[run.resources]\ncpu = { default = 1, min = 2 }\n", "default 1 is below min 2"),
        ("[run.resources]\ncpu = { default = 3, max = 2 }\n", "default 3 is above max 2"),
        ("[run.resources]\ncpu = { requires = 'memory' }\n", "requires must be a list"),
        ("[run.resources]\ncpu = { requires = [1] }\n", "resource name 1"),
        ("[run.resources]\ncpu = { requires = ['cpu'] }\n", "cpu requires itself"),
        (
            "[run]\nallow_undeclared_resources = false\n"
            "[run.resources]\ncpu = { requires = ['memory'] }\n",
            "requires 'memory', which is not declared",
        ),
    ],
)
def test_an_invalid_policy_is_refused_with_exit_status_two(
    submissions, capsys, tmp_path, policy, message
):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": policy})

    for argv in (
        ["repo-config", "--checkout", str(checkout)],
        ["run", "--label", "invalid", "--checkout", str(checkout), "--", "true"],
        ["full", "--label", "invalid", "--checkout", str(checkout), "--", "true"],
        ["land", "7", "--label", "invalid", "--checkout", str(checkout), "--", "true"],
    ):
        refused = _refusal(capsys, argv)
        assert refused["code"] == "repo-config-invalid", argv
        assert message in refused["message"], argv

    assert submissions == []


@pytest.mark.parametrize(
    ("pyproject", "message"),
    [
        ("[project\n", "is not valid TOML"),
        ("[tool]\nagcoord = 1\n", "[tool.agcoord] must be a table"),
        ("[tool.agcoord]\nsurprise = 1\n", "[tool.agcoord] has unknown keys: surprise"),
        (
            "[tool.agcoord.run]\nno_overflow = 1\n",
            "[tool.agcoord.run] no_overflow must be a boolean",
        ),
        (
            "[tool.agcoord.gate.resources]\ncpu = 0\n",
            "[tool.agcoord.gate.resources] cpu must be a positive integer",
        ),
    ],
)
def test_an_invalid_pyproject_policy_is_refused(capsys, tmp_path, pyproject, message):
    checkout = _repository(tmp_path / "checkout", {"pyproject.toml": pyproject})

    refused = _refusal(capsys, ["repo-config", "--checkout", str(checkout)])

    assert refused["code"] == "repo-config-invalid"
    assert message in refused["message"]
    assert str(checkout / "pyproject.toml") in refused["message"]


@pytest.mark.parametrize("shape", ["broken-symlink", "directory", "not-utf-8"])
def test_an_unreadable_policy_is_refused_rather_than_ignored(capsys, tmp_path, shape):
    checkout = _repository(
        tmp_path / "checkout",
        {"pyproject.toml": "[tool.agcoord.gate]\ncommand = 'fallback'\n"},
    )
    path = checkout / "agcoord.toml"
    if shape == "broken-symlink":
        path.symlink_to(checkout / "missing.toml")
    elif shape == "directory":
        path.mkdir()
    else:
        path.write_bytes(b"\xff\xfe")

    refused = _refusal(capsys, ["repo-config", "--checkout", str(checkout)])

    assert refused["code"] == "repo-config-invalid"
    assert str(path) in refused["message"]


def test_a_missing_checkout_is_refused(capsys, tmp_path):
    assert cli.main(["repo-config", "--checkout", str(tmp_path / "absent")]) == 2
    assert "checkout does not exist" in capsys.readouterr().err


def test_this_repository_declares_a_valid_policy(capsys):
    printed = _repo_config(capsys, ROOT)

    assert printed["source"] == str(ROOT / "agcoord.toml")
    assert printed["gate"]["command"]


def _agc(
    state_dir: Path, *argv: str, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "agcoord", "--state-dir", str(state_dir), "--json", *argv],
        cwd=cwd,
        env={**caller_environment(), "PYTHONPATH": str(ROOT / "src")},
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )


@pytest.mark.parametrize(
    ("claims", "code"),
    [
        ({"tmpfs": MIB}, "tmpfs-policy-incomplete"),
        ({"tmpfs_inodes": 32}, "tmpfs-policy-incomplete"),
        ({"tmpfs": MIB, "tmpfs_inodes": 32}, "tmpfs-memory-required"),
        ({"tmpfs": 1, "tmpfs_inodes": 32, "memory": MIB}, "tmpfs-size-impossible"),
        ({"tmpfs": 2 * MIB, "tmpfs_inodes": 32, "memory": MIB}, "tmpfs-memory-impossible"),
    ],
)
@pytest.mark.parametrize("section", ["run", "gate"])
def test_repo_config_refuses_impossible_tmpfs_defaults(tmp_path, capsys, claims, code, section):
    rules = [f"{name} = {{ default = {units} }}" for name, units in claims.items()]
    path = tmp_path / "agcoord.toml"
    path.write_text("\n".join([f"[{section}.resources]", *rules]), encoding="utf-8")
    state = tmp_path / "absent"
    refused = _refusal(capsys, ["--state-dir", str(state), "repo-config", "--checkout", str(tmp_path)])
    assert refused["code"] == "repo-config-invalid"
    assert code in refused["message"]
    assert str(path) in refused["message"]
    if code == "tmpfs-memory-impossible":
        assert f"tmpfs={2 * MIB}" in refused["message"]
        assert f"memory={MIB}" in refused["message"]
    assert not state.exists()


@pytest.mark.parametrize(
    ("verb", "default_name", "explicit_name"),
    [("land", "scratch", "ram"), ("run", "ram", "scratch")],
)
def test_tmpfs_refusal_identifies_the_repository_default(tmp_path, verb, default_name, explicit_name):
    values = {"scratch": 8 * GIB, "ram": GIB, "files": 128}
    section = "run" if verb == "run" else "gate"
    # Both defaults fit together. The explicit override leaves just one of them in effect.
    configured_units = values[default_name]
    policy = (
        f"[{section}.resources]\nfiles = {{ default = 128 }}\n"
        f"{default_name} = {{ default = {configured_units} }}\n"
        f"{explicit_name} = {{ default = {configured_units} }}\n"
    )
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": policy})
    state = tmp_path / "state"
    bindings = {
        name: {"backend": "cgroup-v2", "mode": "required", "kind": kind, "unit": unit}
        for name, kind, unit in (
            ("scratch", "tmpfs", "bytes"), ("ram", "memory", "bytes"), ("files", "inodes", "inodes")
        )
    }
    write_broker_config(state, bindings=bindings)
    running = RunningCoordinator(state, capacities={"jobs": 1, **values})
    try:
        client = running.start()
        verb_args = ["land", "7"] if verb == "land" else ["run"]
        refused = _agc(
            state, *verb_args, "--label", "tmpfs check",
            "--resource", f"{explicit_name}={values[explicit_name]}", "--", "true", cwd=checkout,
        )
        assert refused.returncode == 2, refused.stdout + refused.stderr
        error = json.loads(refused.stderr)
        assert error["code"] == "repo-config-resource-refused"
        message = error["message"]
        assert "tmpfs-memory-impossible" in message
        assert f"{explicit_name}={values[explicit_name]}" in message
        assert f"{explicit_name}={values[explicit_name]} (repository default" not in message
        assert f"{default_name}={values[default_name]} (repository default" in message
        assert str(checkout / "agcoord.toml") in message
        if verb == "run":
            with pytest.raises(CoordinatorError) as direct:
                client.submit(
                    ["true"], checkout=str(checkout), label="direct tmpfs check",
                    resources=values, environment=caller_environment(),
                )
            assert direct.value.code == "tmpfs-memory-impossible"
            assert f"scratch={8 * GIB}" in str(direct.value)
            assert f"ram={GIB}" in str(direct.value)
        assert client.snapshot()["recent"] == []
    finally:
        running.stop()


def test_repo_config_checks_page_rounding_and_defers_caller_supplied_memory(tmp_path, capsys):
    path = tmp_path / "agcoord.toml"
    policy = "[gate.resources]\ntmpfs = 1048577\ntmpfs_inodes = 128\n"
    for memory in ("1048576", "{ required = true }"):
        path.write_text(policy + f"memory = {memory}\n", encoding="utf-8")
        assert _repo_config(capsys, tmp_path)["source"] == str(path)


def test_repo_config_uses_custom_bindings_and_requires_hard_memory(tmp_path, capsys):
    path = tmp_path / "agcoord.toml"
    path.write_text("[gate.resources]\nscratch = 1048576\nfiles = 32\nram = 1048576\n")
    state = tmp_path / "operator"
    write_broker_config(state, bindings={
        "scratch": {"backend": "cgroup-v2", "mode": "required", "kind": "tmpfs", "unit": "bytes"},
        "files": {"backend": "cgroup-v2", "mode": "required", "kind": "inodes", "unit": "inodes"},
        "ram": {"backend": "cgroup-v2", "mode": "best-effort", "kind": "memory", "unit": "bytes"},
    })
    error = _refusal(capsys, ["--state-dir", str(state), "repo-config", "--checkout", str(tmp_path)])
    assert error["code"] == "repo-config-invalid"
    assert "tmpfs-memory-required" in error["message"]
    assert "scratch=1048576" in error["message"] and "ram=1048576" in error["message"]
    assert not (state / "queue.sqlite3").exists()


def test_named_resources_without_cgroup_bindings_remain_admission_only(tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": "[gate.resources]\ntmpfs = 1\n"})
    state = tmp_path / "state"
    write_broker_config(state, capacities={"jobs": 1, "tmpfs": 1})
    assert cli.main(["--state-dir", str(state), "repo-config", "--checkout", str(checkout)]) == 0
    running = RunningCoordinator(state)
    try:
        client = running.start()
        run_id = client.submit(["true"], checkout=str(checkout), label="generic units",
                               resources={"tmpfs": 1}, environment=caller_environment())
        assert client.status(run_id)["resources"] == {"jobs": 1, "tmpfs": 1}
    finally:
        running.stop()


def test_run_with_an_empty_checkout_ignores_the_working_directory_policy(tmp_path):
    checkout = _repository(
        tmp_path / "checkout",
        {"agcoord.toml": '[run.resources]\nmemory = { type = "bytes", default = "8G" }\n'},
    )
    empty_checkout = tmp_path / "empty"
    _git(tmp_path, "init", "-q", "-b", "host-probe", str(empty_checkout))
    running = RunningCoordinator(tmp_path / "state", capacities={"jobs": 2, "cpu": 2})
    state_dir = running.paths.state_dir
    options = ("--label", "host probe", "--resource", "cpu=1", "--", "true")

    try:
        running.start()
        refused = _agc(state_dir, "run", *options, cwd=checkout)
        assert refused.returncode == 2, refused.stdout + refused.stderr
        assert "resource 'memory' has no configured machine capacity" in refused.stderr

        checked = _agc(
            state_dir, "run", "--checkout", str(empty_checkout), *options, cwd=checkout
        )
        assert checked.returncode == 0, checked.stdout + checked.stderr
        receipt = json.loads(checked.stdout)
        assert receipt["status"] == "passed"
        assert receipt["resource_receipt"]["requested"] == {"cpu": 1, "jobs": 1}
    finally:
        running.stop()


def test_the_native_broker_admits_and_runs_the_merged_submission(tmp_path):
    marker = ["sh", "-c", "echo repository-gate-ran"]
    policy = (
        f"[gate]\ncommand = {json.dumps(marker)}\nno_overflow = true\n"
        "[gate.resources]\ncpu = 2\nmemory = '1K'\n"
        "[run]\nno_overflow = true\n"
        "[run.resources]\ncpu = { default = 1, max = 2 }\n"
    )
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": policy,
            # Default overflow selection would refuse this invalid declaration, so an
            # admitted row also proves that no_overflow reached the submission.
            ".agcoord/overflow.json": "not json\n",
        },
    )
    running = RunningCoordinator(
        tmp_path / "state", capacities={"jobs": 2, "cpu": 2, "memory": 4096}
    )
    client = running.start()
    state_dir = running.paths.state_dir
    try:
        refused = _agc(
            state_dir,
            "run",
            "--label",
            "refused claim",
            "--checkout",
            str(checkout),
            "--resource",
            "cpu=3",
            "--",
            "true",
        )
        assert refused.returncode == 2, refused.stdout + refused.stderr
        assert json.loads(refused.stderr)["code"] == "repo-config-resource-refused"
        assert client.snapshot()["recent"] == []

        checked = _agc(
            state_dir,
            "run",
            "--label",
            "default claims",
            "--checkout",
            str(checkout),
            "--",
            "true",
        )
        assert checked.returncode == 0, checked.stdout + checked.stderr
        check = json.loads(checked.stdout)
        assert check["status"] == "passed"
        assert check["resources"] == {"cpu": 1, "jobs": 1}

        gated = _agc(
            state_dir,
            "full",
            "--label",
            "repository gate",
            "--checkout",
            str(checkout),
        )
        assert gated.returncode == 0, gated.stdout + gated.stderr
        full = json.loads(gated.stdout)
        assert full["status"] == "passed"
        assert full["command"] == marker
        assert full["resources"] == {"cpu": 2, "jobs": 1, "memory": KIB}
        assert "repository-gate-ran" in client.log(full["run_id"], offset=0)["text"]
    finally:
        running.stop()


def test_the_policy_error_never_starts_a_broker(tmp_path):
    checkout = _repository(tmp_path / "checkout", {"agcoord.toml": "[gate\n"})
    state_dir = tmp_path / "state"

    refused = _agc(
        state_dir, "run", "--label", "invalid", "--checkout", str(checkout), "--", "true"
    )

    assert refused.returncode == 2, refused.stdout + refused.stderr
    assert json.loads(refused.stderr)["code"] == "repo-config-invalid"
    assert not state_dir.exists()
    with pytest.raises(CoordinatorError):
        cli.run(
            cli.build_parser().parse_args(["repo-config", "--checkout", str(checkout)]),
            out=StringIO(),
        )


@pytest.mark.parametrize("verb", ["full", "land"])
def test_undeclared_gate_warning_once_per_submission(submissions, capsys, tmp_path, verb):
    checkout = _repository(tmp_path / "repo", {})
    for declaration in (None, [], ["HOME"]):
        if declaration is not None:
            (checkout / "agcoord.toml").write_text(
                f"[gate]\nenvironment = {json.dumps(declaration)}\n"
            )
        for _ in range(2):
            _submit(submissions, verb, checkout, "--", "true")
            lines = capsys.readouterr().err.splitlines()
            if declaration is None:
                assert len(lines) == 1
                assert "whole submitter environment" in lines[0]
                assert "different shells or worktrees do not batch" in lines[0]
                assert "coordinator" in lines[0] and "#making-lands-batch" in lines[0]
            else:
                assert not lines
    _submit(submissions, "run", checkout, "--", "true")
    assert not capsys.readouterr().err


@pytest.mark.parametrize(
    ("configured", "options", "expected"),
    [
        ("true", (), True),
        ("true", ("--no-local-image",), False),
        ("true", ("--local-image",), True),
        ("false", (), False),
        ("false", ("--local-image",), True),
        ("false", ("--no-local-image",), False),
    ],
)
@pytest.mark.parametrize("verb", ["run", "full", "land"])
def test_local_image_repo_default_and_cli_overrides(
    submissions, tmp_path, verb, configured, options, expected
):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": (
                f"[gate]\nlocal_image = {configured}\n"
                f"[run]\nlocal_image = {configured}\n"
            )
        },
    )

    entry = _submit(submissions, verb, checkout, *options, "--", "true")

    assert entry["local_image"] is expected
    # no_overflow stays independent of local_image.
    assert entry["overflow"] is None


def test_local_image_and_run_environment_in_agcoord_toml_and_pyproject(
    submissions, capsys, tmp_path
):
    checkout = _repository(
        tmp_path / "checkout",
        {
            "agcoord.toml": (
                "[gate]\ncommand = 'pytest -q'\nlocal_image = true\n"
                'environment = ["CI", "HOME", "PATH"]\n'
                "[run]\nlocal_image = true\n"
                'environment = ["CI", "MODE"]\n'
            )
        },
    )

    printed = _repo_config(capsys, checkout)
    assert printed["gate"]["local_image"] is True
    assert printed["gate"]["environment"] == ["CI", "HOME", "PATH"]
    assert printed["run"]["local_image"] is True
    assert printed["run"]["environment"] == ["CI", "MODE"]

    # Human output also displays the new keys cleanly.
    assert cli.main(["repo-config", "--checkout", str(checkout)]) == 0
    human = capsys.readouterr().out
    assert '"local_image": true' in human
    assert '"environment": [' in human

    # Run passes [run] environment only when local_image is active.
    run_entry = _submit(submissions, "run", checkout, "--", "true")
    assert run_entry["local_image"] is True
    assert list(run_entry["local_image_environment"]) == ["CI", "MODE"]
    assert "gate_environment" not in run_entry

    native_run = _submit(submissions, "run", checkout, "--no-local-image", "--", "true")
    assert native_run["local_image"] is False
    assert "local_image_environment" not in native_run

    # Selecting only an overflow runtime disables the repo-default local_image cleanly.
    overflow_run = _submit(
        submissions, "run", checkout, "--runtime", "pool-a", "--", "true"
    )
    assert overflow_run["local_image"] is False
    assert overflow_run["runtimes"] == ["pool-a"]

    # [tool.agcoord] in pyproject.toml supports the same keys.
    py_checkout = _repository(
        tmp_path / "pyproject-repo",
        {
            "pyproject.toml": (
                "[tool.agcoord.gate]\nlocal_image = true\n"
                "[tool.agcoord.run]\nlocal_image = false\n"
                'environment = ["CI"]\n'
            )
        },
    )
    py_printed = _repo_config(capsys, py_checkout)
    assert py_printed["gate"]["local_image"] is True
    assert py_printed["run"]["local_image"] is False
    assert py_printed["run"]["environment"] == ["CI"]


@pytest.mark.parametrize(
    ("toml_text", "detail"),
    [
        ('[gate]\nlocal_image = "yes"\n', "local_image must be a boolean"),
        ('[run]\nlocal_image = 1\n', "local_image must be a boolean"),
        ('[run]\nenvironment = "CI"\n', "[run] environment must be a list"),
        ('[run]\nenvironment = ["CI", "CI"]\n', "names 'CI' twice"),
        ('[run]\nenvironment = ["AGCOORD_RUN_ID"]\n', "set by AGCoord"),
        ('[run]\nenvironment = ["TMPDIR"]\n', "set by AGCoord"),
    ],
)
def test_invalid_local_image_and_run_environment_in_repo_config_are_refused(
    capsys, tmp_path, toml_text, detail
):
    checkout = _repository(tmp_path / "bad", {"agcoord.toml": toml_text})
    refused = _refusal(capsys, ["repo-config", "--checkout", str(checkout)])
    assert refused["code"] == "repo-config-invalid"
    assert detail in refused["message"]


@pytest.mark.parametrize("verb", ["full", "land"])
def test_local_image_gate_omits_whole_shell_environment_warning(
    submissions, capsys, tmp_path, verb
):
    checkout = _repository(
        tmp_path / "repo",
        {"agcoord.toml": "[gate]\ncommand = 'true'\nlocal_image = true\n"},
    )
    _submit(submissions, verb, checkout)
    assert not capsys.readouterr().err

    # Opting out with --no-local-image restores the native undeclared-environment warning.
    _submit(submissions, verb, checkout, "--no-local-image")
    assert "whole submitter environment" in capsys.readouterr().err
