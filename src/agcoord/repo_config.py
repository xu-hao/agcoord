"""The tracked file that holds one repository's gate and resource defaults.

``<repo_root>/agcoord.toml``, or ``[tool.agcoord]`` in ``<repo_root>/pyproject.toml`` when
that file is absent, lets a repository state its gate command and resource claims once instead
of repeating them on every ``agc run``, ``agc full``, and ``agc land``.

The policy is applied entirely by the submitting client, before submission: what reaches the
broker is an ordinary command, claim mapping, placement selection, and the names of a declared
gate environment, so the client/broker protocol knows nothing about this file.  Anything the
file cannot say unambiguously is a refusal rather than an ignored setting.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import os
from pathlib import Path
import re
import shlex
import subprocess
import tomllib
from typing import Any, Mapping

from .config import LONGEST_RUNTIME, valid_max_runtime
from .queue import (
    CoordinatorError,
    TmpfsClaimError,
    parse_name_selectors,
    validate_gate_environment,
    validate_tmpfs_claims,
)


REPO_CONFIG_FILENAME = "agcoord.toml"
PYPROJECT_FILENAME = "pyproject.toml"
#: A file that exists but cannot be used.
INVALID_CODE = "repo-config-invalid"
#: A submission whose merged claims break the file's resource rules.
REFUSED_CODE = "repo-config-resource-refused"

RESOURCE_TYPES = ("int", "bytes")
_MAX_UNITS = 2**63 - 1
_BYTE_COUNT = re.compile(r"([0-9]{1,19})([KMGT]?)")
_BYTE_SCALE = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4}
_SECTIONS = ("gate", "run")
_GATE_KEYS = frozenset(
    {
        "command",
        "docs_command",
        "environment",
        "host_preflight_command",
        "local_image",
        "max_runtime",
        "no_overflow",
        "require_capabilities",
        "resources",
    }
)
_RUN_KEYS = frozenset(
    {
        "environment",
        "local_image",
        "max_runtime",
        "no_overflow",
        "require_capabilities",
        "allow_undeclared_resources",
        "resources",
    }
)
_RULE_KEYS = ("type", "required", "default", "min", "max", "requires")
_NOT_IN_A_WORKTREE = ("not a git repository", "must be run in a work tree")


@dataclass(frozen=True)
class ResourceRule:
    """One declared resource, with every byte string already converted to units."""

    type: str = "int"
    required: bool = False
    default: int | None = None
    min: int | None = None
    max: int | None = None
    requires: tuple[str, ...] = ()


@dataclass(frozen=True)
class GateConfig:
    """What ``agc full`` and ``agc land`` take from the repository."""

    command: tuple[str, ...] | None = None
    docs_command: tuple[str, ...] | None = None
    host_preflight_command: tuple[str, ...] | None = None
    #: The only submitter variables a gate receives, sorted; ``None`` when undeclared.
    environment: tuple[str, ...] | None = None
    local_image: bool | None = None
    #: How long a job may run on this machine, in seconds; ``None`` keeps the host's default.
    max_runtime: int | None = None
    no_overflow: bool | None = None
    require_capabilities: tuple[str, ...] = ()
    resources: Mapping[str, ResourceRule] = field(default_factory=dict)


@dataclass(frozen=True)
class RunConfig:
    """What ``agc run`` takes from the repository."""

    #: The only submitter variables an image check receives, sorted; ``None`` when undeclared.
    environment: tuple[str, ...] | None = None
    local_image: bool | None = None
    #: How long a job may run on this machine, in seconds; ``None`` keeps the host's default.
    max_runtime: int | None = None
    no_overflow: bool | None = None
    require_capabilities: tuple[str, ...] = ()
    allow_undeclared_resources: bool = True
    resources: Mapping[str, ResourceRule] = field(default_factory=dict)


@dataclass(frozen=True)
class RepoConfig:
    """One repository's normalized policy; ``source`` is ``None`` when it declares none."""

    root: Path
    source: Path | None = None
    gate: GateConfig = field(default_factory=GateConfig)
    run: RunConfig = field(default_factory=RunConfig)

    def as_dict(self) -> dict[str, Any]:
        """Return the JSON shape that ``agc repo-config --json`` prints."""
        return {
            "root": str(self.root),
            "source": None if self.source is None else str(self.source),
            "gate": _section_dict(self.gate),
            "run": _section_dict(self.run),
        }

    def resolve_claims(self, command: str, claims: Mapping[str, int]) -> dict[str, int]:
        """Merge declared defaults under ``claims`` and enforce the section's rules.

        ``command`` is ``run``, ``full``, or ``land``.  An explicit claim always replaces a
        default and is checked against the same rule.  A default whose rule has no
        ``requires`` always applies.  A default whose rule has ``requires`` applies only when
        each of those resources is claimed, either explicitly or by another applying default;
        a ``required`` rule's default always applies, so that a missing dependency is
        reported as such.
        """
        name = "run" if command == "run" else "gate"
        section = self.run if name == "run" else self.gate
        rules = section.resources
        defaults = _applying_defaults(rules, claims)
        selected = {**defaults, **claims}

        def refuse(problem: str) -> CoordinatorError:
            return CoordinatorError(
                f"agc {command}: {problem} ([{name}] rules in {self.source})",
                code=REFUSED_CODE,
            )

        if name == "run" and not self.run.allow_undeclared_resources:
            undeclared = sorted(set(selected) - set(rules))
            if undeclared:
                raise refuse(
                    f"resource {undeclared[0]!r} is not declared and "
                    "allow_undeclared_resources is false"
                )
        for resource, rule in sorted(rules.items()):
            if resource not in selected:
                if rule.required:
                    raise refuse(
                        f"resource {resource!r} is required; pass --resource {resource}=UNITS"
                    )
                continue
            units = selected[resource]
            if rule.min is not None and units < rule.min:
                raise refuse(
                    f"resource {resource!r} claims {units}, below its minimum {rule.min}"
                )
            if rule.max is not None and units > rule.max:
                raise refuse(
                    f"resource {resource!r} claims {units}, above its maximum {rule.max}"
                )
            for needed in rule.requires:
                if needed not in selected:
                    raise refuse(
                        f"resource {resource!r} requires {needed!r}; "
                        f"pass --resource {needed}=UNITS"
                    )
        return dict(sorted(selected.items()))

    def validate_tmpfs_defaults(
        self, bindings: Mapping[str, Mapping[str, object]] | None = None,
    ) -> None:
        if self.source is None:
            return
        for section, rules in (("gate", self.gate.resources), ("run", self.run.resources)):
            # A required resource without a default must come from the caller. Its name
            # participates in dependencies, but its eventual units cannot be checked here.
            pending = {
                name: None for name, rule in rules.items() if rule.required and rule.default is None
            }
            selected = {**_applying_defaults(rules, pending), **pending}
            try:
                validate_tmpfs_claims(selected, bindings)
            except TmpfsClaimError as exc:
                raise _invalid(self.source, f"[{section}.resources] {exc.code}: {exc}") from exc


def _applying_defaults(
    rules: Mapping[str, ResourceRule], claims: Mapping[str, int | None],
) -> dict[str, int]:
    defaults = {
        resource: rule.default
        for resource, rule in rules.items()
        if rule.default is not None and resource not in claims
    }
    # Withdraw conditional defaults that miss a dependency until nothing changes.
    # Starting from every default keeps defaults that require each other together.
    while True:
        unmet = [
            resource
            for resource in defaults
            if not rules[resource].required
            and any(
                needed not in claims and needed not in defaults
                for needed in rules[resource].requires
            )
        ]
        if not unmet:
            break
        for resource in unmet:
            del defaults[resource]
    return defaults


def _section_dict(section: GateConfig | RunConfig) -> dict[str, Any]:
    selected: dict[str, Any] = {}
    for key, value in vars(section).items():
        if key == "resources":
            selected[key] = {
                name: {**asdict(rule), "requires": list(rule.requires)}
                for name, rule in sorted(value.items())
            }
        else:
            selected[key] = list(value) if isinstance(value, tuple) else value
    return selected


def repository_config_root(checkout: str | os.PathLike[str]) -> Path:
    """Return the Git worktree top that holds ``checkout``, or ``checkout`` outside one."""
    selected = Path(checkout).expanduser().resolve()
    if not selected.is_dir():
        raise CoordinatorError(f"checkout does not exist: {selected}")
    try:
        completed = subprocess.run(
            ["git", "-C", str(selected), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            # The refusals recognized below must not be translated.
            env={**os.environ, "LC_ALL": "C"},
        )
    except FileNotFoundError:
        return selected
    except OSError as exc:
        raise CoordinatorError(f"cannot run Git for {selected}: {exc}") from exc
    value = completed.stdout.removesuffix("\n")
    if completed.returncode == 0 and value:
        return Path(value).resolve()
    detail = completed.stderr.strip() or "Git returned no value"
    if any(reason in detail.lower() for reason in _NOT_IN_A_WORKTREE):
        return selected
    # Any other failure could hide the real root, and with it the repository's rules.
    raise CoordinatorError(f"cannot inspect Git checkout {selected}: {detail}")


def load_repo_config(checkout: str | os.PathLike[str]) -> RepoConfig:
    """Load and strictly validate the policy that governs one checkout."""
    root = repository_config_root(checkout)
    path = root / REPO_CONFIG_FILENAME
    # A broken symlink is a declared file that cannot be read, not an absent one.
    if os.path.lexists(path):
        return _parse(root, path, _read_toml(path), prefix="")
    path = root / PYPROJECT_FILENAME
    if os.path.lexists(path):
        tool = _read_toml(path).get("tool")
        if isinstance(tool, dict) and "agcoord" in tool:
            return _parse(root, path, tool["agcoord"], prefix="tool.agcoord")
    return RepoConfig(root=root)


def _read_toml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise _invalid(path, "is not a readable regular file")
    try:
        return tomllib.loads(path.read_bytes().decode("utf-8"))
    except OSError as exc:
        raise _invalid(path, f"cannot be read: {exc}") from exc
    except ValueError as exc:
        raise _invalid(path, f"is not valid TOML: {exc}") from exc


def _invalid(path: Path, problem: str) -> CoordinatorError:
    return CoordinatorError(f"repository configuration {path} {problem}", code=INVALID_CODE)


def _table(
    path: Path,
    value: object,
    subject: str,
    allowed: frozenset[str] | tuple[str, ...] | None = None,
) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _invalid(path, f"{subject} must be a table")
    if allowed is not None:
        unknown = sorted(set(value) - set(allowed))
        if unknown:
            raise _invalid(path, f"{subject} has unknown keys: {', '.join(unknown)}")
    return value


def _parse(root: Path, path: Path, document: object, *, prefix: str) -> RepoConfig:
    def dotted(name: str) -> str:
        return f"{prefix}.{name}" if prefix else name

    top = _table(
        path,
        document,
        f"[{prefix}]" if prefix else "top level",
        frozenset(_SECTIONS),
    )
    gate = _table(path, top.get("gate", {}), f"[{dotted('gate')}]", _GATE_KEYS)
    run = _table(path, top.get("run", {}), f"[{dotted('run')}]", _RUN_KEYS)
    allow_undeclared = _boolean(
        path, run, "allow_undeclared_resources", f"[{dotted('run')}]"
    )
    run_config = RunConfig(
        environment=_gate_environment(path, run, dotted("run")),
        local_image=_boolean(path, run, "local_image", f"[{dotted('run')}]"),
        max_runtime=_max_runtime(path, run, dotted("run")),
        no_overflow=_boolean(path, run, "no_overflow", f"[{dotted('run')}]"),
        require_capabilities=_capabilities(path, run, dotted("run")),
        allow_undeclared_resources=True if allow_undeclared is None else allow_undeclared,
        resources=_resources(path, run, dotted("run"), scalars=False),
    )
    if not run_config.allow_undeclared_resources:
        for name, rule in run_config.resources.items():
            for needed in rule.requires:
                if needed not in run_config.resources:
                    raise _invalid(
                        path,
                        f"[{dotted('run')}.resources] {name!r} requires {needed!r}, which "
                        "is not declared while allow_undeclared_resources is false",
                    )
    return RepoConfig(
        root=root,
        source=path,
        gate=GateConfig(
            command=_command(path, gate, "command", dotted("gate")),
            docs_command=_command(path, gate, "docs_command", dotted("gate")),
            host_preflight_command=_command(
                path, gate, "host_preflight_command", dotted("gate")
            ),
            environment=_gate_environment(path, gate, dotted("gate")),
            local_image=_boolean(path, gate, "local_image", f"[{dotted('gate')}]"),
            max_runtime=_max_runtime(path, gate, dotted("gate")),
            no_overflow=_boolean(path, gate, "no_overflow", f"[{dotted('gate')}]"),
            require_capabilities=_capabilities(path, gate, dotted("gate")),
            resources=_resources(path, gate, dotted("gate"), scalars=True),
        ),
        run=run_config,
    )


def _boolean(path: Path, table: Mapping[str, Any], key: str, where: str) -> bool | None:
    if key not in table:
        return None
    value = table[key]
    if not isinstance(value, bool):
        raise _invalid(path, f"{where} {key} must be a boolean")
    return value


def _max_runtime(path: Path, table: Mapping[str, Any], section: str) -> int | None:
    value = table.get("max_runtime")
    if value is not None and not valid_max_runtime(value):
        raise _invalid(
            path, f"[{section}] max_runtime must be whole seconds from 1 to {LONGEST_RUNTIME}"
        )
    return value


def _command(
    path: Path,
    table: Mapping[str, Any],
    key: str,
    section: str,
) -> tuple[str, ...] | None:
    if key not in table:
        return None
    value = table[key]
    if isinstance(value, str):
        try:
            words: object = shlex.split(value)
        except ValueError as exc:
            raise _invalid(path, f"[{section}] {key} cannot be split: {exc}") from exc
    else:
        words = value
    if (
        not isinstance(words, list)
        or not words
        or not all(isinstance(word, str) and "\0" not in word for word in words)
        or not words[0]
    ):
        raise _invalid(
            path,
            f"[{section}] {key} must be a non-empty string or list of NUL-free strings "
            "that names an executable",
        )
    return tuple(words)


def _gate_environment(
    path: Path, table: Mapping[str, Any], section: str,
) -> tuple[str, ...] | None:
    if "environment" not in table:
        return None
    value = table["environment"]
    if not isinstance(value, list):
        raise _invalid(path, f"[{section}] environment must be a list of variable names")
    try:
        return validate_gate_environment(value)
    except CoordinatorError as exc:
        detail = str(exc).removeprefix("gate environment: ")
        raise _invalid(path, f"[{section}] environment: {detail}") from exc


def _capabilities(path: Path, table: Mapping[str, Any], section: str) -> tuple[str, ...]:
    value = table.get("require_capabilities", [])
    if not isinstance(value, list):
        raise _invalid(path, f"[{section}] require_capabilities must be a list of names")
    try:
        return parse_name_selectors(value, subject="capability")
    except CoordinatorError as exc:
        raise _invalid(path, f"[{section}] require_capabilities: {exc}") from exc


def _name(path: Path, value: object, subject: str) -> str:
    """Hold a resource name to the same grammar as a ``--resource`` claim."""
    try:
        return parse_name_selectors([value], subject="resource name")[0]
    except CoordinatorError as exc:
        raise _invalid(path, f"{subject}: {exc}") from exc


def _resources(
    path: Path,
    table: Mapping[str, Any],
    section: str,
    *,
    scalars: bool,
) -> dict[str, ResourceRule]:
    subject = f"[{section}.resources]"
    declared = _table(path, table.get("resources", {}), subject)
    rules: dict[str, ResourceRule] = {}
    for name, value in declared.items():
        _name(path, name, subject)
        where = f"[{section}.resources] {name}"
        if isinstance(value, dict):
            rules[name] = _rule(path, name, value, where)
        elif scalars:
            kind = "bytes" if isinstance(value, str) else "int"
            rules[name] = ResourceRule(type=kind, default=_units(path, value, kind, where))
        else:
            raise _invalid(
                path,
                f"{where} must be a rule table such as {{ default = 1 }}",
            )
    return rules


def _rule(path: Path, name: str, value: object, where: str) -> ResourceRule:
    table = _table(path, value, where, _RULE_KEYS)
    bounds = [table[key] for key in ("default", "min", "max") if key in table]
    # Without a type, a byte string anywhere in the rule makes it a byte rule.
    kind = table.get(
        "type",
        "bytes" if any(isinstance(item, str) for item in bounds) else "int",
    )
    if kind not in RESOURCE_TYPES:
        raise _invalid(path, f'{where} type must be "int" or "bytes"')
    required = _boolean(path, table, "required", where) or False
    units = {
        key: _units(path, table[key], kind, f"{where} {key}") if key in table else None
        for key in ("default", "min", "max")
    }
    default, minimum, maximum = units["default"], units["min"], units["max"]
    if minimum is not None and maximum is not None and minimum > maximum:
        raise _invalid(path, f"{where} min {minimum} is above max {maximum}")
    if default is not None:
        if minimum is not None and default < minimum:
            raise _invalid(path, f"{where} default {default} is below min {minimum}")
        if maximum is not None and default > maximum:
            raise _invalid(path, f"{where} default {default} is above max {maximum}")
    requires = table.get("requires", [])
    if not isinstance(requires, list):
        raise _invalid(path, f"{where} requires must be a list of resource names")
    for needed in requires:
        _name(path, needed, f"{where} requires")
    if name in requires:
        raise _invalid(path, f"{where} requires itself")
    return ResourceRule(
        type=kind,
        required=required,
        default=default,
        min=minimum,
        max=maximum,
        requires=tuple(dict.fromkeys(requires)),
    )


def _units(path: Path, value: object, kind: str, where: str) -> int:
    selected: int | None = None
    if isinstance(value, int) and not isinstance(value, bool):
        selected = value
    elif kind == "bytes" and isinstance(value, str):
        match = _BYTE_COUNT.fullmatch(value)
        if match is not None:
            selected = int(match.group(1)) * _BYTE_SCALE[match.group(2)]
    if selected is None or not 0 < selected <= _MAX_UNITS:
        expected = (
            'a positive integer or a "<N>[K|M|G|T]" byte string'
            if kind == "bytes"
            else "a positive integer"
        )
        raise _invalid(path, f"{where} must be {expected}, not {value!r}")
    return selected
