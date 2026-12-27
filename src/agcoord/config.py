"""The one JSON file that configures a state directory's broker.

Capacity, resource bindings, host-backed enforcement, and database lock waiting are operator
contracts for one state directory, so they live beside that directory's spool rather than in
ambient process environment.  This module owns only file location, JSON shape, and section
types; capacity semantics stay in :mod:`agcoord.queue`, binding semantics in
:mod:`agcoord.resources`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import json
import math
import os
import re
from typing import Any, Mapping


CONFIG_FILENAME = "config.json"
MAX_DATABASE_TIMEOUT = 2_147_483.647
DEFAULT_LAND_MAX_BATCH_SIZE = 8
MAX_LAND_MAX_BATCH_SIZE = (1 << 63) - 1
DEFAULT_NATIVE_BROKER_PATH = "/usr/libexec/agcoord/agcoord-broker"
#: The longest runtime limit a submission or a configuration may name, in seconds.
LONGEST_RUNTIME = 2_147_483_647
_CAPABILITY_NAME = re.compile(r"^[a-z][a-z0-9_.:-]{0,63}$")
_CONFIG_KEYS = frozenset(
    {
        "capacities",
        "capabilities",
        "bindings",
        "cgroup_root",
        "cgroup_io",
        "database_timeout",
        "land_gate_reuse_max_age",
        "land_max_batch_size",
        "stop_grace",
        "preempt_after",
        "reserve_after",
        "max_runtime",
        "native_broker",
        "overflow_pools",
    }
)


class BrokerConfigError(RuntimeError):
    """A missing, unreadable, or malformed broker configuration file."""


@dataclass(frozen=True)
class NativeBrokerConfig:
    """The one explicitly selected native executable and its trust policy."""

    path: str
    allow_development: bool
    managed_service: bool = False


@dataclass(frozen=True)
class BrokerConfig:
    """One state directory's normalized configuration sections."""

    capacities: Mapping[str, Any] | None
    bindings: Mapping[str, Any] | None
    cgroup_root: str | None
    cgroup_io: Mapping[str, Any] | None
    database_timeout: float | None
    land_gate_reuse_max_age: float | None
    stop_grace: float | None
    native_broker: NativeBrokerConfig
    overflow_pools: tuple[Mapping[str, Any], ...] = ()
    capabilities: tuple[str, ...] = ()
    land_max_batch_size: int | None = DEFAULT_LAND_MAX_BATCH_SIZE
    preempt_after: float | None = None
    reserve_after: float | None = None
    #: The host's default runtime limits in seconds, by `agcoord.toml` section.
    max_runtime: Mapping[str, int] = field(default_factory=dict)


def config_path(state_dir: str | os.PathLike[str]) -> Path:
    """Return the single configuration file that belongs to one state directory."""
    return Path(state_dir) / CONFIG_FILENAME


def load_broker_config(state_dir: str | os.PathLike[str]) -> BrokerConfig:
    """Read one state directory's configuration, or the empty default when absent."""
    path = config_path(state_dir)
    try:
        raw_text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return BrokerConfig(
            capacities=None,
            bindings=None,
            cgroup_root=None,
            cgroup_io=None,
            database_timeout=None,
            land_gate_reuse_max_age=None,
            stop_grace=None,
            native_broker=NativeBrokerConfig(
                path=DEFAULT_NATIVE_BROKER_PATH,
                allow_development=False,
                managed_service=False,
            ),
        )
    except OSError as exc:
        raise BrokerConfigError(f"cannot read broker configuration {path}: {exc}") from exc
    return parse_broker_config(raw_text, source=path)


def parse_broker_config(
    raw_text: str,
    *,
    source: str | os.PathLike[str] = CONFIG_FILENAME,
) -> BrokerConfig:
    """Normalize one configuration document and its strict host-path shape."""
    try:
        document = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise BrokerConfigError(f"broker configuration {source} is not valid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise BrokerConfigError(f"broker configuration {source} must be one JSON object")
    unknown = sorted(set(document) - _CONFIG_KEYS)
    if unknown:
        raise BrokerConfigError(
            f"broker configuration {source} has unknown keys: {', '.join(unknown)}"
        )
    capacities = _section(document, "capacities", source=source)
    capabilities = _capabilities_list(
        document.get("capabilities"),
        source=source,
        subject="capabilities",
    )
    bindings = _section(document, "bindings", source=source)
    cgroup_io = _cgroup_io_section(document, source=source)
    database_timeout = _database_timeout(document, source=source)
    land_gate_reuse_max_age = _land_gate_reuse_max_age(document, source=source)
    land_max_batch_size = _land_max_batch_size(document, source=source)
    stop_grace = _stop_grace(document, source=source)
    preempt_after = _preempt_after(document, source=source)
    reserve_after = _nonnegative_seconds(document, "reserve_after", source=source)
    max_runtime = _max_runtime(document, source=source)
    native_broker = _native_broker_section(document, source=source)
    overflow_pools = _overflow_pools_section(document, source=source)
    cgroup_root = document.get("cgroup_root")
    if cgroup_root is not None and (
        not isinstance(cgroup_root, str) or not cgroup_root.strip()
    ):
        raise BrokerConfigError(
            f"broker configuration {source} cgroup_root must be a non-empty string"
        )
    return BrokerConfig(
        capacities=capacities,
        bindings=bindings,
        cgroup_root=cgroup_root,
        cgroup_io=cgroup_io,
        database_timeout=database_timeout,
        land_gate_reuse_max_age=land_gate_reuse_max_age,
        stop_grace=stop_grace,
        native_broker=native_broker,
        overflow_pools=overflow_pools,
        capabilities=capabilities,
        land_max_batch_size=land_max_batch_size,
        preempt_after=preempt_after,
        reserve_after=reserve_after,
        max_runtime=max_runtime,
    )


def _capabilities_list(
    value: Any,
    *,
    source: str | os.PathLike[str],
    subject: str,
) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise BrokerConfigError(
            f"broker configuration {source} {subject} must be a list of unique capability names"
        )
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or _CAPABILITY_NAME.fullmatch(item) is None:
            raise BrokerConfigError(
                f"broker configuration {source} {subject} entry {item!r} is not a valid capability name"
            )
        if item in seen:
            raise BrokerConfigError(
                f"broker configuration {source} {subject} declares {item!r} more than once"
            )
        seen.add(item)
    return tuple(sorted(seen))


def _positive_pool_int(
    value: Any,
    *,
    source: str | os.PathLike[str],
    subject: str,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_LAND_MAX_BATCH_SIZE:
        raise BrokerConfigError(
            f"broker configuration {source} {subject} must be a positive 64-bit integer"
        )
    return value


def _validate_pool_shapes(
    pool: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> None:
    shapes = pool.get("shapes")
    if shapes is None:
        return
    pool_name = pool.get("name", "<unnamed>")
    max_claim = pool.get("max_claim")
    if isinstance(max_claim, Mapping) and len(max_claim) > 0:
        raise BrokerConfigError(
            f"broker configuration {source} overflow pool {pool_name!r} cannot combine max_claim with shapes"
        )
    if not isinstance(shapes, list) or not shapes:
        raise BrokerConfigError(
            f"broker configuration {source} overflow pool {pool_name!r} shapes must be a non-empty list"
        )
    capacities = pool.get("capacities")
    if not isinstance(capacities, Mapping) or not capacities:
        raise BrokerConfigError(
            f"broker configuration {source} overflow pool {pool_name!r} requires a non-empty capacities object"
        )
    for bucket, units in capacities.items():
        if not isinstance(bucket, str) or _CAPABILITY_NAME.fullmatch(bucket) is None:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} capacity bucket {bucket!r} is invalid"
            )
        _positive_pool_int(
            units,
            source=source,
            subject=f"overflow pool {pool_name!r} capacity {bucket!r}",
        )
    seen_names: set[str] = set()
    allowed_shape_keys = {"name", "supply", "consume", "cost", "capabilities"}
    for shape in shapes:
        if not isinstance(shape, Mapping):
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape entry must be an object"
            )
        unknown = sorted(set(shape) - allowed_shape_keys)
        if unknown:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape has unknown keys: "
                + ", ".join(unknown)
            )
        name = shape.get("name")
        if not isinstance(name, str) or _CAPABILITY_NAME.fullmatch(name) is None:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape name {name!r} is invalid"
            )
        if name in seen_names:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} is configured twice"
            )
        seen_names.add(name)
        supply = shape.get("supply")
        if not isinstance(supply, Mapping) or not supply:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} requires a non-empty supply object"
            )
        for resource, units in supply.items():
            if not isinstance(resource, str) or _CAPABILITY_NAME.fullmatch(resource) is None:
                raise BrokerConfigError(
                    f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} supply {resource!r} is invalid"
                )
            _positive_pool_int(
                units,
                source=source,
                subject=f"overflow pool {pool_name!r} shape {name!r} supply {resource!r}",
            )
        consume = shape.get("consume")
        if consume == "pass-through":
            for resource in supply:
                if resource not in capacities:
                    raise BrokerConfigError(
                        f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} "
                        f"pass-through supply {resource!r} references unknown capacity bucket"
                    )
        elif isinstance(consume, Mapping) and consume:
            for bucket, units in consume.items():
                if not isinstance(bucket, str) or _CAPABILITY_NAME.fullmatch(bucket) is None:
                    raise BrokerConfigError(
                        f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} consume bucket {bucket!r} is invalid"
                    )
                if bucket not in capacities:
                    raise BrokerConfigError(
                        f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} "
                        f"consume references unknown capacity bucket {bucket!r}"
                    )
                _positive_pool_int(
                    units,
                    source=source,
                    subject=f"overflow pool {pool_name!r} shape {name!r} consume {bucket!r}",
                )
        else:
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} "
                f"consume must be a non-empty bucket object or 'pass-through'"
            )
        cost = shape.get("cost")
        if (
            isinstance(cost, bool)
            or not isinstance(cost, (int, float))
            or not math.isfinite(float(cost))
            or float(cost) < 0.0
        ):
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool {pool_name!r} shape {name!r} "
                f"cost must be a finite non-negative number"
            )
        _capabilities_list(
            shape.get("capabilities"),
            source=source,
            subject=f"overflow pool {pool_name!r} shape {name!r} capabilities",
        )


def _overflow_pools_section(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> tuple[Mapping[str, Any], ...]:
    """Return the ordered overflow pools; the broker owns their detailed validation."""
    pools = document.get("overflow_pools")
    if pools is None:
        return ()
    if not isinstance(pools, list) or not all(isinstance(pool, dict) for pool in pools):
        raise BrokerConfigError(
            f"broker configuration {source} overflow_pools must be a list of objects"
        )
    for pool in pools:
        if pool.get("name") == "local":
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool name 'local' is reserved for the host runtime"
            )
        if not isinstance(pool.get("privileged", False), bool):
            raise BrokerConfigError(
                f"broker configuration {source} overflow pool 'privileged' must be boolean"
            )
        _capabilities_list(
            pool.get("capabilities"),
            source=source,
            subject="overflow pool capabilities",
        )
        _validate_pool_shapes(pool, source=source)
    return tuple(pools)


def _native_broker_section(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> NativeBrokerConfig:
    value = document.get("native_broker")
    if value is None:
        return NativeBrokerConfig(
            path=DEFAULT_NATIVE_BROKER_PATH,
            allow_development=False,
            managed_service=False,
        )
    if not isinstance(value, dict):
        raise BrokerConfigError(
            f"broker configuration {source} section 'native_broker' must be a JSON object"
        )
    unknown = sorted(set(value) - {"path", "allow_development", "managed_service"})
    if unknown:
        raise BrokerConfigError(
            f"broker configuration {source} native_broker has unknown keys: "
            + ", ".join(unknown)
        )
    path = value.get("path")
    if (
        not isinstance(path, str)
        or not path
        or "\0" in path
        or not Path(path).is_absolute()
    ):
        raise BrokerConfigError(
            f"broker configuration {source} native_broker path must be an absolute string"
        )
    allow_development = value.get("allow_development", False)
    if not isinstance(allow_development, bool):
        raise BrokerConfigError(
            f"broker configuration {source} native_broker allow_development must be boolean"
        )
    managed_service = value.get("managed_service", False)
    if not isinstance(managed_service, bool):
        raise BrokerConfigError(
            f"broker configuration {source} native_broker managed_service must be boolean"
        )
    return NativeBrokerConfig(
        path=path,
        allow_development=allow_development,
        managed_service=managed_service,
    )


def _section(
    document: Mapping[str, Any],
    key: str,
    *,
    source: str | os.PathLike[str],
) -> Mapping[str, Any] | None:
    value = document.get(key)
    if value is None:
        return None
    if not isinstance(value, dict):
        raise BrokerConfigError(
            f"broker configuration {source} section {key!r} must be a JSON object"
        )
    return value


def _cgroup_io_section(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> Mapping[str, Any] | None:
    value = document.get("cgroup_io")
    if value is None:
        return None
    if not isinstance(value, dict) or set(value) != {"paths"}:
        raise BrokerConfigError(
            f"broker configuration {source} cgroup_io must contain exactly paths"
        )
    paths = value["paths"]
    if not isinstance(paths, list) or not paths:
        raise BrokerConfigError(
            f"broker configuration {source} cgroup_io paths must be a non-empty list"
        )
    selected: list[str] = []
    identities: set[Path] = set()
    for raw_path in paths:
        if (
            not isinstance(raw_path, str)
            or not raw_path
            or "\0" in raw_path
            or not Path(raw_path).is_absolute()
        ):
            raise BrokerConfigError(
                f"broker configuration {source} cgroup_io paths must be absolute strings"
            )
        identity = Path(raw_path)
        if identity in identities:
            raise BrokerConfigError(
                f"broker configuration {source} cgroup_io paths must be unique"
            )
        identities.add(identity)
        selected.append(raw_path)
    return {"paths": selected}


def _land_gate_reuse_max_age(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> float | None:
    """How long a passed full receipt may stand in for a land gate; zero disables reuse."""
    return _nonnegative_seconds(document, "land_gate_reuse_max_age", source=source)


def _land_max_batch_size(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> int | None:
    """Maximum power-of-two size ceiling for batched lands; 1 disables batching, None is unbounded."""
    if "land_max_batch_size" not in document:
        return DEFAULT_LAND_MAX_BATCH_SIZE
    value = document["land_max_batch_size"]
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= MAX_LAND_MAX_BATCH_SIZE
    ):
        raise BrokerConfigError(
            f"broker configuration {source} land_max_batch_size must be a positive "
            f"signed 64-bit integer or null"
        )
    return value


def _stop_grace(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> float | None:
    """How long a stopping broker lets running work finish; zero interrupts it at once."""
    return _nonnegative_seconds(document, "stop_grace", source=source)


def _preempt_after(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> float | None:
    """How long the oldest starving row waits, since it last entered the queue, to preempt."""
    return _nonnegative_seconds(document, "preempt_after", source=source)


def _max_runtime(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> Mapping[str, int]:
    """How long a job may run on this machine unless its submission says otherwise."""
    section = _section(document, "max_runtime", source=source) or {}
    unknown = sorted(set(section) - {"run", "gate"})
    if unknown:
        raise BrokerConfigError(
            f"broker configuration {source} max_runtime has unknown keys: {', '.join(unknown)}"
        )
    for name, value in section.items():
        if not valid_max_runtime(value):
            raise BrokerConfigError(
                f"broker configuration {source} max_runtime.{name} must be "
                f"whole seconds from 1 to {LONGEST_RUNTIME}"
            )
    return dict(section)


def valid_max_runtime(value: object) -> bool:
    """Whether ``value`` is a runtime limit: whole seconds that the broker can count."""
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 1 <= value <= LONGEST_RUNTIME
    )


def _nonnegative_seconds(
    document: Mapping[str, Any],
    key: str,
    *,
    source: str | os.PathLike[str],
) -> float | None:
    value = document.get(key)
    if value is None:
        return None
    selected: float | None = None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            selected = float(value)
        except OverflowError:
            pass
    if (
        selected is None
        or not math.isfinite(selected)
        or selected < 0
        or selected > MAX_DATABASE_TIMEOUT
    ):
        raise BrokerConfigError(
            f"broker configuration {source} {key} must be "
            f"a finite number of seconds from 0 to {MAX_DATABASE_TIMEOUT}"
        )
    return selected


def _database_timeout(
    document: Mapping[str, Any],
    *,
    source: str | os.PathLike[str],
) -> float | None:
    value = document.get("database_timeout")
    if value is None:
        return None
    selected: float | None = None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            selected = float(value)
        except OverflowError:
            pass
    if (
        selected is None
        or not math.isfinite(selected)
        or selected <= 0
        or selected > MAX_DATABASE_TIMEOUT
    ):
        raise BrokerConfigError(
            f"broker configuration {source} database_timeout must be "
            f"a positive finite number of seconds no greater than "
            f"{MAX_DATABASE_TIMEOUT}"
        )
    return selected
