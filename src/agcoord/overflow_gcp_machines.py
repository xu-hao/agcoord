"""Compute Engine machine shapes that ``agc overflow-gcp-batch`` sizes a job's machine from.

A machine family, such as ``c3d-highcpu``, is a list of predefined shapes.  Neither their
CPU counts nor their memory follow one rule: ``c3d`` goes from 16 to 30 CPUs, ``c3`` from 8
to 22, and ``c3d-highcpu-30`` has 59 GiB where twice its CPU count would be 60.  The shapes
are therefore listed one by one, as ``gcloud compute machine-types list`` reports them, and
nothing is derived from a ratio.

A machine series, such as ``c3d``, is every family of that series together.
"""

from __future__ import annotations

from dataclasses import dataclass


MIB = 1024 * 1024


@dataclass(frozen=True)
class MachineShape:
    """One predefined Compute Engine machine type."""

    name: str
    vcpus: int
    memory_mib: int


#: Each family's shapes as (CPUs, GiB of memory).  Every predefined shape of these families
#: has a whole number of GiB.
_SHAPES_IN_GIB: dict[str, tuple[tuple[int, int], ...]] = {
    "e2-highcpu": ((2, 2), (4, 4), (8, 8), (16, 16), (32, 32)),
    "e2-standard": ((2, 8), (4, 16), (8, 32), (16, 64), (32, 128)),
    "e2-highmem": ((2, 16), (4, 32), (8, 64), (16, 128)),
    "n2-highcpu": (
        (2, 2), (4, 4), (8, 8), (16, 16), (32, 32), (48, 48), (64, 64), (80, 80), (96, 96),
    ),
    "n2-standard": (
        (2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (48, 192), (64, 256), (80, 320),
        (96, 384), (128, 512),
    ),
    "n2-highmem": (
        (2, 16), (4, 32), (8, 64), (16, 128), (32, 256), (48, 384), (64, 512), (80, 640),
        (96, 768), (128, 864),
    ),
    "n2d-highcpu": (
        (2, 2), (4, 4), (8, 8), (16, 16), (32, 32), (48, 48), (64, 64), (80, 80), (96, 96),
        (128, 128), (224, 224),
    ),
    "n2d-standard": (
        (2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (48, 192), (64, 256), (80, 320),
        (96, 384), (128, 512), (224, 896),
    ),
    "n2d-highmem": (
        (2, 16), (4, 32), (8, 64), (16, 128), (32, 256), (48, 384), (64, 512), (80, 640),
        (96, 768),
    ),
    "n4-highcpu": ((2, 4), (4, 8), (8, 16), (16, 32), (32, 64), (48, 96), (64, 128), (80, 160)),
    "n4-standard": (
        (2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (48, 192), (64, 256), (80, 320),
    ),
    "n4-highmem": (
        (2, 16), (4, 32), (8, 64), (16, 128), (32, 256), (48, 384), (64, 512), (80, 640),
    ),
    "c2d-highcpu": ((2, 4), (4, 8), (8, 16), (16, 32), (32, 64), (56, 112), (112, 224)),
    "c2d-standard": ((2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (56, 224), (112, 448)),
    "c2d-highmem": ((2, 16), (4, 32), (8, 64), (16, 128), (32, 256), (56, 448), (112, 896)),
    "c3-highcpu": ((4, 8), (8, 16), (22, 44), (44, 88), (88, 176), (176, 352)),
    "c3-standard": ((4, 16), (8, 32), (22, 88), (44, 176), (88, 352), (176, 704)),
    "c3-highmem": ((4, 32), (8, 64), (22, 176), (44, 352), (88, 704), (176, 1408)),
    "c3d-highcpu": (
        (4, 8), (8, 16), (16, 32), (30, 59), (60, 118), (90, 177), (180, 354), (360, 708),
    ),
    "c3d-standard": (
        (4, 16), (8, 32), (16, 64), (30, 120), (60, 240), (90, 360), (180, 720), (360, 1440),
    ),
    "c3d-highmem": (
        (4, 32), (8, 64), (16, 128), (30, 240), (60, 480), (90, 720), (180, 1440), (360, 2880),
    ),
    "c4-highcpu": (
        (2, 4), (4, 8), (8, 16), (16, 32), (24, 48), (32, 64), (48, 96), (96, 192), (144, 288),
        (192, 384), (288, 576),
    ),
    "c4-standard": (
        (2, 7), (4, 15), (8, 30), (16, 60), (24, 90), (32, 120), (48, 180), (96, 360),
        (144, 540), (192, 720), (288, 1080),
    ),
    "c4-highmem": (
        (2, 15), (4, 31), (8, 62), (16, 124), (24, 186), (32, 248), (48, 372), (96, 744),
        (144, 1116), (192, 1488), (288, 2232),
    ),
    "c4d-highcpu": (
        (2, 3), (4, 7), (8, 15), (16, 30), (32, 60), (48, 90), (64, 120), (96, 180), (192, 360),
        (384, 720),
    ),
    "c4d-standard": (
        (2, 7), (4, 15), (8, 31), (16, 62), (32, 124), (48, 186), (64, 248), (96, 372),
        (192, 744), (384, 1488),
    ),
    "c4d-highmem": (
        (2, 15), (4, 31), (8, 63), (16, 126), (32, 252), (48, 378), (64, 504), (96, 756),
        (192, 1512), (384, 3024),
    ),
    "t2d-standard": ((1, 4), (2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (48, 192), (60, 240)),
    "t2a-standard": ((1, 4), (2, 8), (4, 16), (8, 32), (16, 64), (32, 128), (48, 192)),
}


def _by_size(shapes: list[MachineShape]) -> tuple[MachineShape, ...]:
    return tuple(sorted(shapes, key=lambda shape: (shape.vcpus, shape.memory_mib)))


def _catalog() -> dict[str, tuple[MachineShape, ...]]:
    """Return the shapes of every family and every series, each from smallest to largest."""
    families = {
        family: [MachineShape(f"{family}-{vcpus}", vcpus, gib * 1024) for vcpus, gib in shapes]
        for family, shapes in _SHAPES_IN_GIB.items()
    }
    series: dict[str, list[MachineShape]] = {}
    for family, shapes in families.items():
        series.setdefault(family.split("-", 1)[0], []).extend(shapes)
    return {name: _by_size(shapes) for name, shapes in {**series, **families}.items()}


#: The shapes of each machine family (``c3d-highcpu``) and of each machine series (``c3d``),
#: ordered by CPUs and then by memory.
MACHINE_FAMILIES: dict[str, tuple[MachineShape, ...]] = _catalog()


def smallest_shape(family: str, cpus: int | None, memory: int | None) -> MachineShape | None:
    """Return the smallest shape of ``family`` with ``cpus`` CPUs and ``memory`` bytes.

    The smallest is the one with the fewest CPUs and, among those, the least memory, so a
    claim that needs more memory than the family gives a CPU count moves to a shape with
    more CPUs, or within a series to a family with more memory per CPU.  A job that claims
    no CPUs needs one, and one that claims no memory needs none.  ``None`` means the family
    has no shape that large.
    """
    needed_cpus = cpus or 1
    needed_mib = -(-(memory or 0) // MIB)
    for shape in MACHINE_FAMILIES[family]:
        if shape.vcpus >= needed_cpus and shape.memory_mib >= needed_mib:
            return shape
    return None


GIB = 1024 * 1024 * 1024

#: Relative per-vCPU selection cost multiplier by Compute Engine series and provisioning
#: model (`(standard, spot)`), normalized so standard `e2` = 1.00/vCPU (and `c3d` = 1.00/vCPU
#: on standard compute-optimized general tiers with realistic relative tier ordering).
_SERIES_VCPU_COST: dict[str, tuple[float, float]] = {
    "e2": (0.80, 0.24),
    "t2d": (0.85, 0.26),
    "t2a": (0.78, 0.24),
    "n2d": (0.86, 0.26),
    "n2": (0.98, 0.30),
    "n4": (0.95, 0.33),
    "c2d": (0.92, 0.28),
    "c3d": (1.00, 0.32),
    "c3": (1.08, 0.35),
    "c4d": (1.12, 0.40),
    "c4": (1.18, 0.42),
}

#: Relative per-GiB selection cost multiplier `(standard, spot)` so `highcpu` < `standard`
#: < `highmem` at equal vCPU count while keeping costs smooth, positive, and finite.
_GIB_COST: tuple[float, float] = (0.0625, 0.02)


def shape_series(shape_name: str) -> str:
    """Return the Compute Engine machine series prefix (such as ``c3d``) of ``shape_name``."""
    return shape_name.split("-", 1)[0]


def shape_relative_cost(shape: MachineShape, *, spot: bool = False) -> float:
    """Return a deterministic relative selection cost for ``shape``.

    Combines series vCPU weight and memory GiB weight so ``highcpu`` < ``standard`` <
    ``highmem`` within a series, larger vCPU counts cost proportionally more, and Spot
    shapes reflect preemptible discounts.
    """
    series = shape_series(shape.name)
    vcpu_rates = _SERIES_VCPU_COST.get(series, (1.0, 0.33))
    vcpu_rate = vcpu_rates[1] if spot else vcpu_rates[0]
    gib_rate = _GIB_COST[1] if spot else _GIB_COST[0]
    memory_gib = shape.memory_mib / 1024.0
    return round(shape.vcpus * vcpu_rate + memory_gib * gib_rate, 4)


def catalog_shapes(
    families: tuple[str, ...] | list[str],
    *,
    spot: bool = False,
    max_cpu: int | None = None,
    max_memory: int | None = None,
) -> list[dict[str, object]]:
    """Build a provider-neutral ``shapes`` catalog for ``config.json`` from ``families``.

    Preserves the operator's ``--machine-family`` preference order across families while
    ordering shapes within each family from smallest to largest and deduplicating repeated
    shapes (for example when a family and its enclosing series are both passed).  Each
    entry maps to ``{"name", "supply", "consume", "cost"}`` with ``supply`` in vCPUs and
    bytes, ``consume`` charging ``cpu``, ``jobs = 1``, and ``family:<series>:cpu``, and
    ``cost`` computed by :func:`shape_relative_cost`.
    """
    seen: set[str] = set()
    entries: list[dict[str, object]] = []
    for family in families:
        for shape in MACHINE_FAMILIES[family]:
            if shape.name in seen:
                continue
            memory_bytes = shape.memory_mib * MIB
            if max_cpu is not None and shape.vcpus > max_cpu:
                continue
            if max_memory is not None and memory_bytes > max_memory:
                continue
            seen.add(shape.name)
            series = shape_series(shape.name)
            entries.append(
                {
                    "name": shape.name,
                    "supply": {
                        "cpu": shape.vcpus,
                        "memory": memory_bytes,
                    },
                    "consume": {
                        "cpu": shape.vcpus,
                        f"family:{series}:cpu": shape.vcpus,
                        "jobs": 1,
                    },
                    "cost": shape_relative_cost(shape, spot=spot),
                }
            )
    return entries
