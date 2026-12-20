"""Human-readable claim decisions returned by the broker."""

from __future__ import annotations

import json
from typing import Any, Mapping


def format_claims(row: Mapping[str, Any]) -> str:
    def resources(key: str) -> str:
        return ", ".join(f"{name}={units}" for name, units in sorted(row[key].items()))

    basis = "; ".join(
        f"{name}: {item['samples']} samples, highest peak {item['highest_peak']}"
        for name, item in sorted(row["claim_basis"].items())
    ) or "no enforced samples"
    lines = [
        f"Claim identity: {json.dumps(row['claim_identity'], sort_keys=True)}",
        f"Submitted resources: {resources('submitted_resources')}",
        f"Learned resources: {resources('learned_resources')}",
        f"Claim basis: {basis}",
        f"Claim learning: {'enabled' if row['claim_learning'] else 'disabled'}"
        f" · Memory retry: {'yes' if row['memory_retry'] else 'no'}",
    ]
    if row["memory_retry_receipt"] is not None:
        lines.append(
            "Memory retry receipt: "
            + json.dumps(row["memory_retry_receipt"], sort_keys=True)
        )
    return "\n".join(lines)
