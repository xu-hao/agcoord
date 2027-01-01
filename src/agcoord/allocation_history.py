"""Strict wire contract for the broker's read-only allocation history response."""

from datetime import datetime


def _timestamp(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def validate_history(value: object) -> bool:
    if not isinstance(value, dict) or set(value) != {
        "captured_at", "window_seconds", "interval_seconds", "retention_seconds", "state", "samples", "incident",
    }:
        return False
    if not _timestamp(value["captured_at"]) or (not isinstance(value["state"], str) or value["state"] not in {"recorded", "not-recorded"}):
        return False
    if type(value["window_seconds"]) is not int or not 1 <= value["window_seconds"] <= 900:
        return False
    if type(value["interval_seconds"]) is not int or value["interval_seconds"] != 1:
        return False
    if type(value["retention_seconds"]) is not int or value["retention_seconds"] != 900:
        return False
    if not isinstance(value["samples"], list) or len(value["samples"]) > 900:
        return False
    incident = value["incident"]
    if incident is not None:
        if not isinstance(incident, dict) or set(incident) != {"state", "message", "failed_at", "retry_at"}:
            return False
        if incident["state"] not in ("retrying", "parked") or not isinstance(incident["message"], str):
            return False
        if any(type(incident[key]) is not int for key in ("failed_at", "retry_at")):
            return False
    for sample in value["samples"]:
        if not isinstance(sample, dict) or set(sample) != {"captured_at", "runtimes"}:
            return False
        if not _timestamp(sample["captured_at"]) or not isinstance(sample["runtimes"], dict):
            return False
        for runtime, amounts in sample["runtimes"].items():
            if not isinstance(runtime, str) or not runtime or not isinstance(amounts, dict):
                return False
            if set(amounts) != {"capacities", "allocations"}:
                return False
            capacities, allocations = amounts["capacities"], amounts["allocations"]
            if not isinstance(capacities, dict) or not isinstance(allocations, dict) or capacities.keys() != allocations.keys():
                return False
            for resource in capacities:
                if not isinstance(resource, str) or not resource:
                    return False
                if any(type(amounts[resource]) is not int or amounts[resource] < 0 for amounts in (capacities, allocations)):
                    return False
    return value["state"] != "not-recorded" or not value["samples"]
