"""The figures and the example that the guides publish, recomputed from the code they describe."""

from __future__ import annotations

import json
from pathlib import Path
import re

from agcoord import batch_screen
from agcoord.land import _can_enlarge_claim, _largest_power_of_two_le
from test_batch_screen_check import DECLARATION, drive_round, merged_pair

DOCS = Path(__file__).resolve().parents[1] / "docs"
REPORT = (DOCS / "batch_screening.md").read_text(encoding="utf-8")


def table(first_column: str) -> list[list[str]]:
    """Return the body of the report's only table with this first column, without markup."""
    (body,) = re.findall(
        rf"^\| {re.escape(first_column)} \|.*\n\|[ |-]+\n((?:\|.*\n)+)", REPORT, re.MULTILINE
    )
    return [
        [cell.replace("`", "").strip() for cell in row.strip("|").split("|")]
        for row in body.splitlines()
    ]


def seconds(cell: str) -> int:
    return int(cell.removesuffix(" s"))


def test_the_stop_rule():
    for size, waiting, capacity, answer, _reason in table("Batch so far `t`"):
        goes_on = _can_enlarge_claim(int(size), int(waiting), int(capacity))
        assert answer == ("yes" if goes_on else "no"), (size, waiting, capacity)


def break_even(capacity: int, gates_saved: int, check: int, gate: int) -> str:
    """Return the share of rounds with a refusal above which checking pays (section 3.2)."""
    return f"{capacity * check / (gates_saved * gate - check):.2%}"


def test_the_break_even_shares():
    assert f"`P > {break_even(2, 1, 2, 600)}`" in REPORT
    assert f"it is `{break_even(2, 1, 20, 600)}`" in REPORT
    assert f"break even at `{break_even(1, 3, 20, 600)}`" in REPORT
    assert f"right value is `{break_even(4, 3, 20, 600)}`" in REPORT
    for check, *shares in table("One check `c`"):
        assert shares == [
            break_even(4, 3, seconds(check), 60 * minutes) for minutes in (2, 10, 30)
        ], check


def test_the_time_limits():
    for check, number, batch in table("Time per check"):
        checks = batch_screen.ROUND_MAX_RUNTIME // seconds(check)
        assert (int(number), int(batch)) == (checks, _largest_power_of_two_le(checks)), check
    assert f"A round may last\n  `{batch_screen.ROUND_MAX_RUNTIME}` s" in REPORT
    assert f"branches another `{batch_screen.CONFIRM_MAX_RUNTIME}` s" in REPORT
    assert (
        f"`{batch_screen.DEFAULT_MAX_RUNTIME}` s by default and "
        f"`{batch_screen.ROUND_MAX_RUNTIME}` s at most"
    ) in REPORT
    assert f"survives for `{batch_screen._KILL_SECONDS}` s" in REPORT


def expected_claim(size: int, waiting: int, capacity: int, noise: float) -> float:
    """Average over both verdicts on the next candidate, as the selection loop meets them."""
    if not _can_enlarge_claim(size, waiting, capacity):
        return float(_largest_power_of_two_le(size))
    accepted = expected_claim(size + 1, waiting - 1, capacity, noise)
    refused = expected_claim(size, waiting - 1, capacity, noise)
    return (1 - noise) * accepted + noise * refused


def test_the_effect_of_a_noisy_check():
    for share, *claims in table("False refusals `f`"):
        noise = int(share.removesuffix("%")) / 100
        # A refused leader lands alone.
        assert claims == [
            f"{(1 - noise) * expected_claim(1, waiting, 4, noise) + noise:.2f}"
            for waiting in (3, 6)
        ], share


def test_the_example_check_works_as_published(tmp_path):
    guide = (DOCS / "repository.md").read_text(encoding="utf-8")
    section = guide.split("\n## Keep bad combinations out of a batch\n")[1]
    declaration, script = re.findall(r"```(?:json|python)\n(.*?)```", section, re.DOTALL)[:2]

    def add_migration(checkout: Path) -> None:
        (checkout / f"migrations/0002_{checkout.name}.sql").write_text("select 1;")

    tips = merged_pair(
        tmp_path,
        {
            DECLARATION: declaration,
            json.loads(declaration)["command"][-1]: script,
            "migrations/0001_first.sql": "select 1;",
        },
        add_migration,
    )
    output = drive_round(tips, {})
    assert [line for line in output if not line.startswith("Land coordinator")] == [
        "OPEN True",
        "migration numbers added twice: none",
        "migration numbers added twice: 0002",
        "ADMIT refused",
        "KEPT []",
        "KEPT []",
    ]
