"""``budget.finalize``: the byte budget an agent reads, the record of what was cut.

The tools' own tests (test_agent_tools.py) cover each tool's caps; these
cover the last guard every result goes through.
"""

from __future__ import annotations

import copy
import json

import pytest

from resurrector.agent import budget


def _result(rows: int = 400) -> dict:
    return {"bag": "/data/run.mcap", "rows": [{"v": "y" * 50, "i": i} for i in range(rows)], "rows_total": 1000}


@pytest.mark.parametrize("printed", [False, True])
def test_the_budget_covers_the_record(printed):
    # Would catch: the "truncated"/"budget" record added after the size
    # check, which put results up to ~250 bytes over (3,061 B at 3,000).
    for limit in range(2048, 9000, 37):
        out = budget.finalize(_result(), budget=limit, printed=printed)
        assert out["truncated"] is True
        assert budget._size(out, printed) <= limit, limit
    out = budget.finalize(_result(), budget=4000, printed=True)
    assert len(json.dumps(out, indent=2)) + 1 <= 4000  # as `--json -` prints it


def test_trim_total_is_the_real_total():
    # Would catch: a tool that capped its list first (rows_total 1000, 400
    # kept) reporting 400 as the total once the budget cut it again.
    out = budget.finalize(_result(), budget=5000)
    assert out["budget"]["trimmed"]["rows"] == {"total": 1000, "kept": len(out["rows"])}
    plain = _result()
    del plain["rows_total"]
    assert budget.finalize(plain, budget=5000)["budget"]["trimmed"]["rows"]["total"] == 400


def test_finalizing_twice_keeps_the_first_total():
    # Would catch: a CLI command that merges a tool result and finalizes
    # again (quicklook) recording the already-cut length as the total.
    first = budget.finalize({"rows": _result()["rows"]}, budget=12_000)
    assert first["budget"]["trimmed"]["rows"]["total"] == 400
    second = budget.finalize(copy.deepcopy(first), budget=3000)
    assert second["budget"]["trimmed"]["rows"] == {"total": 400, "kept": len(second["rows"])}
    assert len(second["rows"]) < len(first["rows"])


def test_hints_are_not_cut():
    # Would catch: a follow-up command in an "*_hint" key cut at 200
    # characters, which breaks the command an agent copies.
    hint = "`/a/very/long/path/to/resurrector tool health_check --bag " + "x" * 300 + "`"
    out = budget.finalize({"issues_hint": hint, "note": "z" * 300})
    assert out["issues_hint"] == hint and out["note"].endswith("...")
