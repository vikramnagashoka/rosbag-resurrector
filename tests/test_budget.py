"""``budget.clip_strings``: what the size guard may cut.

The record-and-retrim rules of ``budget.finalize`` are tested with the MCP
server (tests/test_mcp_server.py); the CLI's ``--json -`` budget is tested
in tests/test_cli_json.py.
"""

from __future__ import annotations

from resurrector.agent import budget


def test_hints_are_not_cut():
    # Would catch: a follow-up command in an "*_hint" key cut at 200
    # characters, which breaks the command an agent copies.
    hint = "`/a/very/long/path/to/resurrector tool health_check --bag " + "x" * 300 + "`"
    out = budget.finalize({"issues_hint": hint, "note": "z" * 300})
    assert out["issues_hint"] == hint and out["note"].endswith("...")
