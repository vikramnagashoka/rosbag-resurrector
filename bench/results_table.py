"""Result tables shared by bench/run.py and bench/agent_eval.

Both harnesses write one CSV row per measured run, a summary of medians,
and a Markdown table for the PR or README. Keeping the writers here means
the two result folders read the same way: same CSV dialect, same median
rule (blank cells don't count), same number formatting in Markdown.

Named ``results_table`` rather than ``tables`` so ``import`` from bench/
can't pick up PyTables, whose import name is ``tables``.
"""

from __future__ import annotations

import csv
import math
import statistics
from pathlib import Path
from typing import Iterable, Sequence


def write_csv(path: Path, rows: list[dict], fields: Sequence[str] | None = None) -> None:
    """Write ``rows`` with a header; nothing is written for no rows.

    ``fields`` fixes the column order; by default it is the first row's keys
    followed by any keys later rows add, so a column that only some rows
    carry is never dropped.
    """
    if not rows:
        return
    if fields is None:
        fields = list(rows[0])
        for r in rows[1:]:
            fields.extend(k for k in r if k not in fields)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(fields), extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def median(values: Iterable) -> float | None:
    """Median of the values that are numbers; ``""`` and ``None`` don't count."""
    nums = [float(v) for v in values if v not in ("", None)]
    return statistics.median(nums) if nums else None


def _cell(v) -> str:
    if v is None or v == "":
        return ""
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, float):
        if math.isnan(v):
            return "nan"
        if math.isinf(v):
            return "inf" if v > 0 else "-inf"
        if v == int(v) and abs(v) < 1e15:
            return f"{int(v):,}"
        return f"{v:,.3g}" if abs(v) < 1 else f"{v:,.2f}" if abs(v) < 100 else f"{v:,.0f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v).replace("|", "\\|").replace("\n", " ")


def markdown_table(rows: list[dict], columns: Sequence[str | tuple[str, str]]) -> str:
    """A GitHub Markdown table of ``rows``.

    ``columns`` lists row keys, or ``(key, header)`` pairs. Numbers get
    thousands separators and three significant digits below 1, two
    decimals below 100 and none above, so tables stay narrow.
    """
    cols = [(c, c) if isinstance(c, str) else c for c in columns]
    lines = ["| " + " | ".join(h for _, h in cols) + " |", "|" + "---|" * len(cols)]
    for r in rows:
        lines.append("| " + " | ".join(_cell(r.get(k)) for k, _ in cols) + " |")
    return "\n".join(lines) + "\n"
