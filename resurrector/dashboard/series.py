"""Topic data as lines to draw, in seconds from the bag's start.

Every time the dashboard shows is on that one axis: plots, brushes,
bookmarks, links, trims and reports. The server does the conversion,
because a nanosecond timestamp (19 digits) doesn't survive a JavaScript
number, which is exact to about 0.2 microseconds there.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import polars as pl

from resurrector.core.bag_text import sec_text
from resurrector.core.topic_names import safe_names, topic_of_column

# Integers past this are rounded when JavaScript parses them.
JS_SAFE_INTEGER = 2**53 - 1


def bag_seconds(times_ns: Any, start_ns: int) -> Any:
    """Nanosecond timestamps (an int, or an int64 array or column) as seconds
    from ``start_ns``."""
    if isinstance(times_ns, pl.Series):
        times_ns = times_ns.to_numpy()  # polars divides less exactly: 0.030000000000000002
    return (times_ns - start_ns) / 1e9


def json_floats(values: np.ndarray) -> list[float | None]:
    """Finite numbers as they are, everything else ``None``: JSON has no NaN."""
    return [v if v - v == 0.0 else None for v in np.asarray(values, dtype=np.float64).tolist()]


def series_json(
    series: dict[str, tuple[np.ndarray, np.ndarray]], start_ns: int, shift_sec: float = 0.0,
) -> dict[str, dict[str, list]]:
    """:func:`resurrector.core.streaming.stream_series` output for a response:
    ``{column: {"t": seconds, "v": values}}``, ``None`` where the line has a gap."""
    return {
        col: {"t": (bag_seconds(t, start_ns) + shift_sec).tolist(), "v": json_floats(v)}
        for col, (t, v) in series.items()
    }


def joined_series(parts: list[dict[str, dict[str, list]]]) -> dict[str, dict[str, list]]:
    """:func:`series_json` output for consecutive parts of a window as one,
    with a gap in every line between two parts."""
    if len(parts) == 1:
        return parts[0]
    joined: dict[str, dict[str, list]] = {}
    for part in parts:
        for col, line in part.items():
            if not line["t"]:
                joined.setdefault(col, {"t": [], "v": []})
                continue
            kept = joined.setdefault(col, {"t": [], "v": []})
            if kept["t"]:
                kept["t"].append(line["t"][0])
                kept["v"].append(None)
            kept["t"] += line["t"]
            kept["v"] += line["v"]
    return joined


def exact_integers(df: pl.DataFrame) -> dict[str, list[str | None]]:
    """The integer columns a JavaScript number would round, as text."""
    out = {}
    for col in df.columns:
        if not df.schema[col].is_integer():
            continue
        s = df[col]
        if s.len() and max(abs(s.max() or 0), abs(s.min() or 0)) > JS_SAFE_INTEGER:
            out[col] = [None if v is None else str(v) for v in s.to_list()]
    return out


def held_value_notes(
    df: pl.DataFrame, bf: Any, topics: list[str], tolerance_ms: float | None = None,
) -> list[str]:
    """Where a synced table repeats a topic's first or last value outside the
    time the topic was recorded, one sentence each.

    Interpolation and sample-and-hold can fill those rows, and a held value
    looks just like a measured one. A value within the match tolerance of
    the topic's own time is a match, not a held one.
    """
    from resurrector.core.sync import _tolerance_ns

    near = _tolerance_ns("nearest", tolerance_ms)
    start_ns = int(bf.metadata.start_time_ns or 0)
    names = safe_names(topics, quiet=True)
    notes = []
    for info in bf.topics:
        if info.name not in topics or info.first_time_ns is None or info.last_time_ns is None:
            continue
        columns = [c for c in df.columns if topic_of_column(c, names) == info.name]
        for rows, when, says in (
            (df.filter(pl.col("timestamp_ns") < info.first_time_ns - near), info.first_time_ns,
             "Rows before {topic} starts ({sec} s) show its first value."),
            (df.filter(pl.col("timestamp_ns") > info.last_time_ns + near), info.last_time_ns,
             "Rows after {topic} ends ({sec} s) show its last value."),
        ):
            if rows.height and any(rows[c].fill_nan(None).null_count() < rows.height
                                   if rows.schema[c].is_float() else rows[c].null_count() < rows.height
                                   for c in columns):
                notes.append(says.format(topic=info.name, sec=sec_text(bag_seconds(int(when), start_ns))))
    return notes
