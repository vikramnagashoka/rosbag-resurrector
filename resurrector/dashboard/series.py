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
