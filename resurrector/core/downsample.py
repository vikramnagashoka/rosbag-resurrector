"""LTTB (Largest-Triangle-Three-Buckets) downsampling for plots of your own.

LTTB preserves the visual shape of a time series by selecting the point in
each bucket that creates the largest triangle with its neighbors. See
https://skemman.is/handle/1946/15343 (Sveinn Steinarsson).

It needs the whole series in memory. The dashboard draws from
:func:`resurrector.core.streaming.stream_series`, which doesn't.
"""

from __future__ import annotations

from typing import Sequence

import numpy as np
import polars as pl

from resurrector.core.units import whole_number


def lttb(
    timestamps_ns: Sequence[int] | np.ndarray,
    values: Sequence[float] | np.ndarray,
    max_points: int,
) -> tuple[np.ndarray, np.ndarray]:
    """Downsample a numeric time series to at most ``max_points`` points.

    Args:
        timestamps_ns: x-axis values, must be numeric and monotonic.
        values: y-axis values, same length as ``timestamps_ns``.
        max_points: target output size. Must be >= 3.

    Returns:
        (downsampled_timestamps_ns, downsampled_values) — numpy arrays
        with length min(max_points, len(input)).

    Edge cases:
        - If the input has <= max_points, it is returned unchanged (cast
          to numpy arrays).
        - A NaN or infinite value is picked only from a bucket that has no
          other, so a stretch without values stays a gap in the line.
    """
    ts = np.asarray(timestamps_ns, dtype=np.int64)
    ys = np.asarray(values, dtype=np.float64)
    if len(ys) != len(ts):
        raise ValueError(
            f"timestamps and values must have same length: "
            f"{len(ts)} vs {len(ys)}"
        )
    picked = _lttb_indices(ts, ys, max_points)
    return ts[picked], ys[picked]


def downsample_dataframe(
    df: pl.DataFrame, max_points: int, time_col: str = "timestamp_ns",
) -> pl.DataFrame:
    """At most ``max_points`` whole rows of ``df``, the ones LTTB picks for
    its first numeric column, so the columns still share their times. LTTB
    keeps both ends: 2 is the first and the last row, 1 the first.

    Without a numeric column, evenly spaced rows. If the frame has <=
    max_points rows it is returned unchanged.
    """
    max_points = whole_number("max_points", max_points)
    if df.height <= max_points:
        return df

    if time_col not in df.columns:
        raise ValueError(f"time column '{time_col}' not found in frame")

    numeric = [col for col in df.columns if col != time_col and df.schema[col].is_numeric()]
    if not numeric:
        stride = max(1, df.height // max_points)
        return df[::stride].head(max_points)
    if max_points < 3:  # LTTB picks from the rows between the ends, so it needs a third
        return df[[0, df.height - 1][:max_points]]
    return df[_lttb_indices(df[time_col].to_numpy(), df[numeric[0]].to_numpy().astype(np.float64), max_points)]


def _lttb_indices(ts: np.ndarray, ys: np.ndarray, max_points: int) -> list[int]:
    """The rows LTTB picks."""
    n, max_points = len(ts), whole_number("max_points", max_points, 3)
    if n <= max_points:
        return list(range(n))
    there = np.isfinite(ys)
    if not there.all():
        # Areas next to a stretch without values are measured to a line across it.
        ys = np.interp(np.arange(n), np.flatnonzero(there), ys[there]) if there.any() else np.zeros(n)
    xs = (ts - ts[0]).astype(np.float64)

    # The first and last points are picked as they are, and one from each of
    # max_points - 2 buckets between them.
    edges = np.floor(np.arange(max_points - 1) * ((n - 2) / (max_points - 2))).astype(int) + 1
    picked = np.zeros(max_points, dtype=np.int64)
    picked[-1] = n - 1
    for i in range(max_points - 2):
        a, start, end = picked[i], edges[i], edges[i + 1]
        after = slice(end, edges[i + 2] if i + 2 < len(edges) else n)
        # Twice the triangle's area with the last pick and the next bucket's average.
        area = np.abs(
            (xs[a] - xs[after].mean()) * (ys[start:end] - ys[a])
            - (xs[a] - xs[start:end]) * (ys[after].mean() - ys[a])
        )
        picked[i + 1] = start + int(np.argmax(np.where(there[start:end], area, -1.0)))
    return picked.tolist()
