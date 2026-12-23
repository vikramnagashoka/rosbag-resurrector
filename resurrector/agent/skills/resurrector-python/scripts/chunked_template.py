"""Stream one topic of a bag in chunks and print per-field statistics as JSON.

Memory stays bounded by --chunk-size rows, whatever the size of the bag or
topic: each chunk is folded into running totals and dropped. Copy this file
and change ``Running.add`` (or what ``main`` folds) for your own analysis.

Usage::

    python chunked_template.py run.mcap /imu/data
    python chunked_template.py run.mcap /imu/data --fields linear_acceleration.x --start 10 --end 20

``--start``/``--end`` are seconds from the bag's first message, the time
base the agent tools use; a message at ``--end`` isn't in the window (unless
the bag ends there). Output: count, rate (null under 2 messages), and per
numeric field its count, min, max, mean, std, nulls and infinite values:
the same numbers as the ``topic_stats`` tool, which also refuses the same
windows and unknown fields (exit 1, reason on stderr).
"""

from __future__ import annotations

import argparse
import json
import math
import sys

import polars as pl

from resurrector import BagFrame
from resurrector.core.exceptions import UndecodableTopicError

SKIP = {"timestamp_ns", "header.stamp_sec", "header.stamp_nsec"}


class Running:
    """Count, min, max, mean and variance of one field, merged chunk by chunk (Chan/Welford)."""

    def __init__(self) -> None:
        self.n, self.mean, self.m2, self.nulls, self.inf = 0, 0.0, 0.0, 0, 0
        self.lo = self.hi = None  # as recorded: an integer field's stay integers

    def add(self, values: pl.Series) -> None:
        self.nulls += values.null_count()
        values = values.drop_nulls()
        if values.dtype.is_float():
            self.nulls += int(values.is_nan().sum())
            self.inf += int(values.is_infinite().sum())
            values = values.filter(values.is_finite())
        if values.len() == 0:
            return
        lo, hi = values.min(), values.max()
        self.lo = lo if self.lo is None else min(self.lo, lo)
        self.hi = hi if self.hi is None else max(self.hi, hi)
        values = values.cast(pl.Float64)
        n_b, mean_b = values.len(), float(values.mean())
        m2_b = float(((values - mean_b) ** 2).sum())
        n = self.n + n_b
        delta = mean_b - self.mean
        self.mean += delta * n_b / n
        self.m2 += m2_b + delta * delta * self.n * n_b / n
        self.n = n

    def result(self) -> dict:
        out = {"count": self.n, "min": self.lo, "max": self.hi, "mean": self.mean if self.n else None,
               "std": math.sqrt(self.m2 / self.n) if self.n else None, "nulls": self.nulls}
        return {**out, "inf": self.inf} if self.inf else out


def fail(message: str) -> int:
    print(message, file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Per-field statistics of one topic, streamed in chunks.")
    ap.add_argument("bag")
    ap.add_argument("topic")
    ap.add_argument("--fields", nargs="*", help="numeric fields (default: all)")
    ap.add_argument("--start", type=float, help="seconds from the bag's first message")
    ap.add_argument("--end", type=float, help="seconds from the bag's first message")
    ap.add_argument("--chunk-size", type=int, default=50_000, help="rows per chunk (memory bound)")
    args = ap.parse_args(argv)

    bf = BagFrame(args.bag)  # reads the bag's summary, not its messages
    if args.topic not in bf.topic_names:
        return fail(f"No topic {args.topic} in {args.bag}. Topics: {', '.join(bf.topic_names)}")
    dur = bf.duration_sec
    start = 0.0 if args.start is None else args.start
    end = dur if args.end is None else args.end
    if not (math.isfinite(start) and math.isfinite(end)) or start < 0 or end < 0:
        return fail(f"start and end are finite seconds from the bag's first message (0 to {dur:.3f} s).")
    if start > dur:
        return fail(f"start ({start} s) is after the bag ends ({dur:.3f} s).")
    if end < start:
        return fail(f"end ({end}) is before start ({start}).")
    end = min(end, dur)
    if start == end < dur:
        return fail(f"The window {start}-{end} s is empty: a message at end isn't in it.")
    view = bf.time_slice(start, end if end < dur else None)[args.topic]  # reads only that part of the file

    stats: dict[str, Running] = {}
    count, first, last = 0, None, None
    fields = None
    try:
        for chunk in view.iter_chunks(chunk_size=args.chunk_size):
            if chunk.height == 0:
                continue
            count += chunk.height
            first = chunk["timestamp_ns"][0] if first is None else first
            last = chunk["timestamp_ns"][-1]
            if fields is None:  # from the first chunk, as topic_stats does
                numeric = [c for c, t in chunk.schema.items()
                           if c not in SKIP and t.is_numeric() and t != pl.Boolean]
                missing = [f for f in args.fields or [] if f not in numeric]
                if missing:
                    return fail(f"No numeric field(s) {missing} on {args.topic}. Numeric fields include: "
                                + ", ".join(numeric[:30]))
                fields = args.fields or numeric
            for col in fields:
                if col in chunk.columns:  # a field can be missing from some chunks
                    stats.setdefault(col, Running()).add(chunk[col])
    except UndecodableTopicError as e:
        return fail(f"{e}\nLoad the topic's .msg definitions first (resurrector.load_decoders(path)).")

    print(json.dumps({
        "bag": str(bf.path), "topic": args.topic,
        "window": {"start_sec": start, "end_sec": end},
        # The average between the first and last message; none from fewer than two.
        "count": count, "rate_hz": (count - 1) / ((last - first) / 1e9) if count >= 2 and last > first else None,
        "fields": {name: r.result() for name, r in stats.items()},
    }, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
