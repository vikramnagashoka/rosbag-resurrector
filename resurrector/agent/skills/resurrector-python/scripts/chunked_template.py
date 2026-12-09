"""Stream one topic of a bag in chunks and print per-field statistics as JSON.

Memory stays bounded by --chunk-size rows, whatever the size of the bag or
topic: each chunk is folded into running totals and dropped. Copy this file
and change ``Running.add`` (or what ``main`` folds) for your own analysis.

Usage::

    python chunked_template.py run.mcap /imu/data
    python chunked_template.py run.mcap /imu/data --fields linear_acceleration.x --start 10 --end 20

``--start``/``--end`` are seconds from the bag's first message, the time
base the agent tools use. Output: count, rate, and per numeric field its
count, min, max, mean, std and nulls (the same numbers as the
``topic_stats`` tool).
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
        self.n, self.mean, self.m2, self.lo, self.hi, self.nulls = 0, 0.0, 0.0, math.inf, -math.inf, 0

    def add(self, values: pl.Series) -> None:
        values = values.cast(pl.Float64, strict=False)
        self.nulls += int(values.null_count() + values.is_nan().sum())
        values = values.drop_nulls().drop_nans()
        if values.len() == 0:
            return
        n_b, mean_b = values.len(), float(values.mean())
        m2_b = float(((values - mean_b) ** 2).sum())
        n = self.n + n_b
        delta = mean_b - self.mean
        self.mean += delta * n_b / n
        self.m2 += m2_b + delta * delta * self.n * n_b / n
        self.n = n
        self.lo = min(self.lo, float(values.min()))
        self.hi = max(self.hi, float(values.max()))

    def result(self) -> dict:
        if not self.n:
            return {"count": 0, "min": None, "max": None, "mean": None, "std": None, "nulls": self.nulls}
        return {"count": self.n, "min": self.lo, "max": self.hi, "mean": self.mean,
                "std": math.sqrt(self.m2 / self.n), "nulls": self.nulls}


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
        print(f"No topic {args.topic} in {args.bag}. Topics: {', '.join(bf.topic_names)}", file=sys.stderr)
        return 1
    start = args.start if args.start is not None else 0.0
    end = args.end if args.end is not None else bf.duration_sec
    windowed = args.start is not None or args.end is not None
    view = bf.time_slice(start, end)[args.topic] if windowed else bf[args.topic]

    stats: dict[str, Running] = {}
    count = 0
    try:
        for chunk in view.iter_chunks(chunk_size=args.chunk_size):
            count += chunk.height
            numeric = [c for c, t in chunk.schema.items()
                       if c not in SKIP and t.is_numeric() and t != pl.Boolean]
            for col in args.fields or numeric:
                if col in chunk.columns:  # a field can be missing from some chunks
                    stats.setdefault(col, Running()).add(chunk[col])
    except UndecodableTopicError as e:
        print(f"{e}\nLoad the topic's .msg definitions first (resurrector.load_decoders(path)).",
              file=sys.stderr)
        return 1

    seconds = max(end - start, 1e-9)
    print(json.dumps({
        "bag": str(bf.path), "topic": args.topic,
        "window": {"start_sec": start, "end_sec": end},
        "count": count, "rate_hz": round(count / seconds, 3),
        "fields": {name: r.result() for name, r in stats.items()},
    }, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
