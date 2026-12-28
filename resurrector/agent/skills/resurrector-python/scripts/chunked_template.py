"""Stream one topic of a bag in chunks and print per-field statistics as JSON.

Memory stays bounded by --chunk-size rows, whatever the size of the bag or
topic: each chunk is folded into running totals and dropped. Copy this file
and change ``fold`` and ``result`` for your own analysis.

Usage::

    python chunked_template.py run.mcap /imu/data
    python chunked_template.py run.mcap /imu/data --fields linear_acceleration.x --start 10 --end 20

``--start``/``--end`` are seconds from the bag's first message, the time
base the agent tools use; a message at ``--end`` isn't in the window (unless
the bag ends there). Output: count, rate (null under 2 messages), and per
numeric field its count, min, max, mean, std, nulls and infinite values.
Only fields seen inside the window are counted. For a list field whose
first value comes later, use ``topic_stats`` to check the declared type.
"""

from __future__ import annotations

import argparse
import json
import math
import sys

import polars as pl

from resurrector import BagFrame
from resurrector.core.exceptions import UndecodableTopicError
from resurrector.core.streaming import FieldStats

SKIP = {"timestamp_ns", "header.stamp_sec", "header.stamp_nsec"}


def fold(stats: dict[str, FieldStats], chunk: pl.DataFrame, wanted: list[str]) -> None:
    """Add one chunk to the running totals. A field can start in a later chunk, or stop."""
    for name in wanted or [c for c in chunk.columns if c not in SKIP]:
        dtype = chunk.schema.get(name)
        if dtype is None or not dtype.is_numeric():
            continue
        field = stats.setdefault(name, FieldStats())
        if dtype.is_integer():
            field.add_integers(chunk[name])  # exact past 2**53, where a float isn't
        else:
            field.add(chunk[name].cast(pl.Float64).to_numpy())  # nulls as NaN


def result(st: FieldStats, messages: int) -> dict:
    """A message that has no value for the field, or NaN, is one of its nulls."""
    out = {"count": st.count, "min": st.min, "max": st.max, "mean": st.mean, "std": st.std}
    if not st.count:
        out = dict.fromkeys(out, None) | {"count": 0}
    out["nulls"] = messages - st.count - st.infinite
    return {**out, "inf": st.infinite} if st.infinite else out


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
    if args.chunk_size < 1:
        return fail("--chunk-size must be at least 1.")

    bf = BagFrame(args.bag)  # reads the bag's summary, not its messages
    if args.topic not in bf.topic_names:
        return fail(f"No topic {args.topic} in {args.bag}. Topics: {', '.join(bf.topic_names)}")
    dur = bf.duration_sec
    start = 0.0 if args.start is None else args.start
    end = dur if args.end is None else args.end
    if not (math.isfinite(start) and math.isfinite(end)) or start < 0 or end < 0:
        return fail(f"start and end are finite seconds from the bag's first message (0 to {dur:.9g} s).")
    if start > dur:
        return fail(f"start ({start} s) is after the bag ends ({dur:.9g} s).")
    if end < start:
        return fail(f"end ({end}) is before start ({start}).")
    end = min(end, dur)
    if start == end < dur:
        return fail(f"The window {start}-{end} s is empty: a message at end isn't in it.")
    view = bf.time_slice(start, end if end < dur else None)[args.topic]  # reads only that part of the file

    fields = list(dict.fromkeys(args.fields or []))
    stats: dict[str, FieldStats] = {}
    columns: dict[str, None] = {}  # the numeric ones so far, in order
    count, first, last = 0, None, None
    try:
        for chunk in view.iter_chunks(chunk_size=args.chunk_size):
            if chunk.height == 0:
                continue
            count += chunk.height
            first = chunk["timestamp_ns"][0] if first is None else first
            last = chunk["timestamp_ns"][-1]
            fold(stats, chunk, fields)
            columns.update({c: None for c, t in chunk.schema.items() if t.is_numeric() and c not in SKIP})
    except UndecodableTopicError as e:
        return fail(str(e))
    # Only now: a list that fills up late has no column before.
    if count and (missing := [f for f in fields if f not in stats]):
        return fail(f"No numeric field(s) {missing} on {args.topic} from {start:.9g} to {end:.9g} s. "
                    f"Numeric fields include: {', '.join(list(columns)[:30])}. "
                    "If a list field has no values in this window, check topic_stats or widen the window.")

    print(json.dumps({
        "bag": str(bf.path), "topic": args.topic,
        "window": {"start_sec": start, "end_sec": end},
        # The average between the first and last message; none from fewer than two.
        "count": count, "rate_hz": (count - 1) / ((last - first) / 1e9) if count >= 2 and last > first else None,
        "fields": {name: result(st, count) for name, st in stats.items()},
    }, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
