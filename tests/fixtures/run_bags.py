"""Small bags with one ``/signal`` topic (std_msgs/Float64), for comparing runs."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from mcap_ros2.writer import Writer

T0 = 1_700_000_000_000_000_000


def write_run(
    path: Path, samples: Iterable[tuple[float, float]], *, topic: str = "/signal", t0: int = T0,
) -> Path:
    """``samples`` are ``(seconds from the bag's start, value)``, in time
    order. ``/clock_tick`` starts the bag at 0 whatever the first sample is."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        writer = Writer(f)
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data")
        writer.write_message("/clock_tick", schema, {"data": 0.0}, t0, t0)
        for sec, value in samples:
            t = t0 + round(sec * 1e9)
            writer.write_message(topic, schema, {"data": value}, t, t)
        writer.finish()
    return path
