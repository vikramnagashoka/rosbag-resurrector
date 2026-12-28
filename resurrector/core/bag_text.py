"""How messages and tables name bags and give rates, and what a result shows in a notebook."""

from __future__ import annotations

import math
import os
from collections import Counter
from collections.abc import Iterable
from dataclasses import fields
from pathlib import Path
from typing import Any


def short_names(paths: Iterable[str | os.PathLike]) -> dict[str, str]:
    """A name for each path that no other one has: the file name, or as much
    of the end of the path as it takes (``monday/bag_0.mcap``).

    rosbag2 calls every recording in its own folder ``<folder>_0.mcap``, and
    robots reuse names, so file names alone repeat.
    """
    left = {os.fspath(p): Path(p).parts for p in paths}
    names: dict[str, str] = {}
    depth = 1
    while left:
        ends = Counter(parts[-depth:] for parts in left.values())
        for path, parts in list(left.items()):
            if ends[parts[-depth:]] == 1 or depth >= len(parts):
                names[path] = str(Path(*parts[-depth:])) if parts else path
                del left[path]
        depth += 1
    return names


def length_text(sec: float) -> str:
    """How long something lasts: ``4.2s``, and under a second with the two
    digits that count, so a bag of 40 ms isn't ``0.0s`` long."""
    return f"{rate_text(sec)}s"


def sec_text(sec: float, decimals: int = 2) -> str:
    """Seconds as text, without the unit: with ``decimals`` decimals, and a
    small number with as many as show two of its digits, so 3 ms isn't ``0.00``.
    The last is a nanosecond's. (``secText`` in the dashboard's format.ts.)"""
    if 0 < abs(sec) < 1:
        decimals = min(max(decimals, 1 - math.floor(math.log10(abs(sec)))), 9)
    return f"{sec:.{decimals}f}"


def time_text(sec: float, span: float | None = None) -> str:
    """A time, as :func:`sec_text`. In a window of ``span`` seconds, with enough
    decimals to tell its two ends apart (``fmtSec`` in the dashboard's format.ts)."""
    if span is None:
        return f"{sec_text(sec)}s"
    return f"{sec:.{2 if span >= 1 else 3 if span >= 0.1 else 4 if span >= 0.01 else 6}f}s"


def rate_text(hz: float) -> str:
    """A rate as text, without the unit: one decimal, and under 1 Hz two
    digits that count, so a camera with a frame every 80 s isn't at 0.0 Hz."""
    if hz >= 0.95 or not hz > 0:
        return f"{hz:.1f}"
    return f"{hz:.{1 - math.floor(math.log10(hz))}f}".rstrip("0")


def window_text(window: dict[str, float]) -> str:
    """``14.00s–15.20s``"""
    start, end = window["start_sec"], window["end_sec"]
    return f"{time_text(start, end - start)}–{time_text(end, end - start)}"


def short_repr(self: Any) -> str:
    """The ``__repr__`` of a dataclass of results. A notebook prints it for a
    cell's last line, and a result can hold an image, a page of HTML or a
    thousand topics: long text, lists and mappings give their size instead."""
    return f"{type(self).__name__}({', '.join(f'{f.name}={_short(getattr(self, f.name))}' for f in fields(self) if f.repr)})"


def _short(value: Any, most: int = 32) -> str:
    """``value``, a mapping of up to ``most`` entries and a list of a quarter as
    many in full. What is inside them has a quarter of that again."""
    if isinstance(value, (str, bytes, bytearray)) and len(value) > 300:
        return f"{value[:100]!r}... <{len(value):,} {'characters' if isinstance(value, str) else 'bytes'}>"
    if isinstance(value, dict) and value:
        return (f"<{len(value):,} entries>" if len(value) > most else
                "{" + ", ".join(f"{k!r}: {_short(v, most // 4)}" for k, v in value.items()) + "}")
    if isinstance(value, (list, tuple)) and value:
        return (f"<{len(value):,} items>" if len(value) > most // 4 else
                "[" + ", ".join(_short(v, most // 4) for v in value) + "]")
    return repr(value)


def no_rate_text(count: int) -> str:
    """Why a topic with ``count`` messages has no rate."""
    return f"none ({'no messages' if count == 0 else '1 message' if count == 1 else f'{count:,} messages at one time'})"


def rates_apart(a: float, b: float) -> tuple[str, str]:
    """Two different rates as text that differs: :func:`rate_text`, or as many
    decimals as it takes, so no message says that 0.1 Hz is below 0.1 Hz."""
    texts = rate_text(a), rate_text(b)
    for digits in range(2, 10):
        if texts[0] != texts[1]:
            return texts
        texts = f"{a:.{digits}f}", f"{b:.{digits}f}"
    return texts if texts[0] != texts[1] else (repr(a), repr(b))
