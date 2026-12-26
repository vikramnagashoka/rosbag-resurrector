"""How messages and tables name bags and give rates."""

from __future__ import annotations

import math
import os
from collections import Counter
from collections.abc import Iterable
from pathlib import Path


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


def rate_text(hz: float) -> str:
    """A rate as text, without the unit: one decimal, and under 1 Hz two
    digits that count, so a camera with a frame every 80 s isn't at 0.0 Hz."""
    if hz >= 0.95 or not hz > 0:
        return f"{hz:.1f}"
    return f"{hz:.{1 - math.floor(math.log10(hz))}f}".rstrip("0")


def rates_apart(a: float, b: float) -> tuple[str, str]:
    """Two different rates as text that differs: :func:`rate_text`, or as many
    decimals as it takes, so no message says that 0.1 Hz is below 0.1 Hz."""
    texts = rate_text(a), rate_text(b)
    for digits in range(2, 10):
        if texts[0] != texts[1]:
            return texts
        texts = f"{a:.{digits}f}", f"{b:.{digits}f}"
    return texts if texts[0] != texts[1] else (repr(a), repr(b))
