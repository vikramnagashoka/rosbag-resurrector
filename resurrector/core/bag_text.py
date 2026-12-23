"""How messages name bags, give rates and say why a bag can't be opened (the CLI, contract, qc)."""

from __future__ import annotations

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


def rates_apart(a: float, b: float) -> tuple[str, str]:
    """Two different rates as text that differs: one decimal, or as many as
    it takes, so no message says that 0.1 Hz is below 0.1 Hz."""
    for digits in range(1, 10):
        texts = f"{a:.{digits}f}", f"{b:.{digits}f}"
        if texts[0] != texts[1]:
            return texts
    return repr(a), repr(b)


def open_problem(e: Exception) -> str:
    """Why a bag didn't open, as a sentence without the exception's name."""
    if isinstance(e, OSError) and e.strerror:
        return f"{e.strerror}: {os.fsdecode(e.filename)}" if e.filename is not None else e.strerror
    return str(e) or type(e).__name__
