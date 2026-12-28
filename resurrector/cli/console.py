"""The console the commands print to, and the tables.

Three things Rich's own get wrong for a command line tool:

- Into a pipe or a file it lays tables out for 80 columns and cuts what
  doesn't fit, so ``resurrector list | grep`` missed names and scores that
  are there. Here only a terminal has a width.
- A stream that can't encode a character (a Latin-1 terminal, a file name
  that isn't valid UTF-8) ends the command in ``UnicodeEncodeError``.
  :func:`tolerant_streams` prints an ASCII stand-in instead.
- On a terminal a cell that doesn't fit loses its end, and names differ
  there: ``rosbag2_2026_12_25-10_00_00_1…`` twice. :class:`Table` goes on in
  the next line.
"""

from __future__ import annotations

import codecs
import sys
from typing import Any

from rich.console import Console as _Console
from rich.console import ConsoleDimensions
from rich.table import Table as _Table

# Wider than any table; a table is still only as wide as what's in it.
_NO_WIDTH = 100_000

_ASCII = {
    "—": "-", "–": "-", "─": "-", "━": "-", "…": "...", "→": "->", "•": "*", "·": "*", "×": "x",
    "█": "#", "░": ".", "Δ": "delta ", "σ": " sigma", "≥": ">=", "≤": "<=", "±": "+/-", "’": "'",
}


class Console(_Console):
    """``rich.console.Console`` that cuts and wraps nothing unless it prints to a terminal."""

    def __init__(self, *args: Any, **kwargs: Any):
        # A tag such as "task:fire:hose" is text, not an emoji code.
        kwargs.setdefault("emoji", False)
        super().__init__(*args, **kwargs)
        # Rich keeps COLUMNS as the width from here on. Some shells and CI
        # runners export it, but it describes a terminal, and for one Rich
        # reads it again on every print.
        self._width = kwargs.get("width")

    @property
    def to_terminal(self) -> bool:
        """Whether someone is looking at it. Not Rich's ``is_terminal``, which
        FORCE_COLOR turns on for a CI log too."""
        try:
            return self.file.isatty()
        except (AttributeError, ValueError):  # no isatty, or a closed file
            return False

    @property
    def size(self) -> ConsoleDimensions:
        if self._width is None and not self.to_terminal:
            return ConsoleDimensions(_NO_WIDTH, 25)
        return super().size


class Table(_Table):
    """``rich.table.Table`` whose cells wrap and are never cut, but in a ``no_wrap`` column."""

    def add_column(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("overflow", "ellipsis" if kwargs.get("no_wrap") else "fold")
        super().add_column(*args, **kwargs)


def _stand_in(e: UnicodeError) -> tuple[str, int]:
    if not isinstance(e, UnicodeEncodeError):
        raise e
    text = e.object[e.start:e.end]
    return "".join(_ASCII.get(c) or c.encode("ascii", "backslashreplace").decode() for c in text), e.end


codecs.register_error("resurrector.ascii", _stand_in)


def tolerant_streams() -> None:
    """Make stdout and stderr print what they can't encode as ASCII, for this process."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="resurrector.ascii")
