"""Which part of a job is being read: a split, or one of several bags.

The sync, the readers and the writers log what they find in the one bag they
have. An export of several bags or splits runs them once for each, and "/x
has no messages in this range" doesn't say in which. A line logged inside
:func:`naming` starts with the part's name when its module's logger comes
from :func:`part_logger`.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from functools import partial
from typing import TypeVar

_PART: ContextVar[tuple[str, str]] = ContextVar("resurrector_part", default=("", ""))
_UNSAID: ContextVar[bool] = ContextVar("resurrector_unsaid", default=False)

_T = TypeVar("_T")


def part_name(split: str = "", bag: str = "") -> str:
    """How a line about it starts: ``Split 'val': `` or ``run_2.mcap: ``, or nothing."""
    return f"Split {split!r}: " if split else f"{bag}: " if bag else ""


@contextmanager
def naming(*, split: str = "", bag: str = "") -> Iterator[None]:
    """Name this split or bag in what is logged in the block, or neither."""
    token = _PART.set((split, bag))
    try:
        yield
    finally:
        _PART.reset(token)


def named(items: Iterable[_T], *, bag: str) -> Iterator[_T]:
    """``items``, each read inside :func:`naming`."""
    return _each_in(partial(naming, bag=bag), items)


def _each_in(block: Callable[[], AbstractContextManager], items: Iterable[_T]) -> Iterator[_T]:
    """``items``, each read inside ``block``. (A generator that yields in one
    would have what its caller logs in between in it, too.)"""
    it, done = iter(items), object()
    while True:
        with block():
            item = next(it, done)
        if item is done:
            return
        yield item


@contextmanager
def unsaid() -> Iterator[None]:
    """In the block, a :func:`part_logger` logs nothing: it is a look at what
    another read says."""
    token = _UNSAID.set(True)
    try:
        yield
    finally:
        _UNSAID.reset(token)


def said_before(items: Iterable[_T]) -> Iterator[_T]:
    """``items``, each read inside :func:`unsaid`: an earlier pass over the same said it."""
    return _each_in(unsaid, items)


def here() -> str:
    """:func:`part_name` of the block's split or bag, to start an error with."""
    return part_name(*_PART.get())


def bag_here() -> str:
    """The bag that the block names, or ""."""
    return _PART.get()[1]


class _NamesThePart(logging.Filter):
    """Puts the name before the text. ``unnamed`` keeps the text's format
    string, by which :class:`resurrector.agent.tools._CoreWarnings` knows it.
    Drops it in an :func:`unsaid` block."""

    def filter(self, record: logging.LogRecord) -> bool:
        if name := here():
            record.unnamed = str(record.msg)
            record.msg, record.args = "%s%s", (name, record.getMessage())
        return not _UNSAID.get()


_NAMES_THE_PART = _NamesThePart()


def part_logger(name: str) -> logging.Logger:
    """The logger ``name``, for a module that logs about the bag it reads."""
    logger = logging.getLogger(name)
    logger.addFilter(_NAMES_THE_PART)  # once, however often it's called
    return logger
