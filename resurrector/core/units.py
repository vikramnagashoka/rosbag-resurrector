"""Settings people write as decimals, against the whole nanoseconds and
measured numbers of a bag.

``4.1 * 1e9`` is 4,099,999,999.9999995. Cut with ``int()``, or compared as it
is, it leaves out the message at 4.1 s.
"""

from __future__ import annotations

import math
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal
from typing import Any, Literal

import numpy as np

FOREVER_NS = 2**63 - 1  # the last time a table can hold
NO_LIMIT = "no limit"  # an infinite one in JSON, which has no infinity

#: While a command runs, the flag of each setting it takes (:mod:`resurrector.cli.app`).
FLAGS: ContextVar[Mapping[str, str]] = ContextVar("resurrector_flags", default={})
# What a function calls a setting that the commands have under another name.
_AS_A_COMMAND = {"sync": "sync_method", "sync_method": "sync", "tolerance_ms": "sync_tolerance_ms", "downsample_hz": "downsample",
                 "action_topics": "action_topic", "anchor": "sync_anchor"}


def called(name: str) -> str:
    """What the user set the setting ``name`` with: its flag in a command,
    else the name itself."""
    flags = FLAGS.get()
    return flags.get(name) or flags.get(_AS_A_COMMAND.get(name, "")) or name


@contextmanager
def settings_of_a_new_version() -> Iterator[None]:
    """In the block, :func:`called` says where a dataset version's settings come
    from: they are fixed when it is made, so the export takes none of them."""
    names = {"sync_anchor": "sync_anchor", "anchor": "sync_anchor", "tolerance_ms": "sync_tolerance_ms", "downsample_hz": "downsample",
             "allow_any_action": "allow_any_action"}
    flags = FLAGS.get()
    made_with = " (`dataset add-version`)" if flags else ""
    token = FLAGS.set({**flags, **{
        name: (f"--{flag.replace('_', '-')}" if flags else name) + f" of a new version{made_with}" for name, flag in names.items()}})
    try:
        yield
    finally:
        FLAGS.reset(token)


@contextmanager
def calling(**names: str) -> Iterator[None]:
    """In the block, :func:`called` gives each of ``names`` the name that the
    function run has for it: ``calling(tolerance_ms="sync_tolerance_ms")``.
    A command's flag, or an outer block, comes first."""
    flags = FLAGS.get()
    token = FLAGS.set({**{name: flags.get(theirs) or theirs for name, theirs in names.items()}, **flags})
    try:
        yield
    finally:
        FLAGS.reset(token)


def _limit_ns(value: float, scale: int, bound: Literal["min", "max"]) -> int:
    """First whole nanosecond inside a decimal limit.

    A duration of 1 ns meets a 1.1 ns maximum but misses a 1.1 ns minimum.
    Convert the written decimal before rounding so that 1.001 ms stays
    inclusive in either direction.
    """
    ns = max(min(Decimal(str(value)) * scale, FOREVER_NS), -FOREVER_NS)
    return math.ceil(ns) if bound == "min" else math.floor(ns)


def sec_to_ns(sec: float, *, bound: Literal["min", "max"] | None = None) -> int:
    """Nearest whole nanosecond (or inward at a limit), infinity as :data:`FOREVER_NS`."""
    if bound is not None:
        return _limit_ns(sec, 1_000_000_000, bound)
    return round(max(min(sec * 1e9, FOREVER_NS), -FOREVER_NS))


def ms_to_ns(ms: float, *, bound: Literal["min", "max"] | None = None) -> int:
    """:func:`sec_to_ns` for milliseconds."""
    if bound is not None:
        return _limit_ns(ms, 1_000_000, bound)
    return round(max(min(ms * 1e6, FOREVER_NS), -FOREVER_NS))


def limit_as_json(limit: float | None) -> float | str | None:
    """A limit as JSON files and answers have it."""
    return NO_LIMIT if limit == math.inf else limit


def read_limit(name: str, value: Any) -> float:
    """A limit called ``name`` as a float, from any way to give one: a
    number, one as text, and ``"no limit"``, which is what files and answers
    have for an infinite one.

    Raises:
        ValueError: It is NaN, under 0, or isn't a limit.
    """
    number_given = value
    if isinstance(value, str):
        try:
            number_given = math.inf if value.strip().casefold() == NO_LIMIT else float(value)
        except ValueError:
            pass
    try:
        return number(name, number_given)
    except ValueError:
        raise ValueError(f'{called(name)} must be a number, 0 or more, or "{NO_LIMIT}", got {value!r}') from None


def at_most(value: Any, limit: float) -> Any:
    """``value <= limit``, also when only float error puts it past the limit:
    1.0 to 1.1 is 10%, but 0.10000000000000009. For a number or a NumPy array."""
    return value <= limit + abs(limit) * 1e-9


def number(name: str, value: Any, least: float | None = 0, finite: bool = False) -> float:
    """``value`` as a float, for a setting called ``name``. Infinity is one,
    no limit, unless it has to be ``finite``.

    Raises:
        ValueError: It is NaN, isn't a number, or is under ``least``. NaN is
            neither over nor under any limit, so a check would pass or fail everything.
    """
    try:
        x = float("nan") if isinstance(value, (str, bytes, bool, np.bool_)) else float(value)
    except (TypeError, ValueError, OverflowError):
        x = float("nan")
    if not math.isfinite(x) and (finite or x != x) or (least is not None and x < least):
        raise ValueError(f"{called(name)} must be a {'finite ' if finite else ''}number"
                         f"{'' if least is None else f', {least:g} or more'}, got {value!r}")
    return x


def whole_number(name: str, value: Any, least: int = 1) -> int:
    """``value`` as an int, for a setting called ``name`` that counts rows,
    points or messages: ``1e5`` is one, ``2.5``, infinity and True aren't.

    Raises:
        ValueError: It isn't a whole number, or is under ``least``.
    """
    try:
        if number(name, value, least, finite=True).is_integer():
            return int(value)
    except ValueError:
        pass
    raise ValueError(f"{called(name)} must be a whole number, {least} or more, got {value!r}")
