"""Settings people write as decimals, against the whole nanoseconds and
measured numbers of a bag.

``4.1 * 1e9`` is 4,099,999,999.9999995. Cut with ``int()``, or compared as it
is, it leaves out the message at 4.1 s.
"""

from __future__ import annotations

import math
from typing import Any

FOREVER_NS = 2**63 - 1  # the last time a table can hold
NO_LIMIT = "no limit"  # an infinite one in JSON, which has no infinity


def sec_to_ns(sec: float) -> int:
    """The nearest whole nanosecond, infinity as :data:`FOREVER_NS`."""
    return round(max(min(sec * 1e9, FOREVER_NS), -FOREVER_NS))


def ms_to_ns(ms: float) -> int:
    """:func:`sec_to_ns` for milliseconds."""
    return round(max(min(ms * 1e6, FOREVER_NS), -FOREVER_NS))


def limit_as_json(limit: float | None) -> float | str | None:
    """A limit as JSON files and answers have it."""
    return NO_LIMIT if limit == math.inf else limit


def limit_from_json(limit: float | str | None) -> Any:
    """What :func:`limit_as_json` wrote, as a number again."""
    return math.inf if limit == NO_LIMIT else limit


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
        x = float("nan") if isinstance(value, (str, bool)) else float(value)
    except (TypeError, ValueError, OverflowError):
        x = float("nan")
    if not math.isfinite(x) and (finite or x != x) or (least is not None and x < least):
        raise ValueError(f"{name} must be a {'finite ' if finite else ''}number"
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
    raise ValueError(f"{name} must be a whole number, {least} or more, got {value!r}")
