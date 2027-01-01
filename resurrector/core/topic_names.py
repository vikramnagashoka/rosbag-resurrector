"""Names made from topic names: column prefixes, file names, dataset keys.

``/imu/data`` becomes ``imu_data``. That isn't unique: ``/a/b`` and
``/a_b`` both give ``a_b``, and the second used to overwrite the first's
columns or file. :func:`safe_names` names a whole list of topics at once,
so every topic in it keeps its own data.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Container, Iterator
from contextvars import ContextVar
from typing import Any, Callable, Iterable

log = logging.getLogger("resurrector.core.topic_names")

_said: ContextVar[set[Any] | None] = ContextVar("resurrector_said", default=None)


@contextlib.contextmanager
def say_once(said: set[Any] | None = None) -> Iterator[None]:
    """What asks :func:`said_before` warns once in the block, which is one
    export: it names the same topics again for every split or bag. ``said``
    is :func:`said_here` of a block that this goes on with."""
    token = _said.set(set() if said is None else said)
    try:
        yield
    finally:
        _said.reset(token)


def said_here() -> set[Any] | None:
    """What this :func:`say_once` block has warned of."""
    return _said.get()


def said_before(what: Any) -> bool:
    """Whether this :func:`say_once` block has warned of ``what``. If not, it has now."""
    said = _said.get()
    if said is None or what not in said:
        if said is not None:
            said.add(what)
        return False
    return True


def topic_list(topics: Iterable[str] | None, name: str = "topics", may_be_empty: bool = False) -> list[str] | None:
    """What a caller gave as ``topics``, as a list, or None for every topic. Any collection of names is
    fine: a set, a dict's keys, a NumPy array, a Polars column, a generator.

    Raises:
        TypeError: It is one name, which would be read as its letters, or holds something else than names.
        ValueError: It is empty: only None is every topic.
    """
    if topics is None:
        return None
    if isinstance(topics, str):
        raise TypeError(f"{name} must be a list of topic names, not one string: pass [{topics!r}].")
    try:
        names = list(topics)
    except TypeError:
        names = [None]
    if not all(isinstance(t, str) for t in names):
        raise TypeError(f"{name} must be a list of topic names, not {topics!r}.")
    if not names and not may_be_empty:
        raise ValueError("No topics selected. Name at least one, or leave topics out for all of them.")
    return [str(t) for t in names]  # not NumPy's text, which json can't write


def anchor_name(anchor: Any) -> str | None:
    """What a caller gave as the ``anchor`` of a sync, or ValueError when that can't be a topic's name."""
    if anchor is None or (anchor and isinstance(anchor, str)):
        return anchor
    raise ValueError(f"The anchor must be the name of a topic, not {anchor!r}. "
                     f"Leave it out for the topic with the most messages.")


def not_synced(anchor: str, topics: Iterable[str]) -> str:
    """What to say of an ``anchor`` that isn't one of the ``topics`` synced to it."""
    return f"The anchor {anchor} isn't one of the synced topics: {', '.join(dict.fromkeys(topics))}."


def comma_note(missing: Iterable[str], available: Container[str]) -> str:
    """What to add when a topic the bag doesn't have is several of its topics with commas between them."""
    joined = any("," in t and all(name.strip() in available for name in t.split(",")) for t in missing)
    return " Give each topic on its own, not joined with commas." if joined else ""


def safe_name(topic: str) -> str:
    """``/imu/data`` -> ``imu_data``. For one topic on its own; use
    :func:`safe_names` when several topics share a table or a folder."""
    return topic.lstrip("/").replace("/", "_")


def free_name(name: str, taken: Container[str]) -> str:
    """``name``, or ``name_2``, ``name_3``, ... if it is in ``taken``, which are
    casefolded: names that differ only in case are one file on macOS and Windows."""
    free, n = name, 1
    while free.casefold() in taken:
        n += 1
        free = f"{name}_{n}"
    return free


def safe_names(
    topics: Iterable[str],
    *,
    files: bool = False,
    flatten: Callable[[str], str] = safe_name,
    quiet: bool = False,
) -> dict[str, str]:
    """A name for each topic, no two the same.

    Each is ``flatten(topic)``, unless topics clash. Then the first of them
    in alphabetical order keeps it and the others get ``_2``, ``_3``, ...,
    and a warning says which topic got which name. The names depend on
    which topics are in the list, not on their order, so exporting the same
    topics again gives the same names, as files and as a synced table's
    columns. Names that differ only in case clash too: they are one file, or
    one array of a Zarr store, on macOS and Windows. A name that is empty or
    only dots becomes ``topic``.

    Args:
        topics: Topic names. Repeats are fine.
        files: The names become files or folders, and the warning says so.
        flatten: How to turn one topic into a name.
        quiet: Don't log the warning (the caller already did).
    """
    topics = list(dict.fromkeys(topics))
    names = {t: n if (n := flatten(t)).strip(".") else "topic" for t in topics}
    wanted: dict[str, list[str]] = {}
    for topic in sorted(topics):
        wanted.setdefault(names[topic].casefold(), []).append(topic)
    taken = set(wanted)
    for clashing in wanted.values():
        for topic in clashing[1:]:
            names[topic] = free_name(names[topic], taken)
            taken.add(names[topic].casefold())
        if len(clashing) > 1 and not quiet:
            named = ", ".join(f"{t} -> {names[t]}" for t in clashing)
            if said_before(named):
                continue
            log.warning("%s would get the same %sname, so they are named: %s.",
                        " and ".join(clashing), "file " if files else "", named)
    return names


def renamed(topics: Iterable[str], flatten: Callable[[str], str] = safe_name) -> dict[str, str]:
    """:func:`safe_names` of all ``topics`` if it changed any one's plain
    name, else ``{}``: what a result has to say about its names."""
    names = safe_names(topics, flatten=flatten, quiet=True)
    return names if any(name != flatten(t) for t, name in names.items()) else {}


def topic_of_column(column: str, names: dict[str, str]) -> str | None:
    """The topic a synced column belongs to, or None (``timestamp_ns``).

    ``names`` is what :func:`safe_names` gave the synced topics. The longest
    matching prefix wins: ``/a`` owns ``a__x`` but not ``a__b__x`` when
    ``/a/_b`` is there too.
    """
    found = [t for t, name in names.items() if column.startswith(f"{name}__")]
    return max(found, key=lambda t: len(names[t]), default=None)
