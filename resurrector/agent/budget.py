"""The output contract for agent tools.

> A tool's output is bounded by a configured size, not by bag, topic or
> export size.

Next to the memory contract: memory is bounded by chunk size, and what a
tool hands back to an agent is bounded by bytes. Each tool caps its own
lists first (topics 200, issues 50, events 50, series rows derived from
the budget). :func:`finalize` is the last guard: it measures the result as
it is sent (``json.dumps`` defaults, so non-ASCII text counts as its
``\\uXXXX`` escapes), halves the biggest list or topic mapping until it
fits, then lists nested inside entries, and records every trim so the
agent knows there is more and which argument gets it.

Anything bigger than a preview (synced tables, exports, frames) goes to a
file under the output folder; the result carries the path.
"""

from __future__ import annotations

import copy
import json
import math
import os
from typing import Any

DEFAULT_MAX_BYTES = 24 * 1024
MAX_BYTES_ENV = "RESURRECTOR_AGENT_MAX_BYTES"

# Strings from the bag (frame ids, log text, string fields) are untrusted
# and can be long; anything over this is cut. Paths and our own hints are
# exempt, since cutting them breaks the follow-up call.
STRING_CAP = 200
_EXEMPT_STRING_KEYS = {"path", "bag", "output", "hint", "message", "command", "file", "where", "reason",
                       "payload_note"}  # export: our text plus the bag path


def max_bytes() -> int:
    """The byte budget for one result (``RESURRECTOR_AGENT_MAX_BYTES``, default 24 KB)."""
    raw = os.environ.get(MAX_BYTES_ENV, "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_BYTES
    return value if value >= 2048 else DEFAULT_MAX_BYTES


def cap_list(items: list, cap: int, hint: str) -> tuple[list, dict[str, Any]]:
    """Keep the first ``cap`` items; describe what was dropped.

    Returns:
        ``(kept, meta)`` where ``meta`` is ``{"total": n}`` plus
        ``"truncated": True`` and ``"hint"`` when items were dropped.
    """
    meta: dict[str, Any] = {"total": len(items)}
    if len(items) > cap:
        meta["truncated"] = True
        meta["hint"] = hint
        return items[:cap], meta
    return items, meta


def round_sig(x: Any, digits: int = 6) -> Any:
    """Round a float to ``digits`` significant digits; pass everything else through.

    NaN and infinities become ``None`` so the result stays valid JSON.
    """
    if isinstance(x, bool) or not isinstance(x, float):
        return x
    if math.isnan(x) or math.isinf(x):
        return None
    if x == 0.0:
        return 0.0
    return round(x, digits - 1 - int(math.floor(math.log10(abs(x)))))


def clip_strings(obj: Any, key: str | None = None) -> Any:
    """Cut long strings to :data:`STRING_CAP` characters, recursively."""
    if isinstance(obj, str):
        if key is not None and (key in _EXEMPT_STRING_KEYS or key.endswith(("_path", "_command", "_hint"))):
            return obj
        if len(obj) > STRING_CAP:
            return obj[: STRING_CAP - 3] + "..."
        return obj
    if isinstance(obj, dict):
        return {k: clip_strings(v, k) for k, v in obj.items()}
    if isinstance(obj, list):
        return [clip_strings(v, key) for v in obj]
    return obj


def _size(obj: Any) -> int:
    """Bytes of ``obj`` as ``resurrector tool`` and the MCP server send it.

    Both write ``json.dumps(result, default=str)``: ASCII only (a CJK
    character costs 6 bytes as ``\\uXXXX``) with ", " and ": " separators.
    """
    return len(json.dumps(obj, default=str))


# A dict of scalars with at least this many keys is a mapping of like items
# (topic -> score) and may lose entries; smaller ones are records (a window).
MAPPING_MIN_KEYS = 8


def _is_columns(v: Any) -> bool:
    """A dict of equal-length lists (read_series columns), trimmed together."""
    if not (isinstance(v, dict) and v and all(isinstance(c, list) for c in v.values())):
        return False
    lengths = {len(c) for c in v.values()}
    return len(lengths) == 1 and lengths.pop() > 1


def _is_mapping(v: Any) -> bool:
    return (isinstance(v, dict) and len(v) >= MAPPING_MIN_KEYS
            and all(x is None or isinstance(x, (str, int, float, bool)) for x in v.values()))


def _length(v: Any) -> int:
    return len(next(iter(v.values()))) if _is_columns(v) else len(v)


def _halve(v: Any) -> Any:
    keep = _length(v) // 2
    if isinstance(v, list):
        return v[:keep]
    if _is_columns(v):
        return {c: col[:keep] for c, col in v.items()}
    return dict(list(v.items())[:keep])  # a mapping: its first entries kept


def _candidates(result: dict[str, Any]) -> list[tuple[str, Any]]:
    """Trimmable top-level values: lists, column dicts and mappings, each with more than one item."""
    return [(k, v) for k, v in result.items()
            if ((isinstance(v, list) and len(v) > 1) or _is_columns(v) or _is_mapping(v))]


def _nested(obj: Any, path: tuple = ()) -> list[tuple[tuple, Any]]:
    """Lists and column dicts with more than one item below the top level, with their paths."""
    out = []
    items = obj.items() if isinstance(obj, dict) else enumerate(obj) if isinstance(obj, list) else ()
    for k, v in items:
        if isinstance(v, (list, dict)):
            if path and ((isinstance(v, list) and len(v) > 1) or _is_columns(v)):
                out.append(((*path, k), v))
            out.extend(_nested(v, (*path, k)))
    return out


_TRIM_HINT = ("Output was trimmed to fit the agent budget. Narrow the time window or the "
              "field list, or use export to get everything in a file.")


def finalize(result: dict[str, Any], budget: int | None = None) -> dict[str, Any]:
    """Make ``result`` fit the byte budget; record any trim in ``result["budget"]``.

    The record counts toward the budget. A result finalized before (the MCP
    server adds fields to a finished result) keeps its earlier trims, each
    with the list's original ``total``.
    """
    budget = budget or max_bytes()
    result = clip_strings(result)
    prior = result.pop("budget", None)
    trimmed: dict[str, dict[str, int]] = {}
    if isinstance(prior, dict) and isinstance(prior.get("trimmed"), dict):
        trimmed.update(prior["trimmed"])

    def with_record(force: bool = False) -> dict[str, Any]:
        if not (trimmed or prior is not None or force):
            return result
        return {**result, "truncated": True,
                "budget": {"max_bytes": budget, "trimmed": trimmed, "hint": _TRIM_HINT}}

    while _size(with_record()) > budget:
        cands = _candidates(result)
        if not cands:
            break
        key, value = max(cands, key=lambda item: _size(item[1]))
        info = trimmed.setdefault(key, {"total": _length(value)})
        result[key] = _halve(value)
        info["kept"] = _length(result[key])
    # Still over with every top-level list down to one item: one entry holds
    # a long list of its own (a QC bag's issues). Halve the biggest nested one.
    while _size(with_record()) > budget:
        nested = _nested(result)
        if not nested:
            break
        path, value = max(nested, key=lambda item: _size(item[1]))
        parent = result
        for k in path[:-1]:
            parent = parent[k]
        label = ".".join(str(k) for k in path)
        info = trimmed.setdefault(label, {"total": _length(value)})
        parent[path[-1]] = _halve(value)
        info["kept"] = _length(parent[path[-1]])
    # A fleet report can still be too big with a single long path in
    # each preview. Preserve the verdict and complete counts, then give
    # priority to a failed contract over advisory fleet detail.
    if "bags_total" in result and "summary" in result:
        for key in ("fleet_issues", "bags", "contract_results"):
            if _size(with_record()) <= budget:
                break
            if result.get(key):
                info = trimmed.setdefault(key, {"total": len(result[key])})
                result[key] = []
                info["kept"] = 0
                result["hint"] = "Pass a narrower folder or an individual bag for details."
    return with_record(force=_size(result) > budget)


def finalize_error(result: dict[str, Any], budget: int | None = None) -> dict[str, Any]:
    """Make an ``{"error": {...}}`` result fit the byte budget; record any trim in ``error["budget"]``.

    Strings are cut as in :func:`finalize`, except inside ``follow_up``:
    those are calls to copy, and a cut topic name names no topic. While the
    result (record included) is over the budget, in order: the error's own
    lists are halved, longest first (``choices`` stays whole); topic lists of
    health-check follow-ups are halved (fewer topics is still a valid call);
    ``follow_up`` is dropped (export and sync follow-ups repeat the agent's
    own arguments, which can't be cut without changing the call; the hint
    still says what to call); long strings are cut to 1,000 characters.
    """
    budget = budget or max_bytes()
    err = result.get("error")
    if not isinstance(err, dict):
        return result
    follow = copy.deepcopy(err.get("follow_up"))
    result = clip_strings({**result, "error": {k: v for k, v in err.items() if k != "follow_up"}})
    err = result["error"]
    if follow is not None:
        err["follow_up"] = follow
    prior = err.pop("budget", None)
    trimmed: dict[str, dict[str, int]] = {}
    if isinstance(prior, dict) and isinstance(prior.get("trimmed"), dict):
        trimmed.update(prior["trimmed"])

    def size() -> int:
        if not (trimmed or prior is not None):
            return _size(result)
        return _size({**result, "error": {**err, "truncated": True, "budget": {
            "max_bytes": budget, "trimmed": trimmed, "hint": _ERROR_TRIM_HINT}}})

    def halve(container: dict, key: str, label: str) -> None:
        items = container[key]
        info = trimmed.setdefault(label, {"total": len(items)})
        info["kept"] = len(items) // 2
        container[key] = items[: len(items) // 2]

    while size() > budget:
        lists = [k for k, v in err.items() if isinstance(v, list) and len(v) > 1 and k != "choices"]
        if not lists:
            break
        key = max(lists, key=lambda k: len(err[k]))
        halve(err, key, key)
    for choice, call in list((err.get("follow_up") or {}).items()):
        args = call.get("args") if isinstance(call, dict) and call.get("tool") == "health_check" else None
        while (isinstance(args, dict) and isinstance(args.get("topics"), list) and len(args["topics"]) > 1
               and size() > budget):
            halve(args, "topics", f"follow_up.{choice}.args.topics")
    if size() > budget and "follow_up" in err:
        del err["follow_up"]
        trimmed["follow_up"] = {"total": 1, "kept": 0}
    if size() > budget:
        for k, v in list(err.items()):
            if isinstance(v, str) and len(v) > 1000:
                err[k] = v[:997] + "..."
                trimmed[k] = {"total": len(v), "kept": 1000}
    if trimmed or prior is not None or _size(result) > budget:
        err["truncated"] = True
        err["budget"] = {"max_bytes": budget, "trimmed": trimmed, "hint": _ERROR_TRIM_HINT}
    return result


_ERROR_TRIM_HINT = "This error was trimmed to fit the agent budget; the hint still says what to do."
