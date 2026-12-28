"""The output contract for agent tools.

> A tool's output is bounded by a configured size, not by bag, topic or
> export size.

Next to the memory contract: memory is bounded by chunk size, and what a
tool hands back to an agent is bounded by bytes. Each tool caps its own
lists first (topics 200, issues 50, events 50, series rows derived from
the budget). :func:`finalize` is the last guard: it measures the result as
it is sent (``json.dumps`` defaults, so non-ASCII text counts as its
``\\uXXXX`` escapes), halves the biggest list or topic mapping until it
fits, then lists nested inside entries.

Every cut list ``x``, whoever cut it, has ``x_total`` (how many there are),
``x_truncated: true`` and ``x_hint``, which names the argument of that tool
(or the other tool) that gets the rest. :func:`put_list` writes the three.

Numbers from the bag are never shortened to save bytes (:func:`exact`);
a result that would not fit has fewer rows. Numbers the tools work out
(means, rates) keep at least 10 significant digits.

Anything bigger than a preview (synced tables, exports, frames) goes to a
file under the output folder; the result carries the path.
"""

from __future__ import annotations

import copy
import json
import math
import os
from typing import Any, Callable, Union

DEFAULT_MAX_BYTES = 24 * 1024
MIN_MAX_BYTES = 2048  # what names the bag, the error and its hint
MAX_BYTES_ENV = "RESURRECTOR_AGENT_MAX_BYTES"

# Strings from the bag (frame ids, log text, string fields) are untrusted
# and can be long; anything over this is cut. Paths and our own hints are
# exempt, since cutting them breaks the follow-up call.
STRING_CAP = 200
_EXEMPT_STRING_KEYS = {"path", "bag", "output", "hint", "message", "command", "file", "where", "reason",
                       "topic", "topics", "anchor", "silent_topics", "topics_added", "topics_removed", "no_messages",
                       "notes",  # our text, cut to 500 where it is made
                       "payload_note",  # export: our text plus the bag path
                       "root", "a", "b", "bag_a", "bag_b", "contract",  # paths: find_bags, compare_bags, run_qc
                       "reasons",  # run_qc: our text; what it quotes from a bag is cut where it is made
                       "error",  # find_bags: what to do about a bag that doesn't open
                       "health_error"}  # info --json: and about one that is damaged in part


def max_bytes() -> int:
    """The byte budget for one result (``RESURRECTOR_AGENT_MAX_BYTES``, default 24 KB, at least 2 KB)."""
    return _setting()[0]


def _setting() -> tuple[int, str]:
    """The budget, and what is wrong with ``RESURRECTOR_AGENT_MAX_BYTES``, if anything."""
    raw = os.environ.get(MAX_BYTES_ENV, "").strip()
    try:
        value = int(raw or DEFAULT_MAX_BYTES)
    except ValueError:
        return DEFAULT_MAX_BYTES, f"{MAX_BYTES_ENV}={raw!r} isn't a whole number of bytes; using {DEFAULT_MAX_BYTES}"
    if value < MIN_MAX_BYTES:
        return MIN_MAX_BYTES, f"{MAX_BYTES_ENV}={raw} is under the least a result needs; using {MIN_MAX_BYTES}"
    return value, ""


def problem() -> str:
    """Why ``RESURRECTOR_AGENT_MAX_BYTES`` isn't used as it is set, or ""."""
    return _setting()[1]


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


def put_list(result: dict[str, Any], key: str, items: list | dict, cap: int | None,
             hint: str | Callable[[int], str], reserve: int | None = None, *, keep_one: bool = False) -> int:
    """Set ``result[key]`` to the first ``items`` (a list, or a mapping's entries) with its count.

    At most ``cap`` of them (None: no cap). With ``reserve``, also no more
    than fit the byte budget next to what ``result`` holds already, leaving
    ``reserve`` bytes for what comes after. With ``keep_one``, leave the
    first entry for finalize to size, so that the page advances even if
    that entry (e.g. a bag with 50 issues) needs trimming of its own.
    ``<key>_total`` is always set;
    a cut list also gets ``<key>_truncated`` and ``<key>_hint``. ``hint``
    may be a function of the number kept, for hints such as
    ``offset=<the next one>``. Returns the number kept.
    """
    pairs = [{k: v} for k, v in items.items()] if isinstance(items, dict) else items
    total = len(pairs)
    kept = total if cap is None else min(total, cap)

    def text(n: int) -> str:
        return hint(n) if callable(hint) else hint

    if reserve is not None:
        cut = {f"{key}_truncated": True, f"{key}_hint": text(kept)}
        used = _size(clip_strings({**result, key: [], f"{key}_total": total, **cut}))
        room = max_bytes() - reserve
        for n, item in enumerate(pairs[:kept]):
            used += _size(clip_strings(item, key)) + 2  # ", " (a mapping's braces are its margin)
            if used > room:
                kept = max(1, n) if keep_one else n
                break
    result[key] = dict(list(items.items())[:kept]) if isinstance(items, dict) else items[:kept]
    result[f"{key}_total"] = total
    if kept < total:
        result[f"{key}_truncated"] = True
        result[f"{key}_hint"] = text(kept)
    return kept


def exact(x: Any, single: bool = False) -> Any:
    """A value from the bag as JSON shows it: ints as they are, floats as the
    shortest text that reads back as the same number, NaN and infinities as None.

    ``single``: the field is a float32, which rows carry as the float64
    nearest to it. 0.1 is then written 0.1, not 0.10000000149011612.
    """
    if isinstance(x, bool) or not isinstance(x, float):
        return x
    if not math.isfinite(x):
        return None
    if single:
        import numpy as np

        with np.errstate(over="ignore"):
            f = np.float32(x)
        if float(f) == x:  # else a decoder of its own computed the value
            return float(str(f))
    return x


def round_sig(x: Any, digits: int = 10) -> Any:
    """Round a computed float (a mean, a rate) to ``digits`` significant digits; pass everything else through.

    NaN and infinities become ``None`` so the result stays valid JSON.
    """
    if isinstance(x, bool) or not isinstance(x, float):
        return x
    if math.isnan(x) or math.isinf(x):
        return None
    if x == 0.0:
        return 0.0
    return round(x, digits - 1 - int(math.floor(math.log10(abs(x)))))


def clip(text: str) -> str:
    """``text`` cut to :data:`STRING_CAP` characters."""
    return text if len(text) <= STRING_CAP else text[: STRING_CAP - 3] + "..."


def clip_strings(obj: Any, key: str | None = None) -> Any:
    """Cut long strings to :data:`STRING_CAP` characters, recursively."""
    if isinstance(obj, str):
        if key is not None and (key in _EXEMPT_STRING_KEYS or key.endswith(("_path", "_command", "_hint", "_note"))):
            return obj
        return clip(obj)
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


def _short_text(text: str, room: int) -> str:
    """Shorten a message to fit its JSON-encoded byte allowance, including escapes."""
    if _size(text) <= room:
        return text
    lo, hi = 0, min(len(text), room)
    while lo < hi:
        n = (lo + hi + 1) // 2
        if _size(text[:n] + "...") <= room:
            lo = n
        else:
            hi = n - 1
    return text[:lo] + "..."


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
            if ((isinstance(v, list) and len(v) > 1) or _is_columns(v) or _is_mapping(v)
                or (isinstance(v, dict) and len(v) > 1 and f"{k}_total" in result))]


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


# When a tool gives no hint of its own (see TrimHint).
TRIM_HINT = "Output was trimmed to fit the agent budget."

# A tool's words for how to get the rest of a list :func:`finalize` cut: the
# text, or a function of the list's name, the number kept and the result.
# None keeps the hint the tool wrote for its own cap.
TrimHint = Union[str, Callable[[str, int, dict], Union[str, None]], None]


def finalize(result: dict[str, Any], budget: int | None = None, hint: TrimHint = None) -> dict[str, Any]:
    """Make ``result`` fit the byte budget; record any trim.

    A cut list ``x`` gets ``x_total``, ``x_truncated`` and ``x_hint`` beside
    it (see the module docstring), and ``result["budget"]["trimmed"]`` counts
    what this pass cut. The records count toward the budget. A result
    finalized before (the MCP server adds fields to a finished result)
    keeps its earlier trims, each with the list's original ``total``.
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
                "budget": {"max_bytes": budget, "trimmed": trimmed, "hint": TRIM_HINT}}

    def mark(parent: dict[str, Any], key: str, before: int) -> None:
        """The three fields that say ``parent[key]`` was cut and how to get the rest."""
        parent.setdefault(f"{key}_total", before)
        parent[f"{key}_truncated"] = True
        own = hint(key, _length(parent[key]), result) if callable(hint) else hint
        if own or f"{key}_hint" not in parent:
            parent[f"{key}_hint"] = own or TRIM_HINT

    while _size(with_record()) > budget:
        cands = _candidates(result)
        if not cands:
            break
        key, value = max(cands, key=lambda item: _size(item[1]))
        info = trimmed.setdefault(key, {"total": _length(value)})
        result[key] = _halve(value)
        info["kept"] = _length(result[key])
        mark(result, key, _length(value))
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
        if isinstance(parent, dict) and not _is_columns(parent):
            mark(parent, path[-1], _length(value))
    if _size(with_record()) > budget:
        # One grouped issue can quote ten very long topic names. Keep its
        # severity, check and times and shorten only its explanatory text.
        excess = _size(with_record(force=True)) - budget

        def shorten_messages(obj: Any) -> None:
            nonlocal excess
            if excess <= 0:
                return
            if isinstance(obj, dict):
                if isinstance(obj.get("message"), str):
                    before = _size(obj["message"])
                    obj["message"] = _short_text(obj["message"], max(64, before - excess))
                    excess -= before - _size(obj["message"])
                for v in obj.values():
                    shorten_messages(v)
            elif isinstance(obj, list):
                for v in obj:
                    shorten_messages(v)

        shorten_messages(result)
        return with_record(force=True)
    return with_record()


def finalize_error(result: dict[str, Any], budget: int | None = None) -> dict[str, Any]:
    """Make an ``{"error": {...}}`` result fit the byte budget; record any trim in ``error["budget"]``.

    Strings are cut as in :func:`finalize`, except inside ``follow_up``:
    those are calls to copy, and a cut topic name names no topic. While the
    result (record included) is over the budget, in order: the error's own
    lists are halved, longest first (``choices`` stays whole); topic lists of
    health-check follow-ups are halved (fewer topics is still a valid call);
    ``follow_up`` is dropped (export and sync follow-ups repeat the agent's
    own arguments, which can't be cut without changing the call; the hint
    still says what to call). If the error itself is very long, bound its
    text by encoded bytes and keep only the diagnosis and recovery steps.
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
    if size() > budget and isinstance(err.get("message"), str):
        message = err["message"]
        short = _short_text(message, budget // 4)
        if message != short:
            err["message"] = short
            trimmed["message"] = {"total": len(message), "kept": len(short) - 3}
    if size() > budget and "follow_up" in err:
        del err["follow_up"]
        trimmed["follow_up"] = {"total": 1, "kept": 0}
        if "follow_up." in (err.get("hint") or ""):
            err["hint"] = err["hint"].partition("Or go on without")[0].strip()
    if size() > budget:
        # A single detail (e.g. one very long topic or a nested health
        # report) can exceed the remaining room. Never return a partial
        # command or a broken follow-up call.
        keep = {"code", "message", "hint", "choices", "truncated"}
        for k in sorted(err.keys() - keep, key=lambda k: (_size(err[k]), k), reverse=True):
            if size() <= budget:
                break
            old = err.pop(k)
            trimmed.setdefault(k, {"total": len(old) if isinstance(old, list) else 1})["kept"] = 0
            if k.endswith("_command") and k in (err.get("hint") or ""):
                err["hint"] = f"Raise {MAX_BYTES_ENV} and repeat the call for the complete command."
    if size() > budget:
        err["hint"] = f"Raise {MAX_BYTES_ENV} and repeat the call for the complete error."
        trimmed["hint"] = {"total": 1, "kept": 0}
    if size() > budget:
        # Even the per-field trim history can be larger than the error.
        trimmed = {"details": {"total": len(trimmed), "kept": 0}}
        result = {"error": err}
    if trimmed or prior is not None or _size(result) > budget:
        err["truncated"] = True
        err["budget"] = {"max_bytes": budget, "trimmed": trimmed, "hint": _ERROR_TRIM_HINT}
    return result


_ERROR_TRIM_HINT = "This error was trimmed to fit the agent budget; the hint still says what to do."


def enforce(result: dict[str, Any], *, wrote: bool) -> dict[str, Any]:
    """Last guard after sizing and any transport notes. Never cut an identifier
    or return an empty page that tells the caller to repeat the same call.
    A write that succeeded must still say so, even if its summary cannot fit.
    """
    limit = max_bytes()
    size = _size(result)
    if size <= limit:
        return result
    if "error" in result:
        return finalize_error(result)
    hint = f"Raise {MAX_BYTES_ENV} to at least {size} bytes for a result this large."
    if wrote:
        brief = {"truncated": True, "path": result.get("path"), "note": "The tool finished. " + hint,
                 "budget": {"max_bytes": limit, "trimmed": {"details": {"total": len(result), "kept": 1}}}}
        if "image_note" in result and _size({**brief, "image_note": result["image_note"]}) <= limit:
            brief["image_note"] = result["image_note"]
        if _size(brief) <= limit:
            return brief
    what = "The tool finished but its output path" if wrote else "Even the shortest result"
    return {"error": {"code": "tool_failed", "message": f"{what} exceeds the {limit}-byte limit.", "hint": hint}}
