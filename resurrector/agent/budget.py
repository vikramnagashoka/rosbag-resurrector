"""The output contract for agent tools.

> A tool's output is bounded by a configured size, not by bag, topic or
> export size.

Next to the memory contract: memory is bounded by chunk size, and what a
tool hands back to an agent is bounded by bytes. Each tool caps its own
lists first (topics 200, issues 50, events 50, series rows derived from
the budget). :func:`finalize` is the last guard: it serializes the result
and halves the longest list until the JSON fits, recording every trim so
the agent knows there is more and which argument gets it.

Anything bigger than a preview (synced tables, exports, frames) goes to a
file under the output folder; the result carries the path.
"""

from __future__ import annotations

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
_EXEMPT_STRING_KEYS = {"path", "bag", "output", "hint", "message", "command", "file", "where", "reason"}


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


def _size(obj: Any, printed: bool = False) -> int:
    if printed:  # as the CLI's `--json -` prints it: indent 2, then a newline
        return len(json.dumps(obj, indent=2, default=str).encode()) + 1
    return len(json.dumps(obj, separators=(",", ":"), default=str).encode())


_TRIM_HINT = ("Output was trimmed to fit the agent budget. Narrow the time window or the "
              "field list, or use export to get everything in a file.")


def _candidates(result: dict[str, Any]) -> list[tuple[str, Any]]:
    """Trimmable lists: top-level lists, and dicts of equal-length lists (columns)."""
    out = []
    for k, v in result.items():
        if isinstance(v, list) and len(v) > 1:
            out.append((k, v))
        elif isinstance(v, dict) and v and all(isinstance(c, list) for c in v.values()):
            lengths = {len(c) for c in v.values()}
            if len(lengths) == 1 and lengths.pop() > 1:
                out.append((k, v))
    return out


def finalize(result: dict[str, Any], budget: int | None = None, printed: bool = False) -> dict[str, Any]:
    """Make ``result`` fit the byte budget; record any trim in ``result["budget"]``.

    The budget covers the record itself. Each trimmed list's ``total`` is
    the real one: the result's ``<key>_total`` when a tool capped the list
    first, or the first trim's total when a result is finalized again
    (a CLI command that merges two tool results). ``printed`` measures the
    JSON as ``--json -`` prints it (indent 2) instead of compact.
    """
    budget = budget or max_bytes()
    result = clip_strings(result)
    if _size(result, printed) <= budget:
        return result
    prior = result.get("budget") if isinstance(result.get("budget"), dict) else {}
    trimmed: dict[str, dict[str, int]] = {k: dict(v) for k, v in (prior.get("trimmed") or {}).items()}

    def over() -> bool:
        record = {"max_bytes": budget, "trimmed": trimmed, "hint": _TRIM_HINT}
        return _size({**result, "truncated": True, "budget": record}, printed) > budget

    while over():
        cands = _candidates(result)
        if not cands:
            break

        def length(item):
            v = item[1]
            return len(v) if isinstance(v, list) else len(next(iter(v.values())))

        key, value = max(cands, key=length)
        n = length((key, value))
        keep = n // 2
        total = result.get(f"{key}_total")
        info = trimmed.setdefault(key, {"total": total if isinstance(total, int) and total >= n else n})
        info["kept"] = keep
        if isinstance(value, list):
            result[key] = value[:keep]
        else:
            result[key] = {c: col[:keep] for c, col in value.items()}
    result["truncated"] = True
    result["budget"] = {
        "max_bytes": budget,
        "trimmed": trimmed,
        "hint": _TRIM_HINT,
    }
    return result
