"""Refuses a name that a route doesn't take, for the dashboard's API and the bridge's.

FastAPI ignores it. A sync asked for with ``tolerance=5`` (it's
``tolerance_ms``) used 50 ms, and an export with its settings in a JSON body
wrote every topic, as Parquet, to ``./export``.
"""

from __future__ import annotations

import difflib
from collections.abc import Iterable
from typing import Any, get_args, get_origin

from fastapi import HTTPException
from starlette.requests import HTTPConnection

#: What the page adds to the address of a picture (see same_index.py and api.ts).
_ANY_ROUTE = {"index", "file"}


def unknown_name(given: Iterable[str], known: Iterable[str], where: str) -> str | None:
    """What to say about the first of ``given`` that isn't ``known``."""
    known = list(known)
    name = next((str(g) for g in given if g not in known), None)
    if name is None:
        return None
    close = difflib.get_close_matches(name, known, n=1, cutoff=0.5) or [
        k for k in known if len(name) > 2 and (name.lower() in k or k in name.lower())][:1]
    return f"There's no {name[:60]!r} in this {where}. " + (
        f"Did you mean {close[0]!r}?" if close else f"It takes {', '.join(known)}." if known else "It takes nothing.")


async def only_known_names(request: HTTPConnection) -> None:
    """A dependency of every route: 400 for a query parameter it doesn't take, or a body it doesn't read."""
    if request.scope["type"] != "http" or not request.url.path.startswith("/api/"):  # a page can have any address
        return
    if "rest_path" in request.path_params:  # passed on as it is
        return
    takes = request.scope["route"].dependant
    asked = [p.alias for p in takes.query_params]
    # A topic's rows, its frames and its thumbnail share a route, which checks the names each takes itself.
    shared = "topic_name" in request.path_params
    if not shared and (problem := unknown_name(_in_address(request), asked, "request's address")):
        raise HTTPException(400, problem.replace(
            "It takes nothing.", "Send its fields in a JSON body.") if takes.body_params else problem)
    # FastAPI takes only the last occurrence of a scalar. With two
    # "topics" parameters, that quietly exported just the second selection.
    for field in takes.query_params:
        if len(request.query_params.getlist(field.alias)) > 1:
            annotation = getattr(field, "outer_type_", None) or field.field_info.annotation
            if not any(get_origin(kind) is list for kind in (annotation, *get_args(annotation))):
                hint = " Repeat 'topic' for exact names." if field.alias == "topics" and "topic" in asked else ""
                raise HTTPException(400, f"Give {field.alias!r} only once.{hint}")
    has_body = request.headers.get("content-length", "0") != "0" or "transfer-encoding" in request.headers
    reads_it = takes.body_params or takes.request_param_name and request.scope["method"] == "POST"  # an upload
    if has_body and not reads_it:
        raise HTTPException(400, "This request takes no body." + (
            f" Send {', '.join(asked)} in its address, like ?{asked[0]}=..." if asked else ""))


def _in_address(request: HTTPConnection) -> list[str]:
    return [n for n in request.query_params if n not in _ANY_ROUTE]


def only_these(request: HTTPConnection, *known: str) -> None:
    """A 400 for a name in the address of one of the requests that share a route, which takes ``known``."""
    if problem := unknown_name(_in_address(request), known, "request's address"):
        raise HTTPException(400, problem)


def _given(value: Any, deep: int = 3) -> Any:
    """``value`` without the fields that are null. A body has objects in lists in objects at most."""
    if isinstance(value, dict) and deep:
        return {k: _given(v, deep - 1) for k, v in value.items() if v is not None}
    return [_given(v, deep - 1) for v in value] if isinstance(value, list) and deep else value


def fields(payload: dict[str, Any] | None, *known: str) -> dict[str, Any]:
    """What ``payload`` gives, or a 400 for a field that isn't one of ``known``. A field that is null
    isn't given: read as text, it made a dataset with the name "None"."""
    if problem := unknown_name(payload or {}, known, "request's body"):
        raise HTTPException(400, problem)
    return _given(payload or {})


def text(payload: dict[str, Any], name: str, default: str = "") -> str:
    """The text of a field, or a 400 for a list, an object or a yes or no, which ``str`` would write out."""
    value = payload.get(name, default)
    if isinstance(value, (dict, list, bool)):
        raise HTTPException(400, f"'{name}' must be text.")
    return str(value)
