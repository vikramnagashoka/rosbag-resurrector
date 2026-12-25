"""Whether a page still talks about the index it was opened on.

A page knows its bags by number, and an index that is deleted and built again
hands the numbers out anew: bag 3 is then another recording, whose plots a
page that was open all the time would show under the first one's name, and
whose notes it would change. So every index has an ID of its own (migration
3). An answer that used the index names it in a header, a page sends back the
one it started with, and a request about another index is refused.
"""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any
from urllib.parse import parse_qs

import duckdb
from fastapi import HTTPException
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

HEADER = "X-Index-Id"
QUERY = "index"  # for a picture or a link, which can't send a header

# The request being answered: the ID its page gave, and the one it used.
_request: ContextVar[dict[str, str | None] | None] = ContextVar("index_of_request", default=None)


class SameIndex:
    """Middleware that carries the IDs between the requests and :func:`check_index`."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        asked = Headers(scope=scope).get(HEADER) or parse_qs(scope["query_string"].decode("latin-1")).get(QUERY, [None])[0]
        used: dict[str, str | None] = {"page": asked, "now": None}

        async def named(message: Message) -> None:
            if message["type"] == "http.response.start" and used["now"]:
                MutableHeaders(scope=message)[HEADER] = used["now"]
            await send(message)

        _request.set(used)  # the worker threads of this request see it too
        await self.app(scope, receive, named)


def check_index(index: Any) -> None:
    """Close ``index`` (a BagIndex or DatasetManager) and raise a 409 when it
    isn't the one the page was opened on."""
    used = _request.get()
    if used is None:
        return  # a scan job, which outlives its request
    try:
        [[used["now"]]] = index.conn.execute("SELECT id FROM index_identity").fetchall()
    except duckdb.CatalogException:
        return  # so far only used for datasets: it has no bags
    if used["page"] in (None, used["now"]):
        return
    index.close()
    raise HTTPException(409, {"kind": "index_rebuilt", "message": (
        "The library's index was built again, or another one opened, since this page was. "
        "Its bags have other numbers now: open the bag again from the Library.")})
