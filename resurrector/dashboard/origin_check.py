"""Which web pages can use the dashboard or a bridge.

Neither has a password: they trust whoever can reach them, by default only
this machine. But a page of any web site runs on this machine too, in the
user's browser, and could read a recording, control playback or export over a
file. A browser says which page a request comes from (``Origin``) and which
name it was made to (``Host``). curl, PlotJuggler and Python clients send no
``Origin``, and are let through.
"""

from __future__ import annotations

import ipaddress
import logging
from urllib.parse import urlsplit

from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

logger = logging.getLogger(__name__)


class OriginCheck:
    """Refuses requests from web pages this server didn't serve.

    A page passes when it's on the host the request was made to, on any port,
    or when both are on this machine. A server that listens on this machine
    only also refuses a ``Host`` that isn't this machine: a web site can point
    its own name at 127.0.0.1 (DNS rebinding), and then its pages count as
    this server's. Add it last, so it runs before every other middleware.
    """

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        refused = _refusal(scope) if scope["type"] in ("http", "websocket") else None
        if refused is None:
            await self.app(scope, receive, send)
            return
        status, why = refused
        # A page can't see why its request failed; whoever wrote it can look here.
        logger.warning("Refused %s: %s", scope["path"], why)
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008})  # before accept: a 403
        else:
            await JSONResponse({"detail": why}, status)(scope, receive, send)


def answer_to(app: Starlette, host: str) -> None:
    """Say which address ``app`` is about to listen on. Opened with an address
    or a name of the network's, it answers to any name others reach it by."""
    app.state.any_host = not _this_machine(host)


def _refusal(scope: Scope) -> tuple[int, str] | None:
    """The status and the reason to refuse this request, or None to answer it."""
    headers = Headers(scope=scope)
    host, origin = _host_name(headers.get("host")), headers.get("origin")
    address, port = scope.get("server") or ("", None)
    if host and not _this_machine(host) and _this_machine(address) and not getattr(scope["app"].state, "any_host", False):
        return 421, (f"This server answers on this machine only, and {host} isn't a name of this machine. Open "
                     f"http://127.0.0.1:{port}, or start it with --host 0.0.0.0, which also lets your network in.")
    if origin is None:
        return None
    page = _host_name(origin)
    # A proxy that asks for "localhost" says here which name the browser used. A page can't set
    # this header on its own: the browser asks first, and that request is refused below.
    forwarded = _host_name((headers.get("x-forwarded-host") or "").partition(",")[0].strip())
    if page and (page in (host, forwarded) or (_this_machine(page) and _this_machine(host))):
        return None
    return 403, (f"Pages from {'an unknown origin' if origin == 'null' else origin} can't use this server. "
                 f"Only pages from {'this machine' if _this_machine(host) else host or 'its own address'} can.")


def _host_name(value: str | None) -> str:
    """The host in a ``Host`` or ``Origin`` header, in lower case, without port and brackets."""
    try:
        return (urlsplit(value if "//" in value else f"//{value}").hostname or "").rstrip(".") if value else ""
    except ValueError:  # brackets with no IPv6 address in them
        return ""


def _this_machine(host: str) -> bool:
    try:
        return host.lower() == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False
