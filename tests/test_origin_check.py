"""Which web pages can use the dashboard and the bridge (neither has a password)."""

from __future__ import annotations

import asyncio
import socket
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from resurrector.bridge.server import create_bridge_app, websocket_options
from resurrector.cli import main as cli
from resurrector.dashboard import api
from resurrector.dashboard.origin_check import answer_to
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bag") / "b.mcap", BagConfig(duration_sec=0.5))


@pytest.fixture(params=["dashboard", "bridge"])
def server(request, bag, monkeypatch):
    """Each server's app, and a route of it that answers 200."""
    if request.param == "bridge":
        return create_bridge_app(bag_path=bag), "/api/status"
    monkeypatch.setattr(api.app.state, "any_host", False, raising=False)
    return api.app, "/api/system/paths"


def _get(server, address, **headers):
    """GET from a server whose connection is to ``address`` (TestClient can't do IPv6)."""
    app, path = server

    async def get():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=address) as client:
            return await client.get(path, headers=headers)

    return asyncio.run(get())


@pytest.mark.parametrize("address, host, origin, status", [
    # Clients that aren't a page: curl, PlotJuggler, Python.
    ("http://127.0.0.1:9090", None, None, 200),
    # Its own page, by every name of this machine, and pages on other ports
    # (the dashboard for a bridge, Vite's dev server for the dashboard).
    ("http://127.0.0.1:9090", None, "http://127.0.0.1:9090", 200),
    ("http://127.0.0.1:9090", "LocalHost:9090", "http://localhost:9090", 200),
    ("http://127.0.0.1:9090", "localhost", "http://localhost", 200),
    ("http://127.0.0.1:9090", None, "http://localhost:5173", 200),
    ("http://127.0.0.1:9090", "127.0.1.1:9090", "http://[::1]:8080", 200),
    ("http://[::1]:9090", None, "http://[::1]:9090", 200),
    # An SSH or VS Code tunnel: the port the browser uses isn't the server's.
    ("http://127.0.0.1:9090", "localhost:49152", "http://localhost:49152", 200),
    # Any other page. "null" is a sandboxed frame's, a file's or a redirect's.
    ("http://127.0.0.1:9090", None, "https://evil.example", 403),
    ("http://127.0.0.1:9090", None, "null", 403),
    ("http://127.0.0.1:9090", None, "http://localhost.evil.example", 403),
    ("http://127.0.0.1:9090", None, "http://127.0.0.1.evil.example:9090", 403),
    ("http://127.0.0.1:9090", None, "http://[evil", 403),
    ("http://127.0.0.1:9090", None, "http://192.168.1.20:9090", 403),
    # A site that points its own name at this machine.
    ("http://127.0.0.1:9090", "evil.example:9090", None, 421),
    ("http://127.0.0.1:9090", "evil.example:9090", "http://evil.example:9090", 421),
    ("http://[::1]:9090", "evil.example:9090", None, 421),
])
def test_a_server_on_this_machine(server, address, host, origin, status):
    headers = {k: v for k, v in {"Host": host, "Origin": origin}.items() if v}
    r = _get(server, address, **headers)
    assert r.status_code == status, r.text
    if status != 200:
        name = "evil.example" if status == 421 else "an unknown origin" if origin == "null" else origin
        assert name in r.json()["detail"] and "this machine" in r.json()["detail"]


@pytest.mark.parametrize("listens_on", ["0.0.0.0", "192.168.1.20", "robot"])
def test_a_server_opened_to_the_network(server, listens_on):
    """Answers to any name others reach it by. The name can be 127.0.1.1 here, as on Ubuntu."""
    answer_to(server[0], listens_on)
    for name in ("robot.lan:9090", "192.168.1.20:9090", "localhost:9090", "robot"):
        for origin in ({}, {"Origin": f"http://{name}"}, {"Origin": f"http://{name.split(':')[0]}:3000"}):
            assert _get(server, "http://127.0.1.1:9090", Host=name, **origin).status_code == 200
    r = _get(server, "http://127.0.1.1:9090", Host="robot.lan:9090", Origin="https://evil.example")
    assert r.status_code == 403 and "Only pages from robot.lan can" in r.json()["detail"]
    # localhost is the reader's own machine there, not the robot.
    assert _get(server, "http://127.0.1.1:9090", Host="robot.lan:9090", Origin="http://localhost").status_code == 403


def test_a_proxy_that_asks_for_localhost(server):
    """GitHub Codespaces and the like: the page has the proxy's name, the request localhost's."""
    proxied = {"Host": "localhost:9090", "Origin": "https://me-9090.app.example"}
    sent = "me-9090.app.example, inner.example"
    assert _get(server, "http://127.0.0.1:9090", **proxied, **{"X-Forwarded-Host": sent}).status_code == 200
    assert _get(server, "http://127.0.0.1:9090", **proxied).status_code == 403
    # Another site's page can't add the header: the browser asks first.
    asked = TestClient(server[0], base_url="http://127.0.0.1:9090").options(server[1], headers={
        "Origin": "https://evil.example", "Access-Control-Request-Method": "GET",
        "Access-Control-Request-Headers": "x-forwarded-host"})
    assert asked.status_code == 403


def test_another_site_cannot_write_through_the_dashboard(server):
    # Would catch: a POST that needs no preflight (all in the query string)
    # exporting over the user's files.
    app, _ = server
    client = TestClient(app, base_url="http://127.0.0.1:8080")
    for path in ("/api/bags/1/export?topics=/imu/data&format=csv&output_dir=x&overwrite=true", "/api/playback/play"):
        assert client.post(path, headers={"Origin": "https://evil.example"}).status_code == 403


def test_a_page_on_this_machine_can_read_a_bridge_on_another_port(bag):
    client = TestClient(create_bridge_app(bag_path=bag), base_url="http://127.0.0.1:9090")
    page = {"Origin": "http://localhost:8080"}
    assert client.get("/api/status", headers=page).headers["access-control-allow-origin"] == page["Origin"]
    asked = client.options("/api/events", headers={
        **page, "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "content-type"})
    assert asked.status_code == 200 and asked.headers["access-control-allow-origin"] == page["Origin"]
    asked = client.options("/api/events", headers={
        "Origin": "https://evil.example", "Access-Control-Request-Method": "POST"})
    assert asked.status_code == 403 and "access-control-allow-origin" not in asked.headers


async def test_websocket_handshake_on_a_real_server(bag, caplog):
    import websockets

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    app = create_bridge_app(bag_path=bag, autoplay=True, loop_playback=True)
    running = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning", **websocket_options()))
    thread = threading.Thread(target=running.run, daemon=True)
    thread.start()
    while not running.started:
        time.sleep(0.02)
    try:
        for origin in (None, f"http://127.0.0.1:{port}", "http://localhost:8080"):
            async with websockets.connect(f"ws://127.0.0.1:{port}/ws", origin=origin) as ws:
                assert await ws.recv()
        for path in ("/", "/ws"):
            for origin in ("https://evil.example", "null"):
                with pytest.raises(websockets.exceptions.InvalidStatus) as refused:
                    await websockets.connect(f"ws://127.0.0.1:{port}{path}", origin=origin)
                assert refused.value.response.status_code == 403
        assert "https://evil.example" in caplog.text, "a page's author can't see the reason in the browser"
        assert httpx.get(f"http://127.0.0.1:{port}/api/status", headers={"Host": f"evil.example:{port}"}).status_code == 421
    finally:
        running.should_exit = True
        thread.join(timeout=10)


def test_websocket_host_that_is_not_this_machine(bag):
    client = TestClient(create_bridge_app(bag_path=bag), base_url="http://127.0.0.1:9090")
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("ws://127.0.0.1:9090/ws", headers={"Host": "evil.example:9090"}):
            pass


@pytest.mark.parametrize("command", [["dashboard"], ["bridge", "playback", "{bag}", "--no-browser"]])
@pytest.mark.parametrize("host, status", [("127.0.0.1", 421), ("0.0.0.0", 200)])
def test_the_commands_say_where_they_listen(command, host, status, bag, monkeypatch):
    from typer.testing import CliRunner

    monkeypatch.setattr(api.app.state, "any_host", None, raising=False)
    served = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: served.append(api.app if isinstance(app, str) else app))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    args = [a.format(bag=bag) for a in command]
    assert CliRunner().invoke(cli.app, [*args, "--host", host, "--port", str(port)]).exit_code == 0
    r = TestClient(served[0], base_url=f"http://127.0.0.1:{port}").get("/openapi.json", headers={"Host": "robot.lan"})
    assert r.status_code == status
