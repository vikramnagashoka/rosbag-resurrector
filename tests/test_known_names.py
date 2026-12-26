"""A name that a request can't have is said, on every route of the dashboard and the bridge.

Before, FastAPI ignored it: a sync with ``tolerance=5`` used 50 ms, an export
with its settings in a JSON body wrote every topic as Parquet to ``./export``,
and a bridge client that asked for ``"topic": "/imu"`` got every topic.
"""

from __future__ import annotations

import inspect
import json
import re

import pytest
from fastapi.testclient import TestClient

from resurrector.bridge.server import BridgeServer
from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("names") / "run.mcap", BagConfig(duration_sec=0.5))


@pytest.fixture(scope="module")
def bridge(bag):
    return BridgeServer(mode="playback", bag_path=bag).create_app()


def _requests(server) -> list[tuple[str, str, bool]]:
    """(method, address, takes a body) for each API route."""
    found = []
    for route in server.routes:
        path = getattr(route, "path", "")
        if path.startswith("/api/") and hasattr(route, "methods") and "rest_path" not in path:
            takes = "payload" in inspect.signature(route.endpoint).parameters
            address = re.sub(r"\{[^}]*\}", "1", path)
            found += [(m, address, takes) for m in route.methods - {"HEAD", "OPTIONS"}]
    return found


def _check(client, requests, least):
    assert len(requests) >= least
    for method, path, takes in requests:
        r = client.request(method, path, params={"nonsense_x": "1"})
        assert r.status_code == 400 and "There's no 'nonsense_x' in this request's address" in r.text, (path, r.text)
        r = client.request(method, path, json={"nonsense_x": 1})
        if "upload" not in path:
            said = "There's no 'nonsense_x' in this request's body" if takes else "This request takes no body."
            assert r.status_code == 400 and said in r.text, (path, r.text)


def test_every_route_of_the_dashboard_refuses_a_name_it_does_not_take(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path))
    _check(TestClient(app, raise_server_exceptions=False), _requests(app), 45)


def test_every_route_of_the_bridge_refuses_a_name_it_does_not_take(bridge):
    _check(TestClient(bridge, raise_server_exceptions=False), _requests(bridge), 8)
    assert TestClient(bridge).get("/?theme=dark").status_code == 200  # a page, not the API


def test_the_name_that_was_meant_is_said(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path))
    client = TestClient(app)
    for path, meant in (("/api/bags/1/sync?topics=/a&tolerance=5", "tolerance_ms"),
                        ("/api/bags/1/topics/a?start=2", "start_sec")):
        assert client.get(path).json()["detail"].endswith(f"Did you mean '{meant}'?")
    both = client.post("/api/transforms/preview", json={"bag_id": 1, "topic": "/a", "op": "abs", "expression": "1"})
    assert both.status_code == 400 and "not both" in both.text


@pytest.mark.parametrize("command, meant", [
    ({"type": "subscribe", "topic": "/imu/data"}, "topics"), ({"type": "subscribe", "filter": {}}, "filters"),
    ({"type": "unsubscribe", "topic": "/imu/data"}, "topics"),
    ({"type": "playback_control", "action": "seek", "time": 1}, "timestamp")])
def test_a_command_to_the_bridge_too(bridge, command, meant):
    with TestClient(bridge).websocket_connect("/ws") as ws:
        ws.send_text(json.dumps(command))
        ws.send_text("{}")  # an error whatever happens to the first, so a broken check fails and doesn't wait
        while (reply := json.loads(ws.receive_text()))["type"] != "error":
            pass
        assert reply["kind"] == "invalid_command"
        assert reply["details"][0]["reason"].endswith(f"Did you mean {meant!r}?")
