"""A name that a request can't have is said, on every route of the dashboard and the bridge.

Before, FastAPI ignored it: a sync with ``tolerance=5`` used 50 ms, an export
with its settings in a JSON body wrote every topic as Parquet to ``./export``,
and a bridge client that asked for ``"topic": "/imu"`` got every topic.
"""

from __future__ import annotations

import inspect
import json
import os
import re

import pytest
from fastapi.testclient import TestClient

from resurrector.bridge.server import BridgeServer
from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("names") / "run.mcap", BagConfig(duration_sec=0.5))


@pytest.fixture
def indexed(bag, tmp_path, monkeypatch):
    """The dashboard with ``bag`` as bag 1, a dataset called d, and tmp_path to write to."""
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.pathsep.join([str(tmp_path), str(bag.parent)]))
    monkeypatch.chdir(tmp_path)
    client = TestClient(app, raise_server_exceptions=False)
    assert client.post("/api/scan", params={"path": str(bag)}).status_code == 200
    assert client.post("/api/datasets", json={"name": "d"}).status_code == 200
    return client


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


def test_every_route_of_the_dashboard_refuses_a_name_it_does_not_take(indexed):
    _check(indexed, _requests(app), 45)
    assert indexed.get("/api/bags/1").status_code == 200  # nothing was deleted on the way


def test_every_route_of_the_bridge_refuses_a_name_it_does_not_take(bridge):
    _check(TestClient(bridge, raise_server_exceptions=False), _requests(bridge), 8)
    assert TestClient(bridge).get("/?theme=dark").status_code == 200  # a page, not the API


def test_the_name_that_was_meant_is_said(indexed):
    client = indexed
    for path, meant in (("/api/bags/1/sync?topics=/a&tolerance=5", "tolerance_ms"),
                        ("/api/bags/1/topics/a?start=2", "start_sec")):
        assert client.get(path).json()["detail"].endswith(f"Did you mean '{meant}'?")
    both = client.post("/api/transforms/preview", json={"bag_id": 1, "topic": "/a", "op": "abs", "expression": "1"})
    assert both.status_code == 400 and "not both" in both.text


def test_what_fastapi_passes_in_is_no_name_of_the_request(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path))
    client = TestClient(app)
    for path in ("/api/bags?response=1", "/api/bags/1/sync?topics=/a&request=1"):
        r = client.get(path)
        assert r.status_code == 400 and "There's no" in r.text and "response, " not in r.text, r.text
    for path in ("/api/jobs/scan?path=/a", "/api/bridge/start?mode=live", "/api/bags/1/trim?format=mcap"):
        assert "Send its fields in a JSON body." in client.post(path).json()["detail"]


def test_requests_that_share_a_route_take_their_own_names(indexed, bag):
    base = "/api/bags/1/topics"
    assert indexed.get(f"{base}/camera/rgb/frame/0?width=20").status_code == 200
    for path, name in ((f"{base}/camera/rgb/frame/0?limit=1", "limit"), (f"{base}/camera/rgb/thumbnail?width=20", "width"),
                       (f"{base}/imu/data?width=20", "width")):
        r = indexed.get(path)
        assert r.status_code == 400 and f"There's no '{name}'" in r.text, (path, r.text[:200])
    # Said "Did you mean 'width'?", which it refused next.
    for path in (f"{base}/imu/data?widht=20", f"{base}/camera/rgb/thumbnail?strt_sec=1"):
        r = indexed.get(path)
        assert r.status_code == 400 and "Did you mean" not in r.text, (path, r.text[:200])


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


def _bodies(bag, tmp_path) -> dict[str, tuple[dict, dict]]:
    """For each route with a body that does something here: what it needs, and what it can take as well."""
    imu = {"topic": "/imu/data"}
    version = {"version": "1", "bag_refs": [{"path": str(bag)}]}
    return {
        "/api/system/generate-demo-bag": ({}, {"name": "x", "duration_sec": 0.5}),
        "/api/decoders": ({"path": str(tmp_path)}, {}),
        "/api/jobs/scan": ({"path": str(bag)}, {}),
        "/api/bags/1/annotations": ({"text": "t", "t_sec": 0.1}, {**imu, "timestamp_ns": 5}),
        "/api/datasets": ({"name": "e"}, {"description": "d"}),
        "/api/datasets/d/versions": (version, {
            "topics": [], "action_topics": [], "allow_any_action": False, "sync_config": {}, "metadata": {},
            "export_format": "csv", "downsample_hz": 5}),
        "/api/bags/1/trim": ({"start_sec": 0, "end_sec": 0.2, "topics": ["/imu/data"], "format": "mcap",
                              "output_path": str(tmp_path / "t.mcap")}, {"overwrite": True}),
        "/api/transforms/preview": ({"bag_id": 1, **imu, "op": "abs", "column": "linear_acceleration.x"}, {
            "params": {}, "expression": "1", "max_points": 9, "start_sec": 0, "end_sec": 1}),
        "/api/compare/topics": ({"bag_ids": [1], **imu}, {
            "offsets_sec": [0], "labels": ["a"], "max_points_per_bag": 9, "layout": "rows", "diff": "x"}),
    }


def _same(client, path, body) -> tuple:
    """The status, and the message of an error, from a dashboard where nothing is made twice."""
    for made in ("/api/datasets/d/versions/1", "/api/datasets/e"):
        client.delete(made)
    r = client.post(path, json=body)
    return r.status_code, r.text if r.status_code >= 400 else ""


def test_a_null_field_is_one_that_is_not_given(indexed, bag, tmp_path):
    """A dataset, a version and a bookmark were called "None", and "expression": null beside an op was "not both"."""
    tried = 0
    for path, (needs, more) in _bodies(bag, tmp_path).items():
        for name in (*needs, *more):
            if path.endswith("trim"):
                (tmp_path / "t.mcap").unlink(missing_ok=True)
            without = {k: v for k, v in needs.items() if k != name}
            first = _same(indexed, path, without)
            if path.endswith("trim"):
                (tmp_path / "t.mcap").unlink(missing_ok=True)
            assert _same(indexed, path, {**without, name: None}) == first, (path, name)
            tried += 1
    assert tried == 41
    names = [d["name"] for d in indexed.get("/api/datasets").json()["datasets"]]
    assert "None" not in names and "None" not in indexed.get("/api/datasets/d").text
    nested = {"version": "2", "bag_refs": [{"path": str(bag), "topics": None}], "sync_config": {"method": None},
              "metadata": {"task": None}}
    assert indexed.post("/api/datasets/d/versions", json=nested).status_code == 200


@pytest.mark.parametrize("value", [["x"], {"a": 1}, True])
def test_a_field_of_text_takes_only_text(indexed, bag, tmp_path, value):
    """``str`` wrote the list out: a dataset called "['x']"."""
    text = {"name", "path", "text", "description", "version", "export_format", "format", "output_path", "op", "column",
            "expression", "topic", "diff"}
    tried = 0
    for path, (needs, more) in _bodies(bag, tmp_path).items():
        for name in text & {*needs, *more}:
            body = {**needs, name: value}
            if name == "expression":
                body = {k: v for k, v in body.items() if k not in ("op", "column")}
            assert _same(indexed, path, body) == (400, f'{{"detail":"\'{name}\' must be text."}}'), (path, name)
            tried += 1
    assert tried == 17


def test_events_of_the_bridge_too(bridge):
    with TestClient(bridge) as client:
        for text in (None, ["x"], {"a": 1}):
            assert client.post("/api/events", json={"text": text, "timestamp_ns": 1}).status_code == 400
        assert client.post("/api/events", json={"text": "t", "timestamp_ns": 1, "topic": None}).status_code == 200
