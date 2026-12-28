"""Scanning from the dashboard: what failed and why, stopping it, and the
other pages meanwhile."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from resurrector.dashboard import api
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import indexer
from resurrector.ingest.parser import MCAPParser


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(api, "_index_no_wait_until", 0.0)
    # One event loop for every request, as in a running dashboard.
    with TestClient(api.app, raise_server_exceptions=False) as c:
        yield c


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "bags"
    for i in range(4):
        generate_bag(root / f"run_{i}.mcap", BagConfig(duration_sec=0.5))
    return root


def _finished(client, job_id: str) -> dict:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        job = client.get(f"/api/jobs/{job_id}").json()
        if job["status"] in ("succeeded", "failed", "cancelled"):
            return job
        time.sleep(0.02)
    raise AssertionError(f"still {job['status']}")


def _events(text: str) -> list[dict]:
    return [json.loads(line[6:]) for line in text.splitlines() if line.startswith("data: ")]


def test_every_failed_file_has_a_reason(client, folder):
    # Would catch: "Indexed 1 of 4 bag(s)" and nothing on the other three, or an
    # empty reason for an empty file.
    whole = (folder / "run_0.mcap").read_bytes()
    (folder / "run_1.mcap").write_bytes(b"")
    (folder / "run_2.mcap").write_bytes(b"not a bag at all")
    (folder / "run_3.mcap").write_bytes(whole[: len(whole) // 2])
    says = {"run_1.mcap": "empty", "run_2.mcap": "isn't an MCAP file", "run_3.mcap": "cut off"}

    blocking = client.post("/api/scan", params={"path": str(folder)}).json()
    streamed = _events(client.post("/api/scan", params={"path": str(folder), "stream": "true"}).text)[-1]
    job = _finished(client, client.post("/api/jobs/scan", json={"path": str(folder)}).json()["job_id"])["result"]
    for result, indexed in (blocking, 1), (streamed, 0), (job, 0):  # the good one is read once
        assert (result["scanned"], result["indexed"], result["unchanged"]) == (4, indexed, 1 - indexed)
        reasons = {e["file"].rsplit("/")[-1]: e["error"] for e in result["errors"]}
        assert reasons.keys() == says.keys()
        assert all(says[name] in reason for name, reason in reasons.items()), reasons


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
def test_a_link_out_of_the_allowed_folders_is_skipped_and_named(client, folder, tmp_path, monkeypatch):
    # Would catch: RESURRECTOR_ALLOWED_ROOTS set to one folder, and a link in it getting the
    # bag it leads to into the index, its data included.
    outside = generate_bag(tmp_path / "outside" / "s.mcap", BagConfig(duration_sec=0.5))
    trip = tmp_path / "outside" / "trip"
    shard = folder / "linked_shard" / "trip_0.db3"
    for bag in (trip, shard.parent):
        bag.mkdir()
        (bag / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")
    (trip / "trip_0.db3").write_bytes(b"SQLite format 3\0")
    links = {folder / "link.mcap": outside, folder / "trip": trip, shard: trip / "trip_0.db3"}
    for link, target in links.items():
        link.symlink_to(target)
    (folder / "same.mcap").symlink_to(folder / "run_0.mcap")  # leads nowhere new
    from resurrector.ingest.indexer import index_bag
    from resurrector.ingest.scanner import scan_path

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(folder))
    result = client.post("/api/scan", params={"path": str(folder)}).json()
    assert {e["file"] for e in result["errors"]} == {str(folder / n) for n in ("link.mcap", "trip", "linked_shard")}
    for e in result["errors"]:
        assert "outside the folders the dashboard may read" in e["error"] and str(tmp_path / "outside") in e["error"]
    assert {b["path"] for b in client.get("/api/bags").json()} == {str(folder / f"run_{i}.mcap") for i in range(4)}
    # What the user indexed in a terminal stays readable.
    bag_id, _ = index_bag(api._get_index, scan_path(outside)[0])
    assert client.get(f"/api/bags/{bag_id}/topics/imu/data").status_code == 200


def test_cancelling_a_scan_stops_it_after_the_bag_it_is_on(client, folder, monkeypatch):
    # Would catch: "cancelled" as the answer while the job went on to index all of them.
    on_second, go = threading.Event(), threading.Event()
    real = indexer.index_bag

    def slow(index, scanned, **kw):
        if scanned.path.name == "run_1.mcap":
            on_second.set()
            assert go.wait(20)
        return real(index, scanned, **kw)

    monkeypatch.setattr(indexer, "index_bag", slow)
    job_id = client.post("/api/jobs/scan", json={"path": str(folder)}).json()["job_id"]
    assert on_second.wait(20)
    running = client.get(f"/api/jobs/{job_id}").json()
    assert (running["message"], running["progress"]) == ("Reading 2 of 4: run_1.mcap", 0.25)
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    go.set()
    job = _finished(client, job_id)
    assert job["status"] == "cancelled"
    assert job["result"] == {"scanned": 2, "indexed": 2, "unchanged": 0, "damaged": [], "errors": [], "total": 4}
    assert len(client.get("/api/bags").json()) == 2
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 409


def test_stopping_the_dashboard_stops_a_scan(folder, tmp_path, monkeypatch):
    # Would catch: Ctrl+C on the dashboard waiting for a whole folder of bags.
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    from resurrector.core.jobs import get_job_manager

    started, go = threading.Event(), threading.Event()
    monkeypatch.setattr(indexer, "index_bag", lambda index, scanned, **kw: (started.set(), go.wait(20), 1 / 0))
    with TestClient(api.app) as c:
        job_id = c.post("/api/jobs/scan", json={"path": str(folder)}).json()["job_id"]
        assert started.wait(20)
    assert get_job_manager().get(job_id).cancelled
    go.set()


def test_a_scan_with_the_index_in_use_says_so(client, folder, tmp_path):
    # Would catch: the streamed scan's connection dropped with an empty body.
    client.get("/api/bags")  # creates the index
    db = tmp_path / "state" / "index.db"
    holder = subprocess.Popen(
        [sys.executable, "-c", f"import duckdb, sys; c = duckdb.connect({str(db)!r}); print('open', flush=True); sys.stdin.read()"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline() == "open\n"
        for method, url, kw in (
            ("POST", "/api/scan", {"params": {"path": str(folder)}}),
            ("POST", "/api/scan", {"params": {"path": str(folder), "stream": "true"}}),
            ("POST", "/api/jobs/scan", {"json": {"path": str(folder)}}),
            ("GET", "/api/bags", {}), ("GET", "/api/search?q=run", {}), ("GET", "/api/bags/1/health", {}),
            ("GET", "/api/datasets", {}), ("DELETE", "/api/bags/1", {}),
        ):
            r = client.request(method, url, **kw)
            assert r.status_code == 503, (url, r.text)
            assert r.json()["detail"]["kind"] == "index_busy" and f"PID {holder.pid}" in r.json()["detail"]["message"]
    finally:
        holder.stdin.close()
        holder.wait(10)


# --- The other pages meanwhile -------------------------------------------------


@pytest.fixture
def slow_bag(client, folder, monkeypatch):
    """The ID of an indexed bag that takes until ``go`` is set to open."""
    assert client.post("/api/scan", params={"path": str(folder)}).json()["indexed"] == 4
    [bag] = [b for b in client.get("/api/bags").json() if b["path"].endswith("run_1.mcap")]
    opening, go = threading.Event(), threading.Event()
    real = MCAPParser.__init__

    def slow(self, path):
        if str(path).endswith("run_1.mcap"):
            opening.set()
            assert go.wait(20)
        real(self, path)

    monkeypatch.setattr(MCAPParser, "__init__", slow)
    yield bag, opening, go
    go.set()


SLOW = {
    "health": ("GET", "/api/bags/{id}/health", None),
    "topic data": ("GET", "/api/bags/{id}/topics/imu/data?layout=series", None),
    "table": ("GET", "/api/bags/{id}/topics/imu/data", None),
    "stats": ("GET", "/api/bags/{id}/stats?topic=/imu/data", None),
    "sync": ("GET", "/api/bags/{id}/sync?topics=/imu/data,/joint_states", None),
    "density": ("GET", "/api/bags/{id}/density", None),
    "frame": ("GET", "/api/bags/{id}/topics/camera/rgb/frame/0", None),
    "decoders": ("GET", "/api/bags/{id}/decoders", None),
    "explain": ("GET", "/api/bags/{id}/explain?start_sec=0&end_sec=0.2&use_llm=false", None),
    "report": ("GET", "/api/bags/{id}/report?start_sec=0&end_sec=0.2&use_llm=false", None),
    "tf tree": ("GET", "/api/bags/{id}/scene/tf-tree", None),
    "diff": ("GET", "/api/diff?bag_a_id={id}&bag_b_id={id}", None),
    "transform": ("POST", "/api/transforms/preview",
                  {"bag_id": "{id}", "topic": "/imu/data", "op": "abs", "column": "linear_acceleration.x"}),
    "compare": ("POST", "/api/compare/topics", {"bag_ids": ["{id}"], "topic": "/imu/data", "layout": "series"}),
    "export": ("POST", "/api/bags/{id}/export?topics=/imu/data&format=csv&output_dir={out}", None),
    "trim": ("POST", "/api/bags/{id}/trim", {
        "start_sec": 0, "end_sec": 0.2, "topics": ["/imu/data"], "format": "mcap", "output_path": "{out}/t.mcap"}),
    "scan": ("POST", "/api/scan?path={path}", None),
    "streamed scan": ("POST", "/api/scan?path={path}&stream=true", None),
    "upload": ("POST", "/api/bags/upload?filename=run_1.mcap", b"upload"),
}


@pytest.mark.parametrize("name", SLOW)
def test_other_pages_answer_while_a_bag_is_read(client, slow_bag, tmp_path, name):
    # Would catch: blocking work on the event loop. One request on a big bag
    # held up every page for as long as it took (26 s during a scan).
    bag, opening, go = slow_bag

    def fill(value):
        if isinstance(value, dict):
            return {k: fill(v) for k, v in value.items()}
        if isinstance(value, list):
            return [fill(v) for v in value]
        if value == "{id}":
            return bag["id"]
        if isinstance(value, str):
            return value.replace("{id}", str(bag["id"])).replace("{out}", str(tmp_path / "out")).replace("{path}", bag["path"])
        return value

    method, url, body = SLOW[name]
    if name.endswith("scan"):
        os.utime(bag["path"], (1, 1))  # or it isn't read again
    kw = {"content": open(bag["path"], "rb").read()} if body == b"upload" else {"json": fill(body)} if body else {}
    with ThreadPoolExecutor(2) as pool:
        slow = pool.submit(client.request, method, fill(url), **kw)
        try:
            assert opening.wait(10)
            quick = pool.submit(client.get, "/api/bags").result(timeout=5)
            assert len(quick.json()) == 4 and not slow.done()
        finally:
            go.set()
        assert slow.result(timeout=20).status_code == 200, slow.result().text


def test_every_sync_answer_names_the_fields_left_out(client, folder):
    """Would catch: only the first sync after a start saying that the joints'
    names aren't in the table, because the core logs that once."""
    from resurrector.dashboard.synced_table import synced_tables

    client.post("/api/scan", params={"path": str(folder)})
    url = f"/api/bags/{client.get('/api/bags').json()[0]['id']}/sync?topics=/imu/data,/joint_states"
    first = client.get(url).json()
    synced_tables.clear()
    assert client.get(url).json() == first
    assert first["left_out"]["/joint_states"]["name"].startswith("6 strings: joint_0")
    assert not any("not in the table" in note for note in first["notes"])


def test_requests_at_once_get_the_answers_they_get_alone(client, folder):
    # Routes run in worker threads and share caches, the index and the decoders.
    client.post("/api/scan", params={"path": str(folder)})
    ids = [b["id"] for b in client.get("/api/bags").json()]
    urls = [
        f"/api/bags/{i}{path}" for i in ids for path in (
            "", "/health", "/density", "/stats?topic=/imu/data", "/topics/imu/data?layout=series&max_points=50",
            "/topics/joint_states", "/topics/camera/rgb/frame/1", "/sync?topics=/imu/data,/joint_states")
    ]
    with ThreadPoolExecutor(12) as pool:
        together = list(pool.map(lambda u: client.get(u), urls * 2))
    from resurrector.dashboard.cache import clear_topic_cache, density_cache
    from resurrector.dashboard.synced_table import synced_tables
    clear_topic_cache()
    density_cache.clear()
    synced_tables.clear()
    for url, r in zip(urls * 2, together):
        assert r.status_code == 200, (url, r.text)
        assert r.content == client.get(url).content, url
