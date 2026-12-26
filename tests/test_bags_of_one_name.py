"""Every recording of a robot can be called run.mcap. A line, a list or a file
that is about one of several bags has to say which."""

from __future__ import annotations

import json
import time

import pytest
from typer.testing import CliRunner

from tests.fixtures.typed_bag import FLOAT, write_typed_bag


@pytest.fixture
def folder(tmp_path):
    """d1/run.mcap and d2/run.mcap are cut off, d3/run.mcap is whole, d4/other.mcap too."""
    root = tmp_path / "bags"
    for name in ("d1/run", "d2/run", "d3/run", "d4/other"):
        (path := root / f"{name}.mcap").parent.mkdir(parents=True)
        write_typed_bag(path, {"/x": FLOAT}, [(i * 10**7, "/x", {"data": float(i)}) for i in range(100)])
        if name in ("d1/run", "d2/run"):
            path.write_bytes(path.read_bytes()[:60])
    return root


def run(*args, exit_code=0):
    from resurrector.cli.main import app

    r = CliRunner().invoke(app, [str(a) for a in args])
    assert r.exit_code == exit_code, r.output
    return r.output


NAMED = ("d1/run.mcap", "d2/run.mcap")


def test_scan(folder, tmp_path):
    out = run("scan", folder, "--db", tmp_path / "i.db")
    assert all(f"Error indexing {name}: " in out for name in NAMED), out


def test_index_frames(folder, tmp_path, monkeypatch):
    from resurrector.core import vision

    monkeypatch.setattr(vision.FrameSearchEngine, "index_topics", lambda self, *a, **k: [])
    run("scan", folder, "--db", tmp_path / "i.db")
    out = run("index-frames", folder, "--db", tmp_path / "i.db")
    assert "d3/run.mcap: no image topics" in out and "\nother.mcap: no image topics" in out
    assert all(name in out for name in NAMED), out


def test_watch(folder, tmp_path, monkeypatch):
    def stop(_):
        raise KeyboardInterrupt

    monkeypatch.setattr(time, "sleep", stop)
    out = run("watch", folder, "--db", tmp_path / "i.db")
    assert all(name in out for name in (*NAMED, "d3/run.mcap", "d4/other.mcap")), out


def test_the_dashboards_scans(folder, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from resurrector.dashboard import api

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(folder))
    said = []
    submit = api._scan_job_worker(folder)
    done = submit(lambda share, message: said.append(message) or True)
    assert "Reading 4 of 4: other.mcap" in said and any(m.endswith(": d3/run.mcap") for m in said), said
    client = TestClient(api.app, base_url="http://localhost")
    now = client.post("/api/scan", params={"path": str(folder)}).json()
    for errors in (done["errors"], now["errors"]):
        assert {(e["name"], e["file"]) for e in errors} == {(name, str(folder / name)) for name in NAMED}
    text = client.post("/api/scan", params={"path": str(folder), "stream": True}).text
    events = [json.loads(line[6:]) for line in text.splitlines() if line.startswith("data: ")]
    assert [e["file"] for e in events if e["event"] == "error"] == list(NAMED)
