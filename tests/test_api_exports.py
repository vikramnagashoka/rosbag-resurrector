"""Where the dashboard's exports go, and what they say about it.

Catches an export that replaced an older file without a word, a file name
that was ignored, and topics left out with nothing said.
"""

from __future__ import annotations

import polars as pl
import pytest
from fastapi.testclient import TestClient

from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.run_bags import write_run


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return TestClient(app, raise_server_exceptions=False)


def _index(*paths) -> list[int]:
    index = BagIndex()
    try:
        return [index_bag(index, scan_path(p)[0])[0] for p in paths]
    finally:
        index.close()


@pytest.fixture
def runs(client, tmp_path):
    return _index(*(write_run(tmp_path / f"run_{n}.mcap", [(i / 10, n * 100.0 + i) for i in range(20)])
                    for n in (1, 2)))


def _trim(client, bag_id, out, start=0, end=1, **more):
    return client.post(f"/api/bags/{bag_id}/trim", json={
        "start_sec": start, "end_sec": end, "topics": ["/signal"], "format": "csv", "output_path": str(out), **more})


def _in_use(r, *words) -> bool:
    detail = r.json()["detail"]
    return r.status_code == 409 and detail["kind"] == "output_in_use" and all(w in detail["message"] for w in words)


def test_a_trim_goes_to_the_file_named_and_asks_before_replacing_it(client, runs, tmp_path):
    out = tmp_path / "first_window.csv"
    assert _trim(client, runs[0], out).json()["output"] == str(out)
    before = out.read_text()
    assert _in_use(_trim(client, runs[0], out, 1, 2), str(out), "there already")
    assert out.read_text() == before
    assert _trim(client, runs[0], out, 1, 2, overwrite=True).status_code == 200
    assert out.read_text() != before
    # The same for a bag file, which was replaced whole.
    out = tmp_path / "clip.mcap"
    assert _trim(client, runs[0], out, format="mcap").status_code == 200
    assert _in_use(_trim(client, runs[1], out, format="mcap"), "there already")


def test_another_bags_export_is_not_replaced_unasked(client, runs, tmp_path):
    def export(bag_id, **more):
        return client.post(f"/api/bags/{bag_id}/export", params={
            "topics": "/signal", "format": "parquet", "output_dir": str(tmp_path / "out"), **more})

    assert export(runs[0]).status_code == 200
    assert export(runs[0]).status_code == 200  # the same bag again: its own files
    assert _in_use(export(runs[1]), "run_1.mcap", "nothing was written")
    assert pl.read_parquet(tmp_path / "out" / "signal.parquet")["data"][0] == 100
    assert export(runs[1], overwrite=True).status_code == 200
    assert pl.read_parquet(tmp_path / "out" / "signal.parquet")["data"][0] == 200


@pytest.mark.parametrize("fmt", ["csv", "mcap"])
def test_a_trim_names_what_it_left_out(client, tmp_path, fmt):
    [bag] = _index(generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=2.0)))
    topics = ["/imu/data", "/tf", "/camera/rgb"]
    r = _trim(client, bag, tmp_path / ("clip.mcap" if fmt == "mcap" else "clip"), topics=topics, format=fmt)
    assert r.status_code == 200, r.text
    assert r.json()["skipped_topics"] == [{"topic": "/tf", "reason": "no messages"}]
    left_out = [] if fmt == "mcap" else [{"topic": "/camera/rgb", "fields": ["data"]}]
    assert r.json()["fields_left_out"] == left_out


def test_a_bag_that_is_gone_is_not_called_a_folder_problem(client, runs, tmp_path):
    (tmp_path / "run_1.mcap").unlink()
    export = client.post(f"/api/bags/{runs[0]}/export", params={"output_dir": str(tmp_path / "out")})
    for r in (export, _trim(client, runs[0], tmp_path / "x.csv")):
        assert r.status_code == 404 and r.json()["detail"].startswith("This bag's file is gone"), r.text
