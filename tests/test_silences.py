"""A topic that was silent for a while: its average rate has the silences in
it, so nothing may measure a silence, or a good bag, by that rate."""

from __future__ import annotations

import numpy as np
import pytest

from resurrector import BagFrame
from tests.fixtures.typed_bag import FLOAT, write_typed_bag

S = 10**9


@pytest.fixture(scope="module")
def outage(tmp_path_factory):
    """/odom at 10 Hz in 0-10 s, 600-604 s and 612-620 s: 0.35 Hz on average.
    /ref at 10 Hz all along."""
    return write_typed_bag(tmp_path_factory.mktemp("bags") / "outage.mcap", {"/ref": FLOAT, "/odom": FLOAT}, [
        (i * S // 10, topic, {"data": float(i)}) for i in range(6200) for topic in ("/ref", "/odom")
        if topic == "/ref" or i < 100 or 6000 <= i < 6040 or i >= 6120])


@pytest.fixture
def api(outage, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from resurrector.dashboard import api

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(outage.parent))
    client = TestClient(api.app, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(outage)}).status_code == 200
    return client


def breaks(t, v) -> list[float]:
    return [at for at, value in zip(t, v) if value is None or np.isnan(value)]


def in_the_dashboard(api, outage):
    line = api.get("/api/bags/1/topics/odom", params={"layout": "series", "max_points": 2000}).json()["series"]
    return breaks(line["data"]["t"], line["data"]["v"])


def in_an_overlay(api, outage):
    from resurrector.core.cross_bag import series_of_bags

    lines, start, *_ = series_of_bags([outage], "/odom")[0]
    t, v = lines["data"]
    return breaks((t - start) / 1e9, v)


def in_a_compare_cell(api, outage):
    line = api.post("/api/compare/topics", json={
        "bag_ids": [1, 1], "topic": "/odom", "layout": "series"}).json()["series"][0]
    return breaks(line["data"]["t"], line["data"]["v"])


def in_a_difference(api, outage):
    line = api.post("/api/compare/topics", json={
        "bag_ids": [1, 1], "topic": "/odom", "layout": "series", "diff": "data"}).json()["diff"]
    return breaks(line["t"], line["v"])


def in_a_transform(api, outage):
    line = api.post("/api/transforms/preview", json={
        "bag_id": 1, "topic": "/odom", "op": "moving_average", "column": "data", "params": {"window": 3}}).json()
    return breaks(line["t_sec"], [next(v for k, v in row.items() if k != "timestamp_ns") for row in line["data"]])


@pytest.mark.parametrize(
    "drawn", [in_the_dashboard, in_an_overlay, in_a_compare_cell, in_a_difference, in_a_transform])
def test_a_line_stops_at_each_outage_however_long_the_others_were(api, outage, drawn):
    at = [b for b in drawn(api, outage) if b > 1]  # a moving average starts without a value
    assert any(10 < b < 600 for b in at) and any(604 < b < 612 for b in at), at
    assert len(at) == 2


def test_a_value_in_the_middle_of_an_outage_is_no_value(api):
    row = api.get("/api/bags/1/topics/odom/value", params={"t_sec": 608}).json()
    assert "value" not in str(row.get("values") or row.get("value") or ""), row
    assert api.get("/api/bags/1/topics/odom", params={"layout": "series"}).json()["reach_sec"] < 1


def test_the_window_around_an_outage_names_it(outage):
    from resurrector.core.copilot import window_activity

    *_, topics, _ = window_activity(BagFrame(outage), 600, 620)
    odom = next(t for t in topics if t["topic"] == "/odom")
    assert (odom["silent_from_sec"], odom["silent_for_sec"]) == (pytest.approx(603.9), pytest.approx(8.1))


def test_the_agent_judges_gaps_by_the_topics_own_interval(outage, monkeypatch):
    from resurrector.agent import tools

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(outage.parent))
    gaps = tools.call("topic_stats", {"bag": str(outage), "topic": "/odom"})["gaps"]
    assert "8.1" in str(gaps) and "590.1" in str(gaps), gaps


def test_a_topic_of_three_nodes_that_send_together_has_no_silences(tmp_path):
    """Three nodes send within 2 ms of each other, once a second: the median
    interval is 1 ms, and a second between bursts is no outage."""
    from resurrector.core.streaming import silence_ns

    p = write_typed_bag(tmp_path / "nodes.mcap", {"/diag": FLOAT}, [
        (i * S + k * S // 1000, "/diag", {"data": float(k)}) for i in range(60) for k in range(3)])
    assert silence_ns(BagFrame(p)["/diag"]) > S


def _ten_hz(path, sent=lambda i: True):
    return write_typed_bag(path, {"/ten": FLOAT}, [
        (i * S // 10, "/ten", {"data": 1.0}) for i in range(120) if sent(i)])


def test_a_contract_from_a_bag_with_a_hole_passes_a_bag_without_one(tmp_path):
    from resurrector.core.contract import check_contract, infer_contract

    hole = _ten_hz(tmp_path / "hole.mcap", lambda i: not 40 <= i < 100)
    whole = _ten_hz(tmp_path / "whole.mcap")
    contract = infer_contract([hole])
    assert check_contract(whole, contract).passed
    assert check_contract(hole, contract).passed
    [note] = contract.notes
    assert note.startswith("/ten has silences in hole.mcap: ") and "10.0 Hz without them" in note
    assert infer_contract([whole]).notes == []


def test_contract_init_says_so_in_the_terminal_and_not_in_the_file(tmp_path):
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    hole = _ten_hz(tmp_path / "hole.mcap", lambda i: not 40 <= i < 100)
    r = CliRunner().invoke(app, ["contract", "init", str(hole), "-o", str(tmp_path / "c.yaml")])
    assert r.exit_code == 0 and "/ten has silences in hole.mcap" in " ".join(r.output.split())
    assert "silences" not in (tmp_path / "c.yaml").read_text()


def test_damage_in_the_last_part_leaves_the_interval_known(tmp_path):
    from mcap.reader import make_reader

    from resurrector.ingest.parser import parse_bag

    p = write_typed_bag(tmp_path / "d.mcap", {"/x": FLOAT}, [
        (i * S // 1000, "/x", {"data": i * .37}) for i in range(60_000)])
    c = make_reader(open(p, "rb")).get_summary().chunk_indexes[-1]
    data, middle = bytearray(p.read_bytes()), c.chunk_start_offset + c.chunk_length // 2
    data[middle:middle + 200] = bytes(b ^ 0x5A for b in data[middle:middle + 200])
    p.write_bytes(data)
    assert parse_bag(p).usual_interval_ns("/x") == pytest.approx(1e6, rel=.01)
