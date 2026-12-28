"""A topic that was silent for a while: its average rate has the silences in
it, so nothing may measure a silence, or a good bag, by that rate."""

from __future__ import annotations

import numpy as np
import pytest

from resurrector import BagFrame
from tests.fixtures.typed_bag import FLOAT, T0, write_typed_bag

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


def test_switching_to_a_slower_mode_does_not_hide_an_earlier_outage(tmp_path, monkeypatch):
    from resurrector.agent import tools
    from resurrector.core.contract import check_contract, infer_contract
    from resurrector.core.cross_bag import difference_of_bags

    def recorded(name, times_ms):
        return write_typed_bag(tmp_path / name, {"/t": FLOAT}, [
            (ms * 10**6, "/t", {"data": 1.0}) for ms in times_ms])

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    reference = recorded("nominal.mcap", range(3000))
    actual = recorded("actual.mcap", [*range(1000), *range(1400, 2400), *range(2649, 7400, 250)])
    stats = tools.call("topic_stats", {"bag": str(actual), "topic": "/t"})
    ts, diff = difference_of_bags(reference, actual, "/t", "data", max_points=6000)
    assert stats["gaps"]["count"] > 0
    assert np.isnan(diff[np.argmin(abs(ts - 1.2))])
    assert check_contract(reference, infer_contract([actual])).passed


def test_a_fast_run_across_blocks_is_not_a_burst():
    from resurrector.ingest.pace import Tally

    # Split a 120 ms run at the reader's first boundary (1,008 messages).
    # Its two pieces alone would look like short bursts at 1 Hz.
    first = np.arange(948) * 50_000
    fast = first[-1] + S + np.arange(121) * 1_000_000
    t = np.concatenate([first, fast, fast[-1] + np.arange(1, 21) * S])
    whole, parts = Tally(), Tally()
    whole.add(t, final=True)
    parts.add(t[:1024])
    parts.add(t[1024:], final=True)
    assert parts.rate_while_sending() == whole.rate_while_sending() == pytest.approx(1067 / 0.16735)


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


def bursts(path, sizes, every_ns, apart_ns=S // 10, topic="/x"):
    """``sizes`` messages at a time, ``apart_ns`` apart, a burst every ``every_ns``; /ref at 10 Hz."""
    end = len(sizes) * every_ns
    return write_typed_bag(path, {topic: FLOAT, "/ref": FLOAT}, [
        *((b * every_ns + i * apart_ns, topic, {"data": 1.0}) for b, n in enumerate(sizes) for i in range(n)),
        *((t, "/ref", {"data": 0.0}) for t in range(0, end, S // 10))])


def lines_breaks(path, topic="/x"):
    from resurrector.core.cross_bag import series_of_bags

    lines, start, *_ = series_of_bags([path], topic)[0]
    t, v = lines["data"]
    return len(breaks((t - start) / 1e9, v))


@pytest.mark.parametrize("sizes, every_sec, apart_sec, silences", [
    ([5, 6, 7, 8, 9] * 4, 11, .1, 19),   # 10 Hz for half a second, then ten silent
    ([4] * 3, 104, 1, 2),                # 12 messages at 1 Hz with two outages
    ([5, 5, 5, 6], 50, 1, 3),            # 21 with three
    ([100] * 3, 600, .1, 2),             # hundreds
    ([3] * 60, 1, .001, 0),              # three nodes that send together, once a second
    ([20] * 60, 1, .001, 0),             # a lidar's packets
])
def test_a_line_stops_at_each_silence_however_many_there_are(tmp_path, sizes, every_sec, apart_sec, silences):
    """Would catch: the silence taken for the usual interval as soon as more
    than one interval in ten was one, and none of them drawn or named."""
    p = bursts(tmp_path / "b.mcap", sizes, every_sec * S, int(apart_sec * S))
    assert lines_breaks(p) == silences


@pytest.mark.parametrize("n_bursts", [40, 400])  # all of the intervals known, and a sample
def test_the_rate_of_a_topic_that_sends_a_few_at_once_is_its_average(tmp_path, monkeypatch, n_bursts):
    """Would catch: "has silences, 4829.6 Hz without them" of a 28 Hz GPS
    receiver, a contract that let 5,795 Hz pass, and 6,237 gaps in it."""
    from resurrector.agent import tools
    from resurrector.core.contract import check_contract, infer_contract

    good = bursts(tmp_path / "good.mcap", [20] * n_bursts, S, S // 1000)
    contract = infer_contract([good])
    assert contract.notes == [] and check_contract(good, contract).passed
    fast = bursts(tmp_path / "fast.mcap", [500] * 40, S, S // 500)
    assert "/x" in str(check_contract(fast, contract).violations)
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    answer = tools.call("topic_stats", {"bag": str(good), "topic": "/x"})
    assert answer["gaps"]["count"] == 0 and answer["expected_rate_hz"] == pytest.approx(20, rel=.05), answer
    # A pause of three seconds in it is one.
    late = bursts(tmp_path / "late.mcap", [20] * n_bursts + [0, 0] + [20] * n_bursts, S, S // 1000)
    assert tools.call("topic_stats", {"bag": str(late), "topic": "/x"})["gaps"]["count"] == 1


def _many_topics(path, **writer):
    """Ten topics at 5 Hz beside one at 200 Hz that fills the chunks."""
    from mcap_ros2.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f, **writer)
        schema = w.register_msgdef(*FLOAT)
        for i in range(8000):
            for topic in ["/fast", *(f"/slow{k}" for k in range(10) if i % 40 == k)]:
                w.write_message(topic, schema, {"data": 1.0}, log_time=T0 + i * S // 200, publish_time=T0)
        w.finish()
    return path


def test_the_intervals_of_all_small_topics_come_from_one_read(tmp_path, monkeypatch):
    """Would catch: a pass over the whole bag for each of its topics, again for
    each request (explain took 23 s on a bag where it had taken 2)."""
    from resurrector.ingest import fast_mcap, parser

    passes, index_reads = [], []
    times = fast_mcap.topic_times
    for name in ("iter_sizes", "iter_timing"):
        read = getattr(parser.MCAPParser, name)
        monkeypatch.setattr(parser.MCAPParser, name, lambda self, *a, _read=read, **k: passes.append(1) or _read(self, *a, **k))
    monkeypatch.setattr(fast_mcap, "topic_times", lambda *a, **k: index_reads.append(1) or times(*a, **k))
    for name, n_passes, writer in (("indexed", 0, {"chunk_size": 4096}), ("unchunked", 1, {"chunk_size": 1 << 30})):
        passes.clear(), index_reads.clear()
        path = _many_topics(tmp_path / f"{name}.mcap", **writer)
        if name == "unchunked":
            path = _without_chunks(path)
        for _ in range(2):  # another request opens the bag again
            for k in range(10):
                assert parser.parse_bag(path).usual_interval_ns(f"/slow{k}") == pytest.approx(S / 5, rel=.01)
        assert (len(passes), len(index_reads)) == (n_passes, 1 - n_passes), name


def _without_chunks(path):
    from mcap.reader import make_reader
    from mcap.writer import Writer

    out = path.with_name("plain.mcap")
    with open(path, "rb") as f, open(out, "wb") as g:
        w = Writer(g, use_chunking=False)
        w.start(profile="ros2", library="test")
        channels = {}
        for schema, channel, m in make_reader(f).iter_messages():
            if channel.topic not in channels:
                channels[channel.topic] = w.register_channel(
                    channel.topic, "cdr", w.register_schema(schema.name, schema.encoding, schema.data))
            w.add_message(channels[channel.topic], m.log_time, m.data, m.publish_time)
        w.finish()
    return out
