"""What the dashboard plots, counts and labels, checked against a bag whose
values say when they were recorded (``fixtures/known_values_bag.py``).

One axis everywhere: seconds from the bag's start.
"""

from __future__ import annotations

import math
import os

import pytest
from httpx import ASGITransport, AsyncClient
from mcap_ros2.writer import Writer

from resurrector.dashboard.cache import clear_topic_cache
from resurrector.ingest import fast_mcap
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.scanner import scan_path
from resurrector.ingest.parser import parse_bag
from tests.fixtures.known_values_bag import SPIKY_COUNT, T0, write_known_values_bag
from tests.fixtures.odd_bags import write_odd_bags
from tests.fixtures.typed_bag import T0 as TYPED_T0, write_typed_bag


@pytest.fixture(scope="module")
def known(tmp_path_factory):
    """``(index path, bag id, bag path)`` of the indexed known-values bag."""
    root = tmp_path_factory.mktemp("known")
    bag = write_known_values_bag(root / "bags" / "known.mcap")
    db = root / "index.db"
    index = BagIndex(db)
    scanned = next(iter(scan_path(bag)))
    bag_id = index.upsert_bag(scanned, parse_bag(bag).get_metadata())
    index.close()
    return db, bag_id, bag


@pytest.fixture
async def client(known, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(known[0]))
    clear_topic_cache()
    from resurrector.dashboard.api import app
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def _series(client, bag_id, topic, **params):
    r = await client.get(f"/api/bags/{bag_id}/topics{topic}", params={"layout": "series", **params})
    assert r.status_code == 200, r.text
    return r.json()


@pytest.mark.asyncio
class TestSeriesLayout:
    async def test_rows_of_two_fields_have_the_times_they_were_recorded_at(self, client, tmp_path):
        """Would catch: `layout=rows` with the lowest `s` and the lowest `c` of a stretch in one row, at one time."""
        bag = write_typed_bag(tmp_path / "two.mcap", {"/wave": ("acme/msg/Two", "float64 s\nfloat64 c\n")}, [
            (i * 10**9 // 200, "/wave", {"s": math.sin(math.pi * i / 20), "c": math.cos(math.pi * i / 20)})
            for i in range(12_000)])
        index = BagIndex(os.environ["RESURRECTOR_DB_PATH"])
        bag_id = index.upsert_bag(next(iter(scan_path(bag))), parse_bag(bag).get_metadata())
        try:
            r = await client.get(f"/api/bags/{bag_id}/topics/wave", params={"max_points": 2000})
        finally:
            index.remove_bag(bag_id)
            index.close()
        rows = r.json()["data"]
        assert r.json()["downsampled"] and 1000 <= len(rows) <= 2000
        for row in rows:
            i = round((row["timestamp_ns"] - TYPED_T0) / 5e6)
            assert (row["s"], row["c"]) == pytest.approx((math.sin(math.pi * i / 20), math.cos(math.pi * i / 20)), abs=1e-9)
        assert max(r["s"] for r in rows) == pytest.approx(1) and min(r["c"] for r in rows) == pytest.approx(-1)

    async def test_every_point_is_a_recorded_value_at_its_time(self, client, known):
        # Would catch: lows drawn at a bucket's start and highs at its end,
        # so a straight line became stairs and a falling one a sawtooth.
        for topic, value in (("/ramp", lambda t: t), ("/fall", lambda t: -t)):
            body = await _series(client, known[1], topic, max_points=200)
            line = body["series"]["data"]
            assert body["downsampled"] is True and body["total"] == 2001
            assert 100 < len(line["t"]) <= 200
            assert all(v == pytest.approx(value(t), abs=1e-9) for t, v in zip(line["t"], line["v"]))
            assert (line["t"][0], line["t"][-1]) == (0.0, 20.0)

    async def test_late_topic_and_zoom_keep_bag_time(self, client, known):
        # Would catch: a plot counting from the topic's first message, so
        # 14 s read as 6 s, and a zoom's own first point becoming zero.
        body = await _series(client, known[1], "/late_ramp", max_points=100)
        assert (body["first_sec"], body["last_sec"]) == (8.0, 20.0)
        assert body["series"]["data"]["t"][0] == 8.0
        zoomed = await _series(client, known[1], "/late_ramp", start_sec=14, end_sec=15.2, max_points=1000)
        line = zoomed["series"]["data"]
        assert zoomed["total"] == 120 and zoomed["downsampled"] is False
        assert line["t"][0] == 14.0 and line["t"] == pytest.approx(line["v"])

    async def test_window_with_one_end(self, client, known):
        # Would catch: start_sec ignored unless end_sec came with it.
        body = await _series(client, known[1], "/ramp", start_sec=19)
        assert body["total"] == 101 and body["series"]["data"]["t"][0] == 19.0

    async def test_messages_that_fit_come_as_recorded(self, client, known):
        body = await _series(client, known[1], "/spiky", start_sec=0, end_sec=0.2, max_points=800)
        assert body["total"] == len(body["series"]["data"]["v"]) == 100
        assert [i for i, v in enumerate(body["series"]["data"]["v"]) if v] == [7, 47, 87]

    async def test_missing_values_are_gaps(self, client, known):
        # Would catch: NaN hidden inside a bucket's min and max, or sent as 0.
        body = await _series(client, known[1], "/with_nan", start_sec=0, end_sec=4)
        line = body["series"]["data"]
        assert all(v is None for t, v in zip(line["t"], line["v"]) if t < 2)
        assert {v for t, v in zip(line["t"], line["v"]) if t >= 2} == {None, 1.5}
        whole = (await _series(client, known[1], "/with_nan", max_points=200))["series"]["data"]
        assert whole["v"][0] is None

    async def test_field_missing_from_the_first_message(self, client, known):
        # Would catch: a joint that joins at 5 s missing from the plot.
        for points in (50, 1000):
            body = await _series(client, known[1], "/joints_grow", max_points=points)
            joint = body["series"]["position.2"]
            drawn = [t for t, v in zip(joint["t"], joint["v"]) if v is not None]
            assert drawn[0] == 5.0 and joint["v"][-1] == pytest.approx(2 + 19.9)

    async def test_text_is_named_and_its_rows_carry_their_time(self, client, tmp_path):
        # Would catch: "No numeric series to plot on /log." with no way to
        # read what it says, and rows with a time only in nanoseconds.
        write_odd_bags(tmp_path)
        bag = (tmp_path / "robot_names.fixture").rename(tmp_path / "robot.mcap")
        bag_id = (await client.post("/api/bags/upload", params={"filename": "robot.mcap"}, content=bag.read_bytes())).json()["id"]
        body = await _series(client, bag_id, "/log")
        assert body["series"] == {} and body["text"] == ["data"]
        assert (await _series(client, bag_id, "/garmi/left/franka_robot_state_broadcaster/robot_state"))["text"] == []
        page = (await client.get(f"/api/bags/{bag_id}/topics/log", params={"limit": 2, "offset": 9})).json()
        assert page["t_sec"] == [0.9, 1.0]
        assert [row["data"] for row in page["data"]] == ["step 9: pick up the red cube", "step 10: pick up the red cube"]
        past = await client.get(f"/api/bags/{bag_id}/topics/log", params={"start_sec": 5})
        assert (past.status_code, past.json()["t_sec"]) == (200, [])

    async def test_says_which_fields_have_no_column(self, client, known):
        body = await _series(client, known[1], "/wide")
        assert body["series"] == {} and body["left_out"] == {"data": "200 numbers"}

    async def test_layouts_dont_share_a_cache_entry(self, client, known):
        url = f"/api/bags/{known[1]}/topics/ramp"
        await _series(client, known[1], "/ramp", max_points=100)
        rows = (await client.get(url, params={"max_points": 100})).json()
        assert len(rows["data"]) <= 100 and rows["data"][0]["timestamp_ns"] == T0
        again = await _series(client, known[1], "/ramp", max_points=100)
        assert "series" in again

    async def test_rows_that_fit_come_as_recorded(self, client, known):
        r = await client.get(f"/api/bags/{known[1]}/topics/joints_grow", params={"max_points": 500})
        body = r.json()
        assert body["downsampled"] is False and len(body["data"]) == body["total"] == 200

    async def test_unknown_layout_and_bad_windows(self, client, known):
        url = f"/api/bags/{known[1]}/topics/ramp"
        assert (await client.get(url, params={"layout": "pie"})).status_code == 422
        r = await client.get(url, params={"layout": "series", "start_sec": 5, "end_sec": 2})
        assert r.status_code == 400 and "ends before it starts" in r.json()["detail"]


@pytest.fixture(scope="module")
def outage(tmp_path_factory):
    """A bag of small chunks: ``/sine`` (100 Hz) holds the sine of its time and
    is silent from 4 to 6 s; ``/slow`` (0.5 Hz) holds its time."""
    path = tmp_path_factory.mktemp("outage") / "outage.mcap"
    with open(path, "wb") as f:
        w = Writer(f, chunk_size=4096)
        schema = w.register_msgdef("std_msgs/msg/Float64", "float64 data")
        for i in range(2001):
            t = i / 100
            for topic, there, value in (("/sine", not 4 < t < 6, math.sin(t)), ("/slow", i % 200 == 0, t)):
                if there:
                    w.write_message(topic, schema, {"data": value}, log_time=T0 + i * 10**7, publish_time=T0 + i * 10**7)
        w.finish()
    return path


@pytest.mark.asyncio
class TestValueAtACursor:
    """GET /value: a plot of lows and highs doesn't hold the value at a time in between."""

    @pytest.fixture
    async def value(self, client, outage):
        with open(outage, "rb") as f:
            bag = (await client.post("/api/bags/upload", params={"filename": "outage.mcap"}, content=f.read())).json()

        async def ask(topic, t_sec):
            r = await client.get(f"/api/bags/{bag['id']}/value", params={"topic": topic, "t_sec": t_sec})
            assert r.status_code == 200, r.text
            return r.json()["t_sec"], r.json()["values"].get("data")
        return ask

    async def test_it_is_the_message_recorded_there(self, value):
        # Would catch: the nearest drawn point, a second away on a long bag.
        for t in (0.0, 1.23, 3.999, 12.3449, 20.0):
            at, v = await value("/sine", t)
            assert at == round(t, 2) and v == pytest.approx(math.sin(at))
        assert await value("/sine", 7.005) == (7.01, pytest.approx(math.sin(7.01)))  # a tie: the later one

    async def test_nothing_where_the_topic_was_silent(self, value):
        # Would catch: the last value before an outage passed off as what was
        # measured in the middle of it. A slow topic isn't silent.
        assert [await value("/sine", t) for t in (4.2, 5, 5.8, 21, -3, 1e300)] == [(None, None)] * 6
        assert (await value("/sine", 4.03))[0] == 4.0 and (await value("/sine", 5.97))[0] == 6.0
        assert await value("/slow", 5.3) == (6.0, 6.0)

    async def test_it_reads_a_small_part_of_the_bag(self, value, monkeypatch):
        # Would catch: a pass over the topic for every rest of the mouse.
        await value("/sine", 1)
        read, real = [], fast_mcap._read_chunk
        monkeypatch.setattr(fast_mcap, "_read_chunk", lambda fd, ci, *a, **k: read.append(ci) or real(fd, ci, *a, **k))
        await value("/sine", 12)
        assert 1 <= len(read) <= 6

    async def test_it_says_when_the_file_is_another_one(self, client, outage):
        # Would catch: a new recording's value on the line of the file it
        # replaced, since both were read under one name.
        with open(outage, "rb") as f:
            bag = (await client.post("/api/bags/upload", params={"filename": "again.mcap"}, content=f.read())).json()
        url, at = f"/api/bags/{bag['id']}/value", {"topic": "/sine", "t_sec": 1}
        drawn = await _series(client, bag["id"], "/sine", max_points=100)
        assert (await client.get(url, params=at)).json()["file"] == drawn["file"]
        assert (await client.get(url, params={**at, "t_sec": 5})).json()["file"] == drawn["file"], "in a silence too"
        stat = os.stat(bag["path"])
        os.utime(bag["path"], ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
        later = (await client.get(url, params=at)).json()["file"]
        assert later != drawn["file"]
        assert (await _series(client, bag["id"], "/sine", max_points=100))["file"] == later

    async def test_missing_values_and_other_topics(self, client, known):
        url = f"/api/bags/{known[1]}/value"
        nan = (await client.get(url, params={"topic": "/with_nan", "t_sec": 1})).json()
        assert (nan["t_sec"], nan["values"]) == (1.0, {"data": None})
        joints = (await client.get(url, params={"topic": "/joints_grow", "t_sec": 6})).json()["values"]
        assert joints["position.2"] == pytest.approx(8.0)
        assert (await client.get(url, params={"topic": "/nope", "t_sec": 1})).status_code == 404
        assert (await client.get(url, params={"topic": "/ramp", "t_sec": "nan"})).status_code == 422


@pytest.mark.asyncio
class TestStats:
    async def _field(self, client, bag_id, topic, field="data", **params):
        r = await client.get(f"/api/bags/{bag_id}/stats", params={"topic": topic, **params})
        assert r.status_code == 200, r.text
        body = r.json()
        return body, next(f for f in body["fields"] if f["name"] == field)

    async def test_covers_every_message(self, client, known):
        # Would catch: statistics of the plot's min/max points, which gave
        # this topic a mean near 50.
        body, f = await self._field(client, known[1], "/spiky")
        spikes = len(range(7, SPIKY_COUNT, 40))
        mean = 100 * spikes / SPIKY_COUNT
        assert body["messages"] == f["count"] == SPIKY_COUNT and f["missing"] == 0
        assert f["mean"] == pytest.approx(mean) and (f["min"], f["max"]) == (0, 100)
        assert f["std"] == pytest.approx(math.sqrt(mean * 100 - mean**2))

    async def test_window(self, client, known):
        body, f = await self._field(client, known[1], "/late_ramp", start_sec=10, end_sec=12)
        assert body["messages"] == 200
        assert (f["min"], f["max"]) == (10.0, pytest.approx(11.99))
        assert f["mean"] == pytest.approx(10.995)

    async def test_missing_values_are_counted_not_averaged(self, client, known):
        # Would catch: NaN as 0, or one NaN making every statistic NaN.
        body, f = await self._field(client, known[1], "/with_nan")
        assert f["mean"] == 1.5 and f["std"] == 0 and f["count"] == 1440
        assert f["missing"] == body["messages"] - 1440 == 561
        _, joint = await self._field(client, known[1], "/joints_grow", "position.2")
        assert joint["count"] == 150 and joint["missing"] == 50

    async def test_empty_window_and_unknown_topic(self, client, known):
        r = await client.get(f"/api/bags/{known[1]}/stats",
                             params={"topic": "/late_ramp", "start_sec": 1, "end_sec": 2})
        assert r.json()["messages"] == 0 and r.json()["fields"] == []
        r = await client.get(f"/api/bags/{known[1]}/stats", params={"topic": "/nope"})
        assert r.status_code == 404


@pytest.mark.asyncio
class TestOneTimeAxis:
    async def test_sync_rows_have_exact_times(self, client, known):
        # Would catch: nanosecond timestamps rounded by the browser's JSON.parse.
        r = await client.get(f"/api/bags/{known[1]}/sync",
                             params={"topics": "/ramp,/fall", "limit": 5})
        body = r.json()
        assert body["exact"]["timestamp_ns"] == [str(T0 + i * 10_000_000) for i in range(5)]
        assert body["t_sec"] == [0.0, 0.01, 0.02, 0.03, 0.04]
        assert list(body["exact"]) == ["timestamp_ns"]

    async def test_bookmark_by_seconds(self, client, known):
        # Would catch: a bookmark set at 14 s of a late topic saved or listed
        # as 6 s, or moved by the browser's rounding.
        url = f"/api/bags/{known[1]}/annotations"
        r = await client.post(url, json={"t_sec": 14.123456789, "text": "here", "topic": "/late_ramp"})
        assert r.status_code == 200 and r.json()["timestamp_ns"] == T0 + 14_123_456_789
        listed = (await client.get(url)).json()["annotations"]
        assert [a["t_sec"] for a in listed] == [14.123456789]
        r = await client.post(url, json={"timestamp_ns": T0 + 10**9, "text": "by ns"})
        assert r.json()["t_sec"] == 1.0
        for bad in ({"text": "x"}, {"t_sec": "soon", "text": "x"}, {"t_sec": True and None, "text": "x"}):
            assert (await client.post(url, json=bad)).status_code == 400

    async def test_camera_frame_by_seconds(self, client, known):
        url = f"/api/bags/{known[1]}/scene/camera-frame-at"
        r = await client.get(url, params={"topic": "/cam_b", "t_sec": 7.4})
        assert r.json()["frame_index"] == 7 and r.json()["t_sec"] == 7.0
        same = await client.get(url, params={"topic": "/cam_b", "time_ns": T0 + 7_400_000_000})
        assert same.json() == r.json()
        assert (await client.get(url, params={"topic": "/cam_b"})).status_code == 422

    async def test_compare_counts_from_each_bags_start(self, client, known):
        # Would catch: an overlay starting a late topic at 0, and lows and
        # highs drawn at bucket edges.
        r = await client.post("/api/compare/topics", json={
            "bag_ids": [known[1], known[1]], "topic": "/late_ramp",
            "offsets_sec": [0, 1.5], "max_points_per_bag": 100, "layout": "series",
        })
        first, second = (s["data"] for s in r.json()["series"])
        assert first["t"][0] == 8.0 and first["t"] == pytest.approx(first["v"])
        assert second["t"] == pytest.approx([t + 1.5 for t in first["t"]])
        r = await client.post("/api/compare/topics", json={"bag_ids": [known[1]], "topic": "/late_ramp"})
        assert r.json()["data"][0]["relative_t_sec"] == 8.0


@pytest.mark.asyncio
class TestWindows:
    @pytest.mark.parametrize("start, end, says", [
        (6, 4, "isn't after its start"), (5, 5, "isn't after its start"),
        (25, 30, "after the bag ends"), (-5, -1, "before the bag starts"),
        ("nan", 5, "isn't in the bag"),
    ])
    async def test_explain_and_report_refuse_windows_without_time(self, client, known, start, end, says):
        # Would catch: a backwards window explained as 1,000,000,000 Hz.
        for route in ("explain", "report"):
            r = await client.get(f"/api/bags/{known[1]}/{route}",
                                 params={"start_sec": start, "end_sec": end, "use_llm": False})
            assert r.status_code == 400, r.text
            assert says in r.json()["detail"] and "between 0 and 20.000 s" in r.json()["detail"]

    async def test_window_past_the_end_is_cut_to_the_bag(self, client, known):
        r = await client.get(f"/api/bags/{known[1]}/explain",
                             params={"start_sec": 14.5, "end_sec": 99, "use_llm": False})
        assert (r.json()["start_sec"], r.json()["end_sec"]) == (14.5, 20.0)

    async def test_report_is_named_after_its_window(self, client, known):
        # Would catch: 14.2-14.9 s and 14.0-14.99 s both saved as "14-14s".
        r = await client.get(f"/api/bags/{known[1]}/report",
                             params={"start_sec": 14.25, "end_sec": 14.9, "use_llm": False})
        assert 'filename="known_incident_14.25-14.9s.html"' in r.headers["content-disposition"]


def test_attachment_header_takes_any_bag_name():
    # Would catch: a 500 for a bag named with a quote or a letter outside Latin-1.
    from resurrector.dashboard.api import _attachment
    header = _attachment('fahrt "ü" 一.html')
    header.encode("latin-1")
    assert header.startswith('attachment; filename="fahrt ___ _.html"; filename*=UTF-8\'\'fahrt%20%22%C3%BC')


@pytest.mark.asyncio
class TestTransformPreview:
    async def _preview(self, client, bag_id, expression, topic="/ramp", **extra):
        return await client.post("/api/transforms/preview", json={
            "bag_id": bag_id, "topic": topic, "expression": expression, **extra})

    async def test_times_are_bag_seconds(self, client, known):
        # Would catch: a preview axis in epoch seconds.
        r = await self._preview(client, known[1], 'pl.col("data") * 2', "/late_ramp", max_points=100)
        body = r.json()
        assert len(body["t_sec"]) == len(body["data"]) <= 100
        assert all(row["result"] == pytest.approx(2 * t) for t, row in zip(body["t_sec"], body["data"]))
        assert body["head"][1] == {"t_sec": 8.01, "result": pytest.approx(16.02)}

    async def test_a_window_of_0_is_refused(self, client, known):
        # Would catch: a cell whose command says window=0 drawing a window of 1.
        r = await client.post("/api/transforms/preview", json={
            "bag_id": known[1], "topic": "/ramp", "column": "data", "op": "moving_average", "params": {"window": 0}})
        assert (r.status_code, r.json()["detail"]) == (400, "A moving average needs a window of 1 message or more.")

    async def test_a_part_is_the_whole_result_cut(self, client, known):
        # Would catch: a zoomed plot drawing the whole topic's 100 points, or
        # an integral that starts over at the window's edge.
        body = {"bag_id": known[1], "topic": "/ramp", "op": "integral", "column": "data", "max_points": 5000}
        whole = (await client.post("/api/transforms/preview", json=body)).json()
        part = (await client.post("/api/transforms/preview", json={**body, "start_sec": 5, "end_sec": 6})).json()
        assert part["total"] == 100 and part["t_sec"][0] == 5.0 and part["t_sec"][-1] == 5.99
        assert part["data"] == [row for row, t in zip(whole["data"], whole["t_sec"]) if 5 <= t < 6]
        assert part["data"][0][part["label"]] == pytest.approx(12.5)   # the area under t up to 5 s
        coarse = (await client.post("/api/transforms/preview", json={
            **body, "max_points": 100, "start_sec": 5, "end_sec": 5.5})).json()
        assert len(coarse["data"]) == 50 and not coarse["downsampled"]
        none = await client.post("/api/transforms/preview", json={**body, "topic": "/late_ramp", "start_sec": 1, "end_sec": 2})
        assert none.status_code == 200 and none.json()["data"] == [] and none.json()["total"] == 0
        r = await client.post("/api/transforms/preview", json={**body, "start_sec": 6, "end_sec": 5})
        assert r.status_code == 400 and "ends before it starts" in r.json()["detail"]

    async def test_a_topic_without_messages_is_named(self, client, tmp_path):
        # Would catch: "there's no column 'data' here. It has ."
        write_odd_bags(tmp_path)
        bag = (tmp_path / "hard_numbers.fixture").read_bytes()
        bag_id = (await client.post("/api/bags/upload", params={"filename": "hard.mcap"}, content=bag)).json()["id"]
        r = await self._preview(client, bag_id, 'pl.col("data")', "/quiet")
        assert (r.status_code, r.json()["detail"]) == (400, "/quiet has no messages in this bag.")

    async def test_missing_values_stay_missing(self, client, known):
        # Would catch: a column with one NaN previewed as nothing at all.
        r = await self._preview(client, known[1], 'pl.col("data") + 1', "/with_nan", max_points=100)
        values = [row["result"] for row in r.json()["data"]]
        assert values[0] is None and 2.5 in values

    async def test_aggregate_is_one_value(self, client, known):
        # Would catch: pl.col("data").mean() answered with a 500.
        r = await self._preview(client, known[1], 'pl.col("data").mean()')
        assert r.status_code == 200 and r.json()["scalar"] == pytest.approx(10.0) and r.json()["data"] == []

    @pytest.mark.parametrize("expression, says", [
        ('pl.col("data").filter(pl.col("data") > 5)', "pl.when("),
        ('pl.col("data").cast(pl.col("data"))', "expression error"),
        ('pl.col("dta")', "Did you mean data?"),
        ('pl.col("data").nope()', "no .nope to use there"),
        ('data * 2', 'pl.col("data")'),
        ('pl.concat_str(pl.col("data"))', "text, not numbers"),
        ('pl.col("data").implode()', None),
    ])
    async def test_what_cant_be_drawn_is_a_sentence(self, client, known, expression, says):
        # Would catch: a filter answered with a 500, and raw polars errors.
        r = await self._preview(client, known[1], expression)
        if says is None:
            assert r.status_code in (200, 400)
            return
        assert r.status_code == 400, r.text
        detail = r.json()["detail"]
        assert says in detail
        assert "Error:" not in detail and "\n" not in detail


@pytest.mark.asyncio
async def test_sync_says_where_values_are_held(client, known):
    # Would catch: a topic's last value repeated after it stopped, or its
    # first before it was ever recorded, shown like measurements; or the note
    # on rows left blank.
    noted = {}
    for method in ("nearest", "interpolate", "sample_and_hold"):
        body = (await client.get(f"/api/bags/{known[1]}/sync", params={
            "topics": "/ramp,/late_ramp,/joints_grow", "method": method, "limit": 10_000})).json()
        for col, first, last, before, after in (
            ("late_ramp__data", 8, 20, "Rows before /late_ramp starts (8.00 s) show its first value.", None),
            ("joints_grow__position.0", 0, 19.9, None,
             "Rows after /joints_grow ends (19.90 s) show its last value."),
        ):
            rows = [(t, row[col]) for row, t in zip(body["data"], body["t_sec"])]
            for held, note in (
                (any(v is not None for t, v in rows if t < first - 0.051), before),
                (any(v is not None for t, v in rows if t > last + 0.051), after),
            ):
                assert held == (note in body["notes"]), (method, col, body["notes"])
        noted[method] = body["notes"]
    # Only holding a sample repeats it; the other two leave the row without a value.
    assert noted == {"nearest": [], "interpolate": [], "sample_and_hold": [
        "Rows after /joints_grow ends (19.90 s) show its last value."]}


@pytest.mark.asyncio
async def test_sync_rows_around_a_time(client, known):
    # Would catch: only ever the bag's first rows, so a table that can't
    # follow the time cursor.
    url = f"/api/bags/{known[1]}/sync"
    params = {"topics": "/ramp,/fall", "limit": 50}
    whole = (await client.get(url, params={**params, "limit": 10_000})).json()
    assert whole["first_row"] == 0 and len(whole["data"]) == whole["total"] > 100
    for sec, where in ((12.0, "middle"), (0.0, "start"), (-3.0, "start"), (1e300, "end")):
        body = (await client.get(url, params={**params, "around_sec": sec})).json()
        first = body["first_row"]
        assert body["data"] == whole["data"][first:first + 50] and len(body["data"]) == 50
        assert body["t_sec"] == whole["t_sec"][first:first + 50] and body["total"] == whole["total"]
        if where == "middle":
            assert body["t_sec"][0] < sec < body["t_sec"][-1]
        assert first == {"start": 0, "end": whole["total"] - 50}.get(where, first)
    short = (await client.get(url, params={**params, "limit": 10_000, "around_sec": 12})).json()
    assert short["first_row"] == 0 and short["data"] == whole["data"]
    assert (await client.get(url, params={**params, "around_sec": "nan"})).status_code == 422
    assert (await client.get(url, params={**params, "limit": 0})).status_code == 422
