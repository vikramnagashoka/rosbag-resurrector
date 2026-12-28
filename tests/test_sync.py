"""Tests for multi-stream temporal synchronization."""

import logging
import struct
import tempfile
from pathlib import Path

import polars as pl
import pytest
from mcap.writer import Writer

from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from tests.test_agent_tools import write_two_joint_topics
from resurrector.core.bag_frame import BagFrame


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def healthy_bag(tmp_dir):
    return generate_bag(tmp_dir / "healthy.mcap", BagConfig(duration_sec=2.0))


class TestSync:
    def test_sync_nearest(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        df = bf.sync(["/imu/data", "/joint_states"], method="nearest", tolerance_ms=50)
        assert isinstance(df, pl.DataFrame)
        assert df.height > 0
        assert "timestamp_ns" in df.columns
        # Should have columns from both topics
        cols = set(df.columns)
        assert any("linear_acceleration" in c for c in cols)
        assert any("position" in c for c in cols)

    def test_sync_interpolate(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        df = bf.sync(["/imu/data", "/joint_states"], method="interpolate")
        assert isinstance(df, pl.DataFrame)
        assert df.height > 0

    def test_sync_sample_and_hold(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        df = bf.sync(["/imu/data", "/joint_states"], method="sample_and_hold")
        assert isinstance(df, pl.DataFrame)
        assert df.height > 0

    def test_sync_invalid_method(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        with pytest.raises(ValueError):
            bf.sync(["/imu/data", "/joint_states"], method="invalid")

    def test_sync_single_topic(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        df = bf.sync(["/imu/data"], method="nearest")
        assert isinstance(df, pl.DataFrame)
        assert df.height > 0

    def test_sync_anchor_topic(self, healthy_bag):
        bf = BagFrame(healthy_bag)
        # Use the lower-frequency topic as anchor
        df = bf.sync(
            ["/imu/data", "/joint_states"],
            method="nearest",
            anchor="/joint_states",
        )
        assert df.height > 0
        # Should have roughly as many rows as joint_states
        joint_count = bf["/joint_states"].message_count
        assert abs(df.height - joint_count) < joint_count * 0.1


@pytest.fixture(params=["eager", "streaming"])
def engine(request):
    return request.param


@pytest.fixture
def early_bag(tmp_dir):
    """/a: 100 messages over 0.99 s. /b: only the first 20, to 0.19 s."""
    return write_two_joint_topics(tmp_dir / "early.mcap", 100, 0, second_rows=20)


def _write_strings(path, topics: dict[str, list[float]]) -> Path:
    """std_msgs/String topics; each message's text is its time in seconds, written in the order given."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        sid = w.register_schema("std_msgs/msg/String", "ros2msg", b"string data")
        for topic, times in topics.items():
            cid = w.register_channel(topic, "cdr", sid)
            for i, t in enumerate(times):
                text = f"{t}".encode() + b"\0"
                ns = 1_700_000_000 * 10**9 + int(t * 1e9)
                w.add_message(cid, ns, b"\x00\x01\x00\x00" + len(text).to_bytes(4, "little") + text, ns, i)
        w.finish()
    return path


def _write_int64(path, topics: dict[str, list[tuple[int, int]]]) -> Path:
    """std_msgs/Int64 topics of (nanoseconds from the start, value)."""
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        sid = w.register_schema("std_msgs/msg/Int64", "ros2msg", b"int64 data")
        for topic, samples in topics.items():
            cid = w.register_channel(topic, "cdr", sid)
            for ns, value in samples:
                t = 1_700_000_000 * 10**9 + ns
                w.add_message(cid, t, b"\x00\x01\x00\x00" + struct.pack("<q", value), t)
        w.finish()
    return path


class TestExactNumbers:
    BIG = 1_700_000_000_000_000_123

    @pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
    def test_rounded_integers_are_named(self, tmp_dir, engine, method, caplog):
        """EXP-09: a 64-bit id came out of a synced table changed, with no word."""
        ms = 10**6
        bag = _write_int64(tmp_dir / "ids.mcap", {
            "/tick": [(i * ms, i) for i in range(50)],
            "/ids": [(i * 10 * ms, self.BIG + i) for i in range(5)],
            "/small": [(i * 10 * ms, 2**53) for i in range(5)],
        })
        bf = BagFrame(bag)
        with caplog.at_level(logging.WARNING):
            df = bf.sync(["/tick", "/ids", "/small"], method=method, engine=engine)
        assert df["ids__data"][0] != self.BIG
        named = [r.getMessage() for r in caplog.records if "2**53" in r.getMessage()]
        assert len(named) == 1 and named[0].startswith("/ids has integers beyond +/-2**53 in data"), named
        # The way out the warning names.
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            df = bf.sync(["/tick", "/ids"], method=method, engine=engine, anchor="/ids")
        assert df["ids__data"].to_list() == [self.BIG + i for i in range(5)]
        assert "2**53" not in caplog.text

    def test_a_synced_parquet_export_warns_too(self, tmp_dir, caplog):
        bag = _write_int64(tmp_dir / "ids.mcap", {
            "/tick": [(i * 10**6, i) for i in range(50)], "/ids": [(0, self.BIG)]})
        with caplog.at_level(logging.WARNING):
            BagFrame(bag).export(topics=["/tick", "/ids"], format="parquet", output=str(tmp_dir / "o"), sync=True)
        assert "/ids has integers beyond +/-2**53 in data" in caplog.text

    def test_interpolate_uses_exact_times(self, tmp_dir, engine):
        """EXP-14: epoch nanoseconds as float64 step by 256 ns, so a 1 kHz ramp gave 0.3499904 for 0.35."""
        bag = _write_int64(tmp_dir / "ramp.mcap", {
            "/ramp": [(i * 10**6, i) for i in range(1000)],
            "/anchor": [(i * 10**6 + 350_000, i) for i in range(999)],
        })
        df = BagFrame(bag).sync(["/anchor", "/ramp"], method="interpolate", anchor="/anchor", engine=engine)
        assert df["ramp__data"].to_list() == [i + 0.35 for i in range(999)]


class TestSlices:
    @pytest.mark.parametrize("tolerance_ms", [None, 0, 25, 400])
    @pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
    def test_a_slice_syncs_like_a_bag_of_only_those_messages(self, tmp_dir, engine, method, tolerance_ms):
        """Would catch: a slice matching samples outside its range, or a method or tolerance
        that a slice's sync ignores."""
        ms = 10**6
        topics = {
            "/a": [(i * 10 * ms, i) for i in range(100)],
            "/b": [(i * 37 * ms, i) for i in range(27) if not 10 <= i < 15],
        }
        lo, hi = 200 * ms, 700 * ms
        whole = BagFrame(_write_int64(tmp_dir / "whole.mcap", topics))
        cut = BagFrame(_write_int64(tmp_dir / "cut.mcap", {
            t: [(ns, v) for ns, v in samples if lo <= ns < hi] for t, samples in topics.items()}))
        args = (["/a", "/b"], method, tolerance_ms)
        got = whole.time_slice(0.2, 0.7).sync(*args, engine=engine)
        assert got.height == 50 and got.equals(cut.sync(*args, engine=engine))
        # A slice of a slice too.
        assert got.equals(whole.time_slice(0.1, 0.9).time_slice(0.1, 0.6).sync(*args, engine=engine))

    def test_auto_picks_the_engine_and_anchor_by_the_slice(self, tmp_dir, monkeypatch):
        """message_count on a slice counts the slice. Would catch: a short slice of a long topic
        sent to the streaming engine, or anchored to a topic that is quiet in it."""
        from resurrector.core import sync as sync_module
        bag = write_two_joint_topics(tmp_dir / "s.mcap", 100, 0, topics=("/short", "/long"))
        quiet = tmp_dir / "quiet.mcap"
        _copy_without(bag, quiet, "/short", 0.0, 0.5)
        used = []
        for name in ("_iter_eager", "_streaming_chunks"):
            real = getattr(sync_module, name)
            monkeypatch.setattr(sync_module, name,
                                lambda *a, _n=name, _r=real, **k: used.append(_n) or _r(*a, **k))
        monkeypatch.setattr(sync_module, "LARGE_TOPIC_THRESHOLD", 60)
        bf = BagFrame(quiet)
        assert bf.sync(["/short", "/long"]).height == 100
        assert bf.time_slice(0.0, 0.3).sync(["/short", "/long"]).height == 30
        assert used == ["_streaming_chunks", "_iter_eager"]
        for engine in ("eager", "streaming"):
            df = bf.time_slice(0.2, 0.52).sync(["/short", "/long"], engine=engine)
            assert df.height == 32 and df.columns[1].startswith("long__")


class TestTolerance:
    """PY-08: a passed tolerance did nothing to sample_and_hold and interpolate."""

    @pytest.mark.parametrize("method", ["sample_and_hold", "interpolate"])
    def test_it_limits_every_method_only_when_passed(self, tmp_dir, engine, method):
        bag = write_two_joint_topics(tmp_dir / "gap.mcap", 100, 0)
        gappy = tmp_dir / "gappy.mcap"  # /b silent from 0.2 s to 0.8 s
        _copy_without(bag, gappy, "/b", 0.2, 0.8)
        bf = BagFrame(gappy)
        free = bf.sync(["/a", "/b"], method=method, anchor="/a", engine=engine)["b__position.0"]
        capped = bf.sync(["/a", "/b"], method, 100, "/a", engine=engine)["b__position.0"]
        assert free.is_nan().sum() == 0
        # hold: 0.19 s is good until 0.29 s. interpolate: nothing across a 0.61 s gap.
        first = 30 if method == "sample_and_hold" else 20
        assert capped.is_nan().arg_true().to_list() == list(range(first, 80))

    def test_nearest_still_defaults_to_50_ms(self, early_bag, engine):
        """Would catch: the default sync changing for everyone who never passed a tolerance."""
        bf = BagFrame(early_bag)
        df = bf.sync(["/a", "/b"], anchor="/a", engine=engine)
        assert df.equals(bf.sync(["/a", "/b"], anchor="/a", tolerance_ms=50, engine=engine))
        assert df["b__position.0"].is_nan().sum() == 100 - 25


def _copy_without(src: Path, dst: Path, topic: str, start: float, end: float) -> None:
    from mcap.reader import make_reader
    with open(src, "rb") as f, open(dst, "wb") as out:
        w = Writer(out)
        w.start(profile="ros2")
        ids: dict[str, int] = {}
        zero = None
        for schema, channel, m in make_reader(f).iter_messages():
            zero = m.log_time if zero is None else zero
            if channel.topic not in ids:
                sid = w.register_schema(schema.name, schema.encoding, schema.data)
                ids[channel.topic] = w.register_channel(channel.topic, channel.message_encoding, sid)
            if channel.topic != topic or not start <= (m.log_time - zero) / 1e9 < end:
                w.add_message(ids[channel.topic], m.log_time, m.data, m.publish_time)
        w.finish()


class TestTopicsWithTooLittle:
    """PY-13: a topic with no messages in the range left the table without a word."""

    @pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
    def test_a_topic_silent_in_the_slice_keeps_its_columns(self, early_bag, engine, method, caplog):
        bf = BagFrame(early_bag)
        whole = bf.sync(["/a", "/b"], method=method, anchor="/a", engine=engine)
        with caplog.at_level(logging.WARNING):
            df = bf.time_slice(0.5, 0.8).sync(["/a", "/b"], method=method, anchor="/a", engine=engine)
        assert df.columns == whole.columns and df.schema == whole.schema
        assert df.height == 30 and df["b__position.0"].is_nan().all()
        assert ("/b has no messages in this range, so there are no values (NaN, or null) in its columns."
                in caplog.text)

    def test_a_topic_with_no_messages_at_all_is_named(self, tmp_dir, engine, caplog):
        bag = _write_strings(tmp_dir / "s.mcap", {"/a": [0.0, 0.1], "/silent": []})
        with caplog.at_level(logging.WARNING):
            df = BagFrame(bag).sync(["/a", "/silent"], engine=engine)
        assert df.columns == ["timestamp_ns", "a__data"] and df.height == 2
        assert "/silent has no messages in this bag, so the synced table has no columns for it." in caplog.text

    def test_one_message_is_too_few_to_interpolate(self, tmp_dir, engine, caplog):
        bag = write_two_joint_topics(tmp_dir / "one.mcap", 50, 0, second_rows=1)
        with caplog.at_level(logging.WARNING):
            df = BagFrame(bag).sync(["/a", "/b"], method="interpolate", anchor="/a", engine=engine)
        assert df["b__position.0"].is_nan().sum() == 49 and df["b__position.0"][0] == 0.0
        assert "/b has one message in this range, too few to interpolate" in caplog.text

    @pytest.mark.parametrize("anchor,words", [
        ("/b", "The anchor /b has no messages in this range"),
        (None, None),
    ])
    def test_an_empty_anchor(self, early_bag, engine, caplog, anchor, words):
        """Would catch: an empty table with no reason given, or a KeyError from the eager engine."""
        with caplog.at_level(logging.WARNING):
            df = BagFrame(early_bag).time_slice(0.5, 0.8).sync(["/b", "/a"], anchor=anchor, engine=engine)
        assert df.height == (0 if anchor else 30)
        assert words is None or words in caplog.text

    def test_an_empty_result_says_so(self, early_bag, engine, caplog):
        with caplog.at_level(logging.WARNING):
            df = BagFrame(early_bag).time_slice(5.0, 6.0).sync(["/a", "/b"], engine=engine)
        assert df.height == 0
        assert "None of the topics (/a, /b) has a message in this range, so the synced table is empty." in caplog.text


class TestArguments:
    def test_one_string_for_topics(self, early_bag):
        """PY-28: sync("/a") failed with "Topic '/' not found"."""
        bf = BagFrame(early_bag)
        for source in (bf, bf.time_slice(0.0, 0.5)):
            with pytest.raises(TypeError, match=r"pass \['/a'\]"):
                source.sync("/a")

    def test_a_slice_takes_the_same_arguments_as_the_bag(self, early_bag):
        """Would catch: bf.time_slice(...).sync(topics, "nearest", 20) as a TypeError."""
        bf = BagFrame(early_bag)
        args = (["/a", "/b"], "nearest", 20, "/a")
        assert bf.time_slice(0.0, 5.0).sync(*args).equals(bf.sync(*args))

    @pytest.mark.parametrize("option", ["method", "engine", "boundary", "out_of_order"])
    def test_unknown_values_name_the_choices(self, early_bag, option):
        """PY-09, PY-24: boundary="bogus" was ignored on small bags."""
        with pytest.raises(ValueError, match="(?s)bogus.*(Use '|Choose one of: )"):
            BagFrame(early_bag).sync(["/a", "/b"], **{option: "bogus"})


def test_interpolate_keeps_text(tmp_dir, engine):
    """PY-10: the README says strings carry forward; the eager engine dropped them."""
    bag = _write_strings(tmp_dir / "s.mcap", {"/a": [0.0, 0.1, 0.2, 0.3], "/state": [0.05, 0.25]})
    df = BagFrame(bag).sync(["/a", "/state"], method="interpolate", anchor="/a", engine=engine)
    assert df["state__data"].to_list() == [None, "0.05", "0.05", None]


def test_a_bag_written_out_of_order_needs_no_policy(tmp_dir, engine):
    """The docs say so: messages come in log-time order whatever order they were written in."""
    order = [0.3, 0.1, 0.0, 0.4, 0.2]
    bag = _write_strings(tmp_dir / "s.mcap", {"/a": order, "/b": order[::-1]})
    df = BagFrame(bag).sync(["/a", "/b"], engine=engine, out_of_order="error")
    assert df["a__data"].to_list() == df["b__data"].to_list() == ["0.0", "0.1", "0.2", "0.3", "0.4"]
