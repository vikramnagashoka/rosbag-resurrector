"""A value exactly on a limit, a setting that is NaN, and a slow topic's rate:
the same answer wherever they are compared or shown."""

from __future__ import annotations

import json
from contextlib import closing
from dataclasses import fields
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from mcap_ros2.writer import Writer
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.cli.main import app
from resurrector.core.bag_diff import diff_bags
from resurrector.core.bag_text import rate_text, rates_apart
from resurrector.core.benchmark import MetricSpec, _evaluate
from resurrector.core.contract import Contract, TopicContract, check_contract
from resurrector.core.cross_bag import align_bags_by_offset, difference_of_bags, series_of_bags
from resurrector.core.sync import synchronize
from resurrector.core.trim import trim_to_format
from resurrector.core.units import FOREVER_NS, at_most, ms_to_ns, number, sec_to_ns
from resurrector.ingest.health_check import HealthConfig

T0 = 1_780_000_000_000_000_000
MS, SEC = 10**6, 10**9
NAN, INF = float("nan"), float("inf")
F64 = ("std_msgs/msg/Float64", "float64 data\n")
IMAGE = ("sensor_msgs/msg/Image", """std_msgs/Header header
uint32 height
uint32 width
string encoding
uint8 is_bigendian
uint32 step
uint8[] data
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
""")
FRAME = {"header": {"stamp": {"sec": 0, "nanosec": 0}, "frame_id": "c"}, "height": 32, "width": 32,
         "encoding": "mono8", "is_bigendian": 0, "step": 32, "data": bytes(1024)}


def bag(path: Path, topics: dict) -> Path:
    """``topics``: {name: (type, definition, [(ns from T0, message), ...])}, written in the order given
    for one topic and in time order across several."""
    with Writer(str(path)) as w:
        rows = []
        for name, (kind, definition, messages) in topics.items():
            schema = w.register_msgdef(kind, definition)
            rows += [(ns, name, schema, m) for ns, m in messages]
        for ns, name, schema, m in rows if len(topics) == 1 else sorted(rows, key=lambda r: r[0]):
            w.write_message(name, schema, m, log_time=T0 + ns, publish_time=T0 + ns)
    return path


def numbers(path: Path, times, value=lambda i: float(i)) -> Path:
    return bag(path, {"/x": (*F64, [(t, {"data": value(i)}) for i, t in enumerate(times)])})


class Regressing:
    """A topic whose times step back, which no reader of a file gives."""

    def __init__(self, *times):
        self.message_count, self.times = len(times), times

    def iter_chunks(self, *_):
        yield pl.DataFrame({"timestamp_ns": list(self.times), "data": [float(i) for i in range(len(self.times))]})

    def to_polars(self, force=False):
        return next(self.iter_chunks())


# -- Exactly on the limit --


@pytest.mark.parametrize("sec, ns", [
    (4.1, 4_100_000_000), (2.01, 2_010_000_000), (1.001, 1_001_000_000), (-1.001, -1_001_000_000),
    (0.7 + 0.1, 800_000_000), (0, 0), (INF, FOREVER_NS), (-INF, -FOREVER_NS), (1e300, FOREVER_NS), (200 * 365 * 86400, 200 * 365 * 86400 * SEC)])
def test_seconds_as_whole_nanoseconds(sec, ns):
    """Would catch: int(4.1 * 1e9), which is a nanosecond before 4.1 s."""
    assert sec_to_ns(sec) == ns
    assert ms_to_ns(sec * 1000) == ns


def test_at_most_allows_float_error_only():
    """Would catch: 1.0 to 1.1 counted as over 10%, or a real step over the limit let through."""
    assert at_most(1.1 - 1.0, 0.1) and at_most(0.1, 0.1) and at_most(5, INF) and at_most(0, 0)
    assert not at_most(0.1000001, 0.1) and not at_most(1e-15, 0) and not at_most(NAN, 1)
    assert at_most(np.array([7, 8]), 0.07 * 100).tolist() == [True, False]


def reorder_ms(tmp_path, at):
    late = Regressing(0, 10 * MS, 10 * MS - round(at * MS), 20 * MS)
    return synchronize({"/a": late}, engine="streaming", out_of_order="reorder", max_lateness_ms=at).height == 4


def out_of_order_error_ms(tmp_path, at):
    times = [i * 10 * MS for i in range(200)]
    times.insert(101, times[100] - round(at * MS))
    report = BagFrame(numbers(tmp_path / "a.mcap", times)).health_report(HealthConfig(out_of_order_error_min_ms=at))
    return [i.severity.name for i in report.issues] == ["ERROR"]


def gap_error_sec(tmp_path, at):
    times = [i * 10 * MS for i in range(3000)]
    times += [times[-1] + round(at * SEC) + t for t in times]
    report = BagFrame(numbers(tmp_path / "a.mcap", times)).health_report(HealthConfig(gap_error_min_sec=at))
    return [i.severity.name for i in report.issues] == ["ERROR"]


def lost_share(tmp_path, at):
    """7 short drops in 100 messages, with 7% the limit."""
    times = [i * 100 * MS for i in range(100) if i % 14 != 9]
    report = BagFrame(numbers(tmp_path / "a.mcap", times)).health_report(HealthConfig(loss_error_threshold=at))
    return [i.severity.name for i in report.issues] == ["ERROR"]


def gap_multiplier(tmp_path, at):
    """An interval of ``at`` typical ones isn't longer than that."""
    times = [i * 100 * MS for i in range(100)]
    times += [times[-1] + round(at * 100 * MS) + t for t in times]
    report = BagFrame(numbers(tmp_path / "a.mcap", times)).health_report(HealthConfig(gap_multiplier=at))
    return not any("Gap of" in i.message for i in report.issues)


def size_deviation(tmp_path, at):
    text = ("std_msgs/msg/String", "string data\n")
    # 13 bytes besides the text: 100 in all, and 157 is 57% more.
    messages = [(i * 100 * MS, {"data": "x" * (100 + (round(at * 100) if i == 50 else 0) - 9)}) for i in range(100)]
    path = bag(tmp_path / "a.mcap", {"/x": (*text, messages)})
    assert sorted({size for _, _, size in BagFrame(path)._parser.iter_sizes()}) == [100, 157]
    return BagFrame(path).health_report(HealthConfig(size_deviation_threshold=at)).issues == []


def clock_jump_sec(tmp_path, at):
    """The minimum silence to flag is flagged."""
    times = [i * 10 * MS for i in range(200)]
    times += [times[-1] + round(at * SEC) + t for t in times]
    path = bag(tmp_path / "a.mcap", {n: (*F64, [(t, {"data": 1.0}) for t in times]) for n in ("/x", "/y")})
    report = BagFrame(path).health_report(HealthConfig(clock_jump_min_sec=at))
    return any("No topic has a message for" in i.message for i in report.issues)


def contract_min_hz(tmp_path, at):
    path = numbers(tmp_path / "a.mcap", range(0, 200 * 30 * MS, 30 * MS))  # 33.3333... Hz
    return check_contract(path, Contract(topics={"/x": TopicContract(min_rate_hz=at)})).passed


def diff_ten_percent(tmp_path, at):
    a, b = (numbers(tmp_path / f"{hz}.mcap", [round(i * SEC / hz) for i in range(200)]) for hz in (at, at * 1.1))
    return [c.kind for c in diff_bags(a, b).topic_changes] == ["rate"]


def overlay_offset_sec(tmp_path, at):
    path = numbers(tmp_path / "a.mcap", [0, MS, 2 * MS])
    return align_bags_by_offset([path], "/x", offsets_sec=[at])["relative_t_sec"][0] == at


def frame_window_sec(tmp_path, at):
    from resurrector.agent import tools

    path = bag(tmp_path / "a.mcap", {"/cam": (*IMAGE, [(5 * SEC, FRAME)]),
                                     "/x": (*F64, [(0, {"data": 0.0}), (10 * SEC, {"data": 1.0})])})
    return "error" not in tools.call(
        "get_frame", {"bag": str(path), "topic": "/cam", "time_sec": round(5 - at, 3), "window_sec": at},
        tools.make_context(tmp_path / "out"))


def clip_gap_sec(tmp_path, at):
    from resurrector.core.vision import CLIPEmbedder, FrameSearchEngine
    from resurrector.ingest.indexer import BagIndex, index_bag
    from resurrector.ingest.scanner import scan_path

    yes, no = np.eye(2, CLIPEmbedder.EMBEDDING_DIM, dtype=np.float32)

    class Embedder:
        def embed_text(self, _):
            return yes

    path = bag(tmp_path / "a.mcap", {"/cam": (*IMAGE, [(0, FRAME)])})
    times = [T0, T0 + round(at * SEC)] + [T0 + 1000 * SEC + i * 10 * MS for i in range(50)]
    with closing(BagIndex(tmp_path / "i.db")) as index:
        bag_id, _ = index_bag(index, next(iter(scan_path(path))))
        index.upsert_frame_embeddings(bag_id, "/cam", times, list(range(52)), [yes.tolist()] * 2 + [no.tolist()] * 50)
        clips = FrameSearchEngine(index, Embedder()).search_temporal("x", clip_duration_sec=at)
    return [c.frame_count for c in clips] == [2]


@pytest.mark.parametrize("site, at", [
    (reorder_ms, 1.001), (reorder_ms, 2.0), (out_of_order_error_ms, 8.3), (out_of_order_error_ms, 16.1),
    (out_of_order_error_ms, 8.2), (gap_error_sec, 1.07), (gap_error_sec, 2.14), (gap_error_sec, 1.08),
    (lost_share, 0.07), (gap_multiplier, 4.1), (gap_multiplier, 5.1), (size_deviation, 0.57), (clock_jump_sec, 1.5),
    (contract_min_hz, 33.333), (contract_min_hz, 1e9 / (30 * MS)), (diff_ten_percent, 12), (diff_ten_percent, 10),
    (overlay_offset_sec, 1.001), (overlay_offset_sec, -2.01), (frame_window_sec, 4.1), (frame_window_sec, 2.01),
    (clip_gap_sec, 4.1), (clip_gap_sec, 2.01),
], ids=lambda v: getattr(v, "__name__", None))
def test_exactly_on_the_limit(tmp_path, site, at):
    """Would catch: a setting cut, or a product compared, a nanosecond or 1e-16 beside the value it stands for."""
    assert site(tmp_path, at)


@pytest.mark.parametrize("direction, sign", [("stable", 1), ("stable", -1), ("lower_is_better", 1), ("higher_is_better", -1)])
@pytest.mark.parametrize("base", [1.0, 2.0, 100.0, -3.0])
def test_a_benchmark_change_of_the_tolerance_passes(base, direction, sign):
    """Would catch: 1.0 to 1.1 with a tolerance of 0.1 failing the gate."""
    spec = MetricSpec("m", direction, 0.1)
    assert not _evaluate(spec, base + sign * abs(base) * 0.1, base).regressed
    assert _evaluate(spec, base + sign * abs(base) * 0.1001, base).regressed


# -- Settings that aren't numbers --


@pytest.mark.parametrize("field", [f.name for f in fields(HealthConfig) if isinstance(f.default, (int, float))])
@pytest.mark.parametrize("value", [NAN, -1, "5"])
def test_a_health_threshold_that_no_message_can_meet_is_refused(field, value):
    """Would catch: gap_multiplier=nan scoring 100 a bag with a 2 s gap."""
    with pytest.raises(ValueError, match=f"{field} must be a number, 0 or more, got"):
        HealthConfig(**{field: value})


@pytest.mark.parametrize("value", [NAN, INF, -5])
def test_a_health_weight_has_to_be_finite(value):
    """Would catch: a raw 'cannot convert float NaN to integer' after the whole bag was read."""
    with pytest.raises(ValueError, match="time_gaps"):
        HealthConfig(weights={"time_gaps": value})


def test_infinite_health_thresholds_switch_a_check_off(tmp_path):
    """Would catch: a limit of infinity refused, or ending in a raw error."""
    times = [i * 10 * MS + (2 * SEC if i > 200 else 0) for i in range(400)]
    path = numbers(tmp_path / "a.mcap", times)
    assert BagFrame(path).health_report().issues
    for f in fields(HealthConfig):
        if isinstance(f.default, float):
            BagFrame(path).health_report(HealthConfig(**{f.name: INF}))
    assert not [i for i in BagFrame(path).health_report(HealthConfig(gap_error_min_sec=INF, loss_error_threshold=INF)).issues
                if i.severity.name == "ERROR"]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("name, value", [
    *[(name, value) for name in ("max_lateness_ms", "tolerance_ms") for value in (NAN, -5.0, "5s", True, [5])],
    ("max_lateness_ms", "5")])   # a tolerance is also taken as text
def test_sync_refuses_a_time_that_is_no_limit(value, engine, name):
    """Would catch: a lateness of -5 ms dropping every message, NaN a raw error."""
    with pytest.raises(ValueError, match=f"{name} must be a number, 0 or more, (or \"no limit\", )?got"):
        synchronize({"/a": Regressing(0, 1, 2)}, engine=engine, out_of_order="reorder", **{name: value})


def test_an_unlimited_lateness_holds_everything_back():
    """Would catch: OverflowError for infinity, which tolerance_ms takes as no limit."""
    df = synchronize({"/a": Regressing(5, 9, 0, 7)}, engine="streaming", out_of_order="reorder", max_lateness_ms=INF)
    assert df["timestamp_ns"].to_list() == [0, 5, 7, 9]


@pytest.mark.parametrize("format", ["mcap", "parquet"])
def test_trim_reads_odd_times_as_time_slice_does(tmp_path, format):
    """Would catch: a raw error for a window to infinity, in one format and not in the other."""
    path = numbers(tmp_path / "a.mcap", [i * 10 * MS for i in range(200)])
    for bad in ((NAN, 1), (0, NAN)):
        with pytest.raises(ValueError, match="_sec must be a number, got nan"):
            trim_to_format(path, tmp_path / "bad", *bad, ["/x"], format)
    for i, window in enumerate([(0, INF), (-INF, INF), (-1e300, 1e300)]):
        out = trim_to_format(path, tmp_path / f"{i}.{format}", *window, ["/x"], format)
        rows = pl.read_parquet(out) if format == "parquet" else BagFrame(out)["/x"].to_polars()
        assert rows["timestamp_ns"].to_list() == [T0 + i * 10 * MS for i in range(200)]


@pytest.mark.parametrize("bad", [NAN, INF, -INF, "1"])
def test_an_overlay_offset_has_to_be_a_time(tmp_path, bad):
    """Would catch: 'cannot convert float NaN to integer' from one function and a line of NaN from another."""
    path = numbers(tmp_path / "a.mcap", [0, MS])
    for overlay in (lambda: align_bags_by_offset([path, path], "/x", offsets_sec=[0, bad]),
                    lambda: series_of_bags([path, path], "/x", offsets_sec=[0, bad]),
                    lambda: difference_of_bags(path, path, "/x", "data", offsets_sec=(0, bad))):
        with pytest.raises(ValueError, match="offsets_sec must be a finite number, got"):
            overlay()


@pytest.mark.parametrize("window", [NAN, -1])
def test_get_frame_names_a_window_it_cant_use(tmp_path, window):
    """Would catch: NaN taken as 0, and "No frame within nan s" as the reason."""
    from resurrector.agent import tools

    path = bag(tmp_path / "a.mcap", {"/cam": (*IMAGE, [(0, FRAME), (SEC, FRAME)])})
    error = tools.call("get_frame", {"bag": str(path), "topic": "/cam", "time_sec": 0, "window_sec": window},
                       tools.make_context(tmp_path / "out"))["error"]
    assert error["code"] == "invalid_arguments" and "window_sec must be a number, 0 or more" in error["message"]


def test_number_names_the_setting():
    """Would catch: a bool or a text of digits read as a number."""
    assert number("x", np.float32(2)) == 2 and number("x", INF) == INF and number("x", -3, None) == -3
    for bad in (True, None, "2", [1], NAN):
        with pytest.raises(ValueError, match="x must be a number"):
            number("x", bad)


# -- A rate is never shown as another one --


@pytest.mark.parametrize("hz, text", [
    (100.0, "100.0"), (29.97, "30.0"), (1.0, "1.0"), (0.996, "1.0"), (0.5, "0.5"), (0.1, "0.1"), (0.0667, "0.067"),
    (0.0125, "0.013"), (0.00012, "0.00012"), (3e-7, "0.0000003"), (0.0, "0.0")])
def test_a_rate_as_text(hz, text):
    """Would catch: a topic slower than 0.05 Hz shown at 0.0 Hz, or as 1e-05."""
    assert rate_text(hz) in (text, "0.012" if hz == 0.0125 else text)


def test_two_rates_as_text():
    """Would catch: "0.0 Hz to 0.0 Hz" for a topic that got half as fast."""
    assert rates_apart(0.0125, 0.025) == (rate_text(0.0125), "0.025")
    assert rates_apart(0.0125, 100) == (rate_text(0.0125), "100.0")
    assert rates_apart(33.33, 33.333) == ("33.330", "33.333")
    assert rates_apart(30.0, 30.04) == ("30.00", "30.04")


@pytest.mark.parametrize("args", [
    ["info", "{a}"], ["quicklook", "{a}"], ["report", "{a}", "-o", "{out}/r.md"], ["report", "{a}", "-o", "{out}/r.html"],
    ["diff", "{a}", "{b}"], ["contract", "check", "{a}", "--contract", "{c}"]], ids=lambda a: " ".join(a[:2]))
def test_a_slow_topic_isnt_at_zero_hz(tmp_path, monkeypatch, args):
    """Would catch: a camera with a frame every 80 s listed at 0.0 Hz, or a contract's minimum of 0.02 Hz as 0.0."""
    monkeypatch.setenv("COLUMNS", "160")
    a = numbers(tmp_path / "a.mcap", [i * 80 * SEC for i in range(20)])
    b = numbers(tmp_path / "b.mcap", [i * 40 * SEC for i in range(20)])
    (tmp_path / "c.json").write_text(json.dumps({"topics": {"/x": {"rate_hz": {"min": 0.02}}}}))
    names = {"a": a, "b": b, "out": tmp_path, "c": tmp_path / "c.json"}
    r = CliRunner().invoke(app, [part.format(**names) for part in args])
    shown = r.output + "".join(f.read_text() for f in tmp_path.glob("r.*"))
    assert "0.013" in shown or "0.012" in shown, shown
    assert "0.0 Hz" not in shown


def test_a_slow_topics_rate_in_python(tmp_path):
    """Would catch: the same in a notebook: repr of a topic, info(), and the evidence behind a report."""
    from resurrector.core.copilot import gather_evidence, summarize_rule_based

    bf = BagFrame(numbers(tmp_path / "a.mcap", [i * 80 * SEC for i in range(20)]))
    assert bf["/x"].frequency_hz == 0.0125
    evidence = gather_evidence(bf.path, 0, bf.duration_sec)
    assert evidence["topics"][0]["overall_rate_hz"] == 0.0125
    for text in (repr(bf["/x"]), bf._repr_html_(), summarize_rule_based(evidence)):
        assert rate_text(0.0125) in text and "0.0 Hz" not in text and "0.0Hz" not in text


def test_a_slow_topics_rate_drop(tmp_path):
    """Would catch: "Message rate dropped to 0.0Hz (expected ~0.0Hz)"."""
    times = [i * 60 * SEC for i in range(40)]
    times += [times[-1] + (i + 1) * 120 * SEC for i in range(6)]
    times += [times[-1] + (i + 1) * 60 * SEC for i in range(20)]
    report = BagFrame(numbers(tmp_path / "a.mcap", times)).health_report()
    text = " ".join(i.message for i in report.issues) + " ".join(i.message for i in report.topic_scores["/x"].issues)
    assert "dropped to 0.0083Hz (expected ~0.017Hz)" in text


# -- A table's own columns --


@pytest.mark.parametrize("field", ["relative_t_sec", "bag_label"])
def test_an_overlay_keeps_a_field_called_like_its_own_column(tmp_path, field):
    """Would catch: the message's relative_t_sec replaced by the overlay's, with no word."""
    path = bag(tmp_path / "a.mcap", {"/x": ("lab_msgs/msg/Clip", f"float64 {field}\nfloat64 v\n", [
        (i * 10 * MS, {field: 7000.0 + i, "v": 1.0}) for i in range(3)])})
    df = align_bags_by_offset([path], "/x", labels=["mine"])
    assert df[f"@{field}"].to_list() == [7000.0, 7001.0, 7002.0]
    assert df["relative_t_sec"].to_list() == [0.0, 0.01, 0.02] and df["bag_label"].to_list() == ["mine"] * 3
