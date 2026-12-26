"""NaN, infinity, text and whole numbers past 2**53 in a comparison, a
transform or a metric: the same answer in every place that takes one."""

from __future__ import annotations

import asyncio
import json
import math

import numpy as np
import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core.benchmark import UnknownMetricError, compute_metrics
from resurrector.core.cross_bag import difference_of_bags
from resurrector.core.downsample import downsample_dataframe, lttb
from resurrector.core.transforms import apply_polars_expression, apply_transform, filter_message
from tests.test_values_at_limits import F64, INF, MS, NAN, bag, numbers

BIG = 2**60  # a float holds every 256th whole number there


def in_a_transform(tmp_path, expression, values):
    df = pl.DataFrame({"timestamp_ns": range(len(values)), "data": values})
    return [v is True for v in apply_polars_expression(df, expression)]


def in_a_bridge_filter(tmp_path, expression, values):
    return [filter_message({"data": v}, expression)[0] for v in values]


def in_find_events(tmp_path, expression, values):
    path = numbers(tmp_path / "a.mcap", [i * MS for i in range(len(values))], values.__getitem__)
    out = tools.call("find_events", {"bag": str(path), "topic": "/x", "where": expression}, tools.make_context(tmp_path / "o"))
    held = [False] * len(values)
    for e in out["events"]:
        for i in range(round(e["start_sec"] * 1000), round(e["end_sec"] * 1000) + 1):
            held[i] = True
    return held


@pytest.mark.parametrize("where", [in_a_transform, in_a_bridge_filter, in_find_events])
@pytest.mark.parametrize("expression, holds", [
    ('pl.col("data") > 0.9', [True, False, False, True]),
    ('~(pl.col("data") <= 0.9)', [True, False, False, True]),
    ('pl.col("data") != 1.5', [False, False, True, True]),
    ('pl.col("data").gt(0.9)', [True, False, False, True]),
    ('pl.col("data").is_between(0.9, 1e9)', [True, False, False, False]),
    ('pl.col("data").is_between(lower_bound=0.9, upper_bound=1e300)', [True, False, False, False]),
    ('pl.col("data").gt(other=0.9)', [True, False, False, True]),
    ('pl.lit(1.0).lt(other=pl.col("data"))', [True, False, False, True]),
    ('pl.lit(1.0).is_between(0, upper_bound=pl.col("data"))', [True, False, False, True]),
    ('(pl.col("data") - pl.col("data")) >= 0', [True, False, True, False]),  # infinity minus itself is NaN
    ('pl.col("data").is_nan()', [False, True, False, False]),
    ('pl.col("data").is_nan() | (pl.col("data") > 0.9)', [True, True, False, True]),
])
def test_nan_matches_no_comparison(tmp_path, where, expression, holds):
    """Would catch: NaN over every threshold in the Transform cell and the bridge's filter, but not in find_events."""
    assert where(tmp_path, expression, [1.5, NAN, 0.5, INF]) == holds


def test_expressions_that_look_across_rows_still_work():
    """Would catch: the NaN step breaking a comparison with an average, a text, a list or a whole number."""
    df = pl.DataFrame({"timestamp_ns": [0, 1, 2], "x": [1.0, NAN, 3.0], "n": [1, 2, 6], "s": ["a", "b", "a"],
                       "b": [True, False, None], "u": pl.Series([1, 2, 2**63], dtype=pl.UInt64)})
    for expression, values in {
        'pl.col("n") > pl.col("n").mean()': [False, False, True],
        'pl.col("x") > pl.col("x").shift(1)': [None, None, None],
        'pl.col("s") == "a"': [True, False, True],
        'pl.col("s").is_in(["b"])': [False, True, False],
        'pl.col("b") == True': [True, False, None],
        'pl.col("u") > -1': [True, True, True],
        'pl.when(pl.col("x") > 2).then(1).otherwise(0)': [0, 0, 1],
        'pl.col("n").filter(pl.col("x") > 0.5).sum()': [7],
    }.items():
        assert apply_polars_expression(df, expression).to_list() == values, expression


# -- A bridge filter sees the topic's table --


@pytest.mark.parametrize("where", [
    'pl.col("position.1") > 1', 'pl.col("pose.x") == 3', 'pl.col("msg.timestamp_ns") == 9', 'pl.col("name").is_null()',
    'pl.col("timestamp_ns") > 1000'])
def test_a_bridge_filter_has_the_columns_of_the_table(tmp_path, where):
    """Would catch: no filter on a joint, since lists weren't columns there, and timestamp_ns the field, not the log time."""
    from resurrector.bridge.server import _Client
    from resurrector.ingest.parser import parse_bag

    text = "float64[] position\nlab_msgs/P pose\nint64 timestamp_ns\nfloat64[] name\n" + "=" * 80 + "\nMSG: lab_msgs/P\nfloat64 x\n"
    path = bag(tmp_path / "a.mcap", {"/js": ("lab_msgs/msg/JS", text, [
        (0, {"position": [0.5, 2.0], "pose": {"x": 3.0}, "timestamp_ns": 9, "name": []})])})
    df = BagFrame(path)["/js"].to_polars()
    [msg] = parse_bag(path).read_messages()
    row: dict = {}
    from resurrector.ingest.parser import flatten_into
    flatten_into(msg.data, row)
    assert ["timestamp_ns", *row] == df.columns
    if "name" in where:
        assert filter_message(msg.data, where, timestamp_ns=msg.timestamp_ns)[1].startswith("there's no column 'name'")
        return
    assert df.filter(eval(where)).height == 1
    assert filter_message(msg.data, where, timestamp_ns=msg.timestamp_ns) == (True, None)

    async def wanted():
        class Always:
            def allows(self, *_):
                return True
        client = _Client(10, Always())
        client.filters["/js"] = where
        return client.wants(msg, 0.0), client.problems
    assert asyncio.run(wanted()) == (True, [])


# -- Metrics --


@pytest.mark.parametrize("agg", ["min", "max", "mean"])
@pytest.mark.parametrize("bad", [NAN, INF, -INF])
def test_a_metric_over_nan_fails_its_gate(tmp_path, agg, bad):
    """Would catch: max: over a field that is NaN in 495 of 500 messages passing with rc 0."""
    path = numbers(tmp_path / "a.mcap", [i * MS for i in range(500)], lambda i: 1.0 if i < 5 else bad)
    name = f"{agg}:/x:data"
    if math.isinf(bad) and agg != "mean" and (agg == "max") != (bad > 0):
        return  # the smallest value of 1 and infinity is 1
    (tmp_path / "spec.json").write_text(json.dumps([{"name": name}]))
    (tmp_path / "base.json").write_text(json.dumps({name: 1.0}))
    r = CliRunner().invoke(app, ["benchmark", str(path), "--metrics", str(tmp_path / "spec.json"), "--baseline",
                                 str(tmp_path / "base.json"), "--fail-on-regression", "--json", "-"])
    [check] = json.loads(r.stdout)["checks"]
    assert r.exit_code == 1 and check["regressed"] and "not finite" in check["note"]


@pytest.mark.parametrize("agg", ["min", "max", "mean"])
def test_a_metric_on_text_says_so(tmp_path, agg):
    """Would catch: `sum` operation not supported for dtype `str`, a raw error."""
    path = bag(tmp_path / "a.mcap", {"/s": ("std_msgs/msg/String", "string data\n", [(0, {"data": "auto"})]),
                                     "/b": ("std_msgs/msg/Bool", "bool data\n", [(0, {"data": True}), (1, {"data": False})])})
    with pytest.raises(UnknownMetricError, match="column 'data' of topic '/s' is text, not numbers"):
        compute_metrics(path, [f"{agg}:/s:data"])
    assert compute_metrics(path, [f"{agg}:/b:data"]) == {f"{agg}:/b:data": {"min": 0, "max": 1, "mean": 0.5}[agg]}
    r = CliRunner().invoke(app, ["benchmark", str(path), "--metric", f"{agg}:/s:data"])
    assert r.exit_code != 0 and "Traceback" not in r.output


@pytest.mark.parametrize("kind, first", [("int64", BIG), ("int64", -BIG), ("uint64", 2**63 + 2**60)])
def test_a_big_counter_keeps_its_steps(tmp_path, kind, first):
    """Would catch: the rate of a tick counter past 2**53 as 0, two bags 5 ticks apart as equal, and
    a gate with no tolerance passing a counter that moved on by 5."""
    a, b = (bag(tmp_path / f"{n}.mcap", {"/n": (f"std_msgs/msg/{kind.title()}", f"{kind} data\n", [
        (i * 10 * MS, {"data": first + off + i}) for i in range(50)])}) for n, off in (("a", 0), ("b", 5)))
    df = BagFrame(a)["/n"].to_polars()
    assert apply_transform(df, "data", "derivative").to_list()[1:] == [100.0] * 49
    assert set(difference_of_bags(a, b, "/n", "data")[1]) == {5.0}
    assert set(difference_of_bags(b, a, "/n", "data")[1]) == {-5.0}
    assert compute_metrics(b, ["min:/n:data", "max:/n:data"]) == {"min:/n:data": first + 5, "max:/n:data": first + 54}

    (tmp_path / "spec.json").write_text('[{"name": "max:/n:data", "tolerance": 0}]')
    gate = ["--metrics", str(tmp_path / "spec.json"), "--baseline", str(tmp_path / "base.json")]
    assert CliRunner().invoke(app, ["benchmark", str(a), *gate, "--update-baseline"]).exit_code == 0
    assert CliRunner().invoke(app, ["benchmark", str(a), *gate, "--fail-on-regression"]).exit_code == 0
    r = CliRunner().invoke(app, ["benchmark", str(b), *gate, "--fail-on-regression"], env={"COLUMNS": "160"})
    assert r.exit_code == 1 and f"{first + 54:,}" in r.stdout and f"{first + 49:,}" in r.stdout


def test_a_difference_starts_with_missing_values(tmp_path):
    """Would catch: the value taken off both bags changing after the first chunk."""
    a = bag(tmp_path / "a.mcap", {"/x": ("a_msgs/msg/N", "int64 data\n", [(i * MS, {"data": 7 + i}) for i in range(4)])})
    b = numbers(tmp_path / "b.mcap", [i * MS for i in range(4)], lambda i: NAN if i == 0 else 7.5 + i)
    _, v = difference_of_bags(a, b, "/x", "data")
    assert math.isnan(v[0]) and v[1:].tolist() == [0.5] * 3


# -- Named transforms --


@pytest.mark.parametrize("op", ["derivative", "integral", "moving_average", "low_pass", "scale", "abs", "shift"])
def test_a_transform_of_a_missing_value_has_no_result(op):
    """Would catch: abs, scale, shift and derivative of infinity giving infinity, which the docstring rules out."""
    params = {"moving_average": {"window": 1}, "shift": {"periods": 0}}.get(op, {})
    df = pl.DataFrame({"timestamp_ns": [i * 10**9 for i in range(6)], "x": [1.0, INF, 2.0, NAN, -INF, 3.0]})
    out = apply_transform(df, "x", op, **params).fill_nan(None)
    assert out.is_infinite().sum() == 0
    assert [out[i] for i in (1, 3, 4)] == [None] * 3


@pytest.mark.parametrize("op", ["derivative", "integral", "moving_average", "low_pass", "scale", "abs", "shift"])
def test_a_transform_of_text_says_so(op):
    """Would catch: a table of empty values with no reason."""
    df = pl.DataFrame({"timestamp_ns": [0, 1], "data": ["1", "2"], "on": [True, False]})
    with pytest.raises(ValueError, match="'data' is text, not numbers"):
        apply_transform(df, "data", op)
    apply_transform(df, "on", op)


@pytest.mark.parametrize("op, param, says", [
    ("low_pass", {"cutoff": 5}, "low_pass takes only 'alpha', not 'cutoff'"),
    ("moving_average", {"window_size": 5}, "takes only 'window', not 'window_size'"),
    ("derivative", {"window": 5}, "takes no parameters, not 'window'"),
    ("scale", {"factor": NAN}, "factor must be a number, got nan"),
    ("shift", {"periods": 1.5}, "periods must be a whole number, got 1.5"),
    ("moving_average", {"window": 0}, "needs a window of 1 message or more"),
])
def test_a_transform_names_a_parameter_it_cant_use(op, param, says):
    """Would catch: low_pass(cutoff=5) smoothing with the default alpha and no word."""
    with pytest.raises((ValueError, TypeError), match=says):
        apply_transform(pl.DataFrame({"timestamp_ns": [0, 1], "x": [1.0, 2.0]}), "x", op, **param)


# -- LTTB --


@pytest.mark.parametrize("odd", [NAN, INF])
def test_lttb_keeps_a_peak_beside_a_gap(odd):
    """Would catch: a peak of 50 dropped because the next bucket has no values."""
    y = np.sin(np.arange(1000) / 50)
    y[90], y[100:300] = 50.0, odd
    t, v = lttb(np.arange(1000) * 10 * MS, y, 50)
    assert 50.0 in v and len(t) == 50
    assert not np.isfinite(v).all(), "the gap is drawn as one"
    df = downsample_dataframe(pl.DataFrame({"timestamp_ns": np.arange(1000) * 10 * MS, "y": y, "i": np.arange(1000)}), 50)
    assert 50.0 in df["y"] and df["i"].to_list() == (t // (10 * MS)).tolist()
    assert len(lttb(np.arange(1000), np.full(1000, odd), 50)[0]) == 50
