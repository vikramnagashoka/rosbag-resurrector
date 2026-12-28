"""Counter precision across a reset, a change of range and a stopped clock."""

from __future__ import annotations

import numpy as np
import pytest
from fastapi.testclient import TestClient

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.core.cross_bag import _interpolated, difference_of_bags
from resurrector.core.transforms import apply_polars_expression, apply_transform, filter_message
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.typed_bag import T0, write_typed_bag


def counter(path, values, kind="int64", step=10**9):
    return write_typed_bag(path, {"/ticks": ("robot_msgs/msg/Counter", f"{kind} n\n")},
                           [(i * step, "/ticks", {"n": n}) for i, n in enumerate(values)])


@pytest.mark.parametrize("kind, values, expression, expected", [
    ("uint64", [100_000_001, 100_000_002, 100_000_003, 2**63],
     'pl.col("n") * pl.col("n") > 10000000200000000', [True] * 4),
    ("int32", list(range(1_000_001, 1_000_007)), 'pl.col("n") ** 3 % 2 == 1', [True, False] * 3),
    ("int64", [2**60 + i for i in range(1_000_001, 1_000_007)],
     '(pl.col("n") - 2**60).pow(3) % 2 == 1', [True, False] * 3),
])
def test_an_exact_product_in_a_wide_column(tmp_path, monkeypatch, kind, values, expression, expected):
    """Even the largest square fits Int128. Its column's type alone wouldn't tell us."""
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    bag = counter(tmp_path / "ticks.mcap", values, kind)
    df = BagFrame(bag)["/ticks"].to_polars()
    assert apply_polars_expression(df, expression).to_list() == expected
    assert [filter_message({"n": n}, expression)[0] for n in values] == expected

    index = BagIndex()
    bag_id = index_bag(index, scan_path(bag)[0])[0]
    index.close()
    response = TestClient(app).post("/api/transforms/preview", json={
        "bag_id": bag_id, "topic": "/ticks", "expression": expression})
    assert [r["result"] for r in response.json()["head"]] == expected

    for size in (2, 50_000):
        monkeypatch.setattr(tools, "CHUNK_SIZE", size)
        for end in (2.9, None):
            found = tools.call("find_events", {"bag": str(bag), "topic": "/ticks", "where": expression, "end": end})
            hits = [i for e in found["events"] for i in range(int(e["start_sec"]), int(e["end_sec"]) + 1)]
            assert hits == [i for i, hit in enumerate(expected) if hit and (end is None or i < end)]


def test_recheck_the_range_in_both_directions(tmp_path, monkeypatch):
    """All three chunks have the same schema. Only the middle one needs floats."""
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(tools, "CHUNK_SIZE", 2)
    values = [1_000_001, 1_000_002, 2**60, 2**60, 1_000_003, 1_000_004]
    bag = counter(tmp_path / "counter.mcap", values)
    expr = '(pl.col("n") ** 3 % 2 == 1) | (pl.col("n") ** 3 > 2**120)'
    expected = [True, False, True, True, True, False]
    assert [filter_message({"n": n}, expr)[0] for n in values] == expected
    result = tools.call("find_events", {"bag": str(bag), "topic": "/ticks", "where": expr})
    assert [(e["start_sec"], e["end_sec"]) for e in result["events"]] == [(0, 0), (2, 4)]


def test_empty_integer_array_keeps_its_type(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = write_typed_bag(tmp_path / "flags.mcap", {"/t": ("robot_msgs/msg/Status", "int64[] flags\n")},
                          [(i * 10**9, "/t", {"flags": [1] if i == 3 else []}) for i in range(4)])
    result = tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": "(flags[0] & 1) == 1", "end": 2.5})
    assert result["events"] == [] and result["no_value_in_window"] == ["flags.0"]


@pytest.mark.parametrize("kind, start", [("int64", 2**60), ("int64", -(2**63)), ("uint64", 2**64 - 4)])
def test_steps_before_and_after_a_reset(tmp_path, kind, start):
    values = [start, start + 1, 0, 1, 2]
    a = counter(tmp_path / "a.mcap", values, kind)
    b = counter(tmp_path / "b.mcap", [n + 1 for n in values], kind)
    rate = apply_transform(BagFrame(a)["/ticks"].to_polars(), "n", "derivative")
    assert rate[1:].to_list() == [1, float(-start - 1), 1, 1]
    for first, second, sign in [(a, b, 1), (b, a, -1)]:
        assert difference_of_bags(first, second, "/ticks", "n")[1].tolist() == [sign] * len(values)


def test_interpolated_step_across_a_reset(tmp_path):
    a = counter(tmp_path / "a.mcap", [2**60, 2**59 - 1, 0, 1, 2])
    b = counter(tmp_path / "b.mcap", [2**60, 0, 2], step=2 * 10**9)
    assert difference_of_bags(a, b, "/ticks", "n")[1].tolist() == [0, 1, 0, 0, 0]


def test_a_stopped_clock_does_not_hold_back_the_whole_stream():
    consumed = []

    def pieces(length, size, log):
        for i in range(0, length, size):
            values = np.arange(i, min(i + size, length), dtype=float)
            log.append(len(values))
            yield np.zeros(len(values), dtype=np.int64), values

    output = _interpolated(pieces(1003, 17, []), pieces(1000, 23, consumed), np.inf)
    first = next(output)
    assert len(consumed) <= 2
    got = np.concatenate([first[2], *(part[2] for part in output)])
    assert got.tolist() == [*range(1000), 999, 999, 999]


@pytest.mark.parametrize("engine", ["eager", "streaming"])
@pytest.mark.parametrize("method", ["nearest", "sample_and_hold", "interpolate"])
def test_fractional_nanosecond_maximum(tmp_path, engine, method):
    definition = ("robot_msgs/msg/Counter", "int64 n\n")
    path = write_typed_bag(tmp_path / "clock.mcap", {"/clock": definition, "/sensor": definition}, [
        (0, "/sensor", {"n": 0}), (1_001_000, "/clock", {"n": 1}), (2_002_000, "/sensor", {"n": 2})])
    bag = BagFrame(path)

    def sensor(limit):
        frame = bag.sync(["/clock", "/sensor"], anchor="/clock", method=method, engine=engine, tolerance_ms=limit)
        return frame["sensor__n"][0]

    exact = 2.002 if method == "interpolate" else 1.001
    assert np.isfinite(sensor(exact))
    assert np.isnan(sensor(exact - 0.0000004))


@pytest.mark.parametrize("step", [0, 2_007_000])
def test_fractional_nanosecond_minimum(tmp_path, monkeypatch, step):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    path = counter(tmp_path / "clock.mcap", [1, 1], step=step)

    def count(limit):
        result = tools.call("find_events", {"bag": str(path), "topic": "/ticks",
                                             "where": "n == 1", "min_duration_ms": limit})
        return len(result["events"])

    assert count(step / 1e6) == 1
    assert count(step / 1e6 + 0.0000004) == 0


def test_health_does_not_round_a_minimum_down(tmp_path):
    from resurrector.ingest.health_check import HealthConfig

    times = list(range(0, 1000, 10)) + list(range(2490, 3490, 10))
    kind = ("robot_msgs/msg/Counter", "int64 n\n")
    bag = BagFrame(write_typed_bag(tmp_path / "gap.mcap", {"/a": kind, "/b": kind},
                   [(t * 10**6, topic, {"n": t}) for topic in ["/a", "/b"] for t in times]))

    def report(limit, clock):
        return bag.health_report(HealthConfig(gap_error_min_sec=limit, clock_jump_min_sec=clock,
                                              loss_error_threshold=1.0)).issues

    # A silence long enough to affect the recorder is reported once, at its original time.
    exact, above = 1.5, 1.5000000004
    for limit, severity in [(exact, "ERROR"), (above, "WARNING")]:
        [shared] = report(limit, exact)
        assert shared.check_name == "timestamp_ordering" and shared.details["jump_sec"] == exact
        assert shared.topic is None and shared.severity.name == severity
        separate = report(limit, above)
        assert [(i.check_name, i.severity.name) for i in separate] == [("time_gaps", severity)] * 2
        assert {i.topic for i in separate} == {"/a", "/b"}
        assert {(i.start_time_ns, i.end_time_ns) for i in [shared, *separate]} == {
            (T0 + 990_000_000, T0 + 2_490_000_000)}


def test_a_counter_recorded_as_a_float_in_one_bag(tmp_path):
    a = counter(tmp_path / "a.mcap", [2**60, 2**60 + 1, 2**60 - 1])
    b = counter(tmp_path / "b.mcap", [float(2**60)] * 3, kind="float64")
    assert difference_of_bags(a, b, "/ticks", "n")[1].tolist() == [0, -1, 1]
    assert difference_of_bags(b, a, "/ticks", "n")[1].tolist() == [0, 1, -1]


def test_large_operands_need_not_coincide():
    import polars as pl

    top = 2**64 - 1
    df = pl.DataFrame({"x": [top, 1], "y": [1, top]}, schema={"x": pl.UInt64, "y": pl.UInt64})
    product = 'pl.col("x") * pl.col("y")'
    assert apply_polars_expression(df, product).to_list() == [top, top]
    for tail in ("", " + 2", " - 2"):
        expr = f"({product}{tail}) % 2 == 1"
        assert apply_polars_expression(df, expr).to_list() == [True, True]
        assert [filter_message(row, expr)[0] for row in df.to_dicts()] == [True, True]


@pytest.mark.parametrize("cube", ['pl.col("n") ** 3', 'pl.col("n") * pl.col("n") * pl.col("n")'])
def test_one_overflow_does_not_round_its_neighbours(tmp_path, monkeypatch, cube):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = counter(tmp_path / "mixed.mcap", [1_000_001, 2**60])
    where = f"({cube}) % 2 == 1"
    assert apply_polars_expression(BagFrame(bag)["/ticks"].to_polars(), where).to_list() == [True, False]
    result = tools.call("find_events", {"bag": str(bag), "topic": "/ticks", "where": where})
    assert [(e["start_sec"], e["end_sec"]) for e in result["events"]] == [(0, 0)]


@pytest.mark.parametrize("expr, expected", [
    ('(pl.col("x") ** 3 + 2) % 2 == 1', [True, False]),
    ('(pl.col("x") ** 3 % 2 == 1) | (pl.col("y") ** 3 % 2 == 1)', [True, True]),
])
def test_independent_overflows(tmp_path, monkeypatch, expr, expected):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    rows = [{"x": 1_000_001, "y": 2**60}, {"x": 2**60, "y": 1_000_001}]
    bag = write_typed_bag(tmp_path / "mixed.mcap", {"/t": ("robot_msgs/msg/N", "int64 x\nint64 y\n")},
                          [(i * 10**9, "/t", row) for i, row in enumerate(rows)])
    assert [filter_message(row, expr)[0] for row in rows] == expected
    table = BagFrame(bag)["/t"].to_polars()
    assert apply_polars_expression(table, expr).to_list() == expected
    assert apply_polars_expression(table, f"({expr}).sum()").to_list() == [sum(expected)]
    total = apply_polars_expression(table, f'({expr}).sum().alias("total")')
    assert total.name == "total" and total.to_list() == [sum(expected)]
    assert apply_polars_expression(table, f"({expr}).sum() == {sum(expected)}").to_list() == [True]
    result = tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": expr})
    assert [e["messages"] for e in result["events"]] == [sum(expected)]


def test_mixed_products_keep_the_original_nan_positions(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = write_typed_bag(tmp_path / "gaps.mcap", {"/t": ("robot_msgs/msg/N", "int64 n\nfloat64 f\n")},
                          [(i, "/t", {"n": n, "f": float("nan") if i % 2 else 1.0})
                           for i, n in enumerate([1_000_001, 2**60, 1_000_002, 1_000_003])])
    result = tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": "n**3 % 2 == 1 and f > 0"})
    assert result["nan_messages_skipped"] == 2
    assert [e["messages"] for e in result["events"]] == [1]
