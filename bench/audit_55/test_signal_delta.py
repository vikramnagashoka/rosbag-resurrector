"""Run from either checkout with PYTHONPATH=$PWD python -m pytest -q <this file>."""

import numpy as np
import pytest
from mcap_ros2.writer import Writer

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.core.cross_bag import _interpolated, difference_of_bags
from resurrector.core.transforms import apply_polars_expression, apply_transform, filter_message


def recording(path, values, kind="int64", step_ns=10**9):
    with Writer(str(path)) as writer:
        schema = writer.register_msgdef("lab_msgs/msg/Reading", f"{kind} n\n")
        for i, n in enumerate(values):
            at = 1_700_000_000_000_000_000 + i * step_ns
            writer.write_message("/t", schema, {"n": n}, log_time=at, publish_time=at, sequence=i)
    return path


def test_square_predicate_does_not_change_with_window(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    ctx = tools.make_context(tmp_path / "out")
    values = [100_000_001, 100_000_002, 100_000_003, 2**63]
    bag = recording(tmp_path / "u.mcap", values, "uint64")
    limit = 10_000_000_200_000_000
    assert values[0] ** 2 == limit + 1 and max(values) ** 2 < 2**127

    def intervals(**window):
        result = tools.call(
            "find_events", dict(bag=str(bag), topic="/t", where=f"n*n > {limit}", **window), ctx
        )
        return [(e["start_sec"], e["end_sec"]) for e in result["events"]]

    expr = f'pl.col("n") * pl.col("n") > {limit}'
    assert all(filter_message({"n": n}, expr)[0] for n in values)
    assert intervals(end=2.9) == [(0, 2)]
    assert intervals() == [(0, 3)]


def test_cube_keeps_low_bit_when_result_fits_int64(tmp_path):
    values = list(range(1_000_001, 1_000_007))
    df = BagFrame(recording(tmp_path / "i.mcap", values, "int32"))["/t"].to_polars()
    assert max(values) ** 3 < 2**63
    expr = '(pl.col("n") ** 3) % 2 == 1'
    assert apply_polars_expression(df, expr).to_list() == [n**3 % 2 == 1 for n in values]


@pytest.mark.parametrize("reset", [False, True], ids=["steady", "after_reset"])
def test_counter_rate(tmp_path, reset):
    values = [2**60, 0, 1, 2, 3] if reset else [2**60 + i for i in range(5)]
    df = BagFrame(recording(tmp_path / "a.mcap", values))["/t"].to_polars()
    assert apply_transform(df, "n", "derivative").to_list()[-3:] == [1.0] * 3


@pytest.mark.parametrize("reset", [False, True], ids=["steady", "after_reset"])
def test_counter_difference(tmp_path, reset):
    values = [2**60, 0, 1, 2, 3] if reset else [2**60 + i for i in range(5)]
    a = recording(tmp_path / "a.mcap", values)
    b = recording(tmp_path / "b.mcap", [n + 1 for n in values])
    assert difference_of_bags(a, b, "/t", "n")[1][-3:].tolist() == [1.0] * 3


def test_equal_times_match_in_order(tmp_path):
    bag = recording(tmp_path / "same.mcap", [10, 20, 30], step_ns=0)
    assert difference_of_bags(bag, bag, "/t", "n")[1].tolist() == [0.0] * 3


def test_equal_times_do_not_require_reading_entire_second_stream():
    consumed = []

    def chunks(log):
        for i in range(20):
            log.append(i)
            yield np.zeros(50_000, dtype=np.int64), np.zeros(50_000)

    first = next(_interpolated(chunks([]), chunks(consumed), np.inf))
    assert len(first[0]) > 0
    assert len(consumed) <= 2  # one chunk with a matching row for each base row, plus lookahead
