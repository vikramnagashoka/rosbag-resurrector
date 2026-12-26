"""Expressions from a text field, a request or a message: what may run, and that they count right.

Four callers share one evaluator: transforms (and the notebook's Query cell),
the bridge's filters, and find_events.
"""

from __future__ import annotations

import inspect
import time

import polars as pl
import pytest
from fastapi.testclient import TestClient

from resurrector.agent import tools
from resurrector.bridge.server import _invalid_filters
from resurrector.core.transforms import (
    _NOT_OF_A_COLUMN, apply_polars_expression, evaluate_message_filter, validate_polars_expression,
)
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.typed_bag import write_typed_bag

STEP = 10_000_000
CLOCK = 1_700_000_010_000_000_000


@pytest.fixture(scope="module")
def bag(tmp_path_factory):
    """/t: a counter ``n`` from 2**60."""
    path = tmp_path_factory.mktemp("numbers") / "n.mcap"
    return write_typed_bag(path, {"/t": ("acme_msgs/msg/N", "int64 n\n")},
                           [(i * STEP, "/t", {"n": 2**60 + i}) for i in range(200)])


@pytest.fixture
def preview(bag, tmp_path, monkeypatch):
    """What the dashboard answers for an expression on /t."""
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    index = BagIndex()
    bag_id = index_bag(index, scan_path(bag)[0])[0]
    index.close()
    client = TestClient(app, raise_server_exceptions=False)
    return lambda text: client.post("/api/transforms/preview", json={
        "bag_id": bag_id, "topic": "/t", "expression": text})


# --- What may run ---------------------------------------------------------

REFUSED = [
    'pl.lit("{0}".format(pl)) != pl.col("n")', 'pl.col("n").__class__ == 1', 'pl.col("n")._pyexpr == 1',
    'pl.col("n").meta.root_names() == 1', 'pl.io == pl.col("n")',
    'pl.DataFrame({"a": [1]}) == pl.col("n")', 'pl.col("n").pipe(pl.col) == 1', 'pl.col("n").inspect() > 0',
    'pl.col("n").map_batches(pl.lit) > 0', 'pl.col("n").name.map(pl.lit) > 0',
    'pl.col("n").register_plugin(lib="x", symbol="y") > 0', '(lambda: 1)() < pl.col("n")', '[1][0] < pl.col("n")',
    '(1).to_bytes(9) == pl.col("n")', 'f"{pl}" == pl.col("n")',
]


@pytest.mark.parametrize("text", REFUSED)
@pytest.mark.parametrize("site", ["transform", "bridge", "subscribe", "dashboard", "find_events"])
def test_an_expression_only_works_out_values(bag, preview, site, text):
    """Would catch: anything but numbers, text, operators and column methods being let through."""
    if site in ("transform", "bridge"):
        with pytest.raises(ValueError):
            if site == "transform":
                apply_polars_expression(pl.DataFrame({"n": [1]}), text)
            else:
                evaluate_message_filter({"n": 1}, text)
    elif site == "subscribe":
        assert _invalid_filters({"/t": text})
    elif site == "dashboard":
        assert preview(text).status_code == 400
    else:
        assert tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": text})["error"]["code"] == "bad_expression"


def test_every_polars_method_that_takes_a_function_or_a_file_is_refused():
    """Would catch: one that a later polars version adds."""
    column, found = pl.col("x"), set()
    spaces = [getattr(column, n, None) for n in ("arr", "bin", "cat", "dt", "list", "name", "str", "struct")]
    for of in (pl.Expr, *(type(s) for s in spaces if s is not None)):
        for name, method in inspect.getmembers(of, callable):
            if not name.startswith("_"):
                takes = str(inspect.signature(method))
                if "Path" in takes or "IO[" in takes or "Callable" in takes:
                    found.add(name)
    # list.to_struct can name its fields by a function, and an expression has none to give it.
    assert found - {"to_struct"} <= _NOT_OF_A_COLUMN
    assert "map_elements" in found and "deserialize" in found


@pytest.mark.parametrize("text", [
    'pl.col("n") > 9**9**9', 'pl.col("n") > (1 << 10**11)', 'pl.lit("a" * 10**11) == "a"', 'pl.col("n") * 10**10**10 > 1',
])
@pytest.mark.parametrize("site", ["transform", "bridge", "find_events"])
def test_a_huge_number_is_refused_at_once(bag, site, text):
    """Would catch: a filter of 20 characters that stops the server for minutes."""
    began = time.monotonic()
    if site == "transform":
        with pytest.raises(ValueError, match="too large a number|only numbers can be multiplied"):
            apply_polars_expression(pl.DataFrame({"n": [1]}), text)
    elif site == "bridge":
        assert not evaluate_message_filter({"n": 1}, text)
    else:
        assert tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": text})["error"]
    assert time.monotonic() - began < 5


@pytest.mark.parametrize("text", [
    'pl.col("x").str.starts_with("a")', 'pl.col("x").is_in(["a", "b"])', 'pl.selectors.string() == "a"',
    'pl.when(pl.col("n") > 1).then(1).otherwise(None).is_null()', 'pl.col.n > 1', 'pl.any_horizontal(pl.col("n") > 1)',
    '(pl.col("n") + 1).cast(pl.Float64) > 2', 'pl.col("x").replace({"a": "b"}) == "b"', '~(pl.col("n") > 1)',
])
def test_what_polars_has_for_columns_still_works(text):
    validate_polars_expression(text)
    assert apply_polars_expression(pl.DataFrame({"n": [1, 2], "x": ["a", "b"]}), text).dtype == pl.Boolean


# --- Counting -------------------------------------------------------------

@pytest.mark.parametrize("where, holds", [
    (f"n == {2**60 + 1}", 1), ("n == 2**60 + 1", 1), ("n == (1 << 60) + 1", 1), ("n % 10**3 == 0", 1),
    ("(n - 2**60) % 2**3 == 7", 25), ("n * n * n < 0", 0), ("n * n * n * n > 0", 200), ("-(n * n * n) < 0", 200)])
def test_a_power_and_a_product_count_right_everywhere(bag, preview, where, holds):
    """Would catch: 2**60 + 1 as a float, which is 2**60 to 2**60 + 128, and a product past 128 bits."""
    found = tools.call("find_events", {"bag": str(bag), "topic": "/t", "where": where})
    assert sum(e["messages"] for e in found["events"]) == holds
    text = where.replace("n", 'pl.col("n")')
    assert sum(evaluate_message_filter({"n": 2**60 + i}, text) for i in range(200)) == holds
    assert sum([preview(f"({text}).sum()").json()["scalar"]]) == holds


TABLE = pl.DataFrame({
    "timestamp_ns": [CLOCK + i * STEP + 123 for i in range(2000)], "n": range(2000), "big": [2**62 + i for i in range(2000)],
    "s": [i % 7 for i in range(2000)], "f": [i / 2 for i in range(2000)],
}, schema_overrides={"s": pl.UInt8, "n": pl.Int32})
T, B = TABLE["timestamp_ns"].to_list(), TABLE["big"].to_list()


@pytest.mark.parametrize("text, first", [
    ('pl.col("timestamp_ns") % 10**9', 123), ('pl.col("timestamp_ns") - 1700000010 * 10**9', 123),
    ('pl.col("n").head(2**3).len()', 8), ('(pl.col("n") + 13) & (2**3 - 1)', 5), ('(pl.col("n") + 13) & (1 << 2)', 4),
    ('((pl.col("n") + 13) & 12) // 4 & 1', 1), ('pl.col("n").pow(3).sum()', sum(i**3 for i in range(2000))),
    # What might not fit in 128 bits is a float.
    ('(pl.col("timestamp_ns") ** 2).sum()', pytest.approx(sum(t * t for t in T), rel=1e-12)),
    ('pl.col("timestamp_ns").dot("timestamp_ns")', pytest.approx(sum(t * t for t in T), rel=1e-12)),
    ('pl.col("big") * pl.col("big") * pl.col("big")', pytest.approx(B[0] ** 3, rel=1e-12)),
    ('(pl.col("big") * pl.col("big")).cum_sum().max()', pytest.approx(sum(b * b for b in B), rel=1e-12)),
    ('pl.sum_horizontal(pl.col("big") ** 2, pl.col("big") ** 2, pl.col("big") ** 2)', pytest.approx(3 * B[0] ** 2, rel=1e-12)),
    ('pl.when(pl.col("n") >= 0).then("big").otherwise(0) * pl.col("big") * pl.col("big")', pytest.approx(B[0] ** 3, rel=1e-12)),
    ('pl.col("big").implode().list.sum() * pl.col("big").max() * 8', pytest.approx(sum(B) * B[-1] * 8, rel=1e-12)),
    # The window of a clock time, and columns by the type that was recorded.
    ('pl.col("f").mean().rolling("timestamp_ns", period="20000000i").max()', 999.25),
    ('pl.col("n").sum().rolling(index_column="timestamp_ns", period="20000000i").max() * 2', 2 * (1999 + 1998)),
    ('pl.col("s").interpolate_by("timestamp_ns").max()', 6.0), ('pl.col(pl.Int32).sum()', sum(range(2000))),
    ('pl.selectors.by_dtype(pl.UInt8).max()', 6), ('pl.selectors.unsigned_integer().max() + 1', 7),
    ('(pl.selectors.signed_integer() - pl.selectors.by_name("timestamp_ns", "n")).min()', 2**62), ('(~pl.col("s")).max()', 255),
])
def test_whole_numbers_stay_right(text, first):
    assert apply_polars_expression(TABLE, text)[0] == first


ARGUMENTS = {
    "rolling": ['"t", period="20i"'], "interpolate_by": ['"t"', 'by="t"'], "ewm_mean_by": ['"t", half_life="20i"'],
    "dot": ['"i"', 'other="i"'], "clip": ["2, 4"], "is_between": ["2, 4"], "is_in": ["[1, 2]"], "over": ['"b"'],
    "sort_by": ['"t"'], "filter": ['pl.col("b")', 'pl.col("i") > 2'], "slice": ["1, 2"], "gather": ["[0, 2]"],
    "quantile": ["0.5"], "cut": ["[2, 4]"], "qcut": ["[0.5]"], "replace": ["1, 9"], "pow": ["2", "3", "exponent=2"],
    "replace_strict": ["[1, 2, 3, 4, 5, 6], [1, 2, 3, 4, 5, 60]"], "cast": ["pl.Int32", "pl.Float64"], "sub": ["1"],
    "top_k_by": ['"t", 2'], "bottom_k_by": ['"t", 2'], "rolling_quantile": ["0.5, window_size=2"],
    "append": ['pl.col("i")'], "extend_constant": ["1, 2"], "reshape": ["(2, 3)"], "ewm_mean": ["alpha=0.5"],
    "ewm_std": ["alpha=0.5"], "ewm_var": ["alpha=0.5"], "alias": ['"z"'], "hist": ["bins=[0, 3, 7]"],
    "min_by": ['"t"'], "max_by": ['"t"'], "reinterpret": ["signed=False"],
}
# Their order or value is by chance, or they aren't methods of one column.
BY_CHANCE = {"sample", "shuffle", "mode", "value_counts", "unique", "hash", "where", "exclude"}
SMALL = pl.DataFrame({
    "t": [10, 20, 30, 40, 50, 60], "i": [3, 1, 2, 5, 4, 6], "u": [3, 1, 2, 5, 4, 6], "s": [3, 1, 2, 5, 4, 6],
    "f": [1.0, 2.0, 3.0, 4.0, 5.0, 6.5], "b": [True, False, True, True, False, True],
}, schema_overrides={"u": pl.UInt8, "s": pl.Int32})


def _alike(got, want) -> bool:
    if isinstance(got, list) and isinstance(want, list):
        return len(got) == len(want) and all(map(_alike, got, want))
    if isinstance(got, float) and isinstance(want, (int, float)):
        return got == pytest.approx(want, rel=1e-12, abs=1e-12, nan_ok=True)
    return got == want or repr(got) == repr(want)


@pytest.mark.filterwarnings("ignore")
@pytest.mark.parametrize("text", ["pl.col('x').mean()", "pl.col('x').sum()", "pl.col('x') - pl.col('x').mean()"])
def test_the_same_question_has_the_same_answer(text):
    """Would catch: a mean that ends in ...01 once and in ...005 the next time (polars 2)."""
    x = [None if i % 2 else 20 + (i * 37 % 101) / 7 for i in range(1000)]
    df = pl.concat([pl.DataFrame({"x": x[i:i + 37]}) for i in range(0, 1000, 37)], rechunk=False)
    assert len({tuple(apply_polars_expression(df, text).to_list()) for _ in range(1000)}) == 1


def test_every_method_gives_what_polars_gives():
    """With numbers that can't overflow, on every method there is. Would catch: one that polars
    doesn't have for 128 bits (`rolling`, `interpolate_by`), as an error or another value."""
    checked, wrong = 0, []
    for name, method in inspect.getmembers(pl.Expr, callable):
        if name.startswith("_") or name in BY_CHANCE | _NOT_OF_A_COLUMN:
            continue
        window = '"t", window_size="20i"' + (", quantile=0.5" if "quantile" in name else "")
        by_time = name.startswith("rolling_") and name.endswith("_by")
        for given in ARGUMENTS.get(name) or ([window, "by=" + window] if by_time else ["", "2"]):
            for column in "iusfb":
                text = f'pl.col("{column}").{name}({given})'
                try:
                    want = SMALL.select(eval(text, {"pl": pl})).to_series().to_list()
                except (Exception, pl.exceptions.PanicException):  # noqa: BLE001 - polars has no such thing itself
                    continue
                checked += 1
                try:
                    got = apply_polars_expression(SMALL, text).to_list()
                    if name.startswith(("top_k", "bottom_k")):  # in any order
                        got, want = sorted(got), sorted(want)
                except ValueError as e:
                    got = str(e)
                if not _alike(got, want):
                    wrong.append((text, got, want))
    assert not wrong
    assert checked > 700
