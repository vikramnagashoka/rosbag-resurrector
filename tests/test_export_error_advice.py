"""What ExportError tells the user to do depends on the format and on
why each column failed.

Through the column-alignment fix, ExportError suggested Parquet for any
HDF5, Zarr or ``.npz`` failure and nothing else, and said every failed
column was "not in that file". The CSV and Parquet writers can now fail
too: a column of a type CSV has no text for, and a Parquet or CSV column
whose later values it can't hold, which stays in the file, without a value
from that chunk on. The array writers' per-column reason also said "export
to Parquet", so that advice appeared twice.

The rules (see ExportError's docstring):

- ``unstorable`` (no numeric or string array for it, or no text in a CSV
  file): not in the file; Parquet stores it.
- ``type_change``: removed by HDF5/Zarr/npz; kept by Parquet and CSV (null
  or empty from the failing chunk on). No advice: no other format takes the
  values either.

A column that first appears in a later chunk is in the file in every format.
- ``no_missing_value``: not in the file; no advice.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from typer.testing import CliRunner

from resurrector.core.export import (
    FAILURE_NO_MISSING_VALUE,
    FAILURE_OTHER,
    FAILURE_TYPE_CHANGE,
    FAILURE_UNSTORABLE,
    ExportColumnFailure,
    ExportError,
    _stream_csv,
    _stream_hdf5,
    _stream_numpy,
    _stream_parquet,
    _stream_zarr,
)
from resurrector.core.exceptions import ResurrectorError

PARQUET_ADVICE = "export to Parquet"
NOT_IN_FILE = "These columns are not in that file; every other column is complete."
KEPT = "These columns are in that file, but {} from the row named above on"

ALL_KINDS = [
    FAILURE_UNSTORABLE, FAILURE_TYPE_CHANGE, FAILURE_NO_MISSING_VALUE, FAILURE_OTHER,
]
SUFFIXES = {
    ".parquet": "parquet", ".csv": "csv", ".h5": "hdf5", ".zarr": "zarr",
    ".npz": "numpy", "": "rlds", ".bin": None,
}


def _flat(text: str) -> str:
    return " ".join(text.split())


# ---------------------------------------------------------------------------
# The message, kind by kind and format by format.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("suffix", list(SUFFIXES))
@pytest.mark.parametrize("kind", ALL_KINDS)
def test_advice_follows_kind_and_format(suffix, kind):
    """Would catch: "export to Parquet" for a Parquet file, or advice for a
    type change no format would take."""
    out = Path("/data/out") / f"t{suffix}"
    fmt = SUFFIXES[suffix]
    kept = fmt in ("parquet", "csv") and kind == FAILURE_TYPE_CHANGE
    err = ExportError([ExportColumnFailure("c", "TypeError", "why", kind, in_file=kept)], out, *(["rlds"] if fmt == "rlds" else []))
    text = str(err)
    assert err.format == fmt
    wants_parquet = kind == FAILURE_UNSTORABLE and fmt != "parquet"
    assert err.suggests_parquet is wants_parquet and err.suggested_formats == ["parquet"] * wants_parquet
    assert (PARQUET_ADVICE in text) is wants_parquet
    assert text.count("Parquet") == (1 if wants_parquet else 0)
    assert (KEPT.format("empty" if fmt == "csv" else "null") in text) is kept
    # An RLDS export is a folder, not a file.
    assert (NOT_IN_FILE.replace("file", "dataset" if fmt == "rlds" else "file") in text) is (not kept)
    assert "  - c: TypeError: why\n" in text
    assert "The export stopped there, so any later topics, splits or bags were not exported." in text


@pytest.mark.parametrize("suffix,gone", [("csv", "empty"), ("parquet", "null")])
def test_mixed_failures_say_which_columns_are_in_the_file(suffix, gone):
    """One column that isn't in the file, and two that are up to a row."""
    err = ExportError([
        ExportColumnFailure("x", "TypeError", "a list", FAILURE_UNSTORABLE),
        ExportColumnFailure("v", "TypeError", "lossy", FAILURE_TYPE_CHANGE, in_file=True),
        ExportColumnFailure("w", "TypeError", "lossy", FAILURE_TYPE_CHANGE, in_file=True),
    ], Path(f"/out/t.{suffix}"))
    flat = _flat(str(err))
    assert (
        f"x is not in that file, and v and w are in it, but {gone} from the "
        "row named above on; every other column is complete."
    ) in flat
    assert (PARQUET_ADVICE in flat) is (suffix == "csv")


def test_kind_defaults_to_other_and_attributes_keep_their_shape():
    """Positional construction (column, error_type, message) still works,
    and ExportError is a ResurrectorError."""
    failure = ExportColumnFailure("c", "TypeError", "boom")
    assert failure.kind == FAILURE_OTHER
    err = ExportError([failure], Path("/out/t.h5"))
    assert isinstance(err, ResurrectorError)
    assert err.failures == [failure] and err.output == Path("/out/t.h5")
    assert not err.suggests_parquet


# ---------------------------------------------------------------------------
# The real writers produce the right kinds, so the right advice.
# ---------------------------------------------------------------------------

_WRITERS = {
    "csv": (_stream_csv, "csv"), "parquet": (_stream_parquet, "parquet"),
    "hdf5": (_stream_hdf5, "h5"), "zarr": (_stream_zarr, "zarr"),
    "numpy": (_stream_numpy, "npz"),
}


def _chunks(case: str) -> list[pl.DataFrame]:
    d = pl.Series("v", [1, 2], dtype=pl.Datetime("us"))
    return {
        "text-then-int": [
            pl.DataFrame({"timestamp_ns": [1], "y": [1.0], "v": ["a"]}),
            pl.DataFrame({"timestamp_ns": [2], "y": [2.0], "v": [7]}),
        ],
        "int-then-fraction": [
            pl.DataFrame({"timestamp_ns": [1], "y": [1.0], "v": [2**53 + 1]}),  # which Float64 can't hold
            pl.DataFrame({"timestamp_ns": [2], "y": [2.0], "v": [2.5]}),
        ],
        "list": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0], "v": [[1.0], [2.0, 3.0]]}),
        ],
        "datetime-absent-later": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0], "v": d}),
            pl.DataFrame({"timestamp_ns": [3], "y": [3.0]}),
        ],
        "binary-late": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0]}),
            pl.DataFrame({"timestamp_ns": [3], "y": [3.0],
                          "v": pl.Series([b"x"], dtype=pl.Binary)}),
        ],
        "number-then-list": [
            pl.DataFrame({"timestamp_ns": [1], "y": [1.0], "v": [1.5]}),
            pl.DataFrame({"timestamp_ns": [2], "y": [2.0], "v": [[2.5]]}),
        ],
        "duration": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0], "v": pl.Series([1, 2], dtype=pl.Duration("us"))}),
        ],
        "struct": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0],
                          "v": [{"x": 1.0, "z": 2.0}, {"x": 3.0, "z": 4.0}]}),
        ],
        "array": [
            pl.DataFrame({"timestamp_ns": [1, 2], "y": [1.0, 2.0],
                          "v": pl.Series([[1.0, 2.0], [3.0, 4.0]], dtype=pl.Array(pl.Float64, 2))}),
        ],
    }[case]


# (format, case) -> (kind of v's failure, in the file?, advice)
REAL_CASES = {
    # polars has no text for these, and its own error names no column.
    ("csv", "list"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("csv", "struct"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("csv", "array"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("csv", "duration"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("csv", "binary-late"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("csv", "number-then-list"): (FAILURE_TYPE_CHANGE, True, None),
    ("parquet", "number-then-list"): (FAILURE_TYPE_CHANGE, True, None),
    ("parquet", "text-then-int"): (FAILURE_TYPE_CHANGE, True, None),
    ("parquet", "int-then-fraction"): (FAILURE_TYPE_CHANGE, True, None),
    ("hdf5", "list"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("zarr", "list"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("numpy", "list"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("hdf5", "text-then-int"): (FAILURE_TYPE_CHANGE, False, None),
    ("zarr", "text-then-int"): (FAILURE_TYPE_CHANGE, False, None),
    ("numpy", "text-then-int"): (FAILURE_TYPE_CHANGE, False, None),
    # h5py has no datetime type, so HDF5 can't store the column at all.
    ("hdf5", "datetime-absent-later"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("zarr", "datetime-absent-later"): (FAILURE_NO_MISSING_VALUE, False, None),
    ("numpy", "datetime-absent-later"): (FAILURE_NO_MISSING_VALUE, False, None),
    # A struct or fixed-size array of numbers converts to a 2-D float
    # array; written as is it would lose its field names or shape.
    ("hdf5", "struct"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("zarr", "struct"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("numpy", "struct"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("hdf5", "array"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("zarr", "array"): (FAILURE_UNSTORABLE, False, "parquet"),
    ("numpy", "array"): (FAILURE_UNSTORABLE, False, "parquet"),
}


@pytest.mark.parametrize(("fmt", "case"), list(REAL_CASES), ids=[f"{f}-{c}" for f, c in REAL_CASES])
def test_real_writer_failure_gets_its_advice(fmt, case, tmp_path):
    """Would catch: a Parquet failure saying "export to Parquet", a
    type-change column called "not in that file" (it is, null or empty
    from that row on), or the Parquet advice appearing twice (once in the
    column's reason, once in the summary)."""
    if fmt == "zarr":
        pytest.importorskip("zarr")
    writer, ext = _WRITERS[fmt]
    with pytest.raises(ExportError) as exc:
        writer(iter(_chunks(case)), tmp_path, "t")
    err = exc.value
    kind, kept, advice = REAL_CASES[(fmt, case)]
    assert err.output == tmp_path / f"t.{ext}"
    assert [(f.column, f.kind) for f in err.failures] == [("v", kind)]
    text = _flat(str(err))
    assert (KEPT.format("empty" if fmt == "csv" else "null") in text) is kept
    assert (NOT_IN_FILE in text) is (not kept)
    assert (PARQUET_ADVICE in text) is (advice == "parquet")
    # The advice is the summary's alone, said once.
    assert "Parquet" not in err.failures[0].message
    assert text.count("Parquet") == (1 if advice == "parquet" else 0)
    if fmt in ("csv", "parquet"):  # and the rest of the file is whole
        table = (pl.read_csv if fmt == "csv" else pl.read_parquet)(err.output)
        rows = pl.concat([c.drop("v", strict=False) for c in _chunks(case)])
        assert table.drop("v", strict=False).equals(rows) and ("v" in table.columns) is kept
        if kept:
            assert table["v"].null_count() == 1 and table["v"][0] is not None


def test_a_field_that_starts_late_is_no_failure_in_a_terminal(tmp_path, monkeypatch):
    """Would catch: a JointState topic whose velocity starts in the second
    chunk failing its export to Parquet or CSV (both stopped there, and said
    to use HDF5 or Zarr)."""
    from resurrector.cli.main import app
    from resurrector.core import export as export_module
    from resurrector.core.bag_frame import BagFrame
    from tests.fixtures.changing_columns import write_joint_state_bag

    bag = write_joint_state_bag(tmp_path / "js.mcap", 400, range(150, 400), 200)
    want = BagFrame(bag)["/joint_states"].to_polars()
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 150)
    for fmt, read in ("parquet", pl.read_parquet), ("csv", lambda file: pl.read_csv(file, infer_schema_length=None)):
        result = CliRunner().invoke(app, [
            "export", str(bag), "-t", "/joint_states", "-f", fmt, "-o", str(tmp_path / fmt),
        ], env={"COLUMNS": "400"})
        assert result.exit_code == 0, result.output
        [file] = (tmp_path / fmt).glob(f"*.{fmt}")
        found = read(file)
        assert found["velocity.0"].null_count() == 150
        assert found.select(want.columns).equals(want)
