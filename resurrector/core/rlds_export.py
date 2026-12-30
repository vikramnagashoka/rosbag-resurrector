"""RLDS datasets that ``tfds.builder_from_directory(folder)`` opens.

A dataset folder holds ``dataset_info.json``, ``features.json`` and one
TFRecord shard per episode, named the way tensorflow_datasets names them.
An episode is one record: a tf.train.Example whose ``steps/<field>`` lists
hold one value per step. tensorflow_datasets turns that into a nested
``steps`` dataset, each step a dict of

    observation/<column>    every field that isn't an action
    action/<column>         fields of the action topics, if any were named
    timestamp_ns            int64
    is_first, is_last, is_terminal, reward (0.0), discount (1.0)
    language_instruction    the task, if one was given

and ``episode_metadata/bag`` with the bag's file name.

Values keep their type. A tf.train.Example has only float32 and int64
lists, so a Float64 column is stored the way tfds itself does it, as the 8
bytes of each value (``encoding: bytes``), and reads back as float64.
uint64 is stored as the int64 with the same bits, which tfds undoes.
Every step must have every field, so a missing float is NaN, a missing
string is empty, and an integer or Boolean column with a value missing
anywhere becomes float64 with NaN there, as in HDF5. The splits of one
export are datasets of their own with the same columns and types, whichever
of them misses a value.

Memory: one chunk. A record lists its columns one after the other and
starts with its own length, so nothing of it can be written before the
last row is read. Each column goes to a file of its own first; the record
is then put together from those files, piece by piece.
"""

from __future__ import annotations

import contextlib
import json
import re
import shutil
import struct
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import polars as pl

from resurrector.core.exceptions import EpisodeTooLargeError
from resurrector.core.export_listing import some
from resurrector.core.part import naming, part_logger
from resurrector.core.topic_names import safe_names, topic_of_column

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame

logger = part_logger("resurrector.core.rlds_export")

DATASET_NAME = "rosbag"
DATASET_VERSION = "1.0.0"
# Protocol buffer readers count a message's bytes in a signed 32-bit int.
MAX_RECORD_BYTES = 2**31 - 1
_PIECE = 1 << 20

# How a column's rows wait on disk. Numbers are raw little-endian values;
# text and binary are already encoded as the record will hold them.
_MISSING, _TEXT, _BYTES = "missing", "text", "bytes"
_RAW = {
    "bool": np.dtype("<i8"), "int64": np.dtype("<i8"), "uint64": np.dtype("<u8"),
    "float32": np.dtype("<f4"), "float64": np.dtype("<f8"),
}
# The fewest bytes a value takes in the record.
_LEAST = {"bool": 1, "int64": 1, "uint64": 1, "float32": 4, "float64": 10, _MISSING: 1}


@dataclass
class _Column:
    """One table column, across all episodes."""

    name: str
    key: str  # its place in the record: steps/observation/<name>
    file: str
    action: str = ""  # the action topic it is of
    runs: list[list[tuple[str, int]]] = field(default_factory=list)  # per episode: (kind, rows), in order
    low: int = 0
    high: int = 0
    empty: str | None = None  # _TEXT or _BYTES, when all that is known is that it holds that, without a value
    elsewhere: set[str] = field(default_factory=set)  # its kinds in the other splits
    error: tuple[str, str, str] | None = None  # ExportColumnFailure's error_type, kind and message

    @property
    def kinds(self) -> set[str]:
        return {kind for runs in self.runs for kind, _ in runs}

    def add(self, kind: str, rows: int) -> None:
        runs = self.runs[-1]
        if runs and runs[-1][0] == kind:
            runs[-1] = (kind, runs[-1][1] + rows)
        else:
            runs.append((kind, rows))

    def dtype(self) -> str:
        """The one type every episode's values are written as."""
        kinds = self.kinds | self.elsewhere
        gaps = _MISSING in kinds
        kinds -= {_MISSING}
        if not kinds and self.empty:
            return self.empty
        if kinds & {_TEXT, _BYTES}:
            return _BYTES if _BYTES in kinds else _TEXT
        if kinds == {"float32"}:
            return "float32"
        if not kinds or gaps or kinds & {"float32", "float64"}:
            return "float64"
        if kinds == {"bool"}:
            return "bool"
        return "uint64" if "uint64" in kinds else "int64"


class RldsWriter:
    """Writes one RLDS dataset into ``folder``: :meth:`episode` for each
    bag, then :meth:`finish`.

    ``failures`` lists the columns no single type holds. They are left out
    of the dataset; all others are complete.
    """

    def __init__(
        self, folder: Path, split: str = "train", *, task: str | None = None,
        action_of: Callable[[str], str] = lambda column: "", called: str = "",
    ) -> None:
        try:
            import tensorflow as tf
        except ImportError as e:
            from resurrector.core.export import dependency_error

            raise dependency_error("rlds") or ImportError(
                f"RLDS export needs tensorflow, which failed to import: {e}") from e

        self._train = tf.train
        self._folder = folder
        self._split = split
        self._task = task
        self._action_of = action_of
        self._called = f" of {called}" if called else ""  # which of the datasets of several topics it is
        self._work = folder / ".columns"
        self._columns: dict[str, _Column] = {}
        self._episodes: list[tuple[str, int]] = []  # (bag, steps)
        self.acted: set[str] = set()  # the action topics with a value in a step of the last episode read
        self.no_action: Exception | None = None  # what :meth:`finish` raises, unless another split has one
        self.failures: list = []

    @property
    def steps(self) -> int:
        return sum(steps for _, steps in self._episodes)

    @property
    def episodes(self) -> int:
        return len(self._episodes)

    # ------------------------------------------------ reading an episode

    def episode(self, bag: str, chunks: Iterable[pl.DataFrame]) -> int:
        """Read one episode's rows to disk. Returns how many it has; an
        episode with none is left out."""
        work = self._work / str(self.episodes)
        work.mkdir(parents=True, exist_ok=True)
        for column in self._columns.values():
            column.runs.append([])
        steps = least = 0
        self.acted = set()
        for chunk in chunks:
            if not chunk.height:
                continue
            for name in chunk.columns:
                if name not in self._columns:
                    self._columns[name] = self._new_column(name, steps)
            for name, column in self._columns.items():
                least += self._keep(column, chunk[name] if name in chunk.columns else None, chunk.height, work)
            steps += chunk.height
            least += 11 * chunk.height  # the three flags, reward and discount
            if least > MAX_RECORD_BYTES:
                raise EpisodeTooLargeError(bag, steps, len(self._columns), MAX_RECORD_BYTES)
        if steps:
            self._episodes.append((bag, steps))
        else:
            for column in self._columns.values():
                column.runs.pop()
        return steps

    def _new_column(self, name: str, steps: int) -> _Column:
        topic = "" if name == "timestamp_ns" else self._action_of(name)
        group = "action/" if topic else "observation/"
        column = _Column(name, f"steps/{'' if name == 'timestamp_ns' else group}{name}", str(len(self._columns)), topic)
        column.runs = [[(_MISSING, n)] for _, n in self._episodes] + [[]]
        if steps:
            column.add(_MISSING, steps)
        return column

    def _keep(self, column: _Column, series: pl.Series | None, rows: int, work: Path) -> int:
        """Append a chunk's values to the column's file. Returns the fewest
        bytes they can take in the record."""
        kind, values = _raw_values(series)
        if column.action and column.action not in self.acted and kind != _MISSING and not (
                kind.startswith("float") and np.isnan(values).all()):
            self.acted.add(column.action)
        if kind == _MISSING and series is not None and column.empty is None:
            column.empty = _kind_of_text(series.dtype)
        seen = column.kinds - {_MISSING}
        text = bool(seen & {_TEXT, _BYTES})
        if kind not in (_MISSING, _TEXT, _BYTES) and seen and text or kind in (_TEXT, _BYTES) and seen and not text:
            self._fail(column, "TypeError", (
                f"it holds {series.dtype} values in one place and {'text' if text else 'numbers'} in another, "
                f"and text and numbers are never converted into each other"))
        elif kind == "other":
            self._fail(column, "ValueError", "it holds integers of more than 64 bits")
        elif kind != _MISSING and series.dtype.is_integer():
            column.low = min(column.low, int(series.min()))
            column.high = max(column.high, int(series.max()))
        if column.error is not None or kind == _MISSING and not text:
            column.add(_MISSING, rows)
            return rows
        if kind == _MISSING:
            kind, values = _TEXT, pl.Series([""], dtype=pl.String).new_from_index(0, rows)
        with open(work / column.file, "ab") as f:
            if kind in (_TEXT, _BYTES):
                data = self._train.BytesList(value=values.cast(pl.Binary).to_list()).SerializeToString()
                least = len(data)
            else:
                data = values.astype(_RAW[kind]).tobytes()
                least = rows * _LEAST[kind]
            f.write(data)
        column.add(kind, rows)
        return least

    def _fail(self, column: _Column, error_type: str, message: str) -> None:
        from resurrector.core.export import FAILURE_TYPE_CHANGE, FAILURE_UNSTORABLE

        kind = FAILURE_TYPE_CHANGE if error_type == "TypeError" else FAILURE_UNSTORABLE
        column.error = (error_type, kind, message)

    # ---------------------------------------------- writing the dataset

    def like(self, others: Sequence["RldsWriter"]) -> None:
        """Give this split the columns of the ``others`` and one type with
        theirs. Called once all episodes of all of them are read."""
        for other in others:
            for name in other._columns:
                if name not in self._columns:
                    self._columns[name] = self._new_column(name, 0)
                    self._columns[name].runs.pop()
        for name, column in self._columns.items():
            for theirs in (w._columns[name] for w in others if name in w._columns):
                column.elsewhere |= theirs.kinds
                column.empty = column.empty or theirs.empty
                column.low, column.high = min(column.low, theirs.low), max(column.high, theirs.high)
                column.error = column.error or theirs.error
            text, both = {_TEXT, _BYTES}, column.kinds | column.elsewhere
            if both & text and both - text - {_MISSING} and column.error is None:
                self._fail(column, "TypeError", "it holds text in one split and numbers in another, "
                                                "and text and numbers are never converted into each other")

    @staticmethod
    def match(splits: Sequence["RldsWriter"]) -> None:
        """Give the splits of one export the same columns and types."""
        if not all(w.no_action for w in splits):
            for writer in splits:
                writer.no_action = None
        for writer in splits:
            writer.like([other for other in splits if other is not writer])

    def finish(self, description: str, metadata: Mapping[str, Any] = {}) -> None:
        """Write the shards and the two JSON files. ``metadata`` as in :func:`export_rlds`."""
        from resurrector.core.export import ExportColumnFailure

        if self.no_action:
            raise self.no_action

        dtypes: dict[str, str] = {}
        for column in self._columns.values():
            dtype = column.dtype()
            if dtype == "uint64" and column.low < 0 and column.error is None:
                self._fail(column, "ValueError", "it holds negative numbers and numbers of 2**63 or more")
            if column.error is not None:
                error_type, kind, message = column.error
                self.failures.append(ExportColumnFailure(column.name, error_type, message, kind))
                continue
            dtypes[column.name] = dtype
            if dtype == "float64" and max(-column.low, column.high) > 2**53:
                logger.warning(
                    "Column %r%s has integers beyond +/-2**53 and no value in some steps, so it is written as "
                    "float64 with those integers rounded. Export to Parquet to keep them exact.",
                    column.name, self._called,
                )
        numbytes = 0
        for i, (bag, steps) in enumerate(self._episodes):
            work = self._work / str(i)
            lists = {
                self._columns[name].key: self._column_list(self._columns[name], dtype, i, work)
                for name, dtype in dtypes.items()
            }
            lists.update(self._constant_lists(bag, steps, work))
            size = _record_bytes(lists)
            if size > MAX_RECORD_BYTES:
                raise EpisodeTooLargeError(bag, steps, len(dtypes), MAX_RECORD_BYTES)
            shard = f"{DATASET_NAME}-{self._split}.tfrecord-{i:05d}-of-{self.episodes:05d}"
            _write_record(self._folder / shard, lists)
            numbytes += size
            shutil.rmtree(work)
        shutil.rmtree(self._work, ignore_errors=True)
        self._write_metadata(dtypes, description, metadata, numbytes)
        logger.info("Wrote an RLDS dataset: %d episode(s), %d steps", self.episodes, self.steps)

    def _column_list(self, column: _Column, dtype: str, episode: int, work: Path) -> tuple[str, Path]:
        """One episode's values as the record's list: (its type, its file)."""
        raw, out = work / column.file, work / f"{column.file}.list"
        kind = {"float32": "float", "float64": "bytes", _TEXT: "bytes", _BYTES: "bytes"}.get(dtype, "int64")
        with open(out, "wb") as f, (open(raw, "rb") if raw.exists() else contextlib.nullcontext()) as src:
            for run, rows in column.runs[episode]:
                if dtype in (_TEXT, _BYTES):
                    # Encoded already, except rows from before the first
                    # value, whose type nobody knew yet.
                    f.writelines(_repeated(b"\x0a\x00", rows) if run == _MISSING else ())
                else:
                    f.writelines(self._encoded(src, run, rows, dtype))
            if dtype in (_TEXT, _BYTES) and src is not None:
                shutil.copyfileobj(src, f, _PIECE)
        raw.unlink(missing_ok=True)
        return kind, out

    def _encoded(self, src, run: str, rows: int, dtype: str) -> Iterator[bytes]:
        from resurrector.core.export import CHUNK_SIZE

        while rows:
            n = min(rows, CHUNK_SIZE)
            rows -= n
            if run == _MISSING:
                values = np.full(n, np.nan)
            else:
                values = np.frombuffer(src.read(n * _RAW[run].itemsize), dtype=_RAW[run])
            if dtype == "float32":
                yield values.astype("<f4").tobytes()
            elif dtype == "float64":
                data = values.astype("<f8").tobytes()
                yield self._train.BytesList(
                    value=[data[i:i + 8] for i in range(0, len(data), 8)]
                ).SerializeToString()
            else:
                yield _payload(self._train.Int64List(value=values.view("<i8").tolist()).SerializeToString())

    def _constant_lists(self, bag: str, steps: int, work: Path) -> dict[str, tuple[str, Path]]:
        """The fields that don't come from a table column."""
        def write(name: str, kind: str, pieces: Iterable[bytes]) -> tuple[str, Path]:
            path = work / f"{name}.const"
            with open(path, "wb") as f:
                f.writelines(pieces)
            return kind, path

        last = [*_repeated(b"\x00", steps - 1), b"\x01"]
        lists = {
            "steps/is_first": write("is_first", "int64", [b"\x01", *_repeated(b"\x00", steps - 1)]),
            "steps/is_last": write("is_last", "int64", last),
            "steps/is_terminal": write("is_terminal", "int64", last),
            "steps/reward": write("reward", "float", _repeated(struct.pack("<f", 0.0), steps)),
            "steps/discount": write("discount", "float", _repeated(struct.pack("<f", 1.0), steps)),
            "episode_metadata/bag": write("bag", "bytes", [_delimited(0x0A, bag.encode())]),
        }
        if self._task:
            lists["steps/language_instruction"] = write(
                "task", "bytes", _repeated(_delimited(0x0A, self._task.encode()), steps))
        return lists

    def _write_metadata(
        self, dtypes: dict[str, str], description: str, metadata: Mapping[str, Any], numbytes: int,
    ) -> None:
        step: dict = {
            "is_first": _tensor("bool"), "is_last": _tensor("bool"), "is_terminal": _tensor("bool"),
            "reward": _tensor("float32"), "discount": _tensor("float32"),
        }
        if self._task:
            step["language_instruction"] = _TEXT_FEATURE
        for name, dtype in dtypes.items():
            feature = _TEXT_FEATURE if dtype == _TEXT else _tensor("string" if dtype == _BYTES else dtype)
            *group, leaf = self._columns[name].key.removeprefix("steps/").split("/", 1)
            (step.setdefault(group[0], {}) if group else step)[leaf] = feature
        for group in ("observation", "action"):
            if group in step:
                step[group] = _features_dict(step[group])
        features = _features_dict({
            "steps": {
                "pythonClassName": f"{_TFDS}.dataset_feature.Dataset",
                "sequence": {"feature": _features_dict(step), "length": "-1"},
            },
            "episode_metadata": _features_dict({"bag": _TEXT_FEATURE}),
        })
        info = {
            "name": DATASET_NAME, "version": DATASET_VERSION,
            "description": "\n\n".join(filter(None, (metadata.get("description"), description))),
            **({"citation": metadata["citation"]} if metadata.get("citation") else {}),
            **({"redistributionInfo": {"license": metadata["license"]}} if metadata.get("license") else {}),
            "fileFormat": "tfrecord",
            "splits": [{
                "name": self._split, "numBytes": str(numbytes), "shardLengths": ["1"] * self.episodes,
                "filepathTemplate": "{DATASET}-{SPLIT}.{FILEFORMAT}-{SHARD_X_OF_Y}",
            }],
        }
        for name, data in (("features.json", features), ("dataset_info.json", info)):
            (self._folder / name).write_text(json.dumps(data, indent=2), encoding="utf-8")


def _kind_of_text(dtype: pl.DataType) -> str | None:
    """``_TEXT`` or ``_BYTES`` for a column written as such, None for numbers
    and for one with no type yet."""
    if dtype == pl.Null or dtype.is_numeric() or dtype == pl.Boolean:
        return None
    return _BYTES if dtype == pl.Binary else _TEXT


def _raw_values(series: pl.Series | None):
    """``(kind, values)`` for a chunk's column: a NumPy array for numbers, a
    polars Series without nulls for text and binary. ``"other"`` for
    integers no 64-bit type holds."""
    if series is None or series.null_count() == len(series):
        return _MISSING, None
    dtype = series.dtype
    if dtype == pl.Binary:
        return _BYTES, series.fill_null(b"")
    if dtype == pl.Float32:
        return "float32", series.fill_null(np.nan).to_numpy()
    if dtype == pl.Boolean and not series.null_count():
        return "bool", series.to_numpy()
    if dtype.is_float() or (series.null_count() and (dtype.is_integer() or dtype == pl.Boolean)):
        return "float64", series.cast(pl.Float64).fill_null(np.nan).to_numpy()
    if dtype.is_integer():
        if series.max() < 2**63 and series.min() >= -2**63:
            return "int64", series.cast(pl.Int64).to_numpy()
        if series.max() < 2**64 and series.min() >= 0:
            return "uint64", series.cast(pl.UInt64).to_numpy()
        return "other", None
    if dtype != pl.String:
        # Categories as their text; lists, structs and dates as Python prints them.
        text = series.cast(pl.String) if isinstance(dtype, (pl.Categorical, pl.Enum)) else pl.Series(
            [None if v is None else str(v) for v in series.to_list()], dtype=pl.String)
        return _TEXT, text.fill_null("")
    return _TEXT, series.fill_null("")


# ------------------------------------------------------------ features.json

_TFDS = "tensorflow_datasets.core.features"
_TEXT_FEATURE = {"pythonClassName": f"{_TFDS}.text_feature.Text", "text": {}}


def _tensor(dtype: str) -> dict:
    """A scalar of ``dtype``; float64 as its 8 bytes, since the record's
    float lists are float32."""
    as_bytes = dtype == "float64"
    return {
        "pythonClassName": f"{_TFDS}.{'tensor_feature.Tensor' if as_bytes else 'scalar.Scalar'}",
        "tensor": {"shape": {}, "dtype": dtype, "encoding": "bytes" if as_bytes else "none"},
    }


def _features_dict(features: dict) -> dict:
    return {"pythonClassName": f"{_TFDS}.features_dict.FeaturesDict", "featuresDict": {"features": features}}


# --------------------------------------------- the record, piece by piece
#
# tf.train.Example in protocol buffer wire format:
#   Example.features = 1 { Features.feature = 1, a map entry
#     { key = 1, value = 2 { Feature: bytes_list = 1 | float_list = 2 | int64_list = 3 { value = 1 } } } }
# float and int64 values are packed into one block. Every length comes
# first, so each is computed from the size of the column's file.

_LIST_TAG = {"bytes": 0x0A, "float": 0x12, "int64": 0x1A}


def _varint(n: int) -> bytes:
    out = bytearray()
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _delimited(tag: int, data: bytes) -> bytes:
    return bytes([tag]) + _varint(len(data)) + data


def _payload(message: bytes) -> bytes:
    """A list message's packed values, without the tag and length before them."""
    i = 1
    while message[i] & 0x80:
        i += 1
    return message[i + 1:]


def _repeated(pattern: bytes, times: int) -> Iterator[bytes]:
    block = pattern * min(times, max(1, _PIECE // len(pattern)))
    left = times * len(pattern)
    while left > 0:
        yield block[:left]
        left -= len(block)


def _entry_head(key: str, kind: str, size: int) -> bytes:
    """Everything in a feature's map entry before its values, tag and
    length included."""
    values = b"" if kind == "bytes" else b"\x0a" + _varint(size)
    feature = bytes([_LIST_TAG[kind]]) + _varint(len(values) + size) + values
    name = key.encode()
    entry = b"\x0a" + _varint(len(name)) + name + b"\x12" + _varint(len(feature) + size) + feature
    return b"\x0a" + _varint(len(entry) + size) + entry


def _features_bytes(lists: dict[str, tuple[str, Path]]) -> int:
    return sum(len(_entry_head(key, kind, n)) + n
               for key, (kind, path) in lists.items() for n in [path.stat().st_size])


def _record_bytes(lists: dict[str, tuple[str, Path]]) -> int:
    n = _features_bytes(lists)
    return 1 + len(_varint(n)) + n


def _record_pieces(lists: dict[str, tuple[str, Path]]) -> Iterator[bytes]:
    yield b"\x0a" + _varint(_features_bytes(lists))
    for key, (kind, path) in sorted(lists.items()):
        yield _entry_head(key, kind, path.stat().st_size)
        with open(path, "rb") as f:
            yield from iter(lambda: f.read(_PIECE), b"")


def _write_record(shard: Path, lists: dict[str, tuple[str, Path]]) -> None:
    """One TFRecord file with one record: length, its checksum, data, its checksum."""
    head = struct.pack("<Q", _record_bytes(lists))
    crc = 0
    with open(shard, "wb") as f:
        f.write(head + _masked(crc32c(head)))
        for piece in _record_pieces(lists):
            f.write(piece)
            crc = crc32c(piece, crc)
        f.write(_masked(crc))


def _masked(crc: int) -> bytes:
    return struct.pack("<I", ((crc >> 15 | crc << 17) + 0xA282EAD8) & 0xFFFFFFFF)


# ------------------------------------------------------------------ CRC-32C
#
# TFRecord's checksum. tensorflow computes it only for a record held in
# memory whole. A checksum's state is linear in the data, so a block is cut
# into lanes, NumPy runs them side by side 8 bytes at a time, and the
# lanes' states are then joined pairwise.

_LANE = 1024


@lru_cache(maxsize=1)
def _crc_tables() -> tuple[np.ndarray, list[np.ndarray]]:
    """``(byte table, four 16-bit tables that take 8 bytes at a time)``."""
    byte = np.arange(256, dtype=np.uint32)
    for _ in range(8):
        byte = np.where(byte & 1, (byte >> 1) ^ 0x82F63B78, byte >> 1).astype(np.uint32)
    after = [byte]  # after[k]: a byte followed by k zero bytes
    for _ in range(7):
        after.append((after[-1] >> 8) ^ byte[after[-1] & 0xFF])
    pair = np.arange(65536)
    return byte, [after[k][pair & 0xFF] ^ after[k - 1][pair >> 8] for k in (7, 5, 3, 1)]


@lru_cache(maxsize=32)
def _skip(nbytes: int) -> np.ndarray:
    """What ``nbytes`` (a power of two) zero bytes do to each bit of a state."""
    if nbytes == 1:
        bits = (np.uint32(1) << np.arange(32, dtype=np.uint32)).astype(np.uint32)
        return (bits >> 8) ^ _crc_tables()[0][bits & 0xFF]
    half = _skip(nbytes // 2)
    return _apply(half, half)


def _apply(bits: np.ndarray, states: np.ndarray) -> np.ndarray:
    out = np.zeros_like(states)
    for i in range(32):
        out ^= np.where(states >> np.uint32(i) & np.uint32(1), bits[i], np.uint32(0))
    return out


def crc32c(data: bytes, crc: int = 0) -> int:
    """CRC-32C (Castagnoli) of ``data``, continuing from ``crc``."""
    byte, tables = _crc_tables()
    state = crc ^ 0xFFFFFFFF
    view = memoryview(data)
    while len(view) >= _LANE:
        lanes = 1 << (len(view) // _LANE).bit_length() - 1
        block = np.frombuffer(view[:lanes * _LANE], dtype="<u8").reshape(lanes, -1).T
        states = np.zeros(lanes, dtype=np.uint64)
        states[0] = state
        for words in block:
            parts = (words ^ states).view(np.uint16).reshape(lanes, 4)
            states = (tables[0][parts[:, 0]] ^ tables[1][parts[:, 1]]
                      ^ tables[2][parts[:, 2]] ^ tables[3][parts[:, 3]]).astype(np.uint64)
        joined, width = states.astype(np.uint32), _LANE
        while len(joined) > 1:
            joined = _apply(_skip(width), joined[::2]) ^ joined[1::2]
            width *= 2
        state = int(joined[0])
        view = view[lanes * _LANE:]
    for b in view:
        state = state >> 8 ^ int(byte[(state ^ b) & 0xFF])
    return state ^ 0xFFFFFFFF


# ------------------------------------------------------------------ public

def export_rlds(
    bags: Sequence[tuple["BagFrame", list[str]]],
    folder: Path,
    *,
    sync: bool = False,
    sync_method: str = "nearest",
    downsample_hz: float | None = None,
    sync_tolerance_ms: float | None = None,
    sync_anchor: str | None = None,
    sync_boundary: str = "null",
    task: str | None = None,
    action_topics: Sequence[str] = (),
    allow_any_action: bool = False,
    split: str = "train",
    metadata: Mapping[str, Any] = {},
    on_bag: Callable[[int, int, str], None] | None = None,
    on_anchor: Callable[[str, str], None] | None = None,
    unfinished: dict[str, list[tuple[RldsWriter, Callable[[], None]]]] | None = None,
) -> list[int]:
    """Write ``bags`` as RLDS, one episode per bag. Returns the places in
    ``bags`` of those with no messages to export, which have no episode.

    Args:
        bags: ``(bag, topics)`` pairs. The bags may have different columns:
            a column one of them lacks is a missing value in its steps.
        folder: An existing, empty folder. It becomes the dataset when the
            topics are synced or there is only one; otherwise each topic,
            having its own times, becomes a dataset in a folder named after it.
        allow_any_action: Don't raise when no step has a value of the action.
        split: The dataset's one split, named after the train/val/test
            folder it goes in.
        metadata: The ``description``, ``license`` and ``citation`` that
            ``dataset_info.json`` gives, where they aren't empty.
        on_bag: Called before each bag is written: its number, how many
            there are, and its name.
        on_anchor: Called with the topic that a bag's others are synced to,
            and the bag's name.
        unfinished: For one split of several: gets each dataset, which stays
            unfinished until :func:`~resurrector.core.splits.finish_splits` has
            all splits' of it.

    Raises:
        EpisodeTooLargeError: A bag's rows don't fit in one record.
        EmptyExportError: No bag has a message on its topics.
        NotAnActionError: No step of a synced dataset has a value of an action.
        ExportError: Some columns hold values no one type can store. Raised
            once that dataset is written without them.
    """
    from resurrector.core.exceptions import EmptyExportError
    from resurrector.core.export import ExportError, episode_names, no_action_value, no_rows, synced_chunks, topic_chunks
    from resurrector.core.rows_taken import Rows
    from resurrector.core.sync import views_of

    topics = list(dict.fromkeys(t for _, chosen in bags for t in chosen))
    this = "" if unfinished is None else split
    split = re.sub(r"\W", "_", split)
    empty = set(range(len(bags)))
    called = episode_names(bags)

    def write(
        where: Path, tables: Iterable[tuple[int, Iterable[pl.DataFrame]]], action_of, of: str = "", actions: Sequence[str] = (),
    ) -> bool:
        where.mkdir(exist_ok=True)
        writer = RldsWriter(where, split, task=task, action_of=action_of, called="" if where == folder else where.name)
        names = []
        acted: set[str] = set()
        without: list[tuple[str, str, int]] = []  # (bag, action topic, its messages) of those no step has a value of
        tables = list(tables)  # each bag's chunks are read when its turn comes
        for i, (at, chunks) in enumerate(tables, 1):
            bag = called[at]
            if on_bag:
                on_bag(i, len(tables), bag if where == folder else f"{bag}, {where.name}")
            with naming(split=this, bag=bag if len(bags) > 1 else ""):
                wrote = writer.episode(bag, chunks)
            if wrote:
                names.append(bag)
                empty.discard(at)
                acted |= writer.acted
                without += [(bag, t, n) for t in actions if t in bags[at][1] and t not in writer.acted
                            and (n := bags[at][0][t].message_count)]
            elif len(bags) > 1:
                anchor = no_rows(*bags[at], sync_anchor).anchor if sync else None
                logger.warning("%s has no messages to export%s, so it has no episode.",
                               bag, f" on the anchor {anchor}" if anchor else of)
        if not names:
            shutil.rmtree(where)
            return False
        if actions and not acted and not allow_any_action:
            writer.no_action = no_action_value(bags, actions, "step")

        def finish() -> None:
            for bag, topic, n in () if writer.no_action else without:
                with naming(split=this, bag=bag if len(bags) > 1 else ""):
                    logger.warning(
                        "No step has a value of the action topic %s, though it has %s: none is close enough to a step (%s), "
                        "or those that are have no data.", topic, "a message" if n == 1 else f"{n:,} messages",
                        Rows("rlds", method=sync_method, tolerance_ms=sync_tolerance_ms).reach)
            with naming(split=this):
                writer.finish(f"Recorded in {some(names)}. Exported with RosBag Resurrector.", metadata)
            if writer.failures:
                raise ExportError(writer.failures, where, "rlds")

        if unfinished is None:
            finish()
        else:
            unfinished.setdefault("" if where == folder else where.name, []).append((writer, finish))
        return True

    if len(topics) == 1:
        write(folder, ((i, topic_chunks(bf[topics[0]], downsample_hz)) for i, (bf, _) in enumerate(bags)),
              lambda column: topics[0] if topics[0] in action_topics else "")
    elif sync:
        columns = safe_names(topics)

        def table(at: int, bf, chosen: list[str]) -> Iterable[pl.DataFrame]:
            if len(chosen) > 1:
                chunks = synced_chunks(
                    bf, chosen, sync_method, downsample_hz, sync_tolerance_ms,
                    sync_anchor if sync_anchor in chosen else None, sync_boundary,
                    on_anchor and (lambda anchor: on_anchor(anchor, called[at])))
                # Sync names the topics of one bag. A clash elsewhere in the
                # dataset can give an action a different prefix here.
                local = safe_names(chosen, quiet=True)
                if all(local[t] == columns[t] for t in chosen):
                    return chunks

                def shared_name(column: str) -> str:
                    topic = topic_of_column(column, local)
                    return column if topic is None else columns[topic] + column[len(local[topic]):]

                return (chunk.rename(shared_name) for chunk in chunks)
            # Named as the other bags' synced tables name them.
            return (
                chunk.rename({c: f"{columns[chosen[0]]}__{c}" for c in chunk.columns if c != "timestamp_ns"})
                for chunk in topic_chunks(bf[chosen[0]], downsample_hz)
            )

        def action_of(column: str) -> str:
            topic = topic_of_column(column, columns)
            return topic if topic in action_topics else ""

        write(folder, ((i, table(i, bf, chosen)) for i, (bf, chosen) in enumerate(bags)), action_of,
              actions=[t for t in action_topics if t in topics])
    else:
        for topic, folder_name in safe_names(topics, files=True).items():
            tables = ((i, topic_chunks(views_of(bf, chosen)[topic], downsample_hz))
                      for i, (bf, chosen) in enumerate(bags) if topic in chosen)
            if not write(folder / folder_name, tables, lambda column: topic if topic in action_topics else "", f" on {topic}"):
                logger.warning("Topic '%s' has no messages in the exported range; no dataset written for it", topic)
    if len(empty) == len(bags):
        errors = [no_rows(*bag, sync_anchor if sync else None) for bag in bags]
        anchor = next((e.anchor for e in errors if e.anchor), None)
        raise errors[0] if len(bags) == 1 else EmptyExportError(topics, f"any of the {len(bags)} bags", anchor)
    return sorted(empty)
