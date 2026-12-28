"""RLDS export: a dataset ``tfds.builder_from_directory`` opens, one episode
per bag with nested steps, every value as the bag has it.

``read_rlds`` (tests/fixtures/rlds.py) reads the files without tensorflow and
checks each checksum. ``test_tfds_opens_it`` uses the real
tensorflow_datasets, in CI's all-exports job.
"""

from __future__ import annotations

import math
import sys

import numpy as np
import polars as pl
import pytest

from resurrector.core import export as export_module, rlds_export
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import EmptyExportError, EpisodeTooLargeError
from resurrector.core.export import (
    FAILURE_TYPE_CHANGE, FAILURE_UNSTORABLE, ExportError, _module_installed,
)
from resurrector.core.rlds_export import RldsWriter, crc32c, export_rlds
from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.fixtures.rlds import _crc32c, fake_tensorflow, read_rlds, step_types

NAN = float("nan")


@pytest.fixture(params=["fake-tf", "real-tf"])
def tf(request, monkeypatch):
    if request.param == "real-tf":
        if not _module_installed("tensorflow"):
            pytest.skip("tensorflow not installed")
        return
    monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())


@pytest.fixture(scope="module")
def bags(tmp_path_factory):
    folder = tmp_path_factory.mktemp("rlds_bags")
    return [generate_bag(folder / f"run{i}.mcap", BagConfig(duration_sec=1.0 + i, camera_hz=5)) for i in (0, 1)]


def _write(chunks, folder, **kwargs):
    folder.mkdir(exist_ok=True)
    writer = RldsWriter(folder, **kwargs)
    writer.episode("run.mcap", chunks)
    writer.finish("test")
    return writer.failures


def _same(got, want):
    assert len(got) == len(want)
    for a, b in zip(got, want):
        assert a == b or (isinstance(b, float) and math.isnan(a) and math.isnan(b)), (got, want)


def test_every_type_comes_back_exactly(tf, tmp_path):
    """Would catch: float64 through a float32 list (0.1 came back as
    0.10000000149), and integers over 2**53 through a float."""
    ints = [2**63 - 1, -2**63, 2**53 + 1]
    chunk = pl.DataFrame({
        "timestamp_ns": [1_700_000_000_123_456_789 + i for i in range(3)],
        "f64": [0.1, 1e300, -1 / 3],
        "f32": pl.Series([0.5, 1.25, -2.0], dtype=pl.Float32),
        "i64": ints,
        "u64": pl.Series([2**64 - 1, 0, 5], dtype=pl.UInt64),
        "i8": pl.Series([-1, 0, 1], dtype=pl.Int8),
        "ok": [True, False, True],
        "text": ["a", "ä€", ""],
        "raw": [b"\x00\xff", b"", b"x"],
    })
    assert _write([chunk[:2], chunk[2:]], tmp_path / "d") == []
    [episode] = read_rlds(tmp_path / "d")
    steps = episode["steps"]
    assert steps["timestamp_ns"] == chunk["timestamp_ns"].to_list()
    for column in chunk.columns[1:]:
        assert steps[f"observation/{column}"] == chunk[column].to_list(), column
    types = step_types(tmp_path / "d")
    assert types["observation/f64"] == "float64" and types["observation/f32"] == "float32"
    assert types["observation/i64"] == types["timestamp_ns"] == "int64"
    assert types["observation/ok"] == "bool" and types["observation/text"] == "text"


def test_missing_values_and_late_fields(tf, tmp_path):
    """Would catch: a null written as the text "None", or a field that
    starts late missing from the steps before it, which tfds can't read."""
    chunks = [
        pl.DataFrame({"timestamp_ns": [0, 1], "f": [None, 1.5], "s": [None, "a"], "i": [None, 7], "n": [None, None]}),
        pl.DataFrame({"timestamp_ns": [2], "late": [9.0], "late_text": ["z"], "n": [3.0],
                      "late_int": [5], "late_bool": [True]}),
    ]
    assert _write(chunks, tmp_path / "d") == []
    [episode] = read_rlds(tmp_path / "d")
    steps = episode["steps"]
    _same(steps["observation/f"], [NAN, 1.5, NAN])
    assert steps["observation/s"] == ["", "a", ""]
    _same(steps["observation/i"], [NAN, 7.0, NAN])
    _same(steps["observation/n"], [NAN, NAN, 3.0])
    _same(steps["observation/late"], [NAN, NAN, 9.0])
    assert steps["observation/late_text"] == ["", "", "z"]
    # Integers and booleans have no "missing", so they become floats.
    _same(steps["observation/late_int"], [NAN, NAN, 5.0])
    _same(steps["observation/late_bool"], [NAN, NAN, 1.0])


def test_columns_no_type_holds_are_reported(tf, tmp_path):
    """Would catch: numbers written as text, or a column dropped without a word."""
    chunks = [
        pl.DataFrame({"timestamp_ns": [0], "mixed": ["a"], "wide": pl.Series([2**63], dtype=pl.UInt64), "ok": [1]}),
        pl.DataFrame({"timestamp_ns": [1], "mixed": [7], "wide": pl.Series([-1], dtype=pl.Int64), "ok": [2.5]}),
    ]
    failures = _write(chunks, tmp_path / "d")
    assert [(f.column, f.kind) for f in failures] == [
        ("mixed", FAILURE_TYPE_CHANGE), ("wide", FAILURE_UNSTORABLE),
    ]
    [episode] = read_rlds(tmp_path / "d")
    assert episode["steps"]["observation/ok"] == [1.0, 2.5]
    assert "observation/mixed" not in episode["steps"]


def test_export_is_one_dataset_with_an_episode_of_steps(tf, bags, tmp_path):
    """Would catch: the 0.9 layout, a bare .tfrecord of flat steps that
    ``builder_from_directory`` refuses."""
    bf = BagFrame(bags[0])
    topics = ["/imu/data", "/joint_states"]
    out = bf.export(topics=topics, format="rlds", output=tmp_path / "out", sync=True,
                    task="wave", action_topics=["/joint_states"])
    [episode] = read_rlds(out)
    table, steps = bf.sync(topics), episode["steps"]
    assert episode["bag"] == "run0.mcap"
    n = table.height
    assert steps["is_first"] == [True] + [False] * (n - 1)
    assert steps["is_last"] == steps["is_terminal"] == [False] * (n - 1) + [True]
    assert steps["language_instruction"] == ["wave"] * n
    assert steps["reward"] == [0.0] * n and steps["discount"] == [1.0] * n
    assert steps["timestamp_ns"] == table["timestamp_ns"].to_list()
    for column in table.columns[1:]:
        group = "action" if column.startswith("joint_states") else "observation"
        _same(steps[f"{group}/{column}"], table[column].to_list())


def test_chunks_dont_change_the_dataset(tf, bags, tmp_path, monkeypatch):
    topics = ["/imu/data"]
    whole = BagFrame(bags[0]).export(topics=topics, format="rlds", output=tmp_path / "a")
    monkeypatch.setattr(export_module, "CHUNK_SIZE", 17)
    cut = BagFrame(bags[0]).export(topics=topics, format="rlds", output=tmp_path / "b")
    names = sorted(p.name for p in whole.iterdir() if not p.name.startswith("."))
    assert names == ["dataset_info.json", "features.json", "rosbag-train.tfrecord-00000-of-00001"]
    for name in names:
        assert (whole / name).read_bytes() == (cut / name).read_bytes(), name


def test_topics_without_sync_are_datasets_of_their_own(tf, bags, tmp_path):
    """Topics have their own times, so one table can't hold both."""
    bf = BagFrame(bags[0])
    out = bf.export(topics=["/imu/data", "/joint_states"], format="rlds", output=tmp_path / "out")
    for name in ("imu_data", "joint_states"):
        [episode] = read_rlds(out / name)
        assert len(episode["steps"]["timestamp_ns"]) == bf["/" + name.replace("_", "/", name == "imu_data")].message_count


def test_time_split_and_slice_end_on_their_own_last_step(tf, bags, tmp_path):
    """Would catch: ``is_last`` keyed to the whole topic's message count."""
    out = BagFrame(bags[1]).time_slice(0.5, 1.5).export(
        topics=["/imu/data"], format="rlds", output=tmp_path / "out", split={"train": 0.5, "val": 0.5}, downsample_hz=50)
    for split in ("train", "val"):
        [episode] = read_rlds(out / split)
        last = episode["steps"]["is_last"]
        assert len(last) == 25 and last == [False] * 24 + [True]
        assert next((out / split).glob("*.tfrecord*")).name.startswith(f"rosbag-{split}.tfrecord-")


def test_several_bags_are_episodes_of_one_dataset(tf, bags, tmp_path):
    """A field only one bag has is a missing value in the other's steps."""
    wide = [(BagFrame(bags[0]), ["/imu/data"]), (BagFrame(bags[1]), ["/imu/data", "/joint_states"])]
    seen = []
    assert export_rlds(wide, tmp_path, sync=True, on_bag=lambda *a: seen.append(a)) == []
    first, second = read_rlds(tmp_path)
    assert [first["bag"], second["bag"]] == ["run0.mcap", "run1.mcap"]
    assert [len(e["steps"]["timestamp_ns"]) for e in (first, second)] == [bf["/imu/data"].message_count for bf, _ in wide]
    assert all(math.isnan(v) for v in first["steps"]["observation/joint_states__position.0"])
    assert not any(math.isnan(v) for v in second["steps"]["observation/joint_states__position.0"][10:])
    assert seen == [(1, 2, "run0.mcap"), (2, 2, "run1.mcap")]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("streaming", [False, True])
def test_an_action_keeps_its_name_when_another_episode_has_a_clash(tf, tmp_path, monkeypatch, reverse, streaming):
    from resurrector.core import sync
    from tests.fixtures.typed_bag import FLOAT, write_typed_bag

    monkeypatch.setattr(sync, "LARGE_TOPIC_THRESHOLD", 0 if streaming else 100)
    episodes = []
    for i, names in enumerate([["/cmd", "/obs"], ["/cmd", "/obs", "/CMD"]]):
        rows = [(k * 10**9, topic, {"data": 10.0 * (j + 1) + k}) for j, topic in enumerate(names) for k in range(3)]
        path = write_typed_bag(tmp_path / f"run{i}.mcap", dict.fromkeys(names, FLOAT), rows)
        episodes.append((BagFrame(path), names))
    if reverse:
        episodes.reverse()
    out = tmp_path / "out"
    export_rlds(episodes, out, sync=True, sync_anchor="/obs", action_topics=["/cmd"])
    for episode in read_rlds(out):
        steps = episode["steps"]
        assert steps["action/cmd_2__data"] == [10.0, 11.0, 12.0]
        assert "observation/cmd__data" not in steps
        if episode["bag"] == "run1.mcap":
            assert steps["observation/CMD__data"] == [30.0, 31.0, 32.0]


def test_an_episode_too_big_for_a_record_writes_nothing(tf, bags, tmp_path, monkeypatch):
    """Would catch: a record over 2 GB, which readers fail on."""
    monkeypatch.setattr(rlds_export, "MAX_RECORD_BYTES", 10_000)
    with pytest.raises(EpisodeTooLargeError, match=r"fewer topics.*--downsample.*--format parquet"):
        BagFrame(bags[0]).export(topics=["/imu/data"], format="rlds", output=tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_a_too_big_episode_stops_while_the_bag_is_read(tf, tmp_path, monkeypatch):
    """Would catch: reading a whole 100 GB bag to disk before saying it
    can't fit in one record."""
    monkeypatch.setattr(rlds_export, "MAX_RECORD_BYTES", 10_000)
    read = []

    def chunks():
        for i in range(100):
            read.append(i)
            yield pl.DataFrame({"timestamp_ns": range(i * 100, i * 100 + 100)})

    with pytest.raises(EpisodeTooLargeError):
        _write(chunks(), tmp_path / "d")
    assert len(read) < 20


def test_the_size_check_counts_the_encoded_values(tf, tmp_path, monkeypatch):
    """Would catch: a record over the limit because negative integers take
    10 bytes each, not the 1 byte counted while reading."""
    monkeypatch.setattr(rlds_export, "MAX_RECORD_BYTES", 9_000)
    chunks = [pl.DataFrame({"timestamp_ns": range(500), "v": [-1] * 500})]
    with pytest.raises(EpisodeTooLargeError):
        _write(chunks, tmp_path / "d")
    _write([c.with_columns(v=pl.lit(1)) for c in chunks], tmp_path / "e")


def test_no_messages_is_an_error(tf, bags, tmp_path):
    with pytest.raises(EmptyExportError):
        BagFrame(bags[0]).export(topics=["/tf"], format="rlds", output=tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_failed_columns_still_leave_the_dataset(tf, bags, tmp_path, monkeypatch):
    """The message names the final folder, not the hidden one it was written in."""
    def chunks(view, hz):
        yield pl.DataFrame({"timestamp_ns": [0], "x": ["a"], "y": [1.0]})
        yield pl.DataFrame({"timestamp_ns": [1], "x": [1], "y": [2.0]})

    monkeypatch.setattr(export_module, "topic_chunks", chunks)
    with pytest.raises(ExportError) as e:
        BagFrame(bags[0]).export(topics=["/imu/data"], format="rlds", output=tmp_path / "out")
    assert e.value.output == tmp_path / "out"
    assert "not in that dataset" in str(e.value)
    assert read_rlds(tmp_path / "out")[0]["steps"]["observation/y"] == [1.0, 2.0]


@pytest.mark.parametrize("size", [0, 1, 7, 1023, 1024, 1025, 5000, 70_001])
def test_crc32c(size):
    data = np.random.default_rng(size).bytes(size)
    assert crc32c(data) == _crc32c(data)
    assert crc32c(data[size // 3:], crc32c(data[:size // 3])) == _crc32c(data)


@pytest.mark.skipif(not _module_installed("tensorflow_datasets"), reason="tensorflow_datasets not installed")
def test_tfds_opens_it(bags, tmp_path):
    """The claim itself: ``tfds.builder_from_directory`` opens an export,
    with nested steps and the bag's own values."""
    import tensorflow_datasets as tfds

    topics = ["/imu/data", "/joint_states"]
    export_rlds([(BagFrame(b), topics) for b in bags], tmp_path, sync=True, task="wave", action_topics=["/joint_states"],
                metadata={"description": "Waving.", "citation": "@misc{wave}", "license": "MIT"})
    builder = tfds.builder_from_directory(str(tmp_path))
    assert builder.info.description.startswith("Waving.") and builder.info.citation == "@misc{wave}"
    assert builder.info.redistribution_info.license == "MIT"
    assert builder.info.splits["train"].num_examples == 2
    episodes = {e["episode_metadata"]["bag"].numpy().decode(): list(e["steps"].as_numpy_iterator())
                for e in builder.as_dataset(split="train")}
    for bag in bags:
        table, steps = BagFrame(bag).sync(topics), episodes[bag.name]
        assert len(steps) == table.height
        assert steps[0]["is_first"] and steps[-1]["is_last"] and not steps[0]["is_last"]
        assert steps[0]["language_instruction"] == b"wave"
        for i in (0, table.height // 2, table.height - 1):
            row = table.row(i, named=True)
            for group, prefix in (("observation", "imu_data"), ("action", "joint_states")):
                for column, got in steps[i][group].items():
                    assert column.startswith(prefix)
                    want = row[column]
                    assert (got.decode() if isinstance(got, bytes) else got) == want, column
                    assert not isinstance(want, float) or got.dtype == np.float64
