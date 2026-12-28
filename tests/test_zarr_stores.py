"""An export over a Zarr store that someone opened: added arrays to it, gave
it consolidated metadata. Read back with Zarr itself.

The files of the old and the new store were put together one by one, and
what describes a store as a whole then told of arrays that are gone, or of
none at all.
"""

import json
import struct
from pathlib import Path

import numpy as np
import pytest

from resurrector.core import output_folder
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import EarlierExportError
from resurrector.demo.sample_bag import BagConfig, generate_bag
from tests.test_ros1 import write_ros1_mcap

zarr = pytest.importorskip("zarr")
V3 = not hasattr(zarr, "DirectoryStore")

IMU, JOINTS = "/imu/data", "/joint_states"


@pytest.fixture(scope="module")
def bags(tmp_path_factory):
    folder = tmp_path_factory.mktemp("bags")
    return [BagFrame(generate_bag(folder / f"run{i}.mcap", BagConfig(duration_sec=0.5 * i))) for i in (1, 2)]


@pytest.fixture(params=[2, 3] if V3 else [2])
def zarr_format(request, monkeypatch):
    """What the first export writes. Format 2 is what Zarr 2 made."""
    real, first = output_folder.zarr_format_for, []
    monkeypatch.setattr(output_folder, "zarr_format_for",
                        lambda *args: real(*args) if first else (first.append(1), request.param)[1])
    return request.param


def _export(bag, out: Path, topic=IMU, **kw) -> Path:
    bag.export(topics=[topic], format="zarr", output=out, **kw)
    return out / "imu_data.zarr"


def _label(store: Path, n: int) -> None:
    zarr.open_group(str(store), mode="a")["label"] = np.arange(n)


def _arrays(store: Path, consolidated: bool = False) -> dict[str, int]:
    group = zarr.open_consolidated(str(store)) if consolidated else zarr.open_group(str(store), mode="r")
    return {name: len(array[:]) for name, array in group.arrays()}


@pytest.mark.filterwarnings("ignore:Consolidated metadata")
def test_a_consolidated_store_is_consolidated_again(bags, tmp_path, zarr_format):
    """Zarr reads that copy first: 5 rows of the 10 were there, or an error."""
    bag = bags[0]
    store = _export(bag, tmp_path, downsample_hz=10)
    zarr.consolidate_metadata(str(store))
    before = _arrays(store, consolidated=True)
    _export(bag, tmp_path)  # and it needs no --overwrite
    after = _arrays(store, consolidated=True)
    assert after == _arrays(store) == dict.fromkeys(before, bag[IMU].message_count)
    assert after["timestamp_ns"] > before["timestamp_ns"]
    _label(store, after["timestamp_ns"])
    zarr.consolidate_metadata(str(store))
    _export(bag, tmp_path)
    assert _arrays(store, consolidated=True) == {**after, "label": after["timestamp_ns"]}


@pytest.mark.filterwarnings("ignore:Consolidated metadata")
def test_one_that_cannot_be_consolidated_again_says_so(bags, tmp_path, zarr_format, monkeypatch, caplog):
    """Without that copy Zarr reads each array's own metadata, never the old one's."""
    store = _export(bags[0], tmp_path, downsample_hz=10)
    zarr.consolidate_metadata(str(store))

    def fail(*args, **kw):
        raise OSError("no")

    monkeypatch.setattr(zarr, "consolidate_metadata", fail)
    _export(bags[0], tmp_path)
    assert f"{store} was consolidated and isn't any more (no)" in caplog.text and "Kept" not in caplog.text
    assert not (store / ".zmetadata").exists() and _arrays(store)["timestamp_ns"] == bags[0][IMU].message_count


def test_a_store_with_only_your_array_left_opens(bags, tmp_path, zarr_format, caplog):
    """--overwrite by another recording: the store has no new version, and
    stays for what you put in it. It had lost the file that makes it a store."""
    store = _export(bags[0], tmp_path)
    _label(store, 3)
    _export(bags[1], tmp_path, JOINTS, overwrite=True)
    assert _arrays(store) == {"label": 3}
    assert "Removed from" in caplog.text and "the exported arrays in imu_data.zarr" in caplog.text
    assert f"Kept in {tmp_path}: imu_data.zarr/label" in caplog.text
    assert list(output_folder.read_listing(tmp_path)["tables"]) == ["joint_states.zarr"]


def test_a_store_whose_attributes_you_set_stays_for_them(bags, tmp_path, zarr_format):
    store = _export(bags[0], tmp_path)
    zarr.open_group(str(store), mode="a").attrs["robot"] = "arm 2"
    _export(bags[1], tmp_path, JOINTS, overwrite=True)
    assert zarr.open_group(str(store), mode="r").attrs["robot"] == "arm 2" and _arrays(store) == {}


def test_your_array_can_be_read_in_the_new_store(bags, tmp_path, zarr_format):
    """An array of format 2 isn't seen in a store of format 3."""
    store = _export(bags[0], tmp_path)
    rows = bags[0][IMU].message_count
    _label(store, rows)
    _export(bags[0], tmp_path)
    assert _arrays(store)["label"] == rows == _arrays(store)["timestamp_ns"]
    assert (store / ".zgroup").exists() == (zarr_format == 2)


def test_your_array_in_a_store_without_a_record(bags, tmp_path, zarr_format, caplog):
    """0.9.0 left no record, and a folder copied without its hidden files has
    none. `--overwrite` deleted what you had added, and didn't say so."""
    store = _export(bags[0], tmp_path)
    _label(store, 3)
    (tmp_path / output_folder.LISTING).unlink()
    with pytest.raises(EarlierExportError, match="No record says an export wrote them"):
        _export(bags[0], tmp_path)
    _export(bags[0], tmp_path, overwrite=True)
    assert _arrays(store)["label"] == 3 and "rows" not in caplog.text
    assert f"Kept in {tmp_path}: imu_data.zarr/label. No record says whether an export wrote that" in caplog.text
    (tmp_path / output_folder.LISTING).unlink()
    _export(bags[1], tmp_path, overwrite=True)
    rows = [bag[IMU].message_count for bag in bags]
    assert _arrays(store) == {**dict.fromkeys(_arrays(store), rows[1]), "label": 3}
    assert f"The rows of imu_data.zarr are other ones now ({rows[1]} instead of {rows[0]})" in caplog.text


@pytest.mark.skipif(not V3, reason="Zarr 2 writes format 2 only")
def test_without_one_of_yours_it_gets_the_newer_format(bags, tmp_path, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(output_folder, "zarr_format_for", lambda *args: 2)
        store = _export(bags[0], tmp_path)
    assert (store / ".zgroup").exists()
    _export(bags[0], tmp_path)
    assert (store / "zarr.json").exists() and not (store / ".zgroup").exists()


@pytest.mark.skipif(V3, reason="Zarr 3 reads both")
def test_a_newer_store_with_your_array_in_it(bags, tmp_path):
    """Made on another computer. This one's Zarr can't read or write it."""
    store = _export(bags[0], tmp_path)
    (store / ".zgroup").unlink()
    (store / "zarr.json").write_text(json.dumps({"zarr_format": 3, "node_type": "group", "attributes": {}}))
    (store / "label").mkdir()
    (store / "label" / "zarr.json").write_text("{}")
    before = sorted(store.rglob("*"))
    with pytest.raises(ValueError, match="in Zarr format 3, and Zarr 2.*Choose another output folder"):
        _export(bags[0], tmp_path, overwrite=True)
    assert sorted(store.rglob("*")) == before


def test_labels_for_the_rows_of_other_topics(bags, tmp_path):
    """Which topic's times a synced table has can change with its topics."""
    def export(*topics):
        bags[0].export(topics=list(topics), format="zarr", output=tmp_path, sync=True)

    export(IMU, JOINTS)
    [store] = tmp_path.glob("*.zarr")
    _label(store, 3)
    export(JOINTS, IMU)
    with pytest.raises(EarlierExportError, match=r"/label, which no export wrote.*\(other export settings\)"):
        export(IMU, JOINTS, "/lidar/scan")
    assert _arrays(store)["label"] == 3


def test_labels_for_the_rows_of_another_recording(bags, tmp_path, caplog):
    store = _export(bags[0], tmp_path)
    _label(store, bags[0][IMU].message_count)
    with pytest.raises(EarlierExportError, match="holds an export of run1.mcap"):
        _export(bags[1], tmp_path)
    with pytest.raises(EarlierExportError, match="label, which no export wrote, and the rows of imu_data.zarr would be"):
        _export(bags[0], tmp_path, downsample_hz=10)
    _export(bags[1], tmp_path, overwrite=True)
    assert "The rows of imu_data.zarr are other ones now (it held an export of run1.mcap)" in caplog.text
    assert _arrays(store)["label"] == bags[0][IMU].message_count < _arrays(store)["timestamp_ns"]


@pytest.fixture(scope="module")
def ros1_bag(tmp_path_factory):
    """A message whose fields differ only in case, as ROS 1 allows."""
    path = tmp_path_factory.mktemp("ros1") / "calib.mcap"
    points = "float32 T\nfloat64 t\nstring S\nstring s\nfloat64 u\n"
    rows = [struct.pack("<fdIcIcd", i, 100 + i, 1, b"a", 1, b"b", i) for i in range(8)]
    write_ros1_mcap(path, {"/calib": ("my_msgs/Calib", points, rows),
                           "/other": ("my_msgs/Calib", points, rows[:4])})
    return BagFrame(path)


@pytest.mark.parametrize("sync", [False, True])
def test_fields_that_differ_only_in_case(ros1_bag, tmp_path, zarr_format, caplog, sync):
    """Would catch: T and t sharing one folder on macOS and Windows, and T
    reading back as t, or not at all, with no word about it."""
    ros1_bag.export(["/calib", "/other"], format="zarr", output=tmp_path, sync=sync)
    root = zarr.open_group(str(tmp_path / ("synced.zarr" if sync else "calib.zarr")), mode="r")
    pre = "calib__" if sync else ""
    assert list(root[f"{pre}T"][:]) == [*range(8)] and list(root[f"{pre}t_2"][:]) == [*range(100, 108)]
    assert set(root[f"{pre}S"][:]) == {"a"} and set(root[f"{pre}s_2"][:]) == {"b"}
    assert root[f"{pre}t_2"].attrs["column"] == f"{pre}t" and "column" not in root[f"{pre}T"].attrs
    names = [n.casefold() for n, _ in root.arrays()]
    assert len(names) == len(set(names)) == (11 if sync else 6)
    assert f"{pre}t is in the array {pre}t_2" in caplog.text


def test_a_column_that_fails_beside_one_of_the_same_letters(tmp_path, zarr_format, monkeypatch):
    """Would catch: the array that was written being removed for the one that wasn't."""
    from resurrector.core import export

    def columns(chunks, append, *_):
        append("T", np.array([1.0, 2.0]), False)
        append("t", np.array([3.0]), False)
        return 2, [export.ExportColumnFailure("t", "ValueError", "no")]
    monkeypatch.setattr(export, "_write_numpy_columns", columns)
    with pytest.raises(export.ExportError):
        export._stream_zarr([], tmp_path, "x")
    assert _arrays(tmp_path / "x.zarr") == {"T": 2}
