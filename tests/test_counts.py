"""Settings that count rows, points, frames or messages: chunk_size, max_points, every_n, top_k, limit ...

``chunk_size=float("nan")`` held a whole topic in memory, as no length is NaN or more, and 0 and -1 gave chunks of
one row. Every place takes a whole number, or says that it doesn't."""

from __future__ import annotations

import contextlib
import math
import tempfile
from collections.abc import Iterator

import numpy as np
import pytest

from resurrector import BagFrame
from resurrector.core.concatenated import ConcatenatedBagFrame
from resurrector.core.cross_bag import align_bags_by_offset, difference_of_bags, series_of_bags
from resurrector.core.downsample import downsample_dataframe, lttb
from resurrector.core.export import Exporter
from resurrector.core.scene import decode_pointcloud2_xyz, parse_pointcloud2_meta
from resurrector.core.streaming import series_of_view, stream_bucketed_minmax
from resurrector.core.sync import iter_synchronize
from resurrector.core.units import whole_number
from resurrector.core.vision import FrameSearchEngine
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.demo.scene_bag import encode_pointcloud2
from resurrector.ingest.density import compute_density
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path

IMU = "/imu/data"


def _views(bf):
    return {t: bf[t] for t in (IMU, "/joint_states")}


def _index(call, *bags):
    with contextlib.closing(BagIndex(":memory:")) as index:
        for bag in bags:
            index.upsert_bag(scan_path(bag)[0], parse_bag(bag).get_metadata())
        return call(index)


class _Embedder:
    """In place of CLIP, which the package only loads when a search needs it."""

    def embed_images_batch(self, images, batch_size=32):
        assert len(images) <= batch_size
        return np.ones((len(images), 512), np.float32)

    def embed_text(self, text):
        return np.ones(512, np.float32)


def _frames(bf, call):
    return _index(lambda i: call(FrameSearchEngine(i, _Embedder())), bf.path)


def _cloud(max_points):
    raw = encode_pointcloud2(np.ones((9, 3), np.float32), "map", 0, 0)
    return decode_pointcloud2_xyz(raw, parse_pointcloud2_meta(raw), max_points)


# The setting, its lowest value, whether None is a value of its own, and a call with it.
SITES = {
    "TopicView.iter_chunks": ("chunk_size", 1, False, lambda bf, x: next(bf[IMU].iter_chunks(x))),
    "materialize_ipc_cache": ("chunk_size", 1, False, lambda bf, x: bf[IMU].materialize_ipc_cache(x).close()),
    "ConcatenatedTopicView.iter_chunks": (
        "chunk_size", 1, False, lambda bf, x: next(ConcatenatedBagFrame([bf.path, bf.path])[IMU].iter_chunks(x))),
    "eager sync": ("chunk_size", 1, False, lambda bf, x: iter_synchronize(_views(bf), engine="eager", chunk_size=x)),
    "streaming sync": (
        "chunk_size", 1, False, lambda bf, x: iter_synchronize(_views(bf), engine="streaming", chunk_size=x)),
    "sync buffer": ("max_buffer_messages", 1, False, lambda bf, x: iter_synchronize(
        _views(bf), engine="streaming", out_of_order="reorder", max_buffer_messages=x)),
    "align_bags_by_offset": (
        "max_points_per_bag", 1, False, lambda bf, x: align_bags_by_offset([bf.path], IMU, max_points_per_bag=x)),
    "series_of_bags": ("max_points_per_bag", 1, False, lambda bf, x: series_of_bags([bf.path], IMU, max_points_per_bag=x)),
    "difference_of_bags": ("max_points", 1, False, lambda bf, x: difference_of_bags(
        bf.path, bf.path, IMU, "orientation.w", max_points=x)),
    "series_of_view": ("max_points", 1, False, lambda bf, x: series_of_view(
        bf[IMU], max_points=x, bag_start_ns=0, bag_end_ns=1)),
    "lttb": ("max_points", 3, False, lambda bf, x: lttb(range(9), range(9), x)),
    "downsample_dataframe": ("max_points", 1, False, lambda bf, x: downsample_dataframe(bf[IMU].to_polars(), x)),
    "stream_bucketed_minmax": (
        "num_buckets", 1, False, lambda bf, x: stream_bucketed_minmax(bf[IMU].iter_chunks(), num_buckets=x)),
    "compute_density": ("bins", 1, False, lambda bf, x: compute_density(bf.path, bins=x)),
    "export_frames": ("every_n", 1, False, lambda bf, x: Exporter().export_frames(
        bf["/camera/rgb"], tempfile.mkdtemp(), every_n=x)),
    "export_frames, most": ("max_frames", 1, True, lambda bf, x: Exporter().export_frames(
        bf["/camera/rgb"], tempfile.mkdtemp(), max_frames=x)),
    "FrameSearchEngine.index_bag": (
        "batch_size", 1, False, lambda bf, x: _frames(bf, lambda e: e.index_bag(1, bf.path, batch_size=x))),
    "FrameSearchEngine.search": ("top_k", 1, False, lambda bf, x: _frames(bf, lambda e: e.search("red", top_k=x))),
    "FrameSearchEngine.search_temporal": (
        "top_k", 1, False, lambda bf, x: _frames(bf, lambda e: e.search_temporal("red", top_k=x))),
    "decode_pointcloud2_xyz": ("max_points", 1, True, lambda bf, x: _cloud(x)),
    "BagIndex.list_bags": ("limit", 0, True, lambda bf, x: _index(lambda i: i.list_bags(limit=x))),
    "BagIndex.list_bags, from": ("offset", 0, False, lambda bf, x: _index(lambda i: i.list_bags(offset=x))),
    "BagIndex.search": ("limit", 0, True, lambda bf, x: _index(lambda i: i.search("a", limit=x))),
}


@pytest.fixture(scope="module")
def bf(tmp_path_factory):
    return BagFrame(generate_bag(tmp_path_factory.mktemp("counts") / "a.mcap", BagConfig(duration_sec=0.5)))


@pytest.fixture(autouse=True)
def temp_files(tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    return tmp_path


@pytest.mark.parametrize("site", SITES)
def test_what_is_no_count_is_refused(bf, temp_files, site):
    name, least, none_is_one, call = SITES[site]
    for value in (least - 1, -1, 3.5, math.nan, math.inf, "5", True, *([] if none_is_one else [None])):
        with pytest.raises(ValueError) as e:
            call(bf, value)
        assert str(e.value) == f"{name} must be a whole number, {least} or more, got {value!r}"
    assert not list(temp_files.glob("*.arrow"))


@pytest.mark.parametrize("site", SITES)
def test_the_lowest_count_is_taken(bf, site):
    """downsample_dataframe asked for 1 or more, then for 3 or more (#63)."""
    _, least, _, call = SITES[site]
    result = call(bf, least)
    if isinstance(result, Iterator):
        assert sum(c.height for c in result)


def test_one_is_one_and_a_limit_of_zero_is_none(bf):
    assert [c.height for c in bf[IMU].iter_chunks(1)] == [1] * 100
    assert len(_cloud(1)) == 1 and len(_cloud(None)) == 9
    for n in (0, 1):
        assert len(_index(lambda i: i.list_bags(limit=n), bf.path)) == n
        assert len(_index(lambda i: i.search("topic:" + IMU, limit=n), bf.path)) == n


@pytest.mark.parametrize("value", [5, 5.0, np.int64(5), np.float32(5)])
def test_any_kind_of_whole_number_is_one(bf, value):
    # Control: 1e5 is how some people write 100,000.
    assert whole_number("n", value) == 5 and type(whole_number("n", value)) is int
    assert [c.height for c in bf[IMU].iter_chunks(value)] == [5] * 20
    assert downsample_dataframe(bf[IMU].to_polars(), value).height == 5
    assert whole_number("n", 2**70) == 2**70


def test_no_limit_is_still_none():
    assert _index(lambda i: i.list_bags(limit=None)) == [] == _index(lambda i: i.search("a", limit=None))
