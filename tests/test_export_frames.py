"""Tests for image/video frame export."""

import tempfile
from pathlib import Path

import numpy as np
import pytest
from mcap_ros2.writer import Writer

from resurrector.core.bag_frame import BagFrame
from resurrector.core.export import Exporter
from tests.fixtures.generate_test_bags import generate_bag, BagConfig
from tests.fixtures.ros2_definitions import DEFINITIONS

# Frame export requires Pillow
PIL = pytest.importorskip("PIL.Image")


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def bag_with_images(tmp_dir):
    return generate_bag(
        tmp_dir / "images.mcap",
        BagConfig(duration_sec=2.0, camera_hz=10.0, include_compressed=True, compressed_hz=5.0),
    )


@pytest.mark.parametrize("fmt", ["png", "jpeg"])
@pytest.mark.parametrize("encoding, dtype", [("rgb16", "<u2"), ("16UC1", "<u2"), ("32FC1", "<f4"), ("16SC1", "<i2"), ("rgb8", "u1")])
def test_frames_of_one_camera_share_one_scale(tmp_dir, encoding, dtype, fmt):
    """Would catch: a 16-bit colour frame of 4000 written brighter than one of 60000, and
    depth of 1, 2 and 3 m all written white, because each frame had a scale of its own."""
    values = {"u1": [10, 40, 200, 40, 10], "<f4": [1, 4, 30, 4, 1]}.get(dtype, [1000, 4000, 30000, 4000, 1000])
    channels = 3 if encoding.startswith("rgb") else 1
    with open(tmp_dir / "c.mcap", "wb") as f:
        w = Writer(f)
        schema = w.register_msgdef("sensor_msgs/msg/Image", DEFINITIONS["sensor_msgs/msg/Image"])
        for i, value in enumerate(values):
            pixels = np.full((8, 8, channels), value, dtype)
            w.write_message("/c", schema, {
                "header": {"stamp": {"sec": i, "nanosec": 0}, "frame_id": "c"}, "height": 8, "width": 8, "encoding": encoding,
                "is_bigendian": 0, "step": 8 * channels * pixels.itemsize, "data": pixels.tobytes()}, i * 10**8, i * 10**8)
        w.finish()
    out = Exporter().export_frames(BagFrame(tmp_dir / "c.mcap")["/c"], tmp_dir / "out", format=fmt)
    got = [int(np.asarray(PIL.open(p)).ravel()[0]) for p in sorted(out.glob("frame_*"))]
    assert got[0] == got[4] < got[1] == got[3] < got[2], got


class TestExportFrames:
    def test_export_frame_sequence_png(self, tmp_dir, bag_with_images):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame(bag_with_images)
        view = bf["/camera/rgb"]
        exporter = Exporter()
        result = exporter.export_frames(view, tmp_dir / "frames_png", format="png")
        assert result.exists()
        png_files = list(result.glob("*.png"))
        assert len(png_files) > 0

    def test_export_frame_sequence_jpeg(self, tmp_dir, bag_with_images):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame(bag_with_images)
        view = bf["/camera/compressed"]
        exporter = Exporter()
        result = exporter.export_frames(view, tmp_dir / "frames_jpg", format="jpeg")
        assert result.exists()
        jpg_files = list(result.glob("*.jpg"))
        assert len(jpg_files) > 0

    def test_export_every_n(self, tmp_dir, bag_with_images):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame(bag_with_images)
        view = bf["/camera/rgb"]
        exporter = Exporter()
        # Export all frames
        all_result = exporter.export_frames(view, tmp_dir / "all", format="png")
        all_count = len(list(all_result.glob("*.png")))
        # Export every 3rd frame
        sub_result = exporter.export_frames(view, tmp_dir / "sub", format="png", every_n=3)
        sub_count = len(list(sub_result.glob("*.png")))
        assert sub_count < all_count
        assert sub_count > 0

    def test_export_max_frames(self, tmp_dir, bag_with_images):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame(bag_with_images)
        view = bf["/camera/rgb"]
        exporter = Exporter()
        result = exporter.export_frames(view, tmp_dir / "max5", format="png", max_frames=5)
        count = len(list(result.glob("*.png")))
        assert count == 5


class TestFramesAppearWhole:
    def test_failure_part_way_keeps_the_earlier_frames(self, tmp_dir, bag_with_images, monkeypatch):
        """Would catch: a folder of half the frames after Ctrl-C."""
        from resurrector.core import export

        view = BagFrame(bag_with_images)["/camera/rgb"]
        out = Exporter().export_frames(view, tmp_dir / "f", max_frames=2)
        before = {p.name: p.read_bytes() for p in out.iterdir()}
        real, calls = export.to_png, []

        def stop(*args):
            calls.append(1)
            if len(calls) == 3:
                raise KeyboardInterrupt
            return real(*args)

        monkeypatch.setattr(export, "to_png", stop)
        with pytest.raises(KeyboardInterrupt):
            Exporter().export_frames(view, tmp_dir / "f", max_frames=5)
        assert {p.name: p.read_bytes() for p in out.iterdir()} == before


class TestExportVideo:
    def test_export_video_mp4(self, tmp_dir, bag_with_images):
        cv2 = pytest.importorskip("cv2")
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.export import Exporter

        bf = BagFrame(bag_with_images)
        view = bf["/camera/rgb"]
        exporter = Exporter()
        video_path = tmp_dir / "output.mp4"
        result = exporter.export_video(view, video_path, fps=10.0)
        assert result.exists()
        assert result.stat().st_size > 0
