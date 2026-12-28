"""Image messages to pixels, for every encoding cameras commonly record.

Every frame is one known scene (left red, right blue, green stripe on top)
packed into the encoding under test, so a swapped channel, a sheared row or a
missing frame shows up as a wrong colour in a known place.
"""

from __future__ import annotations

import base64
import csv
import io
import os
import struct
from pathlib import Path

import numpy as np
import pytest
from mcap.writer import Writer
from PIL import Image

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import ResurrectorError, UnsupportedImageEncodingError
from resurrector.core.export import Exporter
from resurrector.ingest import images
from tests.fixtures.ros2_definitions import DEFINITIONS

T0 = 1_700_000_000_000_000_000
H, W = 48, 64
RED, GREEN, BLUE = (220, 20, 10), (15, 200, 25), (10, 30, 230)


def scene() -> np.ndarray:
    a = np.empty((H, W, 3), np.uint8)
    a[:, : W // 2], a[:, W // 2:], a[:8] = RED, BLUE, GREEN
    return a


def _cdr(*parts) -> bytes:
    """Strings, uint8 (``("b", v)``), uint32 and byte sequences as CDR."""
    out = bytearray(b"\x00\x01\x00\x00")

    def pad(n):
        while (len(out) - 4) % n:
            out.append(0)
    for p in parts:
        if isinstance(p, str):
            pad(4)
            out.extend(struct.pack("<I", len(p) + 1) + p.encode() + b"\0")
        elif isinstance(p, tuple):
            out.append(p[1])
        elif isinstance(p, int):
            pad(4)
            out.extend(struct.pack("<I", p))
        else:
            pad(4)
            out.extend(struct.pack("<I", len(p)) + p)
    return bytes(out)


def raw_msg(encoding: str, data: bytes, step: int, big: int = 0, h: int = H, w: int = W) -> bytes:
    return _cdr(1, 0, "cam", h, w, encoding, ("b", big), step, data)


def write_images(path: Path, topics: dict[str, list[bytes]], hz: float = 10.0,
                 kind: str = "sensor_msgs/msg/Image") -> Path:
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        sid = w.register_schema(kind, "ros2msg", DEFINITIONS[kind].encode())
        for topic, msgs in topics.items():
            cid = w.register_channel(topic, "cdr", sid)
            for i, m in enumerate(msgs):
                t = T0 + int(i * 1e9 / hz)
                w.add_message(cid, t, m, t)
        w.finish()
    return path


def one(tmp_path, encoding, data, step, **kw):
    bag = write_images(tmp_path / "one.mcap", {"/cam": [raw_msg(encoding, data, step, **kw)]})
    [(ts, frame)] = list(BagFrame(bag)["/cam"].iter_images())
    assert ts == T0
    return frame


def pack(encoding: str, pad: int = 0, big: bool = False) -> tuple[bytes, int]:
    rgb = scene()
    bgr, alpha = rgb[..., ::-1], np.full((H, W, 1), 255, np.uint8)
    a = {"rgb": rgb, "bgr": bgr, "rgba": np.dstack([rgb, alpha]), "bgra": np.dstack([bgr, alpha])}[
        encoding.rstrip("0123456789")]
    if encoding.endswith("16"):
        a = a.astype(">u2" if big else "<u2") * 257
    row = a.reshape(H, -1).view(np.uint8) if a.dtype == np.uint8 else np.frombuffer(a.tobytes(), np.uint8).reshape(H, -1)
    row = np.pad(row, ((0, 0), (0, pad)), constant_values=77)
    return row.tobytes(), row.shape[1]


class TestColour:
    @pytest.mark.parametrize("pad", [0, 16], ids=["packed", "padded"])
    @pytest.mark.parametrize("encoding", ["rgb8", "bgr8", "rgba8", "bgra8"])
    def test_eight_bit_colour_is_rgb(self, tmp_path, encoding, pad):
        """Would catch: bgr8 coming out with red and blue swapped, and rows with padding shearing."""
        frame = one(tmp_path, encoding, *pack(encoding, pad))
        assert frame.dtype == np.uint8 and np.array_equal(frame[..., :3], scene())
        assert frame.flags["C_CONTIGUOUS"] and all(s > 0 for s in frame.strides)  # torch and OpenCV need it

    @pytest.mark.parametrize("big", [False, True])
    @pytest.mark.parametrize("encoding", ["rgb16", "bgr16", "bgra16"])
    def test_sixteen_bit_colour(self, tmp_path, encoding, big):
        frame = one(tmp_path, encoding, *pack(encoding, big=big), big=int(big))
        assert frame.dtype == np.uint16 and np.array_equal(frame[..., :3], scene().astype(np.uint16) * 257)

    @pytest.mark.parametrize("encoding", ["rgb16", "bgr16", "rgba16", "bgra16", "bayer_rggb16"])
    @pytest.mark.parametrize("consumer", ["png", "jpeg", "video", "get_frame", "dashboard", "report", "search"])
    @pytest.mark.parametrize("bits", [12, 16])
    def test_sixteen_bit_colour_looks_as_recorded_everywhere(self, tmp_path, monkeypatch, encoding, consumer, bits):
        """Would catch: (200, 30, 60) shown as (255, 1, 45), its range
        stretched, and a 12-bit camera's PNG almost black."""
        from PIL import Image

        want = np.array([200, 30, 60])
        colour = np.tile(want.astype("<u2") * (257 if bits == 16 else 16), (H, W, 1))
        if encoding.startswith("bayer"):
            data = np.empty((H, W), "<u2")
            for i, channel in enumerate((0, 1, 1, 2)):
                data[i // 2::2, i % 2::2] = colour[i // 2::2, i % 2::2, channel]
        else:
            data = colour if encoding.startswith("rgb") else colour[..., ::-1]
            if "a" in encoding:
                data = np.dstack([data, np.full((H, W), 2 ** bits - 1, "<u2")])
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
        bag = write_images(tmp_path / "c.mcap", {"/cam": [raw_msg(encoding, data.tobytes(), data.nbytes // H)] * 5})
        view, ex = BagFrame(bag)["/cam"], Exporter()
        if consumer == "video":
            cv2 = pytest.importorskip("cv2")
            got = cv2.VideoCapture(str(ex.export_video(view, tmp_path / "v.mp4"))).read()[1][..., ::-1]
        else:
            if consumer in ("png", "jpeg"):
                file = next(ex.export_frames(view, tmp_path / "o", format=consumer).glob("frame_000000.*"))
            elif consumer == "get_frame":
                from resurrector.agent import tools

                file = tools.call("get_frame", {"bag": str(bag), "topic": "/cam", "time_sec": 0.1},
                                  tools.make_context(tmp_path / "out"))["path"]
            elif consumer == "dashboard":
                from fastapi.testclient import TestClient

                from resurrector.dashboard.api import app

                client = TestClient(app)
                client.post("/api/scan", params={"path": str(tmp_path)})
                [listed] = client.get("/api/bags").json()
                file = io.BytesIO(client.get(f"/api/bags/{listed['id']}/topics/cam/frame/1").content)
            elif consumer == "report":
                from resurrector.core.report import build_incident_report

                file = io.BytesIO(base64.b64decode(
                    build_incident_report(bag, 0.0, 0.4)["thumbnail"].partition("base64,")[2]))
            else:
                from resurrector.core.vision import FrameSearchResult, _save_frame

                _save_frame(FrameSearchResult(1, str(bag), "/cam", T0, 1.0, 0), file := tmp_path / "s.jpg")
            got = np.asarray(Image.open(file))
        assert np.abs(got[H // 2, W // 2, :3].astype(int) - want).max() <= (12 if consumer == "video" else 3)

    @pytest.mark.parametrize("name, order", [("yuv422", "UYVY"), ("uyvy", "UYVY"), ("yuv422_yuy2", "YUY2"), ("yuyv", "YUY2")])
    def test_yuv422_matches_opencv(self, tmp_path, name, order):
        cv2 = pytest.importorskip("cv2")
        rng = np.random.default_rng(1)
        packed = rng.integers(16, 235, (H, W, 2), np.uint8)
        want = cv2.cvtColor(packed, getattr(cv2, f"COLOR_YUV2RGB_{order}"))
        got = one(tmp_path, name, packed.tobytes(), W * 2)
        assert np.abs(got.astype(int) - want).max() <= 2

    @pytest.mark.parametrize("bits", [8, 16])
    @pytest.mark.parametrize("pattern", ["rggb", "bggr", "gbrg", "grbg"])
    def test_bayer_gives_the_scene_back(self, tmp_path, pattern, bits):
        rgb = scene()
        raw = np.empty((H, W), np.uint8)
        for i, c in enumerate(pattern):
            raw[i // 2::2, i % 2::2] = rgb[i // 2::2, i % 2::2, "rgb".index(c)]
        if bits == 16:
            raw = raw.astype("<u2") * 257
        got = one(tmp_path, f"bayer_{pattern}{bits}", raw.tobytes(), W * bits // 8)
        want = rgb.astype(got.dtype) * (257 if bits == 16 else 1)
        inside = np.ones((H, W), bool)
        inside[6:10] = inside[:, W // 2 - 2:W // 2 + 2] = False  # colour edges blur by a pixel
        assert np.array_equal(got[inside], want[inside])

    def test_bayer_weighs_the_neighbours(self):
        """Would catch: a wrong weight, which a scene of flat colours doesn't show."""
        for at, colour, want in (
            ((2, 2), 0, [[25, 50, 25], [50, 100, 50], [25, 50, 25]]),  # red: up to two pixels away
            ((2, 3), 1, [[0, 25, 0], [25, 100, 25], [0, 25, 0]]),      # green: every other pixel
        ):
            raw = np.zeros((6, 6), np.uint8)
            raw[at] = 100
            y, x = at
            assert images._demosaic(raw, "rggb")[y - 1:y + 2, x - 1:x + 2, colour].tolist() == want

    def test_a_png_keeps_the_alpha(self):
        rgba = np.arange(16, dtype=np.uint8).reshape(2, 2, 4)
        assert images.to_png(rgba).tolist() == rgba.tolist()


class TestDepthAndGray:
    @pytest.mark.parametrize("encoding, dtype", [
        ("mono8", "u1"), ("8UC1", "u1"), ("mono16", "<u2"), ("16UC1", "<u2"), ("16SC1", "<i2"),
        ("32FC1", "<f4"), ("64FC1", "<f8"),
    ])
    def test_values_are_kept(self, tmp_path, encoding, dtype):
        """Would catch: a depth camera reading as an empty topic, or metres and millimetres scaled away."""
        want = (np.arange(H * W).reshape(H, W) % 250).astype(dtype)
        got = one(tmp_path, encoding, want.tobytes(), W * want.itemsize)
        assert got.dtype == np.dtype(dtype) and np.array_equal(got, want)

    def test_display_marks_no_reading_black_and_ignores_infinity(self):
        d = np.array([[0.0, np.nan, np.inf], [1.0, 2.0, 3.0]], np.float32)
        out = images.to_display(d)
        assert out[0].tolist() == [0, 0, 0] and out[1].tolist() == [1, 128, 255]
        assert images.to_display(np.zeros((2, 2), np.uint16)).max() == 0

    @pytest.mark.parametrize("dtype, value", [(np.uint16, 1500), (np.float32, 0.4), (np.float64, -2.0)])
    def test_a_flat_wall_is_gray_not_black(self, dtype, value):
        """Would catch: every reading at 1 of 255, as black as a frame without one."""
        frame = np.full((2, 3), value, dtype)
        frame[0, 0] = 0  # no reading
        assert images.to_display(frame).tolist() == [[0, 128, 128], [128, 128, 128]]

    def test_compressed_depth(self, tmp_path):
        from PIL import Image
        mm = (np.arange(H * W).reshape(H, W) + 500).astype(np.uint16)
        buf = io.BytesIO()
        Image.fromarray(mm).save(buf, "PNG")
        a, b = 1000.0, 0.5
        msgs = [
            _cdr(1, 0, "cam", "16UC1; compressedDepth png", struct.pack("<iff", 0, 0, 0) + buf.getvalue()),
            _cdr(1, 0, "cam", "32FC1; compressedDepth png", struct.pack("<iff", 0, a, b) + buf.getvalue()),
        ]
        bag = write_images(tmp_path / "cd.mcap", {"/d": msgs}, kind="sensor_msgs/msg/CompressedImage")
        frames = [f for _, f in BagFrame(bag)["/d"].iter_images()]
        assert np.array_equal(frames[0], mm)
        assert np.allclose(frames[1], a / (mm - b))


class TestWhatCantBeRead:
    def test_unknown_encoding_is_an_error_not_zero_frames(self, tmp_path):
        """Would catch: "Frames exported" and an empty folder for a camera nothing here can read."""
        bag = write_images(tmp_path / "n.mcap", {"/cam": [raw_msg("nv21", b"\0" * (H * W * 3 // 2), W)]})
        view = BagFrame(bag)["/cam"]
        with pytest.raises(UnsupportedImageEncodingError, match=r"/cam are encoded 'nv21'.*bgr8.*iter_messages") as e:
            next(view.iter_images())
        assert isinstance(e.value, ResurrectorError) and isinstance(e.value, ValueError)
        with pytest.raises(UnsupportedImageEncodingError):
            Exporter().export_frames(view, tmp_path / "out")
        assert not (tmp_path / "out").exists()

    def test_damaged_frames_are_skipped_and_counted(self, tmp_path, caplog):
        data, step = pack("rgb8")
        good, cut = raw_msg("rgb8", data, step), raw_msg("rgb8", data[:-100], step)
        bag = write_images(tmp_path / "d.mcap", {"/cam": [good, cut, good, cut]})
        assert len(list(BagFrame(bag)["/cam"].iter_images())) == 2
        assert "2 frame(s) on /cam couldn't be decoded and were skipped (first at 0.100 s of the bag)" in caplog.text
        assert "fewer bytes than the image size needs" in caplog.text

    def test_a_compressed_frame_that_is_no_picture_says_so(self, tmp_path, caplog):
        good = io.BytesIO()
        Image.fromarray(scene()).save(good, "PNG")
        msgs = [_cdr(1, 0, "cam", "jxl", data) for data in (b"not a picture", good.getvalue())]
        bag = write_images(tmp_path / "d.mcap", {"/cam": msgs}, kind="sensor_msgs/msg/CompressedImage")
        [(_, frame)] = BagFrame(bag)["/cam"].iter_images()
        assert np.array_equal(frame, scene())
        assert "1 frame(s) on /cam couldn't be decoded and were skipped (first at 0.000 s of the bag): " in caplog.text
        assert "not a whole JPEG or PNG picture; their format says 'jxl'" in caplog.text

    @pytest.mark.parametrize("fmt", ["h264", "H.265", "hevc", "av1", "libx264", "bgr8; hevc_nvenc", "libsvtav1"])
    def test_a_video_codec_is_named(self, tmp_path, fmt):
        """Would catch: "3 frame(s) couldn't be decoded" and "no frame that decodes" for a
        camera recorded as H.264, without the reason or a way out."""
        view = BagFrame(video(tmp_path / "v.mcap", fmt))["/cam"]
        with pytest.raises(UnsupportedImageEncodingError) as e:
            next(view.iter_images())
        assert f"/cam are encoded {fmt!r}, a video codec" in str(e.value) and "ffmpeg" in str(e.value)

    @pytest.mark.parametrize("fmt", ["jpeg", "mjpeg", "bgr8; jpeg compressed bgr8", "h264"])
    def test_a_real_picture_is_read_whatever_its_format_says(self, tmp_path, fmt):
        buf = io.BytesIO()
        Image.fromarray(scene()).save(buf, "PNG")
        bag = write_images(tmp_path / "p.mcap", {"/cam": [_cdr(1, 0, "cam", fmt, buf.getvalue())]},
                           kind="sensor_msgs/msg/CompressedImage")
        [(_, frame)] = BagFrame(bag)["/cam"].iter_images()
        assert np.array_equal(frame, scene())


def video(path, fmt="h264"):
    """A camera that records a video codec: a NAL unit a message, no picture of its own."""
    msgs = [_cdr(1, 0, "cam", fmt, b"\0\0\0\1\x67" + bytes(range(100)))] * 3
    return write_images(path, {"/cam": msgs}, kind="sensor_msgs/msg/CompressedImage")


@pytest.fixture
def cameras(tmp_path):
    mm = np.tile(np.linspace(500, 4000, W).astype("<u2"), (H, 1))
    data, step = pack("bgr8", 16)
    return write_images(tmp_path / "cams.mcap", {
        "/cam": [raw_msg("bgr8", data, step)] * 20,
        "/depth": [raw_msg("16UC1", mm.tobytes(), W * 2)] * 20,
        "/depth_m": [raw_msg("32FC1", (mm / 1000).astype("<f4").tobytes(), W * 4)] * 20,
    })


class TestExportFrames:
    def test_png_colours_depth_and_timestamps(self, cameras, tmp_path):
        from PIL import Image
        bf, ex = BagFrame(cameras), Exporter()
        cam = ex.export_frames(bf["/cam"], tmp_path / "o")
        assert np.array_equal(np.asarray(Image.open(cam / "frame_000000.png")), scene())
        rows = list(csv.DictReader(open(cam / "timestamps.csv")))
        assert [int(r["timestamp_ns"]) for r in rows] == [T0 + i * 10**8 for i in range(20)]
        assert all((cam / r["file"]).exists() for r in rows)
        for topic in ("/depth", "/depth_m"):  # both as 16-bit millimetres
            px = np.asarray(Image.open(ex.export_frames(bf[topic], tmp_path / "o") / "frame_000000.png"))
            assert px.max() == 4000 and abs(int(px[0, 0]) - 500) <= 1

    def test_a_shorter_rerun_leaves_no_old_frames(self, cameras, tmp_path):
        """Would catch: 20 frames then 4, leaving 20 files that look like one export."""
        ex, view = Exporter(), BagFrame(cameras)["/cam"]
        out = ex.export_frames(view, tmp_path / "o")
        (out / "mine.png").write_bytes(b"x")
        ex.export_frames(view, tmp_path / "o", every_n=5, format="jpeg")
        assert sorted(p.name for p in out.glob("[!.]*")) == [
            *(f"frame_{i:06d}.jpg" for i in range(4)), "mine.png", "timestamps.csv"]

    def test_video(self, cameras, tmp_path):
        """Would catch: gray and RGBA frames written as an empty file reported as a video, options
        ignored, and a rate of n/duration (10.53 for a 10 Hz camera)."""
        cv2 = pytest.importorskip("cv2")

        def probe(p):
            v = cv2.VideoCapture(str(p))
            n, fps = int(v.get(cv2.CAP_PROP_FRAME_COUNT)), v.get(cv2.CAP_PROP_FPS)
            return n, fps, v.read()[1]
        ex, bf = Exporter(), BagFrame(cameras)
        n, fps, frame = probe(ex.export_video(bf["/cam"], tmp_path / "a.mp4"))
        assert n == 20 and fps == pytest.approx(10.0, abs=0.01)
        assert np.abs(frame[30, 10, ::-1].astype(int) - RED).max() < 25
        n, fps, _ = probe(ex.export_video(bf["/cam"], tmp_path / "b.mp4", every_n=2, max_frames=5))
        assert n == 5 and fps == pytest.approx(5.0, abs=0.01)
        n, _, frame = probe(ex.export_video(bf["/depth"], tmp_path / "c.mp4"))
        assert n == 20 and frame[20, -1].mean() - frame[20, 0].mean() > 200

    @pytest.mark.parametrize("hz, plays", [(1 / 1800, 0.002), (1e6, 65_535)], ids=["every-30-minutes", "burst"])
    @pytest.mark.parametrize("site", ["python", "cli", "trim", "clip"])
    def test_a_rate_no_video_can_have(self, tmp_path, caplog, site, hz, plays):
        """Would catch: a camera that takes a picture now and then failing with
        'Give the file an .mp4 name' for a file called .mp4."""
        cv2 = pytest.importorskip("cv2")
        from typer.testing import CliRunner

        from resurrector.cli.main import app
        from resurrector.core.trim import trim_to_format
        from resurrector.core.vision import ClipSearchResult, _save_clip

        bag, out = write_images(tmp_path / "slow.mcap", {"/cam": [raw_msg("bgr8", *pack("bgr8"))] * 3}, hz), tmp_path / "o.mp4"
        bf = BagFrame(bag)
        if site == "python":
            Exporter().export_video(bf["/cam"], out)
        elif site == "cli":
            r = CliRunner().invoke(app, ["export-frames", str(bag), "-t", "/cam", "--video", "-o", str(out)])
            assert r.exit_code == 0, r.output
        elif site == "trim":
            trim_to_format(bag, out, 0, bf.duration_sec, ["/cam"], format="mp4")
        else:
            last = T0 + int(bf.duration_sec * 1e9)
            _save_clip(ClipSearchResult(1, str(bag), "/cam", T0, last, 1.0, 1.0, 3, bag_start_ns=T0), out)
        v = cv2.VideoCapture(str(next(tmp_path.rglob("*.mp4"))))
        assert v.get(cv2.CAP_PROP_FRAME_COUNT) == 3
        assert v.get(cv2.CAP_PROP_FPS) == pytest.approx(plays, rel=0.01)
        assert "which no video can have" in caplog.text

    @pytest.mark.parametrize("size, fps, codec, name, why", [
        ((48, 64), 70_000, "mp4v", "v.mp4", "Set a rate from 0.002 to 65535"),
        ((2, 8192), 10, "mp4v", "v.mp4", "A side can have 2 to 8190 pixels"),
        ((1, 64), 10, "mp4v", "v.mp4", "A side can have 2 to 8190 pixels"),
        ((48, 64), 10, "zzzz", "v.mp4", "Choose another codec"),
        ((48, 64), 10, "mp4v", "v.nope", "Give the file an .mp4 name"),
    ], ids=["rate", "wide", "flat", "codec", "name"])
    def test_why_a_video_cannot_be_written(self, tmp_path, size, fps, codec, name, why):
        """Would catch: every refusal by OpenCV put down to the file's name."""
        pytest.importorskip("cv2")
        h, w = size
        bag = write_images(tmp_path / "b.mcap", {"/cam": [raw_msg("mono8", bytes(h * w), w, h=h, w=w)] * 2})
        with pytest.raises(ValueError) as e:
            Exporter().export_video(BagFrame(bag)["/cam"], tmp_path / name, fps=fps, codec=codec)
        assert f"{w}x{h} pixels at {fps:g} frames" in str(e.value) and str(e.value).endswith(".")
        assert why in str(e.value) and not (tmp_path / name).exists()

    def test_failed_video_leaves_nothing(self, cameras, tmp_path):
        pytest.importorskip("cv2")
        view = BagFrame(cameras)["/cam"]
        with pytest.raises(ValueError, match="can't write"):
            Exporter().export_video(view, tmp_path / "v.nope")
        with pytest.raises(ValueError, match="more than 0"):
            Exporter().export_video(view, tmp_path / "v.mp4", fps=0)
        with pytest.raises(ValueError, match="recording being read"):
            Exporter().export_video(view, cameras)
        assert os.path.getsize(cameras) > 1000
        assert sorted(p.name for p in tmp_path.iterdir()) == ["cams.mcap"]


class TestCli:
    def run(self, *args):
        from typer.testing import CliRunner

        from resurrector.cli.main import app
        return CliRunner().invoke(app, ["export-frames", *map(str, args)])

    def test_messages(self, cameras, tmp_path):
        ok = self.run(cameras, "-t", "/cam", "-o", tmp_path / "f", "--max-frames", 3)
        assert ok.exit_code == 0 and "3 frames exported" in ok.output
        for args, text in [
            (("-t", "/nope"), "Image topics in it: /cam, /depth, /depth_m"),
            (("-t", "/cam", "-f", "gifx"), "Use 'png' or 'jpeg'"),
            (("-t", "/cam", "--fps", 10), "add --video"),
            (("-t", "/cam", "--every-n", 0), "--every-n"),
        ]:
            r = self.run(cameras, *args, "-o", tmp_path / "g")
            assert r.exit_code != 0 and text in " ".join(r.output.split()), r.output
            assert not isinstance(r.exception, (KeyError, ZeroDivisionError))
        assert not (tmp_path / "g").exists()

    def test_video_into_a_folder(self, cameras, tmp_path):
        """Would catch: `--video` with the default --output reporting success and writing nothing."""
        pytest.importorskip("cv2")
        r = self.run(cameras, "-t", "/cam", "--video", "-o", tmp_path / "vids")
        assert r.exit_code == 0 and (tmp_path / "vids" / "cam.mp4").stat().st_size > 500

    def test_a_video_codec(self, tmp_path):
        r = self.run(video(tmp_path / "v.mcap"), "-t", "/cam", "-o", tmp_path / "g")
        assert r.exit_code == 1 and "encoded 'h264', a video codec" in r.output and not (tmp_path / "g").exists()


@pytest.mark.parametrize("output", ["png", "jpeg", "video"])
@pytest.mark.parametrize("encoding, shown, beside", [
    ("rgba16", (1000, 2000, 3000), 65535), ("bgra16", (3000, 2000, 1000), 65535),
    ("16UC2", (1000,), 60000), ("32FC2", (1.0,), 900.0),
])
def test_a_channel_the_picture_leaves_out_does_not_set_its_brightness(tmp_path, encoding, shown, beside, output):
    """Would catch: a 12-bit camera with a 16-bit alpha exported almost black."""
    kind = "<f4" if encoding == "32FC2" else "<u2"

    def camera(name: str, last: float) -> list[bytes]:
        frames = []
        for brighter in (1, 1, 1.25, 1.25, 1.25):
            pixel = np.array([*(v * brighter for v in shown), last], kind)
            data = np.tile(pixel, (H, W, 1))
            frames.append(raw_msg(encoding, data.tobytes(), data.nbytes // H))
        return frames

    bag = BagFrame(write_images(tmp_path / "c.mcap", {"/a": camera("/a", beside), "/b": camera("/b", shown[0])}))
    pictures = []
    for topic in ("/a", "/b"):  # the same picture, with an odd last channel and an ordinary one
        if output == "video":
            cv2 = pytest.importorskip("cv2")
            film = cv2.VideoCapture(str(Exporter().export_video(bag[topic], tmp_path / f"{topic[1:]}.mp4")))
            pictures.append([film.read()[1] for _ in range(5)][-1])
        else:
            out = Exporter().export_frames(bag[topic], tmp_path / topic[1:], format=output)
            pictures.append(np.array(Image.open(next(out.glob("frame_000004.*")))))
    assert np.array_equal(*pictures) and pictures[0].max() > 200  # the last frames are the bright ones


def test_dashboard_and_agent_frames_show_the_right_colours(cameras, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from PIL import Image

    from resurrector.agent import tools
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    client = TestClient(app)
    client.post("/api/scan", params={"path": str(tmp_path)})
    [bag] = client.get("/api/bags").json()
    pictures = [io.BytesIO(client.get(f"/api/bags/{bag['id']}/topics/cam/frame/3").content)]
    r = tools.call("get_frame", {"bag": str(cameras), "topic": "/cam", "time_sec": 0.3}, tools.make_context(tmp_path / "o"))
    pictures.append(r["path"])
    for p in pictures:
        px = np.asarray(Image.open(p).convert("RGB"))[30, 10].astype(int)
        assert np.abs(px - RED).max() < 25
    for topic in ("depth", "depth_m"):
        assert client.get(f"/api/bags/{bag['id']}/topics/{topic}/frame/0").status_code == 200


def test_dashboard_and_agent_name_a_video_codec(tmp_path, monkeypatch):
    """Would catch: "Frame 0 is damaged. The frames next to it may decode" for all of them."""
    from fastapi.testclient import TestClient

    from resurrector.agent import tools
    from resurrector.dashboard.api import app

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    path = video(tmp_path / "v.mcap")
    client = TestClient(app)
    client.post("/api/scan", params={"path": str(tmp_path)})
    [bag] = client.get("/api/bags").json()
    answer = client.get(f"/api/bags/{bag['id']}/topics/cam/frame/0")
    assert answer.status_code == 422 and "encoded 'h264', a video codec" in answer.json()["detail"]
    r = tools.call("get_frame", {"bag": str(path), "topic": "/cam", "time_sec": 0}, tools.make_context(tmp_path / "o"))
    assert "encoded 'h264', a video codec" in r["error"]["message"]


def test_agent_names_an_encoding_it_cannot_read(tmp_path, monkeypatch):
    """Would catch: "No frame within 2 s, try a larger window_sec" for a camera no window helps."""
    from resurrector.agent import tools

    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "i.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = write_images(tmp_path / "n.mcap", {"/cam": [raw_msg("nv21", b"\0" * (H * W * 3 // 2), W)]})
    r = tools.call("get_frame", {"bag": str(bag), "topic": "/cam", "time_sec": 0}, tools.make_context(tmp_path / "o"))
    assert r["error"]["code"] == "tool_failed" and "'nv21'" in r["error"]["message"]
