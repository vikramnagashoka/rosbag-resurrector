"""LeRobot export: grid/resampling unit tests + real-LeRobot round-trips.

The pre-v0.8.4 exporter only had tests asserting its own hand-rolled file
layout, so it shipped datasets that LeRobot refused to load (wrong codebase
version, missing index columns, string columns typed float32, no camera
pixels). The round-trip tests here load the export with the *installed*
``LeRobotDataset`` and check frames, so a spec change in LeRobot fails CI
instead of shipping. They run in CI's ``extras-test (lerobot)`` job and skip
elsewhere; the unit tests below always run.
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import ResurrectorError
from resurrector.core.lerobot_export import (
    INSTALL_HINT,
    MIN_VIDEO_HEIGHT,
    MIN_VIDEO_WIDTH,
    LeRobotFrameFormatError,
    LeRobotFrameShapeError,
    asof_on_grid,
    build_grid,
    check_frame_shape,
    numeric_columns,
    other_columns,
    to_rgb,
)
from resurrector.demo.sample_bag import BagConfig, generate_bag


def _png_camera_bag(path: Path, img) -> Path:
    """A bag whose only topic, ``/cam``, is five CompressedImage frames of
    the PIL image ``img`` saved as PNG (so any PNG mode reaches the export)."""
    import io

    from mcap.writer import Writer

    from resurrector.demo.sample_bag import SCHEMAS, _encode_compressed_image

    buf = io.BytesIO()
    img.save(buf, "PNG")
    mt = "sensor_msgs/msg/CompressedImage"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        sid = w.register_schema(name=mt, encoding="ros2msg", data=SCHEMAS[mt]["data"].encode())
        cid = w.register_channel(topic="/cam", message_encoding="cdr", schema_id=sid)
        for i in range(5):
            ts = 1_700_000_000_000_000_000 + i * 100_000_000
            w.add_message(channel_id=cid, log_time=ts, publish_time=ts, sequence=i,
                          data=_encode_compressed_image(*divmod(ts, 10**9), buf.getvalue()))
        w.finish()
    return path


def _raw_camera_bag(path: Path, encoding: str, arr: np.ndarray) -> Path:
    """A bag whose only topic, ``/cam``, is five sensor_msgs/Image frames of
    ``arr`` (little-endian) labelled ``encoding``."""
    return _raw_frames_bag(path, [(encoding, arr, 0)] * 5)


def _raw_frames_bag(path: Path, frames: list[tuple[str, np.ndarray, int]]) -> Path:
    """``/cam`` as sensor_msgs/Image frames 100 ms apart, one per
    ``(encoding, array, cut)``: ``cut`` drops that many bytes from the end
    of the pixel data (a damaged frame)."""
    import struct

    from mcap.writer import Writer

    from resurrector.demo.sample_bag import SCHEMAS, _cdr_encapsulate, _encode_cdr_header

    def body(encoding: str, arr: np.ndarray, cut: int) -> bytes:
        h = arr.shape[0]
        data = arr.astype(arr.dtype.newbyteorder("<")).tobytes()
        step = len(data) // h
        data = data[:len(data) - cut]
        enc = encoding.encode() + b"\x00"
        # is_bigendian (uint8) follows the string directly; step aligns to 4.
        # The header _encode_cdr_header writes is a multiple of 4 long.
        return (struct.pack("<II", h, arr.shape[1]) + struct.pack("<I", len(enc)) + enc
                + b"\x00" + b"\x00" * ((-(13 + len(enc))) % 4)
                + struct.pack("<I", step) + struct.pack("<I", len(data)) + data)

    mt = "sensor_msgs/msg/Image"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        sid = w.register_schema(name=mt, encoding="ros2msg", data=SCHEMAS[mt]["data"].encode())
        cid = w.register_channel(topic="/cam", message_encoding="cdr", schema_id=sid)
        for i, (encoding, arr, cut) in enumerate(frames):
            ts = 1_700_000_000_000_000_000 + i * 100_000_000
            payload = _cdr_encapsulate(_encode_cdr_header(*divmod(ts, 10**9), "cam")
                                       + body(encoding, arr, cut))
            w.add_message(channel_id=cid, log_time=ts, publish_time=ts, sequence=i, data=payload)
        w.finish()
    return path


def _halves(dtype, left, right, h=48, w=64) -> np.ndarray:
    a = np.empty((h, w), dtype)
    a[:, : w // 2] = left
    a[:, w // 2:] = right
    return a


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def sample_bag(tmp_dir):
    return generate_bag(tmp_dir / "sample.mcap", BagConfig(duration_sec=3.0))


# ------------------------------------------------------------------ grid

class TestBuildGrid:
    def test_uniform_spacing_and_bounds(self):
        g = build_grid(1_000_000_000, 2_000_000_000, 30)
        assert g[0] == 1_000_000_000
        assert g[-1] <= 2_000_000_000
        assert len(g) == 31  # 0..30 frames inclusive over exactly 1 s
        steps = np.diff(g)
        assert steps.min() >= 33_333_333 and steps.max() <= 33_333_334

    def test_empty_when_no_overlap(self):
        assert len(build_grid(10, 5, 30)) == 0

    @pytest.mark.parametrize("fps", [7, 10, 15, 24, 25, 30, 50, 60, 100, 120, 240])
    @pytest.mark.parametrize("unit", [1, 1000], ids=["ns", "us"])
    @pytest.mark.parametrize("first", [0, 1, 7])
    def test_a_camera_at_that_rate_keeps_every_frame(self, fps, unit, first):
        """Would catch: 90 stamps at 30 fps, each cut to whole nanoseconds as a
        simulator's clock does, giving 89 frames."""
        stamps = [int((first + k) * 1e9 / fps) // unit * unit for k in range(90)]
        assert len(build_grid(stamps[0], stamps[-1], fps)) == 90
        assert len(build_grid(stamps[0], stamps[-1] - 10_000, fps)) == 89

    def test_no_cumulative_drift(self):
        # 1 hour at 30 fps: frame k must be within 1 ns of k/fps.
        g = build_grid(0, 3600 * 10**9, 30)
        k = len(g) - 1
        assert abs(int(g[k]) - round(k * 1e9 / 30)) <= 1


class TestAsofOnGrid:
    def _topic(self, n=1000, seed=0):
        rng = np.random.default_rng(seed)
        ts = np.sort(rng.integers(0, 10**9, n)).astype(np.int64)
        return pl.DataFrame({"timestamp_ns": ts, "x": rng.normal(size=n), "y": np.arange(n)})

    @pytest.mark.parametrize("chunk", [1, 7, 128, 5000])
    def test_matches_full_join_asof(self, chunk):
        """Streaming result == polars join_asof on the whole topic, any chunking."""
        df = self._topic()
        grid = build_grid(-50_000_000, 1_100_000_000, 60)  # extends past both ends
        expected = pl.DataFrame({"timestamp_ns": grid}).join_asof(
            df, on="timestamp_ns", strategy="backward",
        )
        chunks = (df.slice(i, chunk) for i in range(0, df.height, chunk))
        got = asof_on_grid(chunks, grid, ["x", "y"])
        assert got.height == len(grid)
        assert got.select("x", "y").equals(expected.select("x", "y"))

    def test_never_uses_future_samples(self):
        df = pl.DataFrame({"timestamp_ns": [0, 100, 200], "x": [1.0, 2.0, 3.0]})
        got = asof_on_grid([df], np.array([99, 100, 150, 250], dtype=np.int64), ["x"])
        assert got["x"].to_list() == [1.0, 2.0, 2.0, 3.0]

    @pytest.mark.parametrize("size", [1, 2, 3, 100])
    def test_last_sample_at_a_grid_time_can_be_in_the_next_chunk(self, size):
        df = pl.DataFrame({"timestamp_ns": [0, 1, 1, 1, 2, 2], "x": [11, 23, 34, 45, 56, 67]})
        got = asof_on_grid(df.iter_slices(size), np.arange(4), None)
        assert got["x"].to_list() == [11, 45, 67, 67]


class TestColumnSelection:
    def test_numeric_columns_skip_bookkeeping(self):
        schema = pl.Schema({
            "timestamp_ns": pl.Int64, "header.stamp_sec": pl.Int64,
            "header.stamp_nsec": pl.Int64, "header.frame_id": pl.String,
            "data_length": pl.UInt32, "position.0": pl.Float64, "ok": pl.Boolean, "mode": pl.String,
            "never_sent": pl.Null,
        })
        assert numeric_columns(schema) == ["data_length", "position.0", "ok"]
        assert other_columns(schema) == {"mode": "text"}

    def test_px4_clocks_are_no_signal(self):
        # Would catch: a robot state whose first two dimensions are microseconds
        # since boot. A float called timestamp may be a reading.
        schema = pl.Schema({"timestamp": pl.UInt64, "timestamp_sample": pl.UInt64, "q.0": pl.Float64})
        assert numeric_columns(schema) == ["q.0"] and other_columns(schema) == {}
        assert numeric_columns(pl.Schema({"timestamp": pl.Float64})) == ["timestamp"]

    def test_clock_quality_is_signal(self, tmp_dir, fake_lerobot):
        from resurrector.core.lerobot_export import export_lerobot
        from tests.fixtures.typed_bag import write_typed_bag

        kind = ("lab_msgs/msg/Timing", "uint64 timestamp_sample\nuint8 timestamp_valid\nint32 timestamp_error\n")
        path = write_typed_bag(tmp_dir / "timing.mcap", {"/servo": kind}, [
            (i * 10**9, "/servo", {"timestamp_sample": 100 + i, "timestamp_valid": i, "timestamp_error": -i})
            for i in range(2)])
        result = export_lerobot([BagFrame(path)], None, tmp_dir / "lr", fps=1)
        assert result.state_names == ["servo/timestamp_valid", "servo/timestamp_error"]
        assert [f["observation.state"].tolist() for f in fake_lerobot.frames] == [[0, 0], [1, -1]]


class TestToRgb:
    def test_gray_to_three_channels(self):
        out = to_rgb(np.full((2, 3), 7, np.uint8))
        assert out.shape == (2, 3, 3) and (out == 7).all()

    def test_alpha_dropped(self):
        px = np.array([[[10, 20, 30, 255]]], np.uint8)
        assert to_rgb(px)[0, 0].tolist() == [10, 20, 30]

    def test_gray_alpha_becomes_gray_rgb(self):
        """A PNG "LA" frame decodes to (H, W, 2). Would catch: passing it
        through, which LeRobot 0.6.1 can't write (FileNotFoundError from
        save_episode in both modes)."""
        la = np.stack([_halves(np.uint8, 50, 200), np.full((48, 64), 128, np.uint8)], -1)
        out = to_rgb(la)
        assert out.shape == (48, 64, 3) and out.dtype == np.uint8
        assert out[0, 0].tolist() == [50, 50, 50] and out[0, -1].tolist() == [200, 200, 200]
        assert to_rgb(la[..., :1]).shape == (48, 64, 3)

    def test_one_bit_frame_is_black_and_white(self):
        """PNG mode "1" decodes to bool; a uint8 cast would make white 1/255."""
        out = to_rgb(np.array([[True, False]]))
        assert out[0].tolist() == [[255, 255, 255], [0, 0, 0]]

    @pytest.mark.parametrize("dtype,value", [
        (np.uint16, 300), (np.uint16, 40000), (np.int32, 70000),
        (np.float32, 0.5), (np.float64, 1.25),
    ])
    def test_non_8bit_frames_refused_not_wrapped(self, dtype, value):
        """Would catch: the old astype(uint8), which turned a 16-bit PNG's
        300 into 44 and 40000 into 64 and exported that without a word."""
        frame = np.full((48, 64), value, dtype)
        with pytest.raises(LeRobotFrameFormatError) as exc:
            to_rgb(frame, "/depth")
        msg = str(exc.value)
        assert "'/depth'" in msg and np.dtype(dtype).name in msg and "8-bit" in msg
        assert isinstance(exc.value, ResurrectorError) and isinstance(exc.value, ValueError)
        with pytest.raises(LeRobotFrameFormatError):
            to_rgb(np.full((48, 64, 3), value, dtype))

    @pytest.mark.parametrize("shape", [(4, 4, 5), (2, 4, 4, 3), (8,)])
    def test_unknown_layout_refused(self, shape):
        with pytest.raises(LeRobotFrameFormatError, match="1 to 4 channels"):
            to_rgb(np.zeros(shape, np.uint8), "/cam")


class TestFrameShapeGuard:
    """Which decoded (H, W, 3) frames are refused before LeRobot sees them.

    Each refused shape is one LeRobot 0.6.1 was seen to mishandle: height 1
    crashes (FileNotFoundError), height 3 is transposed as channels-first,
    and the AV1 encoder rejects sides under 4 px and hangs on narrow
    frames. The accepted shapes keep the guard from refusing frames LeRobot
    stores correctly.
    """

    @pytest.mark.parametrize("shape,use_videos", [
        ((1, 1, 3), True), ((1, 1, 3), False), ((1, 64, 3), False),
        ((3, 64, 3), False), ((3, 3, 3), True),
        ((48, 2, 3), True), ((2, 64, 3), True),
        ((48, 4, 3), True), ((48, 24, 3), True), ((4, 24, 3), True),
    ])
    def test_refused(self, shape, use_videos):
        with pytest.raises(LeRobotFrameShapeError) as exc:
            check_frame_shape("/cam", shape, use_videos)
        msg = str(exc.value)
        assert "'/cam'" in msg and f"{shape[0]}x{shape[1]} (height x width)" in msg
        assert isinstance(exc.value, ResurrectorError) and isinstance(exc.value, ValueError)

    @pytest.mark.parametrize("shape,use_videos", [
        ((48, 64, 3), True), ((48, 25, 3), True), ((4, 25, 3), True),
        ((48, 2, 3), False), ((2, 2, 3), False), ((8, 1, 3), False),
    ])
    def test_accepted(self, shape, use_videos):
        check_frame_shape("/cam", shape, use_videos)

    def test_frame_errors_live_in_core_exceptions(self):
        """CLAUDE.md: typed exceptions live in core/exceptions.py. The
        lerobot_export names are re-exports of the same classes."""
        from resurrector.core import exceptions, lerobot_export

        for name in ("LeRobotFrameShapeError", "LeRobotFrameFormatError"):
            cls = getattr(exceptions, name)
            assert getattr(lerobot_export, name) is cls
            assert cls.__module__ == "resurrector.core.exceptions"
            assert issubclass(cls, ResurrectorError) and issubclass(cls, ValueError)

    @staticmethod
    def _msg(shape, use_videos=True, bag=None):
        with pytest.raises(LeRobotFrameShapeError) as exc:
            check_frame_shape("/cam", shape, use_videos, bag=bag)
        return str(exc.value)

    VIDEO_MIN = f"at least {MIN_VIDEO_WIDTH} pixels wide and {MIN_VIDEO_HEIGHT} pixels high"
    PNG_OPTION = (
        "from resurrector import BagFrame; "
        "from resurrector.core.lerobot_export import export_lerobot; "
        "export_lerobot([BagFrame(bag)], topics, output_dir, use_videos=False)"
    )

    @pytest.mark.parametrize("shape", [
        (1, 1, 3), (1, 64, 3), (2, 64, 3), (3, 64, 3), (3, 3, 3), (48, 2, 3), (48, 24, 3),
    ])
    def test_video_messages_state_the_video_minimum(self, shape):
        """Would catch: a 1-pixel-high frame told only "at least 2 pixels
        high", so the user resized to 2x64 and was refused again."""
        assert self.VIDEO_MIN in self._msg(shape)

    def test_png_option_only_where_png_images_work(self):
        """The PNG fallback is offered as the Python API call (the CLI,
        dashboard and BagFrame.export have no use_videos option), and only
        for frames image mode actually stores."""
        for shape in [(2, 64, 3), (48, 2, 3), (48, 24, 3)]:
            assert self.PNG_OPTION in self._msg(shape), shape
        for shape in [(1, 64, 3), (3, 64, 3)]:
            msg = self._msg(shape)
            assert "use_videos=False" not in msg and "can't hold them either" in msg, shape
        assert "use_videos=False" not in self._msg((1, 64, 3), use_videos=False)

    def test_image_mode_names_the_allowed_heights(self):
        for h in (1, 3):
            msg = self._msg((h, 64, 3), use_videos=False)
            assert "height of 2 or at least 4 pixels" in msg
            assert "video encoder" not in msg

    def test_one_by_one_hint_regenerates_the_bag_itself(self, tmp_dir):
        """Would catch: telling users to run `resurrector demo --force`,
        which rewrites ~/.resurrector/demo_sample.mcap, not the bag they
        exported (e.g. a dashboard-generated demo_<ts>.mcap), or naming
        the bag without a command that regenerates it."""
        bag = generate_bag(tmp_dir / "my demo 123.mcap", BagConfig(duration_sec=0.5))
        msg = self._msg((1, 1, 3), bag=bag)
        assert f"regenerate it with `resurrector demo -o '{bag}'`" in msg
        assert "--force" not in msg
        assert "`resurrector demo` (or `resurrector demo -o <bag>`" in self._msg((1, 1, 3))
        assert "resurrector demo" not in self._msg((1, 64, 3), bag=bag)

    def test_for_program_names_another_command(self, tmp_dir):
        """Would catch: the dashboard's 400 handing out a bare `resurrector
        demo -o <bag>` (not on PATH for the desktop app or an inactive
        venv), or a rebuilt error that loses the frame limits or the bag."""
        bag = generate_bag(tmp_dir / "my demo.mcap", BagConfig(duration_sec=0.5))
        with pytest.raises(LeRobotFrameShapeError) as exc:
            check_frame_shape("/cam", (1, 1, 3), True, bag=bag)
        err = exc.value
        program = "'/Applications/RosBag Resurrector.app/Contents/MacOS/resurrector'"
        again = err.for_program(program, quote=lambda s: f"<{s}>")
        assert str(again) == str(err).replace(
            f"`resurrector demo -o '{bag}'`", f"`{program} demo -o <{bag}>`")
        fields = ("topic", "shape", "use_videos", "min_width", "min_height", "bag", "demo_sample")
        assert [getattr(again, f) for f in fields] == [getattr(err, f) for f in fields]
        assert (err.min_width, err.min_height) == (MIN_VIDEO_WIDTH, MIN_VIDEO_HEIGHT)
        generic = LeRobotFrameShapeError("/cam", (1, 1, 3), True, min_width=25, min_height=4)
        assert f"`{program} demo` (or `{program} demo -o <bag>`" in str(generic.for_program(program))

    def test_one_by_one_hint_never_names_a_bag_from_another_writer(self, tmp_dir):
        """Would catch: telling a user to run `resurrector demo -o
        <their recording>` (demo then offers --force, which replaces the
        recording with synthetic data). Only bags the demo generator wrote
        get the hint."""
        from PIL import Image

        theirs = _png_camera_bag(tmp_dir / "robot_run.mcap", Image.new("RGB", (1, 1)))
        not_mcap = tmp_dir / "notes.mcap"
        not_mcap.write_text("not an mcap")
        for bag in (theirs, not_mcap, tmp_dir / "missing.mcap"):
            msg = self._msg((1, 1, 3), bag=bag)
            assert "resurrector demo" not in msg, bag
            assert "Leave the topic out of the export" in msg


class TestStartMethodProbe:
    def test_probe_does_not_fix_start_method(self, tmp_dir):
        """Deciding whether to encode cameras in parallel must not fix the start method.

        Would catch: multiprocessing.get_start_method() (allow_none=False),
        which sets the default context as a side effect, so a caller's later
        set_start_method() raised "context has already been set". Fresh
        interpreter so nothing else has set it. (LeRobot's save_episode()
        currently fixes it on its own; this pins our code's behavior.)
        """
        import subprocess

        script = tmp_dir / "probe.py"
        script.write_text(
            "import multiprocessing\n"
            "from resurrector.core.lerobot_export import _start_method_is_fork\n"
            "_start_method_is_fork()\n"
            "multiprocessing.set_start_method('spawn')\n"
            "print('still settable')\n"
        )
        proc = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=120)
        assert proc.returncode == 0, proc.stderr[-1500:]
        assert "still settable" in proc.stdout


class TestCliOutput:
    """What the user actually sees in the terminal, not just exception text.

    Would catch: Rich treating "[lerobot]" as a markup tag and swallowing
    it, so the CLI told users to `pip install 'rosbag-resurrector'` (the
    package they already had). The exception-level test above passed the
    whole time; only the rendered output was wrong.
    """

    def test_missing_lerobot_hint_keeps_extra_name(self, tmp_dir, sample_bag, monkeypatch):
        from typer.testing import CliRunner
        from resurrector.cli.main import app

        monkeypatch.setitem(sys.modules, "lerobot.datasets.lerobot_dataset", None)
        result = CliRunner().invoke(
            app, ["export", str(sample_bag), "--preset", "lerobot", "-o", str(tmp_dir / "out")],
            env={"COLUMNS": "200"},
        )
        assert result.exit_code == 1
        assert "rosbag-resurrector[lerobot]" in result.output, result.output

    def test_list_presets_needs_no_path_and_shows_extras(self):
        from typer.testing import CliRunner
        from resurrector.cli.main import app

        result = CliRunner().invoke(app, ["export", "--list-presets"], env={"COLUMNS": "200"})
        assert result.exit_code == 0, result.output
        assert "rosbag-resurrector[lerobot]" in result.output
        assert "rosbag-resurrector[all-exports]" in result.output


class TestGuards:
    def test_folder_with_other_files_refused(self, tmp_dir, sample_bag, fake_lerobot):
        """LeRobot's writer wants the folder to itself; a file we didn't
        write there stays."""
        from resurrector.core.lerobot_export import export_lerobot

        out = tmp_dir / "out"
        out.mkdir()
        (out / "x.txt").write_text("keep me")
        with pytest.raises(FileExistsError):
            export_lerobot([BagFrame(sample_bag)], ["/imu/data"], out)
        assert [p.name for p in out.iterdir()] == ["x.txt"]
        assert not fake_lerobot.create

    def test_missing_lerobot_gives_install_hint(self, tmp_dir, sample_bag, monkeypatch):
        monkeypatch.setitem(sys.modules, "lerobot.datasets.lerobot_dataset", None)
        with pytest.raises(ImportError, match=r"\[lerobot\]"):
            BagFrame(sample_bag).export(format="lerobot", output=str(tmp_dir / "out"))
        assert "Python 3.12" in INSTALL_HINT


@pytest.fixture
def fake_lerobot(monkeypatch):
    """Replace LeRobot's writer with a recorder; runs without LeRobot.

    ``export_lerobot`` gets ``LeRobotDataset`` from ``import_lerobot_dataset``,
    so patching that helper puts the recorder in its place. Returns the
    record: ``create`` kwargs per call and every frame passed to add_frame.
    """
    from types import SimpleNamespace

    from resurrector.core import lerobot_export

    calls = SimpleNamespace(create=[], frames=[])

    class _Dataset:
        def add_frame(self, frame):
            calls.frames.append(frame)

        def save_episode(self, **_kw):
            pass

        def finalize(self):
            pass

    class _LeRobotDataset:
        @staticmethod
        def create(**kwargs):
            calls.create.append(kwargs)
            data = Path(kwargs["root"]) / "data"  # as LeRobot does
            data.mkdir(parents=True)
            (data / "file-000.parquet").write_bytes(b"")
            return _Dataset()

    monkeypatch.setattr(lerobot_export, "import_lerobot_dataset", lambda: _LeRobotDataset)
    return calls


def _values_bag(path: Path, topics: dict[str, list[float]], fields: str = "x") -> Path:
    """One float64 message of ``fields`` per time (seconds) for each topic."""
    import struct

    from mcap.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f)
        w.start("ros2", "test")
        schema = w.register_schema("my_msgs/msg/V", "ros2msg", "\n".join(f"float64 {n}" for n in fields).encode())
        channels = {t: w.register_channel(t, "cdr", schema) for t in topics}
        for at, topic in sorted((at, t) for t, times in topics.items() for at in times):
            ns = 1_700_000_000_000_000_000 + round(at * 1e9)
            w.add_message(channels[topic], ns, b"\0\1\0\0" + struct.pack(f"<{len(fields)}d", *[at] * len(fields)), ns)
        w.finish()
    return path


def _lists_bag(path: Path, rows: list[dict[str, list[float] | None]]) -> Path:
    """Every 50 ms, a float64 list for each topic of ``rows`` that has one."""
    from tests.test_tables_and_rates import write

    topics: dict[str, list] = {}
    for i, row in enumerate(rows):
        for topic, values in row.items():
            if values is not None:
                topics.setdefault(topic, []).append((i / 20, {"data": values}))
    return write(path, {t: ("my_msgs/msg/L", "float64[] data\n", msgs) for t, msgs in topics.items()})


class TestEpisodeRange:
    """A frame needs a value of every topic, so topics limit the episode."""

    rate = [i / 30 for i in range(151)]  # 5 s

    def _frames(self, tmp_dir, fake_lerobot, topics):
        from resurrector.core.lerobot_export import export_lerobot

        bag = _values_bag(tmp_dir / "b.mcap", topics)
        export_lerobot([BagFrame(bag)], None, tmp_dir / "lr", fps=30)
        return len(fake_lerobot.frames)

    def test_a_latched_topic_does_not_end_it(self, tmp_dir, fake_lerobot, caplog):
        """Would catch: a 5 s bag with one /map or /robot_description
        message at its start exporting as a single frame."""
        assert self._frames(tmp_dir, fake_lerobot, {"/a": self.rate, "/map": [0.0]}) == 151
        assert "The episode covers" not in caplog.text

    def test_a_topic_that_cuts_it_short_is_named(self, tmp_dir, fake_lerobot, caplog):
        assert self._frames(tmp_dir, fake_lerobot, {"/a": self.rate, "/late": self.rate[90:]}) == 61
        assert "The episode covers 2.0 s of the 5.0 s" in caplog.text and "/late starts at 3.0 s" in caplog.text

    def test_topics_that_never_overlap(self, tmp_dir, fake_lerobot):
        """Would catch: "No overlapping data", without saying which topics."""
        with pytest.raises(ValueError, match=r"/late starts at 3.0 s, after /early stops at 1.0 s.*-t"):
            self._frames(tmp_dir, fake_lerobot, {"/early": self.rate[:31], "/late": self.rate[90:]})
        assert not fake_lerobot.create

    @pytest.fixture
    def every_format(self, fake_lerobot, monkeypatch):
        from tests.fixtures.rlds import fake_tensorflow

        monkeypatch.setattr("resurrector.core.export.dependency_error", lambda format: None)
        monkeypatch.setitem(sys.modules, "tensorflow", fake_tensorflow())

    @pytest.fixture
    def pause(self, tmp_dir):
        """/a for 20 s, and /b with none from 9 s to 17 s."""
        tenths = [i / 10 for i in range(200)]
        return _values_bag(tmp_dir / "pause.mcap", {"/a": tenths, "/b": tenths[:90] + tenths[170:]})

    @pytest.mark.parametrize("door", ["split", "split a slice", "slice", "dataset", "cli split", "cli slice"])
    def test_times_count_from_the_recordings_start(self, tmp_dir, every_format, caplog, pause, door):
        """Would catch: "/b starts at 7.0 s" for the val split of a bag where
        it starts at 17.0 s, and no word on which split that is."""
        from typer.testing import CliRunner

        from resurrector.cli.main import app
        from resurrector.core.dataset import BagRef, DatasetManager
        from resurrector.core.lerobot_export import export_lerobot
        from resurrector.core.splits import split_export

        bf, out, topics, halves = BagFrame(pause), tmp_dir / "lr", ["/a", "/b"], {"train": 0.5, "val": 0.5}
        if door == "split":
            split_export(bf, topics, out, halves, format="lerobot")
        elif door == "split a slice":
            split_export(bf.time_slice(4, None), topics, out, halves, format="lerobot")
        elif door == "slice":
            export_lerobot([bf.time_slice(10, None)], topics, out)
        elif door == "dataset":
            datasets = DatasetManager(tmp_dir / "index.db")
            datasets.create("d")
            datasets.create_version("d", "1", [BagRef(str(pause), topics=topics, start_time="10s")],
                                    export_format="lerobot")
            datasets.export_version("d", "1", str(tmp_dir / "out"))
            datasets.close()
        else:
            args = ["--split", "train=0.5", "--split", "val=0.5"] if door == "cli split" else ["--start", "10"]
            done = CliRunner().invoke(app, ["export", str(pause), "-t", "/a", "-t", "/b", "-f", "lerobot", *args,
                                            "-o", str(out)])
            assert done.exit_code == 0, done.output
        [said] = [r.getMessage() for r in caplog.records if "/b starts at" in r.getMessage()]
        assert "/b starts at 17.0 s" in said
        assert said.startswith("Split 'val': The episode" if "split" in door else "The episode")

    def test_what_has_no_frame_names_the_split_or_the_bag(self, tmp_dir, every_format):
        """Would catch: "/late starts at 1.0 s, after /early stops at 0.0 s",
        with neither the split nor the bag it is about."""
        from resurrector.core.lerobot_export import export_lerobot
        from resurrector.core.splits import split_export

        tenths = [i / 10 for i in range(100)]
        never = _values_bag(tmp_dir / "never.mcap", {"/early": tenths[:70], "/late": tenths[:5] + tenths[80:]})
        whole = _values_bag(tmp_dir / "whole.mcap", {"/early": tenths, "/late": tenths})
        message = "/late starts at 8.0 s, after /early stops at 6.9 s"
        with pytest.raises(ValueError, match=f"^Split 'val': {message}"):
            split_export(BagFrame(never), ["/early", "/late"], tmp_dir / "s", {"train": 0.5, "val": 0.5}, format="lerobot")
        with pytest.raises(ValueError, match=f"^never.mcap: {message}"):
            export_lerobot([BagFrame(whole), BagFrame(never).time_slice(5, None)], None, tmp_dir / "b")

    @pytest.mark.parametrize("format, file", [("parquet", "file"), ("csv", "file"), ("rlds", "dataset"), ("lerobot", "")])
    def test_a_topic_a_split_lacks_is_named_with_the_split(self, tmp_dir, every_format, caplog, format, file):
        """The other formats' word for the same thing."""
        from resurrector.core.splits import split_export

        tenths = [i / 10 for i in range(100)]
        bag = _values_bag(tmp_dir / "b.mcap", {"/a": tenths, "/b": tenths[:40]})
        try:
            split_export(BagFrame(bag), ["/a", "/b"], tmp_dir / "out", {"train": 0.5, "val": 0.5}, format=format)
        except ValueError as e:
            assert format == "lerobot" and "val has no data on /b" in str(e)
        [said] = [r.getMessage() for r in caplog.records if "no messages" in r.getMessage()]
        assert "/b" in said and "'val'" in said and (not file or f"no {file} written" in said)

    def test_a_split_of_a_slice_without_messages(self, tmp_dir, caplog):
        from resurrector.core.splits import split_export

        tenths = [i / 10 for i in range(101)]
        bag = _values_bag(tmp_dir / "b.mcap", {"/a": tenths, "/b": tenths[:50]})
        split_export(BagFrame(bag).time_slice(2, None), ["/b"], tmp_dir / "out", {"train": 0.75, "val": 0.25})
        assert "Split 'val' (8.000s to 10.000s) has no messages" in caplog.text


class TestSeveralBags:
    times = [i / 30 for i in range(31)]

    @pytest.mark.parametrize("text_first", [True, False])
    @pytest.mark.parametrize("action", [True, False])
    def test_a_skipped_topic_cannot_swap_two_fields(self, tmp_dir, fake_lerobot, text_first, action):
        from resurrector.core.lerobot_export import export_lerobot
        from tests.fixtures.typed_bag import FLOAT, TEXT, write_typed_bag

        def recording(note):
            order = "xy" if note else "yx"
            topics = {"/arm": ("lab/msg/Arm", "".join(f"float64 {c}\n" for c in order)), "/obs": FLOAT}
            rows = [(0, "/arm", {"x": 10.0, "y": 20.0}), (0, "/obs", {"data": 1.0})]
            if note:
                topics["/ARM"] = TEXT  # shares /arm's label, but only in one recording
                rows.append((0, "/ARM", {"data": "go"}))
            path = tmp_dir / ("labeled.mcap" if note else "plain.mcap")
            return BagFrame(write_typed_bag(path, topics, rows))

        bags = [recording(text_first), recording(not text_first)]
        result = export_lerobot(bags, None, tmp_dir / "lr", action_topics=["/arm"] if action else [])
        names = result.action_names if action else result.state_names
        for frame in fake_lerobot.frames:
            values = dict(zip(names, frame["action" if action else "observation.state"]))
            assert values["arm_2/x"] == 10.0 and values["arm_2/y"] == 20.0

    @pytest.mark.parametrize("text_first", [True, False])
    def test_each_episode_lists_its_own_skipped_topics(self, tmp_dir, fake_lerobot, text_first):
        from resurrector.core.lerobot_export import export_lerobot
        from resurrector.core.output_folder import read_listing
        from tests.fixtures.typed_bag import FLOAT, TEXT, write_typed_bag

        rows = [(i * 10**9, "/arm", {"data": float(i)}) for i in range(2)]
        plain = write_typed_bag(tmp_dir / "plain.mcap", {"/arm": FLOAT}, rows)
        labeled = write_typed_bag(tmp_dir / "labeled.mcap", {"/arm": FLOAT, "/note": TEXT},
                                  [*rows, (0, "/note", {"data": "go"})])
        bags = [labeled, plain] if text_first else [plain, labeled]
        result = export_lerobot([BagFrame(p) for p in bags], None, tmp_dir / "lr", fps=1)
        assert (result.episodes, result.frames) == (2, 4)
        listing = read_listing(result.path)
        assert set(listing["topics"]) == {"/arm", "/note"}
        assert listing["skipped_topics"] == [{"topic": "/note", "reason": "no numeric fields", "bag": "labeled.mcap"}]

    def test_bags_that_differ_are_refused_before_encoding(self, tmp_dir, fake_lerobot):
        """Would catch: minutes of video encoding for the first bags, then
        LeRobot's KeyError on the odd one out, with nothing to show."""
        from resurrector.core.exceptions import EpisodeMismatchError
        from resurrector.core.lerobot_export import export_lerobot

        a = _values_bag(tmp_dir / "a.mcap", {"/arm": self.times, "/imu": self.times}, "xy")
        b = _values_bag(tmp_dir / "b.mcap", {"/arm": self.times, "/imu": self.times}, "xy")
        c = _values_bag(tmp_dir / "c.mcap", {"/arm": self.times, "/imu": self.times}, "xyz")
        with pytest.raises(EpisodeMismatchError) as e:
            export_lerobot([BagFrame(p) for p in (a, b, c)], None, tmp_dir / "lr")
        text = str(e.value)
        assert "c.mcap" in text and "also has z on /arm" in text and "b.mcap" not in text
        assert not fake_lerobot.create and not (tmp_dir / "lr").exists()

    def test_the_topics_they_share_are_suggested(self, tmp_dir, fake_lerobot):
        from resurrector.core.exceptions import EpisodeMismatchError
        from resurrector.core.lerobot_export import export_lerobot

        a = _values_bag(tmp_dir / "a.mcap", {"/arm": self.times, "/imu": self.times})
        b = _values_bag(tmp_dir / "b.mcap", {"/arm": self.times, "/imu": self.times[:0]})
        with pytest.raises(EpisodeMismatchError, match=r"has no data on /imu(.|\n)*-t /arm"):
            export_lerobot([BagFrame(a), BagFrame(b)], None, tmp_dir / "lr")

    def test_image_sizes(self, tmp_dir, fake_lerobot):
        from resurrector.core.exceptions import EpisodeMismatchError
        from resurrector.core.lerobot_export import export_lerobot

        bags = [generate_bag(tmp_dir / f"{w}.mcap", BagConfig(duration_sec=0.5, image_width=w)) for w in (64, 80)]
        with pytest.raises(EpisodeMismatchError, match="80x48 instead of 64x48"):
            export_lerobot([BagFrame(b) for b in bags], ["/camera/rgb"], tmp_dir / "lr")
        assert not fake_lerobot.create

    def test_progress_and_a_quiet_encoder(self, tmp_dir, fake_lerobot, monkeypatch):
        """Would catch: a multi-bag export that says nothing for an hour but
        20 SVT-AV1 lines per camera and bag."""
        import os

        from resurrector.core.dataset import BagRef, DatasetManager

        monkeypatch.delenv("SVT_LOG", raising=False)
        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        bags = [_values_bag(tmp_dir / f"{n}.mcap", {"/arm": self.times}) for n in "ab"]
        mgr = DatasetManager(tmp_dir / "idx.db")
        seen = []
        try:
            mgr.create("ds")
            mgr.create_version("ds", "1", [BagRef(path=str(b)) for b in bags], export_format="lerobot")
            mgr.export_version("ds", "1", tmp_dir / "out",
                               on_bag=lambda *a: seen.append((*a, os.environ.get("SVT_LOG"), len(fake_lerobot.frames))))
        finally:
            mgr.close()
        assert seen == [(1, 2, "a.mcap", "1", 0), (2, 2, "b.mcap", "1", 31)]
        assert "SVT_LOG" not in os.environ


class TestABagWithNoMessages:
    """Of a version's several bags, one with nothing in its topics and time
    range is skipped, as in the other formats."""

    times = [i / 30 for i in range(31)]

    @pytest.fixture
    def export(self, tmp_dir, fake_lerobot, monkeypatch):
        from resurrector.core.dataset import BagRef, DatasetManager

        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        bag = str(_values_bag(tmp_dir / "a.mcap", {"/arm": self.times, "/grip": self.times}))

        def run(*slices, topics=("/arm",)):
            mgr = DatasetManager(tmp_dir / "idx.db")
            seen = []
            try:
                mgr.create("ds")
                mgr.create_version("ds", "1", [BagRef(bag, start_time=a, end_time=b) for a, b in slices],
                                   topics=list(topics), export_format="lerobot")
                out = mgr.export_version("ds", "1", tmp_dir / "out", on_bag=lambda *a: seen.append(a))
            finally:
                mgr.close()
            return out, seen

        return run

    def test_is_skipped(self, export, fake_lerobot, caplog):
        """Would catch: one empty bag failing the whole dataset, and a README
        that numbers the episodes after it wrong."""
        out, seen = export((0, 0.5), (50, 60), (0.5, None))
        assert "a.mcap" in caplog.text and "Skipping that bag" in caplog.text
        assert "so it is not in the dataset" not in caplog.text  # it is, from the other bags
        assert seen == [(1, 2, seen[0][2]), (2, 2, seen[1][2])]
        assert [f["observation.state"][0] for f in fake_lerobot.frames] == pytest.approx(
            self.times)
        readme = (out / "README.md").read_text()
        assert "- Episode 0: `a.mcap` (slice: 0" in readme and "- Episode 1: `a.mcap` (slice: 0.5" in readme
        assert "- `a.mcap` (no messages to export, so no episode) (slice: 50" in readme and "Episode 2" not in readme
        assert "one per source bag that has messages" in readme

    def test_nothing_left(self, export, fake_lerobot, tmp_dir):
        from resurrector.core.exceptions import EmptyExportError

        with pytest.raises(EmptyExportError, match="any of the 2 bags"):
            export((50, 60), (70, 80))
        with pytest.raises(EmptyExportError, match="from a.mcap"):
            BagFrame(tmp_dir / "a.mcap").time_slice(50, 60).export(format="lerobot", output=tmp_dir / "o")
        assert not fake_lerobot.create and not (tmp_dir / "o").exists()


class TestWholeNumbers:
    """observation.state and action are float32, which rounds past 2**24."""

    def _bag(self, tmp_dir, rows):
        from tests.fixtures.typed_bag import write_typed_bag

        kinds = {"/n": ("my_msgs/msg/N", "int32 sec\nint64 id\nint32 small\n")}
        return BagFrame(write_typed_bag(tmp_dir / "b.mcap", kinds, [
            (i * 100_000_000, "/n", dict(zip(("sec", "id", "small"), row))) for i, row in enumerate(rows)]))

    def test_rounded_fields_are_named_once(self, tmp_dir, fake_lerobot, caplog):
        """Would catch: a count or an id of 9 digits in every frame a little
        off, with nothing said."""
        from resurrector.core.lerobot_export import export_lerobot

        bag = self._bag(tmp_dir, [(1_700_000_101, 2**25, 2**24 + 1), (1_700_000_102, 0, -5)])
        export_lerobot([bag, bag], ["/n"], tmp_dir / "lr", fps=10)
        said = [r.getMessage() for r in caplog.records if "float32" in r.getMessage()]
        assert len(said) == 1 and "rounds these fields: n/sec, n/small." in said[0] and "Parquet" in said[0]
        assert fake_lerobot.frames[0]["observation.state"].tolist() == [1_700_000_128, 2**25, 2**24]

    def test_nothing_said_when_all_are_exact(self, tmp_dir, fake_lerobot, caplog):
        from resurrector.core.lerobot_export import export_lerobot

        bag = self._bag(tmp_dir, [(2**24, 2**62, -2**24), (3 * 2**28, -2**63, 7)])
        export_lerobot([bag], ["/n"], tmp_dir / "lr", fps=10)
        assert "float32" not in caplog.text


class TestFloats:
    """float32 has seven digits; a GPS fix, a map position and a Unix time have more."""

    @pytest.mark.parametrize("values,rounds", [
        ([48.137154 + i * 1e-6 for i in range(50)], True),            # latitude, 0.1 m a frame, in steps of 0.4 m
        ([5_334_123.25 + i * 0.05 for i in range(50)], True),         # UTM northing in steps of 0.5 m
        ([1_700_000_000.0 + i / 30 for i in range(50)], True),        # a clock in steps of 128 s
        ([0.1 * i for i in range(50)], False),                        # metres driven
        ([100.0 + i * 0.03 + (i % 5) * 1e-9 for i in range(50)], False),
        ([1.5707963 + i % 2 * 1e-12 for i in range(50)], False),      # a simulated joint at rest
        ([100.0] * 40 + [100.0 + i * 0.03 for i in range(10)], False),
        ([101_325.1] * 50, False),                                    # never changes
        ([float("nan"), 1e300, float("inf")], False),                 # another warning's
    ])
    def test_a_field_it_has_too_few_digits_for_is_named(self, tmp_dir, fake_lerobot, caplog, values, rounds):
        """Would catch: a latitude that moves 0.4 m at a time, with nothing said."""
        from resurrector.core.lerobot_export import export_lerobot
        from tests.fixtures.typed_bag import FLOAT, write_typed_bag

        bag = BagFrame(write_typed_bag(tmp_dir / "b.mcap", {"/v": FLOAT}, [
            (i * 100_000_000, "/v", {"data": v}) for i, v in enumerate(values)]))
        export_lerobot([bag], ["/v"], tmp_dir / "o", fps=10)
        assert ("rounds these fields: v/data." in caplog.text) == rounds


@pytest.fixture
def mixed_bag(tmp_dir, fake_lerobot, monkeypatch):
    """Two topics whose names differ only in the first slash, one with text and
    a list of text beside its numbers, and one that is all text."""
    from tests.fixtures.typed_bag import FLOAT, TEXT, write_typed_bag

    monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
    monkeypatch.setattr("resurrector.core.export.dependency_error", lambda f: None)
    monkeypatch.setattr("resurrector.core.export._WARNED", set())
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_dir / "agent"))
    kinds = {"/drive": ("my_msgs/msg/Drive", "float64 v\nstring mode\nuint32 data_length\nstring[] notes\n"),
             "/say": TEXT, "/arm": FLOAT, "arm": FLOAT}
    return write_typed_bag(tmp_dir / "mixed.mcap", kinds, [
        (i * 100_000_000 + k, t,
         {"v": 1.0, "mode": "auto", "data_length": i, "notes": ["a"], "data": "hi" if t == "/say" else 1.0})
        for i in range(20) for k, t in enumerate(kinds)])


def _exported(how: str, bag: Path, out: Path) -> dict:
    """What an export of ``bag`` says it left out, by each way to make one."""
    import json

    from typer.testing import CliRunner

    from resurrector.agent import tools
    from resurrector.cli.main import app
    from resurrector.core.dataset import BagRef, DatasetManager
    from resurrector.core.lerobot_export import export_lerobot
    from resurrector.core.output_folder import read_listing

    if how == "cli":
        ran = CliRunner().invoke(app, ["export", str(bag), "-f", "lerobot", "-o", str(out), "--json", "-"])
        assert ran.exit_code == 0, ran.output
        return json.loads(ran.stdout)
    if how == "agent":
        said = tools.call("export", {"bag": str(bag), "format": "lerobot"})
        assert not any("numeric" in n or "same" in n for n in said.get("notes", []))  # it has fields for both
        return {**said, "fields_left_out": [
            {"topic": t, "fields": [e["field"] for e in said["fields_left_out"] if e["topic"] == t]}
            for t in dict.fromkeys(e["topic"] for e in said["fields_left_out"])]}
    if how == "dataset":
        mgr = DatasetManager(out.with_suffix(".db"))
        try:
            mgr.create("d")
            mgr.create_version("d", "1", [BagRef(str(bag))], export_format="lerobot")
            out = mgr.export_version("d", "1", str(out))
        finally:
            mgr.close()
        assert "names in a frame start with their topic's name. Here:\n\n- `/arm`: `arm/`" in (out / "README.md").read_text()
    elif how == "function":
        export_lerobot([BagFrame(bag)], None, out)
    else:
        BagFrame(bag).export(format="lerobot", output=out, split={"train": 0.5, "val": 0.5} if how == "split" else None)
    listing = read_listing(out)
    return {**listing, "column_prefixes": listing["prefixes"],
            "fields_left_out": [{"topic": t, "fields": list(f)} for t, f in listing["fields_left_out"].items()]}


@pytest.mark.parametrize("how", ["python", "function", "split", "dataset", "cli", "agent"])
def test_what_is_left_out_and_renamed_is_listed(mixed_bag, tmp_dir, fake_lerobot, caplog, how):
    """Would catch: a text field or a text topic missing from the dataset and
    from every list of what is missing, a number called data_length dropped,
    and two topics' fields under one name."""
    said = _exported(how, mixed_bag, tmp_dir / "out")
    assert {(s["topic"], s["reason"]) for s in said["skipped_topics"]} == {("/say", "no numeric fields")}
    assert [(f["topic"], sorted(f["fields"])) for f in said["fields_left_out"]] == [("/drive", ["mode", "notes"])]
    names = fake_lerobot.create[0]["features"]["observation.state"]["names"]
    assert sorted(names) == ["arm/data", "arm_2/data", "drive/data_length", "drive/v"]
    assert said["column_prefixes"] == {"/arm": "arm/", "arm": "arm_2/", "/drive": "drive/", "/say": "say/"}
    [left] = [r.getMessage() for r in caplog.records if "not in the" in r.getMessage() and "/drive" in r.getMessage()]
    assert "2 fields are not in the export: mode (text); notes (1 string: a)" in left


class TestNaN:
    """One NaN makes LeRobot's statistics for that field NaN, and training
    on it normalizes every value to NaN. Nothing was said."""

    def _bag(self, tmp_dir, values):
        from tests.fixtures.typed_bag import write_typed_bag

        kinds = {t: ("my_msgs/msg/F", "float64 a\nfloat64 b\n") for t in ("/s", "/cmd")}
        return write_typed_bag(tmp_dir / "b.mcap", kinds, [
            (i * 100_000_000, t, {"a": 1.0, "b": v}) for i, v in enumerate(values) for t in kinds])

    @pytest.mark.parametrize("value", [float("nan"), float("inf"), 1e300])
    def test_the_fields_are_named_once(self, tmp_dir, fake_lerobot, caplog, value):
        from resurrector.core.lerobot_export import export_lerobot

        bag = BagFrame(self._bag(tmp_dir, [0.5, value, 0.5]))
        export_lerobot([bag, bag], ["/s", "/cmd"], tmp_dir / "lr", fps=10, action_topics=["/cmd"])
        [said] = [r.getMessage() for r in caplog.records if "NaN" in r.getMessage()]
        assert said.startswith("The recording has NaN, infinity or a number beyond float32's 3.4e38 in s/b, cmd/b, and so")

    def test_nothing_said_without_one(self, tmp_dir, fake_lerobot, caplog):
        from resurrector.core.lerobot_export import export_lerobot

        export_lerobot([BagFrame(self._bag(tmp_dir, [0.5, 2.5]))], ["/s"], tmp_dir / "lr", fps=10)
        assert "NaN" not in caplog.text


class TestActionTopics:
    """A policy needs an observation beside each action."""

    times = [i / 30 for i in range(31)]

    @pytest.fixture
    def bag(self, tmp_dir, fake_lerobot, monkeypatch):
        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        return BagFrame(_values_bag(tmp_dir / "b.mcap", {"/arm": self.times, "/cmd": self.times}))

    @pytest.mark.parametrize("format", ["lerobot", "rlds"])
    def test_only_actions_selected(self, bag, tmp_dir, format):
        """Would catch: "No numeric or image data in the selected topics"
        for a topic full of numbers."""
        with pytest.raises(ValueError, match=r"Every selected topic is an action \(/cmd\).*observation.*-t"):
            bag.export(topics=["/cmd"], format=format, sync=True, action_topics=["/cmd"], output=tmp_dir / "o")
        assert not (tmp_dir / "o").exists()

    @pytest.mark.parametrize("split", [None, {"train": 0.5, "val": 0.5}])
    def test_rlds_without_sync(self, bag, tmp_dir, split):
        """Would catch: actions in one dataset and observations in another,
        neither of which can train a policy, reported as a success."""
        with pytest.raises(ValueError, match=r"no step would hold both.*\(/cmd\).*--sync nearest"):
            bag.export(format="rlds", action_topics=["/cmd"], output=tmp_dir / "o", split=split)
        assert not (tmp_dir / "o").exists()

    def test_a_version_is_refused_when_it_is_made(self, bag, tmp_dir):
        from resurrector.core.dataset import BagRef, DatasetManager

        mgr = DatasetManager(tmp_dir / "idx.db")
        try:
            mgr.create("ds")
            for format, topics, what in (("rlds", None, "--sync nearest"), ("lerobot", ["/cmd"], "Every selected")):
                with pytest.raises(ValueError, match=what):
                    mgr.create_version("ds", "1", [BagRef(str(bag.path))], topics=topics, export_format=format,
                                       action_topics=["/cmd"])
            assert mgr.get_dataset("ds")["versions"] == []
        finally:
            mgr.close()

    def test_an_action_topic_need_not_be_selected(self, bag, tmp_dir, fake_lerobot):
        from resurrector.core.export import with_action_topics

        assert with_action_topics(["/arm"], ["/cmd"], "rlds", True) == ["/arm", "/cmd"]
        bag.export(topics=["/arm"], format="lerobot", action_topics=["/cmd"], output=tmp_dir / "o")
        assert set(fake_lerobot.frames[0]) == {"task", "observation.state", "action"}


class TestFps:
    @pytest.mark.parametrize("rate", [0.2, 29.97])
    def test_not_a_whole_number(self, tmp_dir, fake_lerobot, monkeypatch, rate):
        """Would catch: "fps must be a positive integer, got 0" for
        --downsample 0.2, and 29.97 exported as 30 in silence."""
        from typer.testing import CliRunner

        from resurrector.cli.main import app
        from resurrector.core.lerobot_export import export_lerobot

        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        bag = _values_bag(tmp_dir / "b.mcap", {"/arm": [0.0, 1.0]})
        r = CliRunner().invoke(app, ["export", str(bag), "-f", "lerobot", "--downsample", str(rate),
                                     "-o", str(tmp_dir / "o")], env={"COLUMNS": "300"})
        assert r.exit_code == 1 and not (tmp_dir / "o").exists()
        assert "--downsample" in r.output and f"a whole number of 1 or more, not {rate}" in " ".join(r.output.split())
        with pytest.raises(ValueError, match="^fps sets"):
            export_lerobot([BagFrame(bag)], None, tmp_dir / "o", fps=rate)


class TestLogLines:
    """LeRobot calls logging.info() and the like."""

    def _stderr(self, tmp_dir, code: str) -> list[str]:
        """Of a script that imports a LeRobot that logs as the real one does."""
        import os
        import subprocess

        folder = tmp_dir / "lerobot" / "datasets"
        folder.mkdir(parents=True)
        for package in (folder, folder.parent):  # so an installed LeRobot doesn't win
            (package / "__init__.py").touch()
        (folder / "lerobot_dataset.py").write_text(
            "import logging\nlogging.info('hi')\nlogging.warning('theirs')\nclass LeRobotDataset: pass\n")
        env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(tmp_dir), str(Path(__file__).parent.parent)])}
        script = f"""
import logging
from resurrector.core.lerobot_export import import_lerobot_dataset
{code}
import_lerobot_dataset()
logging.getLogger("resurrector.x").warning("ours")
assert not logging.getLogger().handlers
"""
        r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, env=env)
        assert r.returncode == 0, r.stderr
        return r.stderr.splitlines()

    def test_our_warnings_look_the_same_after_lerobot(self, tmp_dir):
        """Would catch: "WARNING:resurrector.core.lerobot_export:Topic /js: ..."
        in the terminal, where the other formats print the message alone."""
        assert self._stderr(tmp_dir, "") == ["theirs", "ours"]

    def test_logging_set_up_by_the_caller_is_left_alone(self, tmp_dir):
        """With --log-file or a handler of ours, a warning isn't printed twice."""
        setup = "from resurrector.logging_config import setup_logging; setup_logging()"
        theirs, ours = self._stderr(tmp_dir, setup)
        assert theirs == "theirs" and ours.endswith("[WARNING] resurrector.x: ours")


def test_what_does_not_decode_is_counted_once(tmp_dir, fake_lerobot, caplog):
    """An export reads each topic twice. Would catch: twice the failures in
    its JSON, and each reported twice."""
    from resurrector.core.lerobot_export import export_lerobot
    from resurrector.ingest.parser import DECODE_FAILURES
    from tests.fixtures.clash_bag import write_clash_bag

    bag = BagFrame(write_clash_bag(tmp_dir / "b.mcap"))
    failures: dict = {}
    token = DECODE_FAILURES.set(failures)
    try:
        export_lerobot([bag], ["/a_b"], tmp_dir / "lr")
    finally:
        DECODE_FAILURES.reset(token)
    assert {t: n for t, (n, _) in failures.items()} == {"sensor_msgs/msg/JointState": 7}
    assert caplog.text.count("failed to decode") == 1


def test_stats_have_a_stable_order(tmp_dir):
    """LeRobot writes meta/stats.json from a set. Would catch: another
    manifest hash for the same dataset on every export."""
    import json

    from resurrector.core.lerobot_export import _sort_stats

    (tmp_dir / "meta").mkdir()
    texts = []
    for order in (["b", "a"], ["a", "b"]):
        (tmp_dir / "meta" / "stats.json").write_text(json.dumps({k: {"min": 0, "max": 1} for k in order}))
        _sort_stats(tmp_dir)
        texts.append((tmp_dir / "meta" / "stats.json").read_text())
    assert texts[0] == texts[1] and json.loads(texts[0])["a"] == {"min": 0, "max": 1}


class TestGuardsRunBeforeLeRobot:
    """Frame guards refuse a camera before ``LeRobotDataset.create`` runs.

    The real-LeRobot tests below can't see the order: on any error the
    exporter's cleanup deletes the output directory, so "output dir doesn't
    exist" holds whether the guard ran before or after create(). These
    tests record create() itself.
    """

    def test_positive_control_create_is_recorded(self, tmp_dir, fake_lerobot):
        from resurrector.core.lerobot_export import export_lerobot

        bag = generate_bag(tmp_dir / "ok.mcap", BagConfig(duration_sec=1.0))
        export_lerobot([BagFrame(bag)], ["/camera/rgb"], tmp_dir / "lr")
        assert len(fake_lerobot.create) == 1
        assert fake_lerobot.frames[0]["observation.images.camera_rgb"].shape == (48, 64, 3)

    @pytest.mark.parametrize("h,w,use_videos", [(48, 2, True), (1, 8, True), (3, 16, False)])
    def test_shape_guard_raises_before_create(self, tmp_dir, fake_lerobot, h, w, use_videos):
        """Would catch: check_frame_shape moved after LeRobotDataset.create
        (every output-dir assertion still passes in that order)."""
        from resurrector.core.lerobot_export import export_lerobot

        bag = generate_bag(tmp_dir / "b.mcap",
                           BagConfig(duration_sec=1.0, image_height=h, image_width=w))
        with pytest.raises(LeRobotFrameShapeError, match=rf"{h}x{w} \(height x width\)"):
            export_lerobot([BagFrame(bag)], ["/camera/rgb"], tmp_dir / "lr",
                           use_videos=use_videos)
        assert fake_lerobot.create == []
        assert not (tmp_dir / "lr").exists()

    @pytest.mark.parametrize("site", ["export", "split", "function", "version"])
    def test_a_rate_the_video_encoder_does_not_take(self, tmp_dir, fake_lerobot, site, monkeypatch):
        """Would catch: every frame of a bag read and written, then "Invalid argument: avcodec_open2"."""
        from resurrector.core.dataset import BagRef, DatasetManager
        from resurrector.core.lerobot_export import export_lerobot

        monkeypatch.setattr("resurrector.core.export.require_export_dependencies", lambda f: None)
        path = generate_bag(tmp_dir / "b.mcap", BagConfig(duration_sec=0.2))
        bag, out, cam, imu = BagFrame(path), tmp_dir / "lr", "/camera/rgb", "/imu/data"

        def export(topics, fps, version="1"):
            if site == "function":
                return export_lerobot([bag], topics, out, fps=fps)
            if site != "version":
                split = {"split": {"a": 0.5, "b": 0.5}} if site == "split" else {}
                return bag.export(topics, format="lerobot", output=out, downsample_hz=fps, overwrite=True, **split)
            mgr = DatasetManager(tmp_dir / "index.db")
            try:
                if mgr.get_dataset("ds") is None:
                    mgr.create("ds")
                mgr.create_version("ds", f"{version}-{fps}", [BagRef(str(path))], topics=topics, export_format="lerobot",
                                   downsample_hz=fps)
            finally:
                mgr.close()

        with pytest.raises(ValueError, match="at most 240 frames per second, not 241, and /camera/rgb would be video"):
            export([imu, cam], 241)
        assert fake_lerobot.create == [] and not out.exists()
        export([cam], 240)
        if site != "function":
            export([imu], 1000, "2")

    def test_one_by_one_message_names_the_exported_bag(self, tmp_dir, fake_lerobot):
        from resurrector.core.lerobot_export import export_lerobot

        bag = generate_bag(tmp_dir / "demo_20260101.mcap",
                           BagConfig(duration_sec=1.0, image_height=1, image_width=1))
        with pytest.raises(LeRobotFrameShapeError) as exc:
            export_lerobot([BagFrame(bag)], ["/camera/rgb"], tmp_dir / "lr")
        assert f"regenerate it with `resurrector demo -o {bag}`" in str(exc.value)
        assert fake_lerobot.create == []

    def test_one_by_one_message_spares_a_bag_from_another_writer(self, tmp_dir, fake_lerobot):
        from PIL import Image

        from resurrector.core.lerobot_export import export_lerobot

        bag = _png_camera_bag(tmp_dir / "robot_run.mcap", Image.new("RGB", (1, 1)))
        with pytest.raises(LeRobotFrameShapeError, match=r"1x1 \(height x width\)") as exc:
            export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert "resurrector demo" not in str(exc.value)
        assert fake_lerobot.create == []

    def test_sixteen_bit_png_refused_before_create(self, tmp_dir, fake_lerobot):
        """A 16-bit grayscale PNG (how compressed_image_transport stores
        16UC1 depth and mono16) decodes to uint16. Would catch: the cast
        that exported 300 as 44 and 40000 as 64."""
        from PIL import Image

        from resurrector.core.lerobot_export import export_lerobot

        bag = _png_camera_bag(tmp_dir / "depth.mcap",
                              Image.fromarray(_halves(np.uint16, 300, 40000)))
        with pytest.raises(LeRobotFrameFormatError, match=r"'/cam' has uint16 frames"):
            export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert fake_lerobot.create == []
        assert not (tmp_dir / "lr").exists()

    @pytest.mark.parametrize("encoding", ["mono16", "16UC1", "rgb16"])
    def test_raw_16_bit_frames_are_refused(self, tmp_dir, fake_lerobot, encoding):
        """Would catch: 16-bit depth squeezed into 8-bit video, or the bare
        "No decodable frame on /cam at or before 1700000000000000000"."""
        from resurrector.core.lerobot_export import export_lerobot

        ch = 3 if encoding == "rgb16" else 1
        arr = np.full((48, 64, ch), 40000, np.uint16).squeeze()
        bag = _raw_camera_bag(tmp_dir / "raw.mcap", encoding, arr)
        with pytest.raises(ValueError, match=r"'/cam' has uint16 frames"):
            export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert fake_lerobot.create == []
        assert not (tmp_dir / "lr").exists()

    @pytest.mark.parametrize("good_first", [0, 5])
    def test_unknown_encoding_is_named(self, tmp_dir, fake_lerobot, good_first):
        """Would catch: frames nothing here can read turning into copies of
        the last good one, or into "no decodable frame"."""
        from resurrector.core.exceptions import UnsupportedImageEncodingError
        from resurrector.core.lerobot_export import export_lerobot

        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        bag = _raw_frames_bag(tmp_dir / "nv21.mcap",
                              [("rgb8", rgb, 0)] * good_first + [("nv21", rgb, 0)] * 5)
        with pytest.raises(UnsupportedImageEncodingError, match="'nv21'"):
            export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert not (tmp_dir / "lr").exists()

    def test_unreadable_encoding_after_good_frames_is_refused(self, tmp_dir, fake_lerobot):
        """Would catch: rgb8 frames then mono16 ones exporting without a
        word, every frame after the switch a copy of the last rgb8 one."""
        from resurrector.core.lerobot_export import export_lerobot

        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        depth = np.full((48, 64), 40000, np.uint16)
        bag = _raw_frames_bag(tmp_dir / "mixed.mcap",
                              [("rgb8", rgb, 0)] * 5 + [("mono16", depth, 0)] * 5)
        with pytest.raises(ValueError, match=r"'/cam' has uint16 frames"):
            export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert not (tmp_dir / "lr").exists()

    def test_damaged_frame_is_replaced_and_counted(self, tmp_dir, fake_lerobot, caplog):
        """A cut-off rgb8 frame takes the frame before it, and the export
        says so. Would catch: the substitution happening silently."""
        from resurrector.core.lerobot_export import export_lerobot

        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        bag = _raw_frames_bag(tmp_dir / "cut.mcap",
                              [("rgb8", rgb, 0)] * 3 + [("rgb8", rgb, 100)] + [("rgb8", rgb, 0)] * 3)
        export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert "1 frame(s) on /cam didn't decode (first at 0.30 s)" in caplog.text
        caplog.clear()
        export_lerobot([BagFrame(bag).time_slice(0.2, None)], ["/cam"], tmp_dir / "slice")
        assert "1 frame(s) on /cam didn't decode (first at 0.30 s)" in caplog.text

    def test_frame_with_no_encoding_counts_as_damaged(self, tmp_dir, fake_lerobot, caplog):
        """A frame whose header didn't parse has no encoding at all. Would
        catch: that frame failing the export as an "unreadable encoding
        None" instead of taking the frame before it."""
        from resurrector.core.lerobot_export import export_lerobot

        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        bag = _raw_frames_bag(tmp_dir / "noenc.mcap",
                              [("rgb8", rgb, 0)] * 3 + [("", rgb, 0)] + [("rgb8", rgb, 0)] * 3)
        export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        assert "1 frame(s) on /cam didn't decode" in caplog.text

    def test_time_split_skips_a_window_with_no_frames(self, tmp_dir, fake_lerobot, monkeypatch):
        """Would catch: a LeRobot time split failing whole on a window with
        no messages ("None of the selected topics contain messages")."""
        from resurrector.core import export as export_module
        from resurrector.core.splits import split_export

        monkeypatch.setattr(export_module, "require_export_dependencies", lambda f: None)
        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        bag = _raw_camera_bag(tmp_dir / "cam.mcap", "rgb8", rgb)  # frames at 0..400 ms
        bf = BagFrame(bag)
        out = tmp_dir / "split"
        gap = 0.005 / bf.duration_sec  # 240-245 ms: between two frames
        split_export(bag_frame=bf, topics=["/cam"], output=out,
                     split={"a": 0.6, "gap": gap, "b": 0.4 - gap}, strategy="time", format="lerobot")
        assert len(fake_lerobot.create) == 2
        assert not (out / "gap").exists()

    @pytest.mark.parametrize("last, said", [
        ({"/e": None}, "val has no data on /e"),
        ({"/e": [1.0, 2.0]}, r"val also has data\.1 on /e"),
    ], ids=["a topic stops", "a list grows"])
    def test_splits_have_the_same_fields_or_nothing_is_written(self, tmp_dir, fake_lerobot, monkeypatch, last, said):
        """Would catch: a train split with two state fields next to a val
        split with one, so the policy trained on it can't be run on val."""
        from resurrector.core import export as export_module
        from resurrector.core.exceptions import EpisodeMismatchError

        monkeypatch.setattr(export_module, "require_export_dependencies", lambda f: None)
        bag = BagFrame(_lists_bag(tmp_dir / "b.mcap", [{"/a": [1.0], "/e": [1.0]}] * 50 + [{"/a": [1.0], **last}] * 50))
        with pytest.raises(EpisodeMismatchError, match=f"Compared with train, {said}.*Nothing was exported.*-t /a "):
            bag.export(["/a", "/e"], format="lerobot", output=str(tmp_dir / "o"), split={"train": 0.5, "val": 0.5})
        assert fake_lerobot.create == [] and not (tmp_dir / "o").exists()
        bag.export(["/a"], format="lerobot", output=str(tmp_dir / "o"), split={"train": 0.5, "val": 0.5})
        assert len(fake_lerobot.create) == 2

    def test_splits_have_their_fields_in_one_order(self, tmp_dir, fake_lerobot, monkeypatch):
        """Would catch: two topics' fields swapped between train and val,
        because val saw them in another order."""
        from resurrector.core import export as export_module, lerobot_export

        monkeypatch.setattr(export_module, "require_export_dependencies", lambda f: None)
        plan = lerobot_export._plan_episode

        def swapped(bf, *args):
            ep = plan(bf, *args)
            if ep.grid[0] > bf.metadata.start_time_ns + 2_000_000_000:
                ep = lerobot_export.replace(ep, state=ep.state[:, ::-1], state_names=ep.state_names[::-1])
            return ep

        monkeypatch.setattr(lerobot_export, "_plan_episode", swapped)
        bag = BagFrame(_lists_bag(tmp_dir / "b.mcap", [{"/a": [1.0], "/e": [2.0]}] * 100))
        bag.export(["/a", "/e"], format="lerobot", output=str(tmp_dir / "o"), split={"train": 0.5, "val": 0.5})
        train, val = fake_lerobot.create
        assert train["features"] == val["features"]
        assert {tuple(f["observation.state"]) for f in fake_lerobot.frames} == {(1.0, 2.0)}

    def test_bag_export_with_topics_none_takes_every_topic(self, tmp_dir, fake_lerobot, monkeypatch):
        """Would catch: TypeError 'NoneType' object is not iterable from
        the new topic check (topics=None meant every topic before)."""
        from resurrector.core import export as export_module
        from resurrector.core.export import Exporter

        monkeypatch.setattr(export_module, "require_export_dependencies", lambda f: None)
        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        bag = _raw_camera_bag(tmp_dir / "cam.mcap", "rgb8", rgb)
        Exporter().export(bag_frame=BagFrame(bag), topics=None, format="lerobot",
                          output_dir=str(tmp_dir / "lr"))
        assert "observation.images.cam" in fake_lerobot.frames[0]

    def test_raw_helper_control_rgb8_decodes(self, tmp_dir, fake_lerobot):
        """Control for the test above: the same writer with rgb8 exports."""
        from resurrector.core.lerobot_export import export_lerobot

        rgb = np.dstack([_halves(np.uint8, 10, 200)] * 3)
        export_lerobot([BagFrame(_raw_camera_bag(tmp_dir / "raw.mcap", "rgb8", rgb))],
                       ["/cam"], tmp_dir / "lr")
        frame = fake_lerobot.frames[0]["observation.images.cam"]
        assert frame[0, 0].tolist() == [10, 10, 10] and frame[0, -1].tolist() == [200, 200, 200]

    def test_gray_alpha_png_exports_as_gray_rgb(self, tmp_dir, fake_lerobot):
        from PIL import Image

        from resurrector.core.lerobot_export import export_lerobot

        la = np.stack([_halves(np.uint8, 50, 200), np.full((48, 64), 128, np.uint8)], -1)
        bag = _png_camera_bag(tmp_dir / "la.mcap", Image.fromarray(la, "LA"))
        export_lerobot([BagFrame(bag)], ["/cam"], tmp_dir / "lr")
        feats = fake_lerobot.create[0]["features"]
        assert feats["observation.images.cam"]["shape"] == (48, 64, 3)
        frame = fake_lerobot.frames[0]["observation.images.cam"]
        assert frame[0, 0].tolist() == [50, 50, 50] and frame[0, -1].tolist() == [200, 200, 200]


class TestImageSpillCleanup:
    """LeRobot spills camera frames to ``images/<camera>/episode-N/`` and
    deletes each episode directory once its PNGs are encoded to video (or,
    in image mode, embedded in the data parquet), but leaves the per-camera
    directories."""

    def test_removes_only_empty_image_dirs(self, tmp_dir):
        from resurrector.core.lerobot_export import _remove_empty_image_dirs

        images = tmp_dir / "images"
        (images / "observation.images.cam_a" / "episode-000000").mkdir(parents=True)
        (images / "observation.images.cam_b").mkdir()
        kept = images / "observation.images.cam_c" / "episode-000000"
        kept.mkdir(parents=True)
        (kept / "frame-000000.png").write_bytes(b"png")
        (tmp_dir / "videos").mkdir()  # outside images/: never touched

        _remove_empty_image_dirs(tmp_dir)

        assert not (images / "observation.images.cam_a").exists()
        assert not (images / "observation.images.cam_b").exists()
        assert (kept / "frame-000000.png").read_bytes() == b"png"
        assert (tmp_dir / "videos").is_dir()

    def test_drops_images_dir_once_empty(self, tmp_dir):
        from resurrector.core.lerobot_export import _remove_empty_image_dirs

        (tmp_dir / "images" / "observation.images.cam_a").mkdir(parents=True)
        _remove_empty_image_dirs(tmp_dir)
        assert not (tmp_dir / "images").exists()

    def test_no_images_dir_is_a_no_op(self, tmp_dir):
        from resurrector.core.lerobot_export import _remove_empty_image_dirs

        _remove_empty_image_dirs(tmp_dir)
        assert list(tmp_dir.iterdir()) == []


# -------------------------------------------- round-trip through real LeRobot

def _lerobot():
    return pytest.importorskip("lerobot.datasets.lerobot_dataset")


def _load(root: Path):
    return _lerobot().LeRobotDataset(repo_id=f"local/{root.name}", root=root)


class TestLeRobotRoundTrip:
    def test_preset_export_loads_in_lerobot(self, tmp_dir, sample_bag):
        _lerobot()
        out = tmp_dir / "lr"
        BagFrame(sample_bag).export(preset="lerobot", output=str(out), task="pick cube")
        ds = _load(out)

        assert ds.num_episodes == 1
        assert isinstance(ds.fps, int) and ds.fps == 30
        assert ds.num_frames > 60  # ~3 s at 30 fps

        f = ds[5]
        assert f["task"] == "pick cube"
        assert f["observation.state"].dtype.is_floating_point
        names = ds.meta.features["observation.state"]["names"]
        assert len(names) == f["observation.state"].shape[0]
        assert any(n.startswith("imu/data/") for n in names)
        assert not any("frame_id" in n or "stamp" in n for n in names)

        cams = [k for k in ds.meta.features if k.startswith("observation.images.")]
        assert "observation.images.camera_rgb" in cams
        assert f["observation.images.camera_rgb"].shape[0] == 3  # CHW

        ts = [float(ds[i]["timestamp"]) for i in range(10)]
        assert np.allclose(np.diff(ts), 1 / 30, atol=1e-6)

    def test_state_values_match_source_bag(self, tmp_dir, sample_bag):
        """Frame k holds the latest source sample at or before grid time k.

        30 fps against 200 Hz IMU puts most grid points *between* samples,
        so a forward/nearest resampler would produce different values; the
        test asserts it is checking such frames, otherwise it couldn't tell
        causal from non-causal resampling apart.
        """
        _lerobot()
        out = tmp_dir / "lr"
        bf = BagFrame(sample_bag)
        bf.export(format="lerobot", topics=["/imu/data", "/joint_states"],
                  output=str(out), downsample_hz=30)
        ds = _load(out)
        names = ds.meta.features["observation.state"]["names"]
        col = names.index("imu/data/linear_acceleration.x")

        imu = bf["/imu/data"].to_polars().sort("timestamp_ns")
        joints = bf["/joint_states"].to_polars()
        t0 = max(int(imu["timestamp_ns"].min()), int(joints["timestamp_ns"].min()))
        grid = build_grid(t0, min(int(imu["timestamp_ns"].max()),
                                  int(joints["timestamp_ns"].max())), 30)
        assert ds.num_frames == len(grid)
        g = pl.DataFrame({"timestamp_ns": grid})
        src = imu.select("timestamp_ns", "linear_acceleration.x")
        back = g.join_asof(src, on="timestamp_ns", strategy="backward")["linear_acceleration.x"].to_numpy()
        fwd = g.join_asof(src, on="timestamp_ns", strategy="forward")["linear_acceleration.x"].to_numpy()

        frames = [1, 2, 7, len(grid) // 2, len(grid) - 2]
        assert sum(back[k] != fwd[k] for k in frames) >= 3, "test data can't distinguish strategies"
        for k in frames:
            assert float(ds[k]["observation.state"][col]) == pytest.approx(back[k], rel=1e-5, abs=1e-6)

    def test_action_topics_split_out(self, tmp_dir, sample_bag):
        _lerobot()
        out = tmp_dir / "lr"
        BagFrame(sample_bag).export(
            format="lerobot", topics=["/imu/data", "/joint_states"],
            output=str(out), action_topics=["/joint_states"],
        )
        ds = _load(out)
        state = ds.meta.features["observation.state"]["names"]
        action = ds.meta.features["action"]["names"]
        assert all(n.startswith("joint_states/") for n in action)
        assert not any(n.startswith("joint_states/") for n in state)
        assert ds[0]["action"].shape[0] == len(action)

    def test_camera_pixels_survive(self, tmp_dir, sample_bag):
        """Decoded video frame ≈ source image (lossy codec, so tolerance)."""
        _lerobot()
        out = tmp_dir / "lr"
        bf = BagFrame(sample_bag)
        bf.export(format="lerobot", topics=["/camera/rgb"], output=str(out))
        ds = _load(out)
        _, src = next(iter(bf["/camera/rgb"].iter_images()))
        got = (ds[0]["observation.images.camera_rgb"].permute(1, 2, 0).numpy() * 255)
        assert got.shape == src.shape
        assert np.abs(got - src.astype(np.float32)).mean() < 20

    def test_multi_bag_dataset_has_one_episode_per_bag(self, tmp_dir):
        _lerobot()
        from resurrector.core.dataset import BagRef, DatasetManager

        a = generate_bag(tmp_dir / "a.mcap", BagConfig(duration_sec=2.0))
        b = generate_bag(tmp_dir / "b.mcap", BagConfig(duration_sec=2.0))
        mgr = DatasetManager(tmp_dir / "idx.db")
        mgr.create("pick")
        mgr.create_version(
            "pick", "1.0", [BagRef(path=str(a)), BagRef(path=str(b))],
            topics=["/imu/data", "/joint_states"], export_format="lerobot",
        )
        root = mgr.export_version("pick", "1.0", str(tmp_dir / "datasets"))
        ds = _load(Path(root))
        assert ds.num_episodes == 2
        assert (Path(root) / "manifest.json").exists()

    def test_unguarded_script_under_spawn_with_two_cameras(self, tmp_dir, sample_bag):
        """The documented one-liner must work from a plain script on macOS.

        Would catch: LeRobot's parallel video encoding (a process pool when a
        bag has 2+ cameras) under the spawn start method — macOS/Windows
        default, Linux forkserver on 3.14+ — re-importing the user's
        unguarded __main__, which re-ran the export and died with
        BrokenProcessPool. Forced to spawn here so the Linux CI job covers it.
        """
        import subprocess
        import textwrap

        _lerobot()
        out = tmp_dir / "lr_spawn"
        script = tmp_dir / "user_script.py"
        script.write_text(textwrap.dedent(f"""
            import multiprocessing
            multiprocessing.set_start_method("spawn", force=True)
            from resurrector.core.bag_frame import BagFrame
            BagFrame({str(sample_bag)!r}).export(preset="lerobot", output={str(out)!r})
        """))
        proc = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, proc.stderr[-2000:]
        # Hugging Face's bar and the video encoder's lines aren't ours to show.
        assert "Map:" not in proc.stderr and "Svt[info]" not in proc.stderr, proc.stderr[-2000:]
        ds = _load(out)
        cams = [k for k in ds.meta.features if k.startswith("observation.images.")]
        assert len(cams) >= 2, f"test needs a multi-camera bag to exercise the pool, got {cams}"
        assert ds.num_frames > 0

    def test_existing_output_dir_is_refused(self, tmp_dir, sample_bag):
        _lerobot()
        out = tmp_dir / "lr"
        out.mkdir()
        (out / "old.parquet").write_text("previous export")
        with pytest.raises(FileExistsError):
            BagFrame(sample_bag).export(preset="lerobot", output=str(out))
        assert (out / "old.parquet").exists()

    def test_no_empty_image_dirs_left_behind(self, tmp_dir, sample_bag):
        """Would catch: empty ``images/observation.images.*`` directories
        left in every video export after LeRobot encoded and deleted the
        spilled PNGs."""
        _lerobot()
        out = tmp_dir / "lr"
        BagFrame(sample_bag).export(preset="lerobot", output=str(out))
        empty = [str(p.relative_to(out)) for p in out.rglob("*")
                 if p.is_dir() and not any(p.iterdir())]
        assert empty == []
        assert not (out / "images").exists()
        ds = _load(out)
        assert any(k.startswith("observation.images.") for k in ds.meta.features)
        assert ds[0]["observation.images.camera_rgb"].shape[0] == 3

    def test_image_mode_dataset_still_loads(self, tmp_dir, sample_bag):
        """``use_videos=False``: LeRobot embeds each frame's PNG bytes in
        ``data/*.parquet`` and deletes the spilled PNGs, so ``images/`` is
        left empty in image mode too. The frames load from the parquet."""
        _lerobot()
        import pyarrow.parquet as pq

        from resurrector.core.lerobot_export import export_lerobot

        out = tmp_dir / "lr_img"
        export_lerobot([BagFrame(sample_bag)], ["/imu/data", "/camera/rgb"], out,
                       use_videos=False)
        empty = [str(p.relative_to(out)) for p in out.rglob("*")
                 if p.is_dir() and not any(p.iterdir())]
        assert empty == []
        cell = pq.read_table(next((out / "data").rglob("*.parquet")),
                             columns=["observation.images.camera_rgb"]).column(0)[0].as_py()
        assert cell["bytes"][:8] == b"\x89PNG\r\n\x1a\n"
        ds = _load(out)
        assert ds.meta.features["observation.images.camera_rgb"]["dtype"] == "image"
        assert ds[0]["observation.images.camera_rgb"].shape[0] == 3

    def test_one_pixel_high_camera_refused_before_writing(self, tmp_dir):
        """Would catch: 1x1 placeholder demo frames (and any 1-pixel-high
        camera) ending the export in a raw FileNotFoundError from LeRobot's
        image writer instead of a message naming the topic."""
        _lerobot()
        bag = generate_bag(tmp_dir / "flat.mcap",
                           BagConfig(duration_sec=1.0, image_height=1, image_width=8))
        out = tmp_dir / "lr"
        with pytest.raises(LeRobotFrameShapeError, match=r"1x8 \(height x width\)"):
            BagFrame(bag).export(preset="lerobot", output=str(out))
        assert not out.exists()

    def test_real_create_not_called_when_guard_raises(self, tmp_dir, sample_bag, monkeypatch):
        """Same order check as TestGuardsRunBeforeLeRobot, through
        BagFrame.export with the installed LeRobotDataset.create wrapped."""
        LeRobotDataset = _lerobot().LeRobotDataset
        real = LeRobotDataset.create
        created = []

        def spy(cls, *args, **kwargs):
            created.append(kwargs.get("root"))
            return real(*args, **kwargs)

        monkeypatch.setattr(LeRobotDataset, "create", classmethod(spy))
        bad = generate_bag(tmp_dir / "flat.mcap",
                           BagConfig(duration_sec=1.0, image_height=1, image_width=8))
        with pytest.raises(LeRobotFrameShapeError):
            BagFrame(bad).export(preset="lerobot", output=str(tmp_dir / "lr_bad"))
        assert created == []

        BagFrame(sample_bag).export(format="lerobot", topics=["/imu/data", "/camera/rgb"],
                                    output=str(tmp_dir / "lr_ok"))
        # The spy sees a real create, in the hidden folder the export moves out of.
        assert [Path(c).parent.parent for c in created] == [tmp_dir / "lr_ok"]

    def test_gray_alpha_and_sixteen_bit_pngs(self, tmp_dir):
        """Gray+alpha PNG frames round-trip exactly as gray RGB in image
        mode (before: FileNotFoundError from LeRobot); 16-bit PNG frames
        are refused (before: exported wrapped, 300 -> 44)."""
        _lerobot()
        from PIL import Image

        from resurrector.core.lerobot_export import export_lerobot

        la = np.stack([_halves(np.uint8, 50, 200), np.full((48, 64), 128, np.uint8)], -1)
        bag = _png_camera_bag(tmp_dir / "la.mcap", Image.fromarray(la, "LA"))
        out = tmp_dir / "lr_la"
        export_lerobot([BagFrame(bag)], ["/cam"], out, use_videos=False)
        got = (_load(out)[0]["observation.images.cam"].permute(1, 2, 0).numpy() * 255).round()
        assert got[0, 0].tolist() == [50, 50, 50] and got[0, -1].tolist() == [200, 200, 200]

        depth = _png_camera_bag(tmp_dir / "d.mcap", Image.fromarray(_halves(np.uint16, 300, 40000)))
        with pytest.raises(LeRobotFrameFormatError):
            export_lerobot([BagFrame(depth)], ["/cam"], tmp_dir / "lr_d", use_videos=False)
        assert not (tmp_dir / "lr_d").exists()

    def test_cli_reports_bad_frame_shape_in_one_line(self, tmp_dir):
        from typer.testing import CliRunner
        from resurrector.cli.main import app

        _lerobot()
        bag = generate_bag(tmp_dir / "flat.mcap",
                           BagConfig(duration_sec=1.0, image_height=1, image_width=1))
        result = CliRunner().invoke(
            app, ["export", str(bag), "--preset", "lerobot", "-o", str(tmp_dir / "out")],
            env={"COLUMNS": "2000"},
        )
        assert result.exit_code == 1
        assert isinstance(result.exception, SystemExit), repr(result.exception)
        assert "Export failed" in result.output
        assert f"regenerate it with `resurrector demo -o {bag}`" in result.output, result.output
        assert not (tmp_dir / "out").exists()

    def test_three_pixel_high_image_mode_refused(self, tmp_dir):
        """Would catch: image mode quietly storing 3-pixel-high frames
        transposed (LeRobot treats them as channels-first)."""
        _lerobot()
        from resurrector.core.lerobot_export import export_lerobot

        bag = generate_bag(tmp_dir / "strip.mcap",
                           BagConfig(duration_sec=1.0, image_height=3, image_width=16))
        out = tmp_dir / "lr_img"
        with pytest.raises(LeRobotFrameShapeError, match="channels-first"):
            export_lerobot([BagFrame(bag)], ["/camera/rgb"], out, use_videos=False)
        assert not out.exists()

    def test_narrow_camera_refused_for_video_but_kept_as_images(self, tmp_dir):
        """Video mode refuses a frame its encoder can't take (without the
        guard: an encoder error for widths under 4, a hang for narrow
        frames); image mode stores the same frames exactly, so the guard
        doesn't refuse what LeRobot handles."""
        _lerobot()
        from resurrector.core.lerobot_export import export_lerobot

        bag = generate_bag(tmp_dir / "narrow.mcap",
                           BagConfig(duration_sec=1.0, image_height=48, image_width=2))
        bf = BagFrame(bag)
        with pytest.raises(LeRobotFrameShapeError, match="use_videos=False"):
            export_lerobot([bf], ["/camera/rgb"], tmp_dir / "lr_vid")
        assert not (tmp_dir / "lr_vid").exists()

        out = tmp_dir / "lr_img"
        export_lerobot([bf], ["/camera/rgb"], out, use_videos=False)
        ds = _load(out)
        _, src = next(iter(bf["/camera/rgb"].iter_images()))
        got = (ds[0]["observation.images.camera_rgb"].permute(1, 2, 0).numpy() * 255).round()
        assert got.shape == src.shape == (48, 2, 3)
        assert np.array_equal(got.astype(np.uint8), src)

    def test_publish_card_for_bare_export(self, tmp_dir, sample_bag):
        """Would catch: the HF card for a bare `export --preset lerobot` dir
        (no dataset_config.json, no manifest.json) saying 'Source bags 0 |
        Topics 0 | Data files 0'. Checked against the meta/info.json the
        installed LeRobot actually writes."""
        _lerobot()
        from resurrector.core.publish import build_dataset_card

        out = tmp_dir / "lr"
        BagFrame(sample_bag).export(preset="lerobot", output=str(out))
        ds = _load(out)
        card = build_dataset_card(out, "me/lr")
        assert "| Format | `lerobot` |" in card
        assert "| Episodes | 1 |" in card
        assert f"| Frames | {ds.num_frames} |" in card
        assert "| Frame rate | 30 fps |" in card
        for zero in ("| Source bags | 0 |", "| Topics | 0 |", "| Data files | 0 |"):
            assert zero not in card
        n_state = len(ds.meta.features["observation.state"]["names"])
        assert f"| `observation.state` | float32 | {n_state} |" in card
        assert "| `observation.images.camera_rgb` | video |" in card
