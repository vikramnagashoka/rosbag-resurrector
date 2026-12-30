"""LeRobot dataset export via LeRobot's own writer.

The pre-v0.8.4 exporter hand-rolled a LeRobot v2.0 directory layout. Current
LeRobot (codebase v3.0) refuses to load it, and the hand-rolled version also
dropped camera pixels, declared string columns as float32 and wrote a
non-integer fps. Rather than chase the spec, this module drives
``LeRobotDataset.create() -> add_frame() -> save_episode() -> finalize()``,
so the on-disk format is whatever the installed LeRobot considers valid.

Our job is the mapping from a bag to LeRobot frames:

- **Uniform time grid.** LeRobot derives ``timestamp = frame_index / fps``,
  so every frame must sit on an exact ``1/fps`` grid. Topics are resampled
  onto that grid with a backward as-of join: each frame gets the latest
  sample at or before its grid time. That is causal (no future sample
  leaks into a frame, which matters for policy training), with one logged
  exception: a field missing from a topic's first frames (a driver that
  starts publishing JointState velocity late) takes its first later value
  there, because a NaN would make LeRobot's statistics for it NaN.
- **Grid bounds** are ``[max(first_ts), min(last_ts)]`` across the selected
  topics that have a camera image or a numeric field, so no topic is ever
  extrapolated before it starts or held past
  the point where it stopped publishing. The exception is a topic with one
  message (a map, a goal), which holds from then on. When the bounds leave
  out much of the recording, a warning names the topics that set them. A field that stops for good
  while its topic keeps publishing is held at its last value, also
  logged; one missing from some samples in between keeps its previous
  value, as the as-of join does.
- ``observation.state`` = numeric fields of non-image topics (minus the
  message header), ``action`` = numeric fields of ``action_topics`` if given, and
  ``observation.images.<topic>`` = one video stream per image topic
  (names that would clash, ``/cam/a`` and ``/cam_a``, are told apart).

Memory: the resampler streams ``iter_chunks()`` and holds one chunk plus the
grid-shaped output; images stream one frame at a time (LeRobot spills each
frame to a PNG, then encodes the episode's PNGs to MP4 or embeds them in the
data parquet and deletes them; the emptied spill directories are removed
after ``finalize()``). The output itself is grid-sized by definition.
"""

from __future__ import annotations

import contextlib
import json
import logging
import multiprocessing
import os
import re
import shutil
import sys
import tempfile
import weakref
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Iterator, Sequence

import numpy as np
import polars as pl

from resurrector.core.bag_text import sec_text
from resurrector.core.paths import user_path
from resurrector.core.exceptions import (  # noqa: F401  (re-exported)
    EmptyExportError,
    EpisodeMismatchError,
    LeRobotFrameFormatError,
    LeRobotFrameShapeError,
    MissingExtraError,
)
from resurrector.core.export_listing import some
from resurrector.core.part import here, naming, part_logger
from resurrector.core.streaming import concat_chunks, quietly
from resurrector.core.topic_names import renamed, safe_names, topic_list

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame, TopicView

logger = part_logger(__name__)

# LeRobot's own floor; pyproject's [lerobot] marker installs nothing below
# it (tests/test_rlds_capability.py checks the two agree).
LEROBOT_MIN_PYTHON = (3, 12)


def missing_lerobot_error(python: tuple[int, ...] | None = None) -> MissingExtraError:
    """The error for a missing LeRobot, with the command that adds [lerobot]
    to this install. ``python`` is the running interpreter's version
    (default: the one the export checks see, ``export._running_platform``,
    so the capability and the export presets always agree); below
    :data:`LEROBOT_MIN_PYTHON` the extra installs nothing, so the hint
    switches Python first."""
    from resurrector.core.export import _running_platform

    running = tuple((python or _running_platform()[0])[:2])
    floor = "%d.%d" % LEROBOT_MIN_PYTHON
    if running >= LEROBOT_MIN_PYTHON:
        return MissingExtraError("lerobot", "LeRobot export", f"the [lerobot] extra (Python {floor}+)")
    return MissingExtraError(
        "lerobot", "LeRobot export",
        f"the [lerobot] extra, which needs Python {floor}+ (this is {running[0]}.{running[1]})",
        python=floor,
    )


def __getattr__(name: str):
    # INSTALL_HINT was a constant naming a bare pip; the command now
    # depends on how this copy was installed, so it's computed on access.
    if name == "INSTALL_HINT":
        return str(missing_lerobot_error())
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

DEFAULT_FPS = 30

# A message's header is bookkeeping, not signal: every frame has a time, and
# the frame name is text. README says so, so nothing names it as left out.
_HEADER = ("header.stamp_sec", "header.stamp_nsec", "header.frame_id")

# PX4's two clocks. Other fields such as timestamp_valid are signals.
_OWN_TIME = ("timestamp", "timestamp_sample")

# What a stamp cut to whole nanoseconds or microseconds can be early by.
_STAMP_ROUNDING_NS = 1_000


class _LastResort(logging.Handler):
    """What Python does with a record no handler takes, as a handler."""

    def emit(self, record: logging.LogRecord) -> None:
        at: logging.Logger | None = logging.getLogger(record.name)
        while at is not None:
            if any(h is not self for h in at.handlers):
                return  # taken there, so not a last resort
            at = at.parent
        last = logging.lastResort
        if last is not None and record.levelno >= last.level:
            last.handle(record)


@contextlib.contextmanager
def _log_lines_kept() -> Iterator[None]:
    """LeRobot calls ``logging.info()`` and the like, which gives a root
    logger without handlers one that prints ``WARNING:<module>:<message>``,
    and every later warning of ours came out that way. With a handler there
    already it adds none."""
    root = logging.getLogger()
    if root.handlers:
        yield
        return
    ours = _LastResort()
    root.addHandler(ours)
    try:
        yield
    finally:
        root.removeHandler(ours)


def import_lerobot_dataset():
    """Import and return LeRobot's ``LeRobotDataset`` writer class.

    Pulls in torch, so it costs seconds the first time. Raises an
    ImportError chained to the real failure: :func:`missing_lerobot_error`
    for a package that isn't there, or lerobot's own ``require_package``
    check, and what went wrong for one that is there and fails to load.
    """
    try:
        with _log_lines_kept():
            from lerobot.datasets.lerobot_dataset import LeRobotDataset
    except Exception as e:
        # The words of require_package: LeRobot is there without its [dataset] extra.
        if isinstance(e, ModuleNotFoundError) or "is required but not installed" in str(e):
            raise missing_lerobot_error() from e
        raise ImportError("LeRobot export can't run: lerobot is installed, but fails to load: "
                          f"{(str(e).splitlines() or [type(e).__name__])[0]}") from e
    return LeRobotDataset


def lerobot_available() -> bool:
    """True when LeRobot's dataset writer is importable (imports it)."""
    try:
        import_lerobot_dataset()
    except ImportError:
        return False
    return True


# Smallest frames LeRobot's default AV1 encoder (libsvtav1) handles,
# measured with LeRobot 0.6.1 / PyAV 15.1 (SVT-AV1 3.0.0): it refuses
# (avcodec_open2 error) a height or width under 4, and for widths 4-24 it
# never returns from save_episode(), whatever the height or frame count.
MIN_VIDEO_WIDTH = 25
MIN_VIDEO_HEIGHT = 4
# The most frames per second it takes. Above, avcodec_open2 only says "Invalid argument".
MAX_VIDEO_FPS = 240


def check_video_rate(cameras: Sequence[str], fps: float) -> None:
    """Raise ValueError if there is video to write and ``fps`` is more than the encoder takes."""
    if cameras and fps > MAX_VIDEO_FPS:
        raise ValueError(
            f"LeRobot's AV1 video encoder takes at most {MAX_VIDEO_FPS} frames per second, not {fps:g}, and "
            f"{some(list(cameras))} would be video. Lower the rate (--downsample, downsample_hz=...), or leave "
            f"the camera topics out."
        )


def check_frame_shape(
    topic: str,
    shape: tuple[int, ...],
    use_videos: bool,
    bag: str | os.PathLike | None = None,
) -> None:
    """Raise :class:`LeRobotFrameShapeError` if LeRobot would mishandle ``shape``.

    ``shape`` is a decoded ``(H, W, 3)`` frame as handed to ``add_frame``;
    ``bag`` (the source bag's path) is only used for the error message,
    whose 1x1 hint says to regenerate the bag only if ``resurrector demo``
    wrote it.
    """
    h, w = shape[:2]
    bad = h in (1, 3) or (
        use_videos and (h < MIN_VIDEO_HEIGHT or w < MIN_VIDEO_WIDTH)
    )
    if bad:
        demo_sample = False
        if bag is not None and (h, w) == (1, 1):
            from resurrector.demo.sample_bag import written_by_generator

            demo_sample = written_by_generator(bag)
        raise LeRobotFrameShapeError(
            topic, shape, use_videos,
            min_width=MIN_VIDEO_WIDTH, min_height=MIN_VIDEO_HEIGHT, bag=bag,
            demo_sample=demo_sample,
        )


@dataclass
class LeRobotExportResult:
    path: Path
    episodes: int
    frames: int
    fps: int
    state_names: list[str] = field(default_factory=list)
    action_names: list[str] = field(default_factory=list)
    camera_keys: list[str] = field(default_factory=list)
    skipped: list[int] = field(default_factory=list)  # places in ``bags`` of those with no messages
    no_numbers: dict[int, dict[str, str]] = field(default_factory=dict)  # {such a place: {topic left out: why}}
    left_out: dict[str, dict[str, str]] = field(default_factory=dict)  # {topic: {field no frame has: what it holds}}
    renamed: dict[str, str] = field(default_factory=dict)  # {topic: start of its names}, if two would have shared one

    def list_in(self, about: dict) -> None:
        """Put into an export's listing what only LeRobot leaves out or renames."""
        for topic, fields in self.left_out.items():
            about.setdefault("fields_left_out", {}).setdefault(topic, {}).update(fields)
        if self.renamed:
            about["prefixes"] = self.renamed


# ----------------------------------------------------------------- helpers

def build_grid(start_ns: int, end_ns: int, fps: int) -> np.ndarray:
    """Uniform int64 timestamps from ``start_ns`` to ``end_ns`` at ``fps``.

    A 30 fps camera's 90th stamp is 2,966,666,666.67 ns after its first. Cut
    to 666, it is before the grid's 667, and still that grid point's frame."""
    if end_ns < start_ns:
        return np.empty(0, dtype=np.int64)
    step = 1e9 / fps
    n = int((end_ns - start_ns + _STAMP_ROUNDING_NS) // step) + 1
    return start_ns + np.round(np.arange(n) * step).astype(np.int64)


def _is_stamp(name: str, dtype: pl.DataType) -> bool:
    if name == "timestamp_ns" or name.endswith(_HEADER):
        return True
    return dtype.is_integer() and name.rsplit(".", 1)[-1] in _OWN_TIME


def numeric_columns(schema: pl.Schema) -> list[str]:
    """Signal columns of a topic chunk: numeric, not timestamps/bookkeeping."""
    return [
        name for name, dtype in schema.items()
        if (dtype.is_numeric() or dtype == pl.Boolean) and not _is_stamp(name, dtype)
    ]


def other_columns(schema: pl.Schema) -> dict[str, str]:
    """``{column: what it holds}`` for the data in a topic chunk that a frame
    has no place for."""
    known = numeric_columns(schema)
    return {
        name: "text" if dtype == pl.String else str(dtype) for name, dtype in schema.items()
        if name not in known and dtype != pl.Null and not _is_stamp(name, dtype)
    }


def asof_on_grid(
    chunks: Iterable[pl.DataFrame],
    grid: np.ndarray,
    value_cols: Sequence[str] | None,
) -> pl.DataFrame:
    """Streaming backward as-of resample of time-ordered chunks onto ``grid``.

    Equivalent to ``grid.join_asof(full_topic, strategy="backward")``,
    where ``full_topic`` combines the chunks the way
    :meth:`TopicView.to_polars` does (a column a chunk lacks is null in
    its rows), but holds only the current chunk plus a one-row carry from
    the previous chunk, so memory is bounded by chunk size rather than
    topic size. A grid point is resolved once a chunk ends after it or
    the topic ends. The last sample at that time wins, even across chunks.

    ``value_cols`` names the columns to resample; one a chunk lacks is
    null at the grid points whose latest sample is in that chunk. With
    ``None``, every :func:`numeric_columns` column of any chunk is
    resampled, in the order first seen; one that first appears in a later
    chunk is null at the grid points resolved before it. Either way the
    result is the same for any chunking of the topic.
    """
    cols = None if value_cols is None else ["timestamp_ns", *value_cols]
    seen: list[str] = ["timestamp_ns"]
    parts: list[pl.DataFrame] = []
    carry: pl.DataFrame | None = None
    gi = 0

    def _resolve(upto: int, src: pl.DataFrame) -> None:
        nonlocal gi
        g = pl.DataFrame({"timestamp_ns": grid[gi:upto]})
        parts.append(g.join_asof(src, on="timestamp_ns", strategy="backward"))
        gi = upto

    for chunk in chunks:
        if chunk.height == 0:
            continue
        if value_cols is None:
            seen.extend(c for c in numeric_columns(chunk.schema) if c not in seen)
        wanted = seen if cols is None else cols
        chunk = (
            chunk.select([
                pl.col(c) if c in chunk.columns else pl.lit(None).alias(c)
                for c in wanted
            ])
            .with_columns(pl.col("timestamp_ns").cast(pl.Int64))
            .sort("timestamp_ns", maintain_order=True)
        )
        hi = int(np.searchsorted(grid, chunk["timestamp_ns"][-1], side="left"))
        if hi > gi:
            src = chunk if carry is None else concat_chunks([carry, chunk])
            _resolve(hi, src)
        carry = chunk.tail(1)

    if gi < len(grid):
        if carry is None:
            carry = pl.DataFrame(schema={c: pl.Float64 for c in cols or seen}).with_columns(
                pl.col("timestamp_ns").cast(pl.Int64)
            )
        _resolve(len(grid), carry)

    if not parts:
        return pl.DataFrame({"timestamp_ns": grid})
    return concat_chunks(parts)


def to_rgb(arr: np.ndarray, topic: str | None = None) -> np.ndarray:
    """Normalize a decoded camera frame to HxWx3 uint8 RGB, losslessly.

    Gray is replicated to three channels, gray+alpha (a PNG "LA" frame)
    and RGBA drop alpha, and 1-bit frames become
    0/255. Any other dtype (16-bit, 32-bit, float) or layout raises
    :class:`LeRobotFrameFormatError` naming ``topic``: an 8-bit cast would
    wrap the values and scaling would flatten them (see the class).
    """
    if arr.dtype == np.bool_:
        arr = arr.astype(np.uint8) * 255
    if arr.dtype != np.uint8:
        raise LeRobotFrameFormatError(topic, arr.dtype, arr.shape)
    if arr.ndim == 3 and arr.shape[-1] in (1, 2):
        arr = arr[..., 0]
    if arr.ndim == 2:
        arr = np.stack([arr] * 3, axis=-1)
    elif arr.ndim == 3 and arr.shape[-1] == 4:
        arr = arr[..., :3]
    elif not (arr.ndim == 3 and arr.shape[-1] == 3):
        raise LeRobotFrameFormatError(topic, arr.dtype, arr.shape)
    return np.ascontiguousarray(arr)


def gives_pictures(view: "TopicView") -> bool:
    """Whether ``view`` is a camera with pictures to decode. A decoder of the
    user's own can give what it found in a picture instead."""
    from resurrector.ingest.parser import described

    return view.is_image_topic and described(view).located


def cameras(bf: "BagFrame", topics: Sequence[str], action_topics: Sequence[str]) -> list[str]:
    """Those of ``topics`` that become a video. Not an action topic of a
    camera's type whose decoder gives the command alone."""
    return [t for t in topics if bf[t].is_image_topic and (t not in action_topics or gives_pictures(bf[t]))]


def _decode_frame(view: "TopicView", msg) -> np.ndarray | None:
    from resurrector.ingest.parser import get_compressed_image_array, get_image_array

    decode = get_compressed_image_array if view.message_type == "sensor_msgs/msg/CompressedImage" else get_image_array
    arr = decode(msg)
    return None if arr is None else to_rgb(arr, view.name)


def _frame_encoding(msg) -> str | None:
    return msg.data.get("encoding") or msg.data.get("format")


def _bag_sec(view: "TopicView", ns: int) -> str:
    """A time as seconds from the recording's start, which ``--start`` and every report count from."""
    from resurrector.ingest.parser import parse_bag

    return sec_text((int(ns) - parse_bag(view._bag_path).get_metadata().start_time_ns) / 1e9, 1)  # noqa: SLF001


def frames_on_grid(view: "TopicView", grid: np.ndarray) -> Iterator[np.ndarray]:
    """Yield one RGB frame per grid point (latest frame at or before it).

    A frame that can't become 8-bit RGB (depth and other 16-bit or float
    pixels, an encoding nothing reads) raises ValueError, even after earlier
    frames decoded: holding the last good frame would fill the rest of the
    episode with a stale image. A damaged frame in a readable encoding (cut
    off, or a JPEG that doesn't decode) is replaced by the frame before it,
    and a warning gives how many were.
    """
    msgs = quietly(view.iter_messages())  # _span reported what does not decode
    current: np.ndarray | None = None
    undecoded = None
    damaged = 0
    first_damaged = None
    pending = next(msgs, None)
    last = len(grid) - 1
    for i, t in enumerate(grid):
        while pending is not None and pending.timestamp_ns <= t:
            frame = _decode_frame(view, pending)
            if frame is not None:
                current = frame
            else:
                undecoded = pending
                if current is not None:
                    damaged += 1
                    first_damaged = first_damaged or pending.timestamp_ns
            pending = next(msgs, None)
        if current is None:
            enc = undecoded and _frame_encoding(undecoded)
            detail = f" (frame encoding {enc!r})" if enc else ""
            raise ValueError(f"{here()}No decodable frame on {view.name} at or before {_bag_sec(view, t)} s{detail}")
        if i == last and damaged:
            # Logged before the last yield: the writer takes exactly one
            # frame per grid point, so code after the loop never runs.
            logger.warning(
                "%d frame(s) on %s didn't decode (first at %s s); each was "
                "replaced by the frame before it", damaged, view.name, _bag_sec(view, first_damaged),
            )
        yield current


@dataclass
class TopicSpan:
    """When a topic has messages, and what it gives a frame."""

    topic: str
    first: int
    last: int
    count: int
    useful: bool = True  # has a camera image or a numeric field
    left_out: dict[str, str] = field(default_factory=dict)  # its :func:`other_columns`, unless it isn't useful


def _span(view: "TopicView", pictures: bool) -> TopicSpan | None:
    """The span of ``view``, a camera if ``pictures``, or None if it has no messages."""
    from resurrector.core.export import topic_chunks

    first = last = None
    count, useful = 0, pictures
    others: dict[str, str] = {}
    left_out: dict[str, str] = {}
    if pictures:
        parts = ((m.timestamp_ns, m.timestamp_ns, 1) for m in view.iter_messages())
    else:
        def scan():
            nonlocal useful
            for chunk in topic_chunks(view, None, left_out):
                useful = useful or bool(numeric_columns(chunk.schema))
                others.update(other_columns(chunk.schema))
                if useful:  # else all of the topic is left out, and said to be
                    left_out.update(others)
                ts = chunk["timestamp_ns"]
                yield int(ts.min()), int(ts.max()), len(ts)
        parts = scan()
    for lo, hi, n in parts:
        first = lo if first is None else min(first, lo)
        last = hi if last is None else max(last, hi)
        count += n
    return None if first is None else TopicSpan(view.name, first, last, count, useful, left_out)


# An episode that covers less of the topics' time than this gets a warning
# naming the topics that cut it short.
_SHORT_EPISODE = 0.9


def episode_ends(spans: Sequence[TopicSpan]) -> tuple[TopicSpan, TopicSpan]:
    """The topics that start and end the time in which every topic has a
    value: from the last one's first message to the first one's last message.
    A topic with one message (a map, a robot description, a goal) holds from
    then on, so it doesn't end the episode."""
    late = max(spans, key=lambda s: s.first)
    ending = [s for s in spans if s.count > 1]
    return late, min(ending, key=lambda s: s.last) if ending else max(spans, key=lambda s: s.last)


def _grid_bounds(bf: "BagFrame", spans: Sequence[TopicSpan]) -> tuple[int, int]:
    """The time range between the :func:`episode_ends`. Messages start with
    ``where``, and count time from the recording's start, also for a split or
    a slice of it."""
    late, early = episode_ends(spans)
    start, end = late.first, early.last

    def at(ns: int) -> str:
        return f"{_bag_sec(bf[late.topic], ns)} s"

    if end < start:
        raise ValueError(
            f"{here()}{late.topic} starts at {at(start)}, after {early.topic} stops at {at(end)}, so no frame can hold "
            f"both and nothing was exported. Leave one of them out: list the topics you want (-t, topics=[...])."
        )
    lo, hi = min(s.first for s in spans), max(s.last for s in spans)
    if end - start < _SHORT_EPISODE * (hi - lo):
        cuts = []
        if start > lo:
            cuts.append(f"{late.topic} starts at {at(start)}")
        if end < hi:
            cuts.append(f"{early.topic} stops at {at(end)}")
        logger.warning(
            "The episode covers %.1f s of the %.1f s these topics span, because every frame needs a value of "
            "every topic and %s. To cover more, leave %s out: list the topics you want (-t, topics=[...]).",
            (end - start) / 1e9, (hi - lo) / 1e9, " and ".join(cuts), "it" if len(cuts) == 1 else "them",
        )
    return start, end


def _start_method_is_fork() -> bool:
    """Whether new processes would be forked, without fixing the start method.

    ``multiprocessing.get_start_method()`` (allow_none=False) permanently
    sets the default context as a side effect, so a caller's later
    ``set_start_method()`` would raise "context has already been set".
    The first entry of ``get_all_start_methods()`` is the documented
    platform default. (LeRobot's own ``save_episode()`` currently fixes the
    start method anyway; this avoids adding a side effect of our own.)
    """
    method = multiprocessing.get_start_method(allow_none=True)
    return (method or multiprocessing.get_all_start_methods()[0]) == "fork"


def _camera_name(topic: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", topic.strip("/"))


def _camera_keys(topics: Sequence[str]) -> dict[str, str]:
    """Each camera topic's feature key, no two the same."""
    return {t: f"observation.images.{name}" for t, name in safe_names(topics, files=True, flatten=_camera_name).items()}


def _label(topic: str) -> str:
    return topic.strip("/")


def _labels(topics: Sequence[str]) -> dict[str, str]:
    """What each topic's names in the state and the action start with, no two the same."""
    return {t: f"{name}/" for t, name in safe_names(topics, flatten=_label).items()}


def _episode_labels(
    episodes: Sequence[tuple["BagFrame", Sequence[str]]], action_topics: Sequence[str],
) -> dict[str, str]:
    """Choose prefixes once. A text topic present in only one bag can
    change another topic's prefix and prevent matching its field order."""
    from resurrector.core.export import check_topics

    names = dict.fromkeys(action_topics)
    for bf, topics in episodes:
        check_topics(bf, topics)
        names.update(dict.fromkeys(t for t in topics if not bf[t].is_image_topic))
    return _labels(list(names))


# --------------------------------------------------------------- episodes

@dataclass
class _Episode:
    grid: np.ndarray
    state: np.ndarray            # (frames, n_state) float32
    action: np.ndarray | None    # (frames, n_action) float32
    state_names: list[str]
    action_names: list[str]
    image_views: list["TopicView"]
    labels: dict[str, str] = field(default_factory=dict)      # see _labels
    rounded: list[str] = field(default_factory=list)          # fields float32 has too few digits for
    no_numbers: dict[str, str] = field(default_factory=dict)  # {topic left out though it has messages: why}
    left_out: dict[str, dict[str, str]] = field(default_factory=dict)  # by topic, see TopicSpan


def _resample_topics(
    bf: "BagFrame", topics: Sequence[str], grid: np.ndarray, labels: dict[str, str] | None = None,
    rounded: list[str] | None = None, no_numbers: dict[str, str] | None = None,
) -> tuple[np.ndarray, list[str]]:
    """Every numeric field of each topic on ``grid``, as float32 columns.

    Fields come from every chunk, not just the first, so one a driver
    starts publishing late (JointState velocity) is kept, and one it
    stops publishing doesn't fail the export; where chunks start and end
    doesn't change the result. A frame whose latest sample lacks a field
    holds the field's previous value or, before its first value, its
    first value, with a warning naming the frames filled that way: NaN
    would make LeRobot's statistics for the field NaN. Fields with no
    value at any frame are dropped, and a topic without any other is added to
    ``no_numbers``. Those :func:`_float32_rounds` are added to ``rounded``.
    """
    from resurrector.core.sync import views_of

    labels = labels or _labels(topics)
    blocks: list[np.ndarray] = []
    names: list[str] = []
    for topic, view in views_of(bf, topics).items():
        chunks = quietly(view.iter_chunks())  # as above, _span did
        first = next(chunks, None)
        if first is None:
            continue

        def _all(first=first, rest=chunks):
            yield first
            yield from rest

        df = asof_on_grid(_all(), grid, None).drop("timestamp_ns")
        cols = [c for c in df.columns if df[c].null_count() < df.height]
        if not cols:
            logger.warning("Topic %s has no numbers in the dataset's frames, so it is not in the dataset", topic)
            if no_numbers is not None:
                no_numbers[topic] = "no numbers in the dataset's frames"
            continue
        df = df.select(cols)
        late = {c: int(df[c].is_not_null().arg_true()[0]) for c in cols}
        late = {c: n for c, n in late.items() if n}
        if late:
            logger.warning(
                "Topic %s: %s; those frames hold the field's first value, "
                "which comes later in time",
                topic, ", ".join(
                    f"{c} has no value in the first {n} of {df.height} frames"
                    for c, n in late.items()
                ),
            )
        stopped = {c: int(df[c].is_not_null().arg_true()[-1]) + 1 for c in cols}
        stopped = {c: n for c, n in stopped.items() if n < df.height}
        if stopped:
            logger.warning(
                "Topic %s: %s; those frames hold the field's last value",
                topic, ", ".join(
                    f"{c} has no value after frame {n - 1} of {df.height}"
                    for c, n in stopped.items()
                ),
            )
        df = df.fill_null(strategy="forward").fill_null(strategy="backward")
        if rounded is not None:
            rounded += [labels[topic] + c for c in df.columns if _float32_rounds(df[c])]
        blocks.append(df.cast(pl.Float32).to_numpy())
        names.extend(labels[topic] + c for c in df.columns)
    if not blocks:
        return np.zeros((len(grid), 0), dtype=np.float32), []
    return np.concatenate(blocks, axis=1).astype(np.float32), names


def _not_finite(ep: _Episode) -> list[str]:
    """The state and action fields with a NaN or an infinity at some frame."""
    return [
        name for values, names in ((ep.state, ep.state_names), (ep.action, ep.action_names)) if values is not None
        for name, whole in zip(names, np.isfinite(values).all(axis=0)) if not whole
    ]


def _float32_rounds(values: pl.Series) -> bool:
    """Whether float32 loses something of these numbers that matters.

    Any whole number it doesn't hold exactly does: more than 24 bits are left
    after dividing out the twos. A float64 does where float32's step is over
    1% of what the values change by, frame to frame: 0.4 m for a latitude,
    128 s for a Unix time. The change is the 90th percentile, not to count
    the noise of a robot that mostly stands still, and below 8, where the step
    is under a millionth, noise is all that is lost.
    """
    if values.dtype.is_integer():
        v = values.unique().to_numpy()
        v = v[v != 0]
        return bool((np.abs(v // (v & -v)) >= 2**24).any())
    if values.dtype != pl.Float64:
        return False
    v = values.to_numpy()
    v = v[np.abs(v) <= np.finfo(np.float32).max]  # not NaN either
    changes = np.abs(np.diff(v))
    changes = changes[changes > 0]
    if not changes.size or (largest := np.abs(v).max()) < 8:
        return False
    return bool(np.spacing(np.float32(largest)) > np.quantile(changes, 0.9) / 100)


def _match_field_order(ep: _Episode, names: tuple[list[str], list[str]]) -> _Episode:
    """``ep`` with its state and action columns in the order of ``names``
    (the first episode's), when it has the same fields in another order.

    Fields are ordered as first seen, so a bag whose driver started
    publishing a field later than in the first bag lists the same fields
    differently. Different field sets are left alone, so the feature check
    still refuses them.
    """
    def _reorder(values, have, want):
        if values is None or have == want or sorted(have) != sorted(want):
            return values, have
        return values[:, [have.index(n) for n in want]], list(want)

    state, state_names = _reorder(ep.state, ep.state_names, names[0])
    action, action_names = _reorder(ep.action, ep.action_names, names[1])
    return replace(ep, state=state, action=action, state_names=state_names, action_names=action_names)


def _spill(ep: _Episode, folder: Path) -> _Episode:
    """``ep`` with its arrays on disk, read back as they are needed: every
    bag is planned before the first is encoded, and holding all of them
    would grow with the number of bags."""
    folder.mkdir()

    def stored(name: str, values: np.ndarray | None) -> np.ndarray | None:
        if values is None or not values.size:
            return values
        np.save(folder / f"{name}.npy", values)
        return np.load(folder / f"{name}.npy", mmap_mode="r")

    return replace(ep, grid=stored("grid", ep.grid), state=stored("state", ep.state),
                   action=stored("action", ep.action))


def _plan_episode(
    bf: "BagFrame", topics: Sequence[str], action_topics: Sequence[str], fps: int, use_videos: bool,
    labels: dict[str, str] | None = None,
) -> _Episode:
    from resurrector.core.export import bag_label

    if labels is None:
        labels = _episode_labels([(bf, [*topics, *action_topics])], action_topics)
    image_views = [bf[t] for t in cameras(bf, topics, action_topics)]
    with_pictures = {v.name for v in image_views}
    state_topics = [t for t in topics if t not in with_pictures and t not in action_topics]
    act_topics = list(action_topics)
    if use_videos:
        check_video_rate([v.name for v in image_views], fps)

    spans = {}
    for t in [*state_topics, *act_topics, *(v.name for v in image_views)]:
        spans[t] = _span(bf[t], t in with_pictures)
    if not any(spans.values()):
        # A time split skips such a window, a dataset version such a bag.
        raise EmptyExportError(list(dict.fromkeys([*topics, *action_topics])), bag_label(bf))
    no_numbers = {t: "no numeric fields" for t, s in spans.items() if s is not None and not s.useful}
    for t, span in spans.items():
        if span is None:
            logger.warning("Topic %s has no messages in the exported range, so it is not in the dataset", t)
        elif not span.useful:
            logger.warning("Topic %s has no numeric fields; skipped for LeRobot", t)
    spans = {t: s for t, s in spans.items() if s is not None and s.useful}
    if not spans:
        raise ValueError(f"{here()}No numeric or image data in the selected topics")
    state_topics = [t for t in state_topics if t in spans]
    act_topics = [t for t in act_topics if t in spans]
    image_views = [v for v in image_views if v.name in spans]

    grid = build_grid(*_grid_bounds(bf, list(spans.values())), fps)

    rounded: list[str] = []
    state, state_names = _resample_topics(bf, state_topics, grid, labels, rounded, no_numbers)
    action, action_names = (None, [])
    if act_topics:
        action, action_names = _resample_topics(bf, act_topics, grid, labels, rounded, no_numbers)
    if state.shape[1] == 0 and not image_views:
        raise ValueError(
            f"{here()}Only the action topics ({', '.join(act_topics)}) have numbers to export, and a LeRobot dataset needs "
            f"an observation too. Add the topics to observe (-t, topics=[...])."
            if action_names else f"{here()}No numeric or image data in the selected topics"
        )
    return _Episode(grid, state, action, state_names, action_names, image_views, labels, rounded, no_numbers,
                    {t: s.left_out for t, s in spans.items() if s.left_out})


def _features(ep: _Episode, cam_shapes: dict[str, tuple[int, int, int]], use_videos: bool) -> dict:
    feats: dict = {}
    if ep.state_names:
        feats["observation.state"] = {
            "dtype": "float32", "shape": (len(ep.state_names),), "names": ep.state_names,
        }
    if ep.action_names:
        feats["action"] = {
            "dtype": "float32", "shape": (len(ep.action_names),), "names": ep.action_names,
        }
    for key, shape in cam_shapes.items():
        feats[key] = {
            "dtype": "video" if use_videos else "image",
            "shape": shape,
            "names": ["height", "width", "channels"],
        }
    return feats


def _topic_features(ep: _Episode, sizes: dict[str, str]) -> dict[str, dict[str, str]]:
    """What each topic gives a frame: ``{field: "state" or "action"}``, or
    ``{"image size": "640x480"}`` for a camera."""
    found = {t: {"image size": size} for t, size in sizes.items()}
    # Longest first, so /arm/left/x is /arm/left's and not /arm's.
    by_length = sorted(ep.labels.items(), key=lambda label: len(label[1]), reverse=True)
    for part, names in (("state", ep.state_names), ("action", ep.action_names)):
        for name in names:
            topic, start = next((t, start) for t, start in by_length if name.startswith(start))
            found.setdefault(topic, {})[name[len(start):]] = part
    return found


def _check_same_features(bags: Sequence[tuple[str, dict[str, dict[str, str]]]], splits: bool = False) -> None:
    """Raise :class:`EpisodeMismatchError` unless every bag's (or split's)
    :func:`_topic_features` are the first one's."""
    first, want = bags[0]
    differences = []
    for bag, have in bags[1:]:
        said = []
        for topic in dict.fromkeys([*want, *have]):
            a, b = want.get(topic), have.get(topic)
            if a == b:
                continue
            if b is None:
                said.append(f"has no data on {topic}")
            elif a is None:
                said.append(f"also has {topic}")
            elif "image size" in a and "image size" in b:
                said.append(f"has {topic} at {b['image size']} instead of {a['image size']}")
            else:
                lacks, extra = [f for f in a if f not in b], [f for f in b if f not in a]
                said += [f"lacks {some(lacks)} on {topic}"] if lacks else []
                said += [f"also has {some(extra)} on {topic}"] if extra else []
        if said:
            differences.append((bag, said))
    if differences:
        same = [t for t in want if all(have.get(t) == want[t] for _, have in bags)]
        raise EpisodeMismatchError(first, differences, same, splits)


@contextlib.contextmanager
def _quiet_writer() -> Iterator[None]:
    """Keep what the libraries under LeRobot print off the terminal: SVT-AV1's
    information lines, about 20 per camera and episode, and Hugging Face's
    ``Map:`` progress bar for each episode. Their errors still show, and
    ``SVT_LOG`` or ``HF_DATASETS_DISABLE_PROGRESS_BARS=0`` in the environment
    brings them back."""
    before = os.environ.get("SVT_LOG")
    if before is None:
        os.environ["SVT_LOG"] = "1"
    hf = sys.modules.get("datasets")  # LeRobot has imported it
    bars_on = (
        hf is not None
        and "HF_DATASETS_DISABLE_PROGRESS_BARS" not in os.environ
        and not hf.are_progress_bars_disabled()
    )
    if bars_on:
        hf.disable_progress_bars()
    try:
        yield
    finally:
        if before is None:
            os.environ.pop("SVT_LOG", None)
        if bars_on:
            hf.enable_progress_bars()


def _sort_stats(root: Path) -> None:
    """Rewrite ``meta/stats.json`` with its keys in order. LeRobot builds it
    from a set, so the same dataset would get another file, and another
    hash in a version's manifest, on every export."""
    stats = root / "meta" / "stats.json"
    if stats.is_file():
        data = json.loads(stats.read_text(encoding="utf-8"))
        stats.write_text(json.dumps(data, indent=4, sort_keys=True), encoding="utf-8")


def _remove_empty_image_dirs(root: Path) -> None:
    """Remove the empty ``images/`` spill directories LeRobot leaves behind.

    LeRobot (0.6.x) writes each camera frame as a PNG under
    ``images/<camera>/episode-NNNNNN/``. In ``save_episode()`` it then either
    encodes those PNGs to MP4 (video mode) or embeds their bytes into
    ``data/*.parquet`` (image mode, ``use_videos=False``), and deletes each
    ``episode-NNNNNN`` directory. Either way ``images/<camera>/`` and
    ``images/`` stay behind, empty. Only empty directories are removed
    (``os.rmdir`` refuses anything else), so if a LeRobot version ever keeps
    frames on disk under ``images/``, they stay.
    """
    images = root / "images"
    if not images.is_dir():
        return
    for dirpath, _dirs, _files in os.walk(images, topdown=False):
        try:
            os.rmdir(dirpath)
        except OSError:
            pass  # not empty


# ------------------------------------------------------------------ public

def export_lerobot(
    bags: Sequence["BagFrame"],
    topics: Sequence[str] | None,
    output_dir: str | Path,
    *,
    fps: int = DEFAULT_FPS,
    task: str = "rosbag episode",
    action_topics: Sequence[str] = (),
    repo_id: str | None = None,
    robot_type: str | None = None,
    use_videos: bool = True,
    overwrite: bool = False,
    allow_any_action: bool = False,
) -> LeRobotExportResult:
    """Write one LeRobot episode per bag into a new dataset at ``output_dir``.

    The dataset appears there once it is complete, and replaces the one an
    earlier export wrote there.

    Args:
        bags: One or more :class:`BagFrame`. Each becomes one episode; all
            must produce the same feature set (same topics/fields/cameras).
            Of several, one with no messages on the topics is left out, with
            a warning.
        topics: Topics to include. With ``None``, each bag contributes its
            own topics. Their numeric and image features must agree.
        output_dir: Dataset root. May hold an earlier export, but no files
            of your own.
        fps: Frame rate of the uniform grid, a whole number.
        task: Natural-language task label attached to every frame.
        action_topics: Topics whose numeric fields form the ``action``
            vector instead of ``observation.state``.
        repo_id: LeRobot repo id stored in metadata (default ``local/<dir>``).
        use_videos: Encode cameras as MP4 (LeRobot default) vs PNG images.
        overwrite: Replace another recording's dataset, or one changed by
            hand, and remove an earlier export's files that LeRobot's layout
            has no place for (that export was another format).
        allow_any_action: Take an action topic that is refused otherwise
            (:class:`NotAnActionError`), because an action has no place for its
            data: the action is then what else is in the message, such as a
            picture's height and width, or isn't there.

    Raises:
        MissingExtraError: LeRobot isn't installed (an ImportError; see :func:`missing_lerobot_error`).
        FileExistsError: ``output_dir`` holds files no export of ours wrote,
            or (``EarlierExportError``) an export of other recordings or in
            another format.
        LeRobotFrameShapeError: A camera's frames are a size LeRobot
            mishandles (see the class); for the first bag, raised before
            anything is written.
        LeRobotFrameFormatError: A camera's pixels aren't 8-bit (16-bit,
            float, ...) and can't become RGB losslessly; usually raised on
            the topic's first frame, before anything is written.
        After either error on a later frame or bag nothing is left behind.
        TopicNotFoundError: A bag lacks one of ``topics`` or
            ``action_topics``.
        NotAnActionError: One of the ``action_topics`` has data that an
            action has no place for, or none has a value in a frame (a
            ``ValueError``). Raised before anything is encoded.
        EmptyExportError: No bag has any messages on the selected topics
            (a ``ValueError``).
        EpisodeMismatchError: The bags don't have the same fields and image
            sizes (a ``ValueError``). Raised before anything is encoded.
        ValueError: No overlapping data,
            or a camera frame after decodable ones is in an encoding the
            export can't read (nothing is left behind).
    """
    from resurrector.core.export import (
        LEROBOT_BAGS,
        check_actions,
        check_fps,
        check_one_bag,
        check_topics,
        export_about,
        export_names,
        left_out_of,
        skipped_by_bag,
        with_action_topics,
    )
    from resurrector.core.output_folder import output_folder
    from resurrector.core.rows_taken import Rows
    from resurrector.core.topic_names import each_clash_once

    import_lerobot_dataset()
    if not bags:
        raise ValueError("export_lerobot needs at least one bag")
    for bf in bags:
        check_one_bag(bf, "LeRobot export", LEROBOT_BAGS)
    topics, action_topics = topic_list(topics), topic_list(action_topics, "action_topics", may_be_empty=True) or []
    root = user_path(output_dir)
    # A text-only or empty topic can be in just one bag. List it for that
    # episode without looking it up in any of the others after encoding.
    episodes = [(bf, with_action_topics(topics or bf.topic_names, action_topics, "lerobot", True)) for bf in bags]
    chosen = list(dict.fromkeys(t for _, names in episodes for t in names))
    for bf, wanted in episodes:
        check_topics(bf, wanted)
    check_actions(episodes, action_topics, Rows("lerobot", check_fps(fps)), allow_any_action)
    about = export_about("lerobot", chosen, bags)
    with each_clash_once(), output_folder(
        root, export_names(chosen, "lerobot", True), overwrite=overwrite, about=about, alone=True,
    ) as folder:
        result = write_lerobot(
            episodes, folder, name=root.name,
            fps=fps, task=task, action_topics=action_topics,
            repo_id=repo_id, robot_type=robot_type, use_videos=use_videos, allow_any_action=allow_any_action,
        )
        result.list_in(about)
        about["fields_left_out"] = left_out_of(episodes, "lerobot", about)
        about["skipped_topics"] = skipped_by_bag(episodes, result.no_numbers)
    result.path = root
    return result


def write_lerobot(
    episodes: Sequence[tuple["BagFrame", Sequence[str]]],
    root: Path,
    *,
    on_bag: Callable[[int, int, str], None] | None = None,
    **settings,
) -> LeRobotExportResult:
    """:func:`export_lerobot` of ``(bag, topics)`` pairs into ``root``, an
    empty folder that the caller then moves to one called ``name``.
    ``on_bag`` is called before each episode is encoded, with its number,
    how many there are, and the bag's name. A bag with no messages on its
    topics is left out, with a warning, if there are others."""
    writer = LeRobotWriter(episodes, root, **settings)
    writer.write(on_bag)
    return writer.result


class LeRobotWriter:
    """One LeRobot dataset. Creating it reads and checks every bag, and
    :meth:`write` encodes it: with video, encoding takes minutes per bag, so
    nothing is encoded before every episode (of every split) is known to fit.

    ``name`` is the folder the dataset ends up in, ``split`` the split it is.
    """

    def __init__(
        self,
        episodes: Sequence[tuple["BagFrame", Sequence[str]]],
        root: Path,
        *,
        name: str,
        fps: int = DEFAULT_FPS,
        task: str = "rosbag episode",
        action_topics: Sequence[str] = (),
        repo_id: str | None = None,
        robot_type: str | None = None,
        use_videos: bool = True,
        split: str = "",
        allow_any_action: bool = False,
    ):
        from resurrector.core.export import check_fps, episode_names, no_action_value

        import_lerobot_dataset()
        self.root, self.name, self.fps, self.task, self.split = root, name, check_fps(fps), task, split
        self.repo_id = repo_id or f"local/{re.sub(r'[^A-Za-z0-9_.-]+', '_', name) or 'dataset'}"
        self.robot_type, self.use_videos = robot_type, use_videos
        self.plans: list[_Episode] = []
        # ``(bag, what each topic gives a frame)`` for each of ``plans``.
        self.contents: list[tuple[str, dict[str, dict[str, str]]]] = []
        self.shapes: dict[str, tuple[int, int, int]] = {}
        spill = Path(tempfile.mkdtemp(prefix="resurrector-lerobot-"))
        # Also when a caller drops the writer without writing it.
        self._remove_spill = weakref.finalize(self, shutil.rmtree, spill, ignore_errors=True)

        rounded: dict[str, None] = {}
        not_finite: dict[str, None] = {}
        skipped = []
        no_numbers: dict[int, dict[str, str]] = {}
        left_out: dict[str, dict[str, str]] = {}
        labels = _episode_labels(episodes, action_topics)
        for i, (bag, (bf, topics)) in enumerate(zip(episode_names(episodes), episodes)):
            this = {"split": split} if split else {"bag": bag if len(episodes) > 1 else ""}
            try:
                with naming(**this):
                    # A version may have omitted an undecodable action in this
                    # episode. Compare its actual features with the others.
                    actions = [t for t in action_topics if t in topics]
                    ep = _plan_episode(bf, topics, actions, self.fps, use_videos, labels)
            except EmptyExportError as e:
                if len(episodes) == 1:
                    raise
                logger.warning("%s Skipping that bag.", e)
                skipped.append(i)
                continue
            rounded.update(dict.fromkeys(ep.rounded))
            not_finite.update(dict.fromkeys(_not_finite(ep)))
            if self.plans:
                ep = _match_field_order(ep, (self.plans[0].state_names, self.plans[0].action_names))
            shapes = {}
            for v in ep.image_views:
                with naming(**this):
                    shapes[v.name] = tuple(int(x) for x in next(frames_on_grid(v, ep.grid)).shape)
                check_frame_shape(v.name, shapes[v.name], use_videos, bag=getattr(bf, "path", None))
            self.contents.append((bag, _topic_features(ep, {t: f"{w}x{h}" for t, (h, w, _) in shapes.items()})))
            if ep.no_numbers:
                no_numbers[i] = ep.no_numbers
            for topic, fields in ep.left_out.items():
                left_out.setdefault(topic, {}).update(fields)
            self.shapes = self.shapes or shapes
            self.plans.append(_spill(ep, spill / str(len(self.plans))) if split or len(episodes) > 1 else ep)
        if not self.plans:
            topics = dict.fromkeys(t for _, chosen in episodes for t in [*chosen, *action_topics])
            raise EmptyExportError(list(topics), f"any of the {len(episodes)} bags")
        _check_same_features(self.contents)
        if rounded:
            logger.warning(
                "LeRobot keeps numbers as float32, about seven digits. That rounds these fields: %s. Export to "
                "Parquet to keep them exact.", some(list(rounded)),
            )
        if not_finite:
            logger.warning(
                "The recording has NaN, infinity or a number beyond float32's 3.4e38 in %s, and so the dataset has "
                "NaN or infinity there. LeRobot's mean and std of such a field are NaN, which turns every value it "
                "normalizes into NaN. Leave that topic out if you don't need it.", some(list(not_finite)),
            )
        self.camera_keys = _camera_keys(list(self.shapes))
        first = self.plans[0]
        # The error for an action without a number in any frame, of this split and the others.
        self._no_action = None if allow_any_action or not action_topics or any(
            ep.action is not None and not np.isnan(ep.action).all() for ep in self.plans
        ) else no_action_value(episodes, action_topics, "frame")
        self.result = LeRobotExportResult(
            path=root,
            episodes=len(self.plans),
            frames=sum(len(ep.grid) for ep in self.plans),
            fps=self.fps,
            state_names=first.state_names,
            action_names=first.action_names,
            camera_keys=list(self.camera_keys.values()),
            skipped=skipped,
            no_numbers=no_numbers,
            left_out=left_out,
            renamed={**{t: f"{name}/" for t, name in renamed(first.labels, _label).items()},
                     **{t: f"observation.images.{name}" for t, name in renamed(self.camera_keys, _camera_name).items()}},
        )

    @staticmethod
    def match(splits: Sequence["LeRobotWriter"]) -> None:
        """Give the splits of one export the same fields in the same order.
        :class:`EpisodeMismatchError` if they don't have the same ones."""
        first = splits[0]
        if not all(w._no_action for w in splits):  # noqa: SLF001
            for w in splits:
                w._no_action = None  # noqa: SLF001
        _check_same_features([(w.split, w.contents[0][1]) for w in splits], splits=True)
        names = first.result.state_names, first.result.action_names
        for writer in splits[1:]:
            writer.plans = [_match_field_order(ep, names) for ep in writer.plans]
            writer.result.state_names, writer.result.action_names = names

    def write(self, on_bag: Callable[[int, int, str], None] | None = None) -> None:
        if self._no_action:
            raise self._no_action
        self.root.rmdir()  # LeRobot creates its own
        dataset = None
        first = self.plans[0]
        try:
            with _quiet_writer(), _log_lines_kept():
                dataset = import_lerobot_dataset().create(
                    repo_id=self.repo_id, fps=self.fps, root=self.root, robot_type=self.robot_type,
                    features=_features(first, {self.camera_keys[t]: shape for t, shape in self.shapes.items()},
                                       self.use_videos),
                    use_videos=self.use_videos,
                )
                for i, ((bag, _), ep) in enumerate(zip(self.contents, self.plans), 1):
                    if on_bag:
                        on_bag(i, len(self.plans), bag)
                    this = {"split": self.split} if self.split else {"bag": bag if len(self.contents) > 1 else ""}
                    streams = {self.camera_keys[v.name]: frames_on_grid(v, ep.grid) for v in ep.image_views}
                    for f in range(len(ep.grid)):
                        frame: dict = {"task": self.task}
                        if ep.state_names:
                            frame["observation.state"] = np.array(ep.state[f])
                        if ep.action_names:
                            frame["action"] = np.array(ep.action[f])
                        with naming(**this):
                            for key, images in streams.items():
                                frame[key] = next(images)
                        dataset.add_frame(frame)
                    # LeRobot encodes multiple cameras in a process pool. Under the
                    # spawn/forkserver start methods (macOS, Windows, Linux on 3.14+)
                    # each worker re-imports the caller's __main__, so a plain script
                    # without an `if __name__ == "__main__":` guard re-runs its own
                    # export and dies with BrokenProcessPool. Only fork is safe.
                    dataset.save_episode(parallel_encoding=_start_method_is_fork())
        except BaseException:
            if dataset is not None:
                with contextlib.suppress(Exception), _log_lines_kept():
                    dataset.finalize()
            shutil.rmtree(self.root, ignore_errors=True)
            raise
        with _quiet_writer(), _log_lines_kept():
            dataset.finalize()
        self.plans = []
        self._remove_spill()
        _remove_empty_image_dirs(self.root)
        _sort_stats(self.root)
        logger.info("Wrote LeRobot dataset: %d episode(s), %d frames @ %d fps -> %s",
                    self.result.episodes, self.result.frames, self.fps, self.name)
