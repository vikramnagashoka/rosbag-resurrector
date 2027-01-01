"""BagFrame — the core data abstraction for rosbag analysis.

Provides a pandas-like API for working with robotics bag data:
lazy loading, topic selection, time slicing, conversion to
Polars/Pandas DataFrames, and integrated health checking.
"""

from __future__ import annotations

import contextlib
import copy
import html
import itertools
import math
import re
import threading
from collections import OrderedDict
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.bag_text import length_text, rate_text, sec_text
from resurrector.core.exceptions import (
    BagNotFoundError, DamagedBagError, DecodeFailedError, LargeTopicError, UndecodableTopic, UndecodableTopicError,
    UnreadableBagError, went_without,
)
from resurrector.core.part import naming, part_logger
from resurrector.core.paths import user_path
from resurrector.core.streaming import concat_chunks
from resurrector.core.topic_names import comma_note, said_here, topic_list
from resurrector.core.units import FOREVER_NS, ms_to_ns, read_limit, sec_to_ns, whole_number
from resurrector.ingest.parser import (
    BagMetadata, LeftOut, MCAPParser, Message, TopicInfo, parse_bag, resolve_bag_path,
    _PEEKING, _rate_hz, flatten_into, get_image_array, get_compressed_image_array, peeking, registered_decoder,
)
from resurrector.ingest.health_check import (
    MISSING_FILE_ADVICE, BagHealthReport, HealthChecker, HealthConfig, HealthIssue, Severity,
    missing_file_issue,
)
from resurrector.ingest.scanner import files_around, recording_size

logger = part_logger("resurrector.core.bag_frame")

# (bag, topic, field) already warned about; (bag, topic) for a topic whose
# warning comes from elsewhere (an export has its own).
_WARNED_LEFT_OUT: set[tuple[str, ...]] = set()

# What each topic and time range read lately leaves out, so that naming it
# after a read takes no second one. By file, topic, range and decoder.
_LEFT_OUT: "OrderedDict[tuple, LeftOut]" = OrderedDict()
_LEFT_OUT_MAX = 512
_LEFT_OUT_LOCK = threading.Lock()

_IMAGE_TYPES = {
    "sensor_msgs/msg/Image",
    "sensor_msgs/msg/CompressedImage",
}

# Per the v0.4.0 performance contract: eager .to_polars() / .to_pandas()
# / .to_numpy() refuse topics above this threshold unless the caller
# passes force=True. Beyond ~1M messages a flattened Polars DataFrame
# typically exceeds 100 MB and the user almost always wanted streaming
# (iter_chunks or materialize_ipc_cache) instead. Tests can monkeypatch
# this constant down to verify the guard fires.
LARGE_TOPIC_THRESHOLD = 1_000_000


def share_warnings(view: "TopicView", others: "list[TopicView]") -> None:
    """Take the fields ``view`` warned about as said for ``others`` too."""
    named = {key[2:] for key in _WARNED_LEFT_OUT if key[:2] == (str(view._bag_path), view.name)}
    _WARNED_LEFT_OUT.update((str(v._bag_path), v.name, *field) for v in others for field in named)


def left_out_together(views: "Iterable[TopicView]", scan: bool) -> LeftOut:
    """What the tables of ``views`` of one topic, in different bags, leave out.
    ``scan`` as in :meth:`TopicView.left_out_fields`."""
    return LeftOut.of(view._find_left_out(scan) for view in views)


class IpcCache:
    """Handle to a streamed Arrow IPC cache of a single topic.

    Returned by ``TopicView.materialize_ipc_cache()``. The cache file
    lives on disk under the OS temp dir; ``scan()`` returns a
    ``pl.LazyFrame`` backed by it for filter/projection pushdown.

    Lifecycle is explicit. Use as a context manager, or call
    ``close()`` yourself, or both. ``__del__`` is a best-effort
    backstop only — do not rely on it (interpreter-shutdown ordering
    is not guaranteed, and on Windows an open mmap can prevent unlink).
    """

    def __init__(self, path: Path | None, _empty: bool = False):
        self._path = path
        self._empty = _empty
        self._closed = _empty  # an empty cache has nothing to close
        self._warned_unclosed = False

    @property
    def path(self) -> Path | None:
        """The on-disk Arrow IPC file, or None for an empty cache."""
        return self._path

    def scan(self) -> pl.LazyFrame:
        """Return a Polars LazyFrame over the cached topic data.

        Calling scan() after close() raises a clear error so notebook
        users get a real exception instead of silent corruption.
        """
        if self._closed and not self._empty:
            raise RuntimeError(
                "IpcCache.scan() called after close() — the cache file "
                "has been deleted. Re-create the cache via "
                "TopicView.materialize_ipc_cache()."
            )
        if self._empty or self._path is None:
            return pl.LazyFrame({"timestamp_ns": []})
        return pl.scan_ipc(str(self._path))

    def close(self) -> None:
        """Delete the temp file. Idempotent — safe to call multiple times."""
        if self._closed:
            return
        if self._path is not None:
            self._path.unlink(missing_ok=True)
        self._closed = True

    def __enter__(self) -> "IpcCache":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def __del__(self) -> None:
        # Best-effort backstop. Notebook users who forget to close get
        # a warning so the leak is visible rather than silent.
        if not self._closed and self._path is not None:
            try:
                import warnings
                if not self._warned_unclosed:
                    warnings.warn(
                        f"IpcCache for {self._path.name} was not closed; "
                        f"deleting via __del__. Use a context manager or "
                        f"call close() explicitly.",
                        ResourceWarning,
                        stacklevel=2,
                    )
                self._path.unlink(missing_ok=True)
            except Exception:
                # GC during interpreter shutdown can fail in many ways
                # (modules torn down, etc.); never propagate from __del__.
                pass


class TopicView:
    """Lazy view of a single topic, returned by ``BagFrame[topic_name]``.

    Supports conversion to Polars/Pandas/NumPy, message-level iteration,
    and bounded-memory chunked streaming for large topics. All eager
    conversion methods (``to_polars`` etc.) refuse topics larger than
    ``LARGE_TOPIC_THRESHOLD`` (1 M messages by default) unless you pass
    ``force=True`` — see the README "Performance contract".

    Example::

        from resurrector import BagFrame
        bf = BagFrame("experiment.mcap")
        imu = bf["/imu/data"]                            # TopicView (lazy)
        df = imu.to_polars()                             # Polars DataFrame
        for chunk in imu.iter_chunks(chunk_size=10_000): # bounded-memory
            print(chunk.shape)
    """

    _in_time_order = True  # a bag is read in the order of its log times

    def __init__(
        self,
        bag_path: Path,
        topic_name: str,
        topic_info: TopicInfo,
        start_time_ns: int | None = None,
        end_time_ns: int | None = None,
    ):
        self._bag_path = bag_path
        self._topic_name = topic_name
        self._topic_info = topic_info
        self._start_time_ns = start_time_ns
        self._end_time_ns = end_time_ns
        # Counts for the time range, filled when first asked for. A slice
        # shares one dict with every view it hands out.
        self._counted: dict[str, TopicInfo] = {}
        self._cached_df: pl.DataFrame | None = None

    @property
    def _info(self) -> TopicInfo:
        """``_topic_info`` with the count and rate of this view's time range."""
        if self._start_time_ns is None and self._end_time_ns is None:
            return self._topic_info
        if self._topic_name not in self._counted:
            self._counted.update(_count_window(
                parse_bag(self._bag_path), [self._topic_info],
                self._start_time_ns, self._end_time_ns,
            ))
        return self._counted[self._topic_name]

    @property
    def name(self) -> str:
        """The topic name as recorded in the bag (e.g. ``"/imu/data"``)."""
        return self._topic_name

    @property
    def message_type(self) -> str:
        """ROS message type string (e.g. ``"sensor_msgs/msg/Imu"``)."""
        return self._topic_info.message_type

    @property
    def message_count(self) -> int:
        """Number of messages on this topic: in the bag, or in the time range
        for a view from :meth:`BagFrame.time_slice`. A slice counts them once,
        from message headers, when first asked."""
        return self._info.message_count

    @property
    def frequency_hz(self) -> float | None:
        """Average publish rate in Hz between the topic's own first and last
        message, or ``None`` if not computable (fewer than two messages, or
        all at one time). Within the time range, for a sliced view."""
        return self._info.frequency_hz

    @property
    def is_image_topic(self) -> bool:
        """True iff the topic is ``sensor_msgs/msg/Image`` or ``CompressedImage``."""
        return self._topic_info.message_type in _IMAGE_TYPES

    @property
    def undecodable_reason(self) -> str | None:
        """Why this topic's message fields can't be read, or None when they can.

        Not None when the type has no registered decoder, the bag embeds
        no usable definition of it, and nothing loaded with
        :func:`resurrector.load_decoders` covers it. Then ``iter_chunks``,
        ``to_polars`` and everything built on them raise
        :class:`UndecodableTopicError`; ``iter_messages`` still yields the
        raw bytes, and the health checks still cover the topic.
        """
        return why.reason if (why := self._undecodable()) else None

    def _undecodable(self) -> UndecodableTopic | None:
        found = parse_bag(self._bag_path).undecodable_topics([self._topic_name])
        return found[0] if found else None

    def left_out_fields(self, *, scan: bool = True) -> dict[str, str]:
        """Message fields that aren't columns in this topic's tables, and what they hold.

        A table has one column per number, string or bool, and one per
        element of a numeric list of up to 128 values. Longer lists (a
        LaserScan's ``ranges``), lists of strings (joint names) or messages
        (``/tf``'s ``transforms``), covariances and raw bytes stay in
        :meth:`iter_messages`. A list that is longer than that in some
        messages only has columns, which those messages leave empty.

        Covers every message: once the topic has been read this is free, and
        before that it reads the messages if the topic has a list whose length
        can change.

        Args:
            scan: False answers from what has been read so far, or else from
                the topic's first messages.

        Example::

            bf["/lidar/scan"].left_out_fields()
            # {'ranges': '360 numbers', 'intensities': '360 numbers'}
        """
        return {name: what for name, (_, what) in self._find_left_out(scan).fields().items()}

    def _left_out_key(self) -> tuple:
        st = self._bag_path.stat()
        return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, self._topic_name,
                self._start_time_ns, self._end_time_ns, registered_decoder(self.message_type))

    def _find_left_out(self, scan: bool) -> LeftOut:
        key = self._left_out_key()
        with _LEFT_OUT_LOCK:
            found = _LEFT_OUT.get(key)
        if found is not None and (found.complete or not scan):
            return found
        # A read that stopped early is taken up where it did.
        found = copy.deepcopy(found) or LeftOut()
        rows = parse_bag(self._bag_path).iter_rows(
            topics=[self._topic_name], end_time_ns=self._end_time_ns, left=found,
            start_time_ns=self._start_time_ns if found.last_ns is None else found.last_ns)
        try:
            with peeking():
                for i, (_, row) in enumerate(rows, 1):
                    found.columns.update(c for c in row if c.endswith(".0"))
                    found.last_ns = row["timestamp_ns"]
                    if not found.may_change() or (i == 20 and not scan):
                        break
        except (DecodeFailedError, UnreadableBagError):
            pass  # reading the topic says so
        found.complete = scan
        self._keep_left_out(key, found)
        return found

    def _keep_left_out(self, key: tuple, found: LeftOut) -> None:
        with _LEFT_OUT_LOCK:
            have = _LEFT_OUT.get(key)
            if have is None or not have.complete:
                _LEFT_OUT[key] = found
            _LEFT_OUT.move_to_end(key)
            while len(_LEFT_OUT) > _LEFT_OUT_MAX:
                _LEFT_OUT.popitem(last=False)

    def _warn_left_out(self, found: LeftOut) -> None:
        """Log one warning naming the data a read's table left out. Raw
        bytes (pixels, points) and covariances are left to the docs."""
        bag = str(self._bag_path)
        if (bag, self._topic_name) in _WARNED_LEFT_OUT or _PEEKING.get():
            return
        named = {n: what for n, (kind, what) in found.fields().items()
                 if kind != "bytes" and not n.endswith("covariance")
                 and (bag, self._topic_name, n) not in _WARNED_LEFT_OUT}
        if named:
            _WARNED_LEFT_OUT.update((bag, self._topic_name, n) for n in named)
            with naming():  # no bag: it's the topic's type, see share_warnings()
                logger.warning(
                    "%s: %s not in the table: %s. Read %s with iter_messages().",
                    self._topic_name, "1 field is" if len(named) == 1 else f"{len(named)} fields are",
                    "; ".join(f"{n} ({what})" for n, what in named.items()),
                    "it" if len(named) == 1 else "them",
                )

    def iter_messages(self) -> Iterator[Message]:
        """Yield raw decoded messages one at a time. Memory bounded by message size.

        Each yielded ``Message`` has ``.topic``, ``.timestamp_ns``,
        ``.data`` (decoded fields as a dict), and ``.raw_data`` (the
        underlying serialized bytes). Use this when you need access to
        the raw schema-decoded fields rather than a flattened DataFrame.

        Example::

            for msg in bf["/imu/data"].iter_messages():
                accel_x = msg.data["linear_acceleration"]["x"]
                t = msg.timestamp_ns
        """
        parser = parse_bag(self._bag_path)
        yield from parser.read_messages(
            topics=[self._topic_name],
            start_time_ns=self._start_time_ns,
            end_time_ns=self._end_time_ns,
        )

    def iter_images(self) -> Iterator[tuple[int, np.ndarray]]:
        """Yield ``(timestamp_ns, image_array)`` pairs for an image topic.

        Colour frames are HxWx3 RGB or HxWx4 RGBA uint8, whatever order the
        camera recorded (OpenCV wants BGR: ``frame[..., ::-1]``). Gray
        frames are HxW. Depth keeps its type and unit: ``16UC1`` is uint16
        millimetres, ``32FC1`` float32 metres;
        :func:`resurrector.ingest.images.to_display` makes an 8-bit picture
        of one. A damaged frame is skipped, and a warning at the end says
        how many were.

        Raises:
            TypeError: If this topic is not an image type — see
                :attr:`is_image_topic`.
            UnsupportedImageEncodingError: The frames are in an encoding
                that can't be read, or in a video codec (h264, h265, av1).

        Example::

            from PIL import Image
            for ts, frame in bf["/camera/rgb"].iter_images():
                Image.fromarray(frame).save(f"frame_{ts}.png")
        """
        if not self.is_image_topic:
            raise TypeError(
                f"Topic '{self._topic_name}' is not an image topic "
                f"(type: {self._topic_info.message_type})"
            )

        is_compressed = self._topic_info.message_type == "sensor_msgs/msg/CompressedImage"
        damaged, first = 0, None
        for msg in self.iter_messages():
            arr = get_compressed_image_array(msg) if is_compressed else get_image_array(msg)
            if arr is not None:
                yield msg.timestamp_ns, arr
            else:
                damaged, first = damaged + 1, msg.timestamp_ns if first is None else first
                why = (f"not a whole JPEG or PNG picture; their format says {msg.data.get('format', '')!r}"
                       if is_compressed else "fewer bytes than the image size needs")
        if damaged:
            start = parse_bag(self._bag_path).get_metadata().start_time_ns
            logger.warning("%d frame(s) on %s couldn't be decoded and were skipped (first at %.3f s of the bag): %s.",
                           damaged, self._topic_name, (first - start) / 1e9, why)

    def iter_chunks(self, chunk_size: int = 50_000) -> Iterator[pl.DataFrame]:
        """Yield the topic as Polars DataFrames in fixed-size chunks. Bounded memory.

        Raises :class:`UndecodableTopicError` on the call, before reading,
        when the topic's message type can't be decoded (see
        :attr:`undecodable_reason`).

        This is the core streaming primitive. Memory usage is bounded
        by ``chunk_size`` regardless of total topic size — open a 100 GB
        bag without OOMing. Nested message fields are flattened with
        dot notation (``linear_acceleration.x``, ``orientation.w``).

        Args:
            chunk_size: Rows per yielded DataFrame. Default 50_000.
                Lower for tighter RSS budgets; raise to amortize the
                per-chunk overhead on fast disks.

        Yields:
            ``pl.DataFrame`` with up to ``chunk_size`` rows and a
            ``timestamp_ns`` column plus one column per leaf message field
            that appears anywhere in that chunk. A field missing from some
            messages (an empty JointState ``velocity``) is null there; the
            column set can differ between chunks. Lists of up to 128
            numbers become ``field.0``, ``field.1`` ... A warning at the
            end names what isn't in the table (:meth:`left_out_fields`).

        Example::

            # Peak acceleration, one chunk in memory at a time
            peak = max(chunk["linear_acceleration.z"].max()
                       for chunk in bf["/imu/data"].iter_chunks(chunk_size=10_000))

            # A large topic at 1 Hz: the message nearest each second
            from resurrector.core.streaming import concat_chunks  # chunks can differ in columns
            from resurrector.core.transforms import iter_downsample_temporal
            slow = concat_chunks(iter_downsample_temporal(bf["/imu/data"].iter_chunks(), 1))
        """
        chunk_size = whole_number("chunk_size", chunk_size)
        parser = parse_bag(self._bag_path)
        undecodable = parser.undecodable_topics([self._topic_name])
        if undecodable:
            raise UndecodableTopicError(undecodable)
        return self._iter_chunks(parser, chunk_size)

    def _page(self, offset: int, limit: int) -> pl.DataFrame:
        """``limit`` rows of the table from row ``offset`` on. Reads the
        messages before them too, but keeps none."""
        parser = parse_bag(self._bag_path)
        if undecodable := parser.undecodable_topics([self._topic_name]):
            raise UndecodableTopicError(undecodable)
        rows = parser.iter_rows(topics=[self._topic_name], start_time_ns=self._start_time_ns,
                                end_time_ns=self._end_time_ns)
        with contextlib.closing(rows):
            with peeking():  # what fails to decode before the page isn't on it
                next(itertools.islice(rows, offset, offset), None)
            page = [row for _, row in itertools.islice(rows, limit)]
        return self._table(page) if page else pl.DataFrame(schema={"timestamp_ns": pl.Int64})

    def _table(self, rows: list[dict[str, Any]]) -> pl.DataFrame:
        """``rows`` as a table. A decoder of the user's own can give objects
        that no column type holds, such as a UUID or an Enum. polars keeps
        them as Python objects, which Arrow and Parquet write as addresses in
        memory and no other file takes, so the table has their text."""
        df = _rows_to_frame(rows)
        said = said_here()
        said = _WARNED_LEFT_OUT if said is None else said
        for col in [c for c, dtype in df.schema.items() if dtype == pl.Object]:
            values = df[col].to_list()
            kind = type(next(v for v in values if v is not None)).__name__
            df = df.with_columns(pl.Series(col, [None if v is None else str(v) for v in values], dtype=pl.String))
            key = (self.message_type, col, kind)
            if key not in said and not _PEEKING.get():
                said.add(key)
                with naming():  # no bag: it's the topic's decoder
                    logger.warning("%s: %s holds %s objects, which a table has no type for, so it has their text. To have "
                                   "something else, return numbers or text from the decoder of %s.",
                                   self._topic_name, col, kind, self.message_type)
        return df

    def _iter_chunks(self, parser: MCAPParser, chunk_size: int) -> Iterator[pl.DataFrame]:
        # Rows come straight from the parser: the same rows as flattening
        # each iter_messages() dict, built without the dict where it can.
        buffer: list[dict[str, Any]] = []
        found, key = LeftOut(), self._left_out_key()
        rows = parser.iter_rows(
            topics=[self._topic_name],
            start_time_ns=self._start_time_ns,
            end_time_ns=self._end_time_ns,
            left=found,
        )

        def frame() -> pl.DataFrame:
            nonlocal buffer
            found.last_ns = buffer[-1]["timestamp_ns"]
            df = self._table(buffer)
            found.columns.update(c for c in df.columns if c.endswith(".0"))
            buffer = []
            return df

        try:
            for _topic, row in rows:
                buffer.append(row)
                if len(buffer) >= chunk_size:
                    yield frame()
            found.complete = True
            if buffer:
                yield frame()
        finally:
            self._keep_left_out(key, found)
            self._warn_left_out(found)

    def materialize_ipc_cache(self, chunk_size: int = 50_000) -> "IpcCache":
        """Stream the topic to a temporary Arrow IPC file and return a handle.

        Returns an ``IpcCache`` whose ``.scan()`` produces a
        ``pl.LazyFrame`` with real filter/projection pushdown. Memory
        usage is bounded by ``chunk_size`` regardless of topic size.

        Lifecycle is **explicit** — the temp file is owned by the
        returned cache and is deleted only when ``.close()`` is called
        (or when the cache is used as a context manager). This
        replaces the v0.3.x ``to_lazy_polars()`` method, which leaked
        the temp file.

        Chunks are combined the way :meth:`to_polars` combines them: a
        column missing from a chunk is null there, and a chunk that adds
        a column or widens a dtype (int, then float) widens the file.
        Widening rewrites the rows already cached, one batch at a time,
        so memory stays bounded by ``chunk_size``.

        Examples
        --------
        Context-manager usage (preferred — file is cleaned up
        deterministically when the block exits)::

            with bf["/imu/data"].materialize_ipc_cache() as cache:
                df = cache.scan().filter(pl.col("linear_acceleration.z") > 9).collect()

        Explicit usage::

            cache = bf["/imu/data"].materialize_ipc_cache()
            try:
                df = cache.scan().filter(pl.col("linear_acceleration.z") > 9).collect()
            finally:
                cache.close()
        """
        import tempfile
        import pyarrow.ipc as ipc

        made: list[Path] = []

        def new_path() -> Path:
            tmp = tempfile.NamedTemporaryFile(
                # Cut: a file name holds 255 bytes, a topic name can be longer.
                prefix=f"resurrector_{self._topic_name.lstrip('/').replace('/', '_')[:50]}_",
                suffix=".arrow",
                delete=False,
            )
            tmp.close()
            made.append(Path(tmp.name))
            return made[-1]

        tmp_path = new_path()
        writer = None
        schema = None
        try:
            for chunk in self.iter_chunks(chunk_size):
                if chunk.height == 0:
                    continue
                if schema is not None and chunk.schema != schema:
                    chunk = _combine_chunks(chunk, schema)
                    if chunk.schema != schema:
                        # An IPC file has one schema, so a new column or a
                        # wider dtype means rewriting the rows cached so far.
                        writer.close()
                        writer = None
                        old, tmp_path = tmp_path, new_path()
                        writer = _rewrite_ipc(old, tmp_path, chunk.schema)
                        old.unlink()
                schema = chunk.schema
                table = to_arrow(chunk)
                if writer is None:
                    writer = ipc.new_file(str(tmp_path), table.schema)
                writer.write_table(table)
        except BaseException:
            if writer is not None:
                writer.close()
            for path in made:
                path.unlink(missing_ok=True)
            raise

        if writer is None:
            # Empty topic — delete the placeholder file immediately and
            # return a cache that scans to an empty LazyFrame.
            tmp_path.unlink(missing_ok=True)
            return IpcCache(path=None, _empty=True)

        writer.close()
        return IpcCache(path=tmp_path)

    def to_polars(self, force: bool = False) -> pl.DataFrame:
        """Materialize the entire topic as one Polars DataFrame.

        Flattens nested message fields with dot notation (e.g.
        ``linear_acceleration.x``, ``orientation.w``). Cached after
        the first call so repeated access is free.

        Args:
            force: Bypass the ``LARGE_TOPIC_THRESHOLD`` (1 M messages)
                guard and materialize anyway. Use only when you've
                confirmed the topic fits in RAM. For larger topics
                prefer :meth:`iter_chunks` or
                :meth:`materialize_ipc_cache`.

        Returns:
            ``pl.DataFrame`` with a ``timestamp_ns`` column plus one
            column per leaf message field. A warning names data that isn't
            in the table, whichever message holds it (see
            :meth:`left_out_fields`).

        Raises:
            LargeTopicError: if ``message_count > LARGE_TOPIC_THRESHOLD``
                and ``force`` is False. A slice counts only its own
                messages. The exception message points at the streaming
                alternatives.

        Example::

            df = bf["/imu/data"].to_polars()
            big = bf["/camera/rgb"].to_polars(force=True)  # only if you have RAM
        """
        if self._cached_df is not None:
            return self._cached_df

        if (
            not force
            and self._topic_info.message_count > LARGE_TOPIC_THRESHOLD
            and self.message_count > LARGE_TOPIC_THRESHOLD  # a slice may be small
        ):
            raise LargeTopicError(
                topic_name=self._topic_name,
                message_count=self.message_count,
                threshold=LARGE_TOPIC_THRESHOLD,
            )

        # Fold chunks one at a time instead of building a list — even
        # when force=True, we shouldn't double-buffer (raw chunks list
        # plus the concatenated DataFrame).
        result: pl.DataFrame | None = None
        for chunk in self.iter_chunks():
            if chunk.height == 0:
                continue
            result = chunk if result is None else concat_chunks([result, chunk])

        if result is None:
            result = pl.DataFrame({"timestamp_ns": []})

        self._cached_df = result
        return result

    def to_pandas(self, force: bool = False):
        """Materialize the entire topic as a Pandas DataFrame.

        Convenience wrapper around :meth:`to_polars` for users who
        prefer Pandas. Same large-topic guard applies; pass
        ``force=True`` to bypass it.

        Returns:
            ``pandas.DataFrame``.

        Example::

            df_pd = bf["/imu/data"].to_pandas()
            smooth = df_pd.set_index("timestamp_ns")["linear_acceleration.x"].rolling(20).mean()
        """
        df = self.to_polars(force=force)
        self._warn_gaps_round(df)
        return df.to_pandas()

    def _warn_gaps_round(self, df: pl.DataFrame) -> None:
        """Name the integer columns NumPy and Pandas can't hold exactly: with a
        value missing (a list that is shorter in some messages) they are float64."""
        from resurrector.core.export import _beyond_float64_exact

        rounded = [
            col for col, dtype in df.schema.items()
            if dtype.is_integer() and df[col].null_count() and _beyond_float64_exact(df[col])
        ]
        if rounded:
            logger.warning(
                "%s: %s has integers beyond +/-2**53 and no value in some messages, so it is "
                "float64 here, which rounds them. to_polars() keeps them exact.",
                self._topic_name, ", ".join(rounded),
            )

    def to_numpy(self, force: bool = False) -> dict[str, np.ndarray]:
        """Materialize the topic as a dict of column-name → numpy array.

        Columns that cannot be converted to a numeric ndarray (nested
        lists of varying length, structured fields, etc.) are skipped
        and their names collected under the ``__skipped__`` key in the
        return dict so callers can audit what was dropped.

        Same ``LARGE_TOPIC_THRESHOLD`` guard as :meth:`to_polars`.

        Returns:
            ``dict[str, np.ndarray]``. Always contains ``timestamp_ns``;
            also contains one entry per convertible flat field.

        Example::

            arrays = bf["/imu/data"].to_numpy()
            t = arrays["timestamp_ns"]
            ax = arrays["linear_acceleration.x"]
            print(arrays.get("__skipped__"))   # any columns that didn't convert
        """
        df = self.to_polars(force=force)
        self._warn_gaps_round(df)
        result: dict[str, np.ndarray] = {}
        skipped: list[str] = []
        for col in df.columns:
            try:
                result[col] = df[col].to_numpy()
            except Exception as e:
                skipped.append(f"{col}: {type(e).__name__}: {e}")
        if skipped:
            result["__skipped__"] = np.array(skipped, dtype=object)
        return result

    def __len__(self) -> int:
        return self.message_count

    def __repr__(self) -> str:
        freq = f"{rate_text(self.frequency_hz)}Hz" if self.frequency_hz else "unknown Hz"
        window = ""
        if self._start_time_ns is not None or self._end_time_ns is not None:
            window = ", " + _window_text(
                parse_bag(self._bag_path).get_metadata(), self._start_time_ns, self._end_time_ns)
        return (
            f"TopicView('{self._topic_name}', type={self._topic_info.types}, "
            f"count={self.message_count}, freq={freq}{window})"
        )


class BagFrame:
    """Pandas-like front door for a rosbag file. The main entry point of the library.

    Lazy by default — construction reads only metadata, not message
    payloads. Topics are accessed with bracket-indexing (``bf[topic]``)
    which returns a :class:`TopicView`. From there you can convert to
    Polars / Pandas / NumPy, iterate in bounded-memory chunks, or feed
    into :meth:`sync` / :meth:`export`.

    Args:
        path: Path to a bag file. Supports ``.mcap`` natively;
            a ``.bag`` (ROS 1), and a ``.db3`` file or its folder
            (ROS 2 SQLite), are converted to an MCAP copy beside them the
            first time. A ``.bag`` needs the ``[ros1]`` extra or the
            ``mcap`` command-line tool, a ``.db3`` needs ROS 2 on PATH
            (the error says how to convert one without it).

    Example::

        from resurrector import BagFrame

        bf = BagFrame("experiment.mcap")
        bf.info()                                          # rich overview
        df = bf["/imu/data"].to_polars()                   # Polars DataFrame
        report = bf.health_report()                        # 0-100 quality score
        synced = bf.sync(["/imu/data", "/joint_states"],   # multi-stream sync
                         method="nearest", tolerance_ms=50)
        bf.export(topics=["/imu/data"], format="parquet",  # ML-ready export
                  output="./data")
    """

    # A time slice's range on the log clock; None is open. See TimeslicedBagFrame.
    _start_ns: int | None = None
    _end_ns: int | None = None

    def __init__(self, path: str | Path):
        """Open a bag for analysis. Reads metadata only — message payloads stay on disk.

        Raises:
            FileNotFoundError: If the path doesn't exist.

        Example::

            bf = BagFrame("~/.resurrector/demo_sample.mcap")
        """
        path = user_path(path)
        if not path.exists():
            raise BagNotFoundError(path)
        path = resolve_bag_path(path)
        self._open(path, parse_bag(path))

    def _open(self, path: Path, parser: MCAPParser) -> None:
        self._path = path
        self._parser = parser
        self._metadata: BagMetadata | None = None
        self._health_reports: dict[str, BagHealthReport] = {}  # by config

    @property
    def path(self) -> Path:
        """Filesystem path to the bag file."""
        return self._path

    @property
    def has_checksums(self) -> bool:
        """Whether the file stores a checksum of each chunk of data. A read then
        raises :class:`~resurrector.core.exceptions.DamagedBagError` on data that
        changed since it was recorded; without them (rosbag2 writes none by
        default) it does for a message that is missing or has another time than
        the bag's index says, and a changed value inside one goes unnoticed."""
        return self._parser.has_checksums()

    @property
    def metadata(self) -> BagMetadata:
        """Cached :class:`BagMetadata` — start/end time, topics, schemas, etc."""
        if self._metadata is None:
            self._metadata = self._parser.get_metadata()
        return self._metadata

    @property
    def topics(self) -> list[TopicInfo]:
        """List of :class:`TopicInfo` records (name, type, count, frequency)."""
        return self.metadata.topics

    @property
    def topic_names(self) -> list[str]:
        """List of topic names as strings — convenient for iteration."""
        return [t.name for t in self._recorded.topics]

    @property
    def _recorded(self) -> BagMetadata:
        """The whole recording's metadata, also on a slice of it."""
        return self.metadata

    @property
    def duration_sec(self) -> float:
        """Bag duration in seconds (end - start)."""
        return self.metadata.duration_sec

    @property
    def _window_ns(self) -> tuple[int, int]:
        """Start and end on the log clock: the bag's, cut to the slice's range."""
        first, last = self._recorded.start_time_ns, self._recorded.end_time_ns
        start = first if self._start_ns is None else min(max(self._start_ns, first), last)
        end = last if self._end_ns is None else max(min(self._end_ns, last), start)
        return start, end

    @property
    def _window_sec(self) -> tuple[float, float]:
        """Start and end in seconds from the start of the recording, also for a
        slice of a slice: the numbers to say, and to write in a file."""
        zero = self._recorded.start_time_ns
        start, end = self._window_ns
        return (start - zero) / 1e9, (end - zero) / 1e9

    @property
    def message_count(self) -> int:
        """Total number of messages across all topics."""
        return self.metadata.message_count

    def __getitem__(self, topic_name: str) -> TopicView:
        """Return a lazy :class:`TopicView` for ``topic_name`` — the main accessor.

        Raises:
            KeyError: If the topic is not present. The error message
                lists the available topics.

        Example::

            imu = bf["/imu/data"]               # TopicView, no I/O yet
            df = imu.to_polars()                # actual read happens here
        """
        return TopicView(
            self._path, topic_name, self._find_topic(topic_name),
            start_time_ns=self._start_ns, end_time_ns=self._end_ns,
        )

    def __contains__(self, topic_name: object) -> bool:
        """``"/imu/data" in bf``: whether the bag has the topic."""
        return topic_name in self.topic_names

    def __iter__(self) -> Iterator[str]:
        """``for topic in bf``: the topic names, like a DataFrame's columns."""
        return iter(self.topic_names)

    def __len__(self) -> int:
        """Number of topics (:attr:`message_count` counts messages)."""
        return len(self.topic_names)

    def __bool__(self) -> bool:
        return True  # also for a bag with no topics, which has len() 0

    def undecodable_topics(self, topics: list[str] | None = None) -> list[UndecodableTopic]:
        """Topics whose message fields can't be read, with the reason for each.

        Reads only the bag's summary. Of ``topics`` (default: all), the
        ones whose type has no registered decoder, no usable definition
        in the bag, and nothing loaded with :func:`resurrector.load_decoders`.
        Reading their fields raises :class:`UndecodableTopicError`; the
        health checks still cover them.

        Example::

            for t in bf.undecodable_topics():
                print(t.topic, t.message_type, t.reason)
        """
        return self._parser.undecodable_topics(topics)

    def _find_topic(self, name: str) -> TopicInfo:
        """Find a topic by name, raising KeyError if not found."""
        for t in self._recorded.topics:
            if t.name == name:
                return t
        available = ", ".join(self.topic_names)
        raise KeyError(f"Topic '{name}' not found. Available: {available}.{comma_note([name], self.topic_names)}")

    def info(self) -> str:
        """Print and return a human-readable summary of the bag.

        Like ``pandas.DataFrame.info()`` — shows the bag's name, health
        score, duration, size, and a per-topic table (name, type, count,
        frequency, health). Side effect: prints to stdout.

        Returns:
            The same text as a string. A notebook or the Python prompt
            doesn't show it a second time.

        Example::

            bf.info()
            text = bf.info()  # also keeps it
        """
        health = self.health_report()
        lines = [
            f"RosBag Resurrector — {self._path.name}",
            f"Health Score: {health.score}/100 ({_errors_and_warnings(health)})",
            " | ".join(f"{name}: {value}" for name, value in self._overview()),
            "",
        ]
        rows = [("Topic", "Type", "Count", "Freq(Hz)", "Health")]
        for topic in self.metadata.topics:
            scored = health.topic_scores.get(topic.name)
            health_str = scored.state if scored is not None else "?"
            rows.append((topic.name, topic.types, f"{topic.message_count:,}",
                         _hz_text(topic), health_str))
        widths = [max(map(len, column)) for column in zip(*rows)]
        table = ["  ".join(f"{cell:{'<' if i < 2 else '>'}{width}}"
                           for i, (cell, width) in enumerate(zip(row, widths))) for row in rows]
        table.insert(1, "-" * len(table[0]))

        text = _Printed("\n".join(lines + table))
        print(text)
        return text

    def _overview(self) -> list[tuple[str, str]]:
        """The facts above the table in :meth:`info` and in a notebook."""
        size, facts = _format_size(recording_size(self._path)), []
        if isinstance(self, TimeslicedBagFrame):
            facts.append(("Slice", f"{_window_text(self._bag, *self._window_ns)} "
                                   f"of {length_text(self._bag.duration_sec)}"))
            size += " (whole file)"
        return facts + [
            ("Duration", length_text(self.duration_sec)), ("Size", size),
            ("Topics", f"{len(self.topics)}"), ("Messages", f"{self.message_count:,}"),
        ]

    def time_slice(
        self, start: str | float | None = None, end: str | float | None = None,
    ) -> "TimeslicedBagFrame":
        """Return a view of the bag restricted to a time range.

        The slice is a ``BagFrame`` over the messages in ``[start, end)``:
        ``[topic]``, :meth:`sync`, :meth:`export`, :meth:`health_report`,
        :meth:`info`, counts and durations all cover that range, and it can
        be sliced again. Nothing is copied. Useful for "I only care about
        the manipulation segment" without re-recording.

        Args:
            start: Start time, in seconds from the bag's start: a number, or
                text such as ``"10s"``, ``"5 seconds"``, ``"500ms"``,
                ``"1.5min"`` or ``"2h"``. ``None`` is the bag's start, and so
                is a time before it: -1 doesn't count from the end.
            end: End time, in the same forms. A message exactly at ``end``
                isn't in the slice, so slices that meet share none. ``None``,
                or the bag's own end, goes through the last message.

        Returns:
            :class:`TimeslicedBagFrame`. A range that misses the bag gives an
            empty slice, with a warning that names the bag's range.

        Raises:
            ValueError: ``end`` is before ``start``, or a time can't be read.

        Example::

            chunk = bf.time_slice("1s", "3s")
            df = chunk["/imu/data"].to_polars()
            synced = chunk.sync(["/imu/data", "/joint_states"])
        """
        start_sec, end_sec = _parse_time(start, -math.inf), _parse_time(end, math.inf)
        duration = self.duration_sec
        lo = 0.0 if start_sec is None else start_sec
        hi = duration if end_sec is None else end_sec
        what = f"time_slice({_seconds(start_sec)}, {_seconds(end_sec)})"
        part = "slice" if isinstance(self, TimeslicedBagFrame) else "bag"
        bag = f"This {part} runs from 0 to {sec_text(duration, 3)} s"
        if max(lo, hi) >= _LOOKS_LIKE_EPOCH > duration:
            bag += ("; times are seconds from its start, and these look like clock times, "
                    "so subtract bf.metadata.start_time_sec")
        if start_sec is not None and end_sec is not None and hi < lo:
            raise ValueError(f"{what} ends before it starts. {bag}.")
        if end_sec is not None and lo <= duration and sec_to_ns(hi) >= sec_to_ns(duration):
            end_sec = None  # time_slice(0, bf.duration_sec) is the whole bag
        elif lo > duration or (end_sec is not None and (hi <= 0 or hi == lo)):
            logger.warning("%s holds no messages. %s.", what, bag)
        elif lo < 0 and end_sec is None:  # a list's [-1:] counts from the end
            logger.warning("%s is the whole %s: times count from its start. %s.", what, part, bag)
        return TimeslicedBagFrame(self, None if lo <= 0 else start_sec, end_sec)

    def health_report(
        self, config: HealthConfig | None = None, *, progress: Callable[[int], None] | None = None,
    ) -> BagHealthReport:
        """Compute a 0-100 quality score for the bag plus per-topic breakdowns.

        Finds missing messages (single drops and time gaps), rate changes,
        timestamps that step back (log times in the file, ``header.stamp``
        on types that start with a Header) or stand still, topics that start
        late, end early or recorded nothing, message-size anomalies, and a
        missing file of a split recording. Each topic is judged against its
        own typical interval and size. Every point off 100 has an issue that
        explains it. Topics with fewer than 10 messages, no steady rate, or
        latched ones like ``/tf_static`` aren't judged on rate, gaps, start
        or end; an INFO issue names the first two kinds.

        One streaming pass over message headers: memory is bounded by
        ``num_topics x constant`` regardless of bag size. Cached per config.
        On a :meth:`time_slice` it covers the slice; a topic with messages
        beyond its edge didn't start late or end early there.

        Args:
            config: Your own thresholds, for this call. Defaults to
                :class:`HealthConfig`'s.
            progress: Called every 100,000 messages with the count so far.
                Raise from it to stop the pass.

        Raises:
            DamagedBagError: Part of the bag can't be read. Its ``parts``
                are all such parts of the bag (of a slice, the first).

        Returns:
            ``BagHealthReport`` with ``.score`` (0-100), ``.issues`` (list
            of typed findings), ``.recommendations`` (suggested next steps),
            ``.topic_scores`` (per-topic breakdown) and
            ``.issues_by_check()`` (one line per topic and check, as the
            terminal shows them). A gap is an error when it lasts a second
            and at least five of the topic's usual intervals, or the topic
            lost a fifth of its messages; else a warning.

        Example::

            r = bf.health_report()
            print(f"Score: {r.score}/100 — {len(r.issues)} issues")
            for issue in r.issues:
                print(f"  [{issue.severity.value}] {issue.message}")

            from resurrector.ingest.health_check import HealthConfig
            r = bf.health_report(config=HealthConfig(gap_multiplier=3.0))
        """
        from resurrector.ingest.clock import Clock
        from resurrector.ingest.health_check import (
            EXACT_MESSAGES, TopicHealthState, _worst_first, judge_by_the_rest, too_few, update_state,
        )

        if config is not None and not isinstance(config, HealthConfig):
            # Before 0.10 the first argument was progress.
            if not callable(config) or progress is not None:
                raise TypeError(f"config must be a HealthConfig, not {type(config).__name__}")
            config, progress = None, config
        checker = HealthChecker(config)
        config = checker.config
        # The config's values, not the object: it can be changed between calls.
        key = repr((sorted(vars(config).items()), sorted(config.weights.items())))
        cached = self._health_reports.get(key)
        if cached is not None:
            return cached

        nodes = self._parser.publishers()
        earlier, later = _in_the_files_around(self._parser.path, self._recorded.topics)
        start, end = self._window_ns
        states: dict[str, TopicHealthState] = {}
        for ti, whole in zip(self.metadata.topics, self._recorded.topics):
            # Without an index nobody knows when the topic began: then don't claim it's late.
            first, last = whole.first_time_ns, whole.last_time_ns
            before = self._start_ns is not None and (first is None or first < self._start_ns)
            after = self._end_ns is not None and (last is None or last >= self._end_ns)
            state = states[ti.name] = TopicHealthState(
                nodes=nodes.get(ti.name, 0),
                runs_before=before or ti.name in earlier,
                runs_after=after or ti.name in later,
                begins_ns=start if ti.name in earlier or before and first is not None else None,
                ends_ns=end if ti.name in later or after and last is not None else None,
                recorded_hz=whole.frequency_hz or 0.0,
            )
        # The usual interval and size of the bigger topics, from the index;
        # a smaller one is judged by all its messages.
        if any(t.message_count > EXACT_MESSAGES for t in self.metadata.topics):
            for topic, sample in self._parser.iter_samples(self._start_ns, self._end_ns, progress, self.metadata.topics):
                states[topic].judge_by(*sample)
        clock = Clock(ms_to_ns(config.out_of_order_error_min_ms, bound="min"))

        def last_of(topic: str) -> int | None:
            state = states.get(topic)
            return None if state is None else state.times[-1] if state.times else state.prev_log

        # Timestamps, sizes and header.stamp only, so payloads are never read.
        seen = 0
        try:
            for topic, timestamp_ns, size, stamp_ns in clock.undo(
                    self._parser.iter_timing(self._start_ns, self._end_ns), last_of):
                seen += 1
                if progress is not None and seen % 100_000 == 0:
                    progress(seen)
                state = states.get(topic)
                if state is None:
                    # Topic not in metadata (shouldn't happen normally) — skip.
                    continue
                update_state(state, topic, timestamp_ns, size, config, None, stamp_ns)
        except DamagedBagError as e:
            if self._start_ns is not None or self._end_ns is not None:
                raise
            # Whoever asks for the health of a bag wants to know of all the damage.
            raise self._parser.all_damage(
                e, None if progress is None else lambda n: progress(max(n, seen))) from None

        for name, state in states.items():
            if (state.begins_ns is None and state.ends_ns is None) or not too_few(state, config):
                continue
            parser = earlier.get(name) or later.get(name) or self._parser
            info = parser._infos()[name]  # noqa: SLF001
            judge_by_the_rest(state, name, config, parser.interval_runs(name), info.message_count,
                              (info.last_time_ns or 0) - (info.first_time_ns or 0))

        # Cached only once the pass finishes. A few configs at most: someone
        # sweeping thresholds shouldn't pile up reports.
        if len(self._health_reports) >= 8:
            self._health_reports.pop(next(iter(self._health_reports)))
        report = self._health_reports[key] = checker.run_streaming(
            states=states,
            bag_start_ns=self.metadata.start_time_ns,
            bag_end_ns=self.metadata.end_time_ns,
            part="time slice" if isinstance(self, TimeslicedBagFrame) else "bag",
            clock=clock,
            zero_ns=self._recorded.start_time_ns,
        )
        if missing := missing_file_issue(self._parser.path):
            report.issues = _worst_first([*report.issues, missing])
            report.recommendations.insert(0, MISSING_FILE_ADVICE)
        if faults := [HealthIssue("damaged_file", Severity.WARNING, f"This file {what}")
                      for what in self._parser.file_faults() if what]:
            report.issues = _worst_first([*report.issues, *faults])
        if not self.has_checksums:
            report.issues.append(HealthIssue("checksums", Severity.INFO, (
                "This file stores no chunk checksums, so damage that only changes a value can't be detected")))
        return report

    def sync(
        self,
        topics: list[str],
        method: str = "nearest",
        tolerance_ms: float | None = None,
        anchor: str | None = None,
        *,
        engine: str = "auto",
        out_of_order: str = "error",
        boundary: str = "null",
        max_buffer_messages: int = 100_000,
        max_lateness_ms: float = 0.0,
    ) -> pl.DataFrame:
        """Synchronize multiple topics by timestamp.

        Args:
            topics: List of topic names to synchronize.
            method: ``"nearest"``, ``"interpolate"``, or ``"sample_and_hold"``.
            tolerance_ms: The largest time difference (ms) that still counts
                as a match. ``None`` (default) is 50 ms for ``nearest`` and
                no limit for the other two; when you pass it, a held sample
                older than it, or interpolation across a longer gap, is no
                match.
            anchor: Topic to use as the time reference. Defaults to the
                topic with the most messages.
            engine: ``"eager"`` (load every topic, v0.3.x behavior),
                ``"streaming"`` (per-topic bounded buffers), or
                ``"auto"`` (eager when all topics are under
                ``LARGE_TOPIC_THRESHOLD``, streaming otherwise — the default).
            out_of_order: ``"error"`` (default), ``"warn_drop"`` or
                ``"reorder"``. Has no effect on a bag, whose messages are
                always read in log-time order; see
                :func:`resurrector.core.sync.synchronize`.
            boundary: interpolate-only: what to do with a row before a
                topic's first sample or after its last. ``"null"``
                (default) leaves its columns without a value, ``"drop"``
                leaves the row out, ``"hold"`` takes the nearest sample,
                ``"error"`` raises :class:`SyncBoundaryError`.
            max_buffer_messages, max_lateness_ms: for
                ``out_of_order="reorder"``. Have no effect on a bag.

        Returns:
            A unified Polars DataFrame with columns prefixed by topic name
            (``/imu/data`` -> ``imu_data__``; topics that would share a
            prefix get different ones, with a warning).
            Non-anchor numeric columns are Float64, NaN where unmatched;
            the full dtype rules, and where the streaming engine differs
            from eager, are in the :mod:`resurrector.core.sync` docstring.
            A topic with no messages in the range is named in a warning;
            its columns stay, without values, when the bag has messages
            of it elsewhere. So is one that no row has a value of, or
            under 1% of them, with why.

        Raises:
            SyncOutOfOrderError, SyncBufferExceededError,
                SyncBoundaryError, SyncSchemaDriftError: see
                :func:`resurrector.core.sync.synchronize`.
            ValueError: An unknown option value or a negative tolerance.
            TypeError: ``topics`` is one name, not a list of them.
        """
        from resurrector.core.sync import synchronize, views_of
        return synchronize(
            views_of(self, topics),
            method=method,
            tolerance_ms=tolerance_ms,
            anchor=anchor,
            engine=engine,
            out_of_order=out_of_order,
            boundary=boundary,
            max_buffer_messages=max_buffer_messages,
            max_lateness_ms=max_lateness_ms,
        )

    def export(
        self,
        topics: list[str] | None = None,
        format: str | None = None,
        output: str = "./export",
        sync: bool | None = None,
        sync_method: str | None = None,
        downsample_hz: float | None = None,
        preset: str | None = None,
        split: dict[str, float] | None = None,
        split_strategy: str = "time",
        task: str | None = None,
        action_topics: list[str] | None = None,
        skip_undecodable: bool = False,
        overwrite: bool = False,
        sync_tolerance_ms: float | None = None,
        sync_anchor: str | None = None,
        allow_any_action: bool = False,
    ) -> Path:
        """Export bag data to ML-friendly formats — the main bulk-export entry point.

        Streams topic data through the chosen format writer; exports to
        Parquet, HDF5, CSV, Zarr, and RLDS are bounded by chunk size, not
        topic size. ``sync=True`` writes the synced table a chunk at a
        time too (topics under ``LARGE_TOPIC_THRESHOLD`` go through the
        eager sync engine, which loads them first). NumPy ``.npz``
        materializes per-topic and refuses topics over 1 M messages with
        a clear :class:`LargeTopicError`.
        ``lerobot`` streams its input but holds one episode's frame grid
        (duration x fps x numeric fields) in memory, because LeRobot's own
        writer buffers an episode before saving; camera frames go to disk.

        Args:
            topics: Topics to export. ``None`` means every topic (or, with a
                preset, the preset's ``topic_filter`` decides).
            format: One of ``parquet`` (default), ``hdf5``, ``csv``,
                ``numpy``, ``zarr`` / ``rlds`` (need ``[all-exports]``), or
                ``lerobot`` (needs ``[lerobot]``, Python 3.12+). Defaults to
                ``parquet`` when no preset is given.
            output: Output directory. Created if missing. The files appear
                there once all are written, and replace those an earlier
                export wrote there. For ``lerobot`` it can't hold files of
                your own.
            sync: When True, time-align all topics before writing using
                ``sync_method``. Ignored for ``lerobot``, which always
                resamples causally onto its fps grid.
            sync_method: ``nearest`` / ``interpolate`` / ``sample_and_hold``.
            downsample_hz: Resample to this rate before writing. For
                ``lerobot``, the dataset fps, a whole number
                (default 30).
            preset: Optional named preset (``lerobot``, ``rlds``,
                ``training-tabular``, ``camera-only``, ``multimodal``).
                Fills in unset args with the preset's values; user-supplied
                args always override. See ``resurrector.core.export.PRESETS``.
            split: Optional dict like ``{"train": 0.8, "val": 0.1, "test": 0.1}``.
                Ratios must sum to ~1.0. Each split writes to its own
                subdirectory under ``output``. ``None`` (default) means no
                splitting — single export under ``output``.
            split_strategy: How to assign rows to splits when ``split`` is set.
                ``"time"`` (default) — chronological; first 80% of time → train,
                next 10% → val, last 10% → test. Best for time-series.
                ``"random"`` — uniform random per row. Disregards temporal
                locality; only use when row-level independence is OK.
            task: ``lerobot`` and ``rlds`` — what the robot was told to do,
                stored on every frame (``lerobot``'s default is the bag's
                file stem).
            action_topics: ``lerobot`` and ``rlds`` — topics whose fields
                become the ``action`` instead of the observation.
            skip_undecodable: Leave out topics whose message type can't be
                decoded (see :meth:`undecodable_topics`) and export the rest,
                instead of raising. A warning names the topics left out.
            overwrite: Replace what is in the way (another recording's
                export, a file no export wrote or that was changed since)
                and remove an earlier export's files that this one doesn't
                write (a ``val`` split it no longer has), instead of raising.
                Files under other names that no export wrote are never
                removed.
            sync_tolerance_ms: With ``sync``, the ``tolerance_ms`` of
                :meth:`sync`: the largest time difference that counts as a
                match. ``None`` is 50 for ``nearest``, no limit for the
                other two.
            sync_anchor: With ``sync``, the ``anchor`` of :meth:`sync`: the
                exported topic whose messages are the rows. ``None`` picks
                the one with the most messages.
            allow_any_action: Take an action topic that is refused otherwise
                (``NotAnActionError``), because an action has no place
                for its data: the action is then what else is in the
                message, such as a picture's height and width, or isn't there.

        Returns:
            ``Path`` to the output directory.

        Raises:
            LargeTopicError: Per-format thresholds (NumPy hard cap at 1 M).
            UndecodableTopicError: A selected topic's message type can't be
                decoded and ``skip_undecodable`` is False, or every selected
                topic is undecodable (also a ``ValueError``). Nothing is
                written.
            ValueError: If ``preset`` is not known, ``split`` ratios don't
                sum to ~1.0, ``split_strategy`` is unknown, the preset's
                topic filter matches none of the bag's topics, a random
                split is asked to write ``lerobot`` or ``rlds``, or
                ``sync_tolerance_ms`` is negative or ``sync_anchor`` isn't
                one of the synced topics.
            EarlierExportError: ``output`` holds an export of another
                recording, a file this one would write that isn't the
                earlier export's own, or files this one doesn't write, and
                ``overwrite`` is False (a ``FileExistsError``); nothing is
                written.
            NotAnActionError: One of the ``action_topics`` has data that an
                action has no place for: a camera, a point cloud, a
                trajectory, bytes, or only text in ``lerobot``; or none has
                a value where the dataset has rows (also a
                ``ValueError``); nothing is written.
            EpisodeTooLargeError: ``rlds`` of more data than one 2 GB
                record holds; nothing is written.
            TopicNotFoundError: A topic isn't in the bag (also a
                ``KeyError`` and a ``ValueError``); nothing is written.
            EmptyExportError: None of the topics, or the anchor of a synced
                table, has a message in the exported range (also a
                ``ValueError``); nothing is written.
            ImportError: The format's optional dependency is missing
                (``[all-exports]`` for zarr / rlds, ``[lerobot]`` on
                Python 3.12+ for lerobot). Raised before anything is
                written, split or not.
            FileExistsError: ``lerobot`` into a directory with other files.
            ExportError: The format couldn't write some columns (see
                ``resurrector.core.export.ExportError``). Raised once that
                file is written; later topics and splits are not exported.
            LeRobotFrameShapeError, LeRobotFrameFormatError: ``lerobot``
                with camera frames LeRobot can't store; nothing is written.

        Example::

            # Manual config
            bf.export(topics=["/imu/data", "/joint_states"], format="parquet",
                      output="./parquet_out")

            # Use a preset (one line; LeRobot v3 dataset, 30 fps causal grid,
            # cameras as video; needs the [lerobot] extra)
            bf.export(preset="lerobot", output="./lerobot_data")

            # Time-strategy split for ML training
            bf.export(preset="training-tabular", output="./splits",
                      split={"train": 0.8, "val": 0.1, "test": 0.1},
                      split_strategy="time")
            # Writes ./splits/train/, ./splits/val/, ./splits/test/
        """
        from resurrector.core.export import (
            Exporter, check_anchor, check_known, chosen_topics, resolve_preset, warn_unused,
        )
        from resurrector.core.splits import check_strategy, split_export
        from resurrector.core.sync import check_method

        topics, action_topics = topic_list(topics), topic_list(action_topics, "action_topics", may_be_empty=True)
        resolved = resolve_preset(
            preset_name=preset,
            format=format,
            sync=sync,
            sync_method=sync_method,
            downsample_hz=downsample_hz,
            topics=topics,
        )

        selected = topic_names = chosen_topics(self, resolved, preset)
        actions = list(action_topics or []) if resolved["format"] in ("lerobot", "rlds") else []
        check_anchor(self, sync_anchor, [*selected, *actions], resolved["format"], resolved["sync"])
        undecodable = self.undecodable_topics([*selected, *(t for t in actions if t not in selected)])
        if undecodable:
            if not skip_undecodable:
                raise UndecodableTopicError(undecodable, export=True)
            gone = {t.topic for t in undecodable}
            topic_names = [t for t in selected if t not in gone]
            action_topics = [t for t in action_topics or [] if t not in gone]
            if not topic_names:
                raise UndecodableTopicError(undecodable)
            logger.warning("%s", went_without(undecodable))

        # Checked even where they do nothing, so a typo doesn't pass for a setting.
        check_method(resolved["sync_method"])
        if split_strategy not in ("time", "stratified"):
            check_strategy(split_strategy, resolved["format"] if split else "parquet")
        if sync_tolerance_ms is not None:
            sync_tolerance_ms = read_limit("sync_tolerance_ms", sync_tolerance_ms)
        check_known(self, [*(action_topics or []), *([] if sync_anchor is None else [sync_anchor])])
        warn_unused(
            resolved["format"], len({*topic_names, *actions}), sync=bool(sync), synced=resolved["sync"],
            sync_settings=[name for name, given in (
                ("sync_method", sync_method), ("sync_tolerance_ms", sync_tolerance_ms), ("sync_anchor", sync_anchor),
            ) if given is not None],
            split_strategy=split_strategy if split is None else "time", task=task, action_topics=action_topics,
            allow_any_action=allow_any_action,
        )

        # Split path: compute splits, export each into its own subdir
        if split is not None:
            return split_export(
                bag_frame=self,
                topics=topic_names,
                output=Path(output),
                split=split,
                strategy=split_strategy,
                format=resolved["format"],
                sync=resolved["sync"],
                sync_method=resolved["sync_method"],
                downsample_hz=resolved["downsample_hz"],
                task=task,
                action_topics=action_topics or (),
                overwrite=overwrite,
                sync_tolerance_ms=sync_tolerance_ms,
                sync_anchor=sync_anchor,
                allow_any_action=allow_any_action,
            )

        exporter = Exporter()
        return exporter.export(
            bag_frame=self,
            topics=topic_names,
            format=resolved["format"],
            output_dir=output,
            sync=resolved["sync"],
            sync_method=resolved["sync_method"],
            downsample_hz=resolved["downsample_hz"],
            task=task,
            action_topics=action_topics or (),
            sync_tolerance_ms=sync_tolerance_ms,
            sync_anchor=sync_anchor,
            overwrite=overwrite,
            allow_any_action=allow_any_action,
        )

    def __repr__(self) -> str:
        return (
            f"BagFrame('{self._path.name}', "
            f"duration={length_text(self.metadata.duration_sec)}, "
            f"topics={len(self.topics)}, "
            f"messages={self.metadata.message_count:,})"
        )

    def _repr_html_(self) -> str:
        """The overview and topic table a Jupyter notebook shows for the bag.

        Text keeps the notebook theme's own color and lines are half
        transparent, so both light and dark themes stay readable; only the
        badge has a background, with its own text color.
        """
        from resurrector.core.topic_groups import get_topic_group

        try:
            health = self.health_report()
        except Exception:
            health = None

        badge = "?"
        if health is not None:
            color = ("#fff;background:#1e7e34" if health.score >= 90
                     else "#000;background:#ffc107" if health.score >= 70
                     else "#fff;background:#c82333")
            badge = (f'<span style="color:{color};padding:2px 8px;border-radius:4px;'
                     f'font-weight:bold">{health.score}/100</span>')
        facts = f"Health: {badge}" + "".join(
            f" &nbsp;|&nbsp; {name}: <b>{value}</b>" for name, value in self._overview())

        # Set on every cell: Jupyter's own CSS right-aligns cells and gives
        # columns equal widths, which printed long names over their neighbours.
        def cell(tag: str, content: str, align: str = "left", style: str = "") -> str:
            line = "2px" if tag == "th" else "1px"
            return (f'<{tag} style="text-align:{align};padding:4px 8px;vertical-align:top;'
                    f'border-bottom:{line} solid rgba(128,128,128,0.4);{style}">{content}</{tag}>')

        def name(text: str) -> str:  # may wrap after a slash, or anywhere if it must
            return html.escape(text).replace("/", "/<wbr>")

        wrap = "overflow-wrap:anywhere;"
        rows = []
        for topic in self.metadata.topics:
            scored = health.topic_scores.get(topic.name) if health is not None else None
            state = scored.state.partition("(")[0] if scored is not None else "?"
            icon = {"EMPTY": "empty", "OK": "✅", "?": "?"}.get(state)
            if icon is None:
                icon = f"{'⚠️' if state == 'WARN' else '❌'} {scored.score}"
            rows.append("<tr>" + "".join((
                cell("td", name(topic.name), style=wrap + "font-family:monospace;"),
                cell("td", name(topic.types), style=wrap),
                cell("td", get_topic_group(topic.name)),
                cell("td", f"{topic.message_count:,}", "right"),
                cell("td", _hz_text(topic), "right"),
                cell("td", icon, "center", "white-space:nowrap;"),
            )) + "</tr>")
        header = "".join(cell("th", title, align) for title, align in (
            ("Topic", "left"), ("Type", "left"), ("Group", "left"),
            ("Count", "right"), ("Hz", "right"), ("Health", "center")))
        return (
            '<div style="font-family:sans-serif;border:1px solid rgba(128,128,128,0.4);'
            'border-radius:8px;padding:16px;max-width:960px;overflow-x:auto">'
            f'<h3 style="margin:0 0 8px 0;{wrap}">🤖 {html.escape(self._path.name)}</h3>'
            f'<div style="margin-bottom:12px">{facts}</div>'
            '<table style="border-collapse:collapse;table-layout:auto;width:100%;font-size:13px">'
            f'<thead><tr>{header}</tr></thead><tbody>{"".join(rows)}</tbody></table></div>'
        )


def _errors_and_warnings(health: BagHealthReport) -> str:
    return ", ".join(f"{len(found)} {word}{'' if len(found) == 1 else 's'}" for found, word in (
        (health.errors, "error"), (health.warnings, "warning")))


class _Printed(str):
    """Text that was already printed: a notebook cell or the Python prompt
    that ends in it shows nothing more."""

    def __repr__(self) -> str:
        return ""

    def _ipython_display_(self) -> None:
        pass


class TimeslicedBagFrame(BagFrame):
    """A :class:`BagFrame` over part of a recording, from :meth:`BagFrame.time_slice`.

    Everything reads and counts only the messages in its range. Counting
    them takes one pass over message headers, made when something first asks
    (``topics``, ``message_count``, ``info()``); indexing and reading don't.
    ``topic_names`` still lists every topic of the bag.
    """

    def __init__(self, parent: BagFrame, start_sec: float | None, end_sec: float | None):
        self._open(parent._path, parent._parser)
        self._bag = parent._recorded
        self._counted: dict[str, TopicInfo] = {}
        # Times count from the parent's start and can't leave its range.
        zero = parent._window_ns[0]
        starts = [parent._start_ns, None if start_sec is None else min(zero + sec_to_ns(start_sec), FOREVER_NS)]
        ends = [parent._end_ns, None if end_sec is None else min(zero + sec_to_ns(end_sec), FOREVER_NS)]
        self._start_ns = max((t for t in starts if t is not None), default=None)
        self._end_ns = min((t for t in ends if t is not None), default=None)

    @property
    def _recorded(self) -> BagMetadata:
        return self._bag

    @property
    def metadata(self) -> BagMetadata:
        """:class:`BagMetadata` of the slice: its times, and what it holds of each topic."""
        if self._metadata is None:
            missing = [t for t in self._bag.topics if t.name not in self._counted]
            self._counted.update(_count_window(self._parser, missing, self._start_ns, self._end_ns))
            topics = [self._counted[t.name] for t in self._bag.topics]
            start, end = self._window_ns
            self._metadata = replace(
                self._bag, start_time_ns=start, end_time_ns=end, duration_sec=self.duration_sec,
                message_count=sum(t.message_count for t in topics), topics=topics,
            )
        return self._metadata

    @property
    def duration_sec(self) -> float:
        """Length of the slice in seconds, without what lies outside the bag."""
        start, end = self._window_ns
        return (end - start) / 1e9

    def __getitem__(self, topic_name: str) -> TopicView:
        view = super().__getitem__(topic_name)
        view._counted = self._counted
        return view

    def __repr__(self) -> str:
        return (
            f"TimeslicedBagFrame('{self._path.name}', "
            f"{_window_text(self._bag, self._start_ns, self._end_ns)})"
        )


def _in_the_files_around(path: Path, topics: list[TopicInfo]) -> tuple[dict[str, MCAPParser], dict[str, MCAPParser]]:
    """For a file of a split recording: which of its topics have messages in an earlier file,
    and in a later one, each with the nearest file that does. Looks at three files each way."""
    found: tuple[dict[str, MCAPParser], dict[str, MCAPParser]] = {}, {}
    for files, here in zip(files_around(path), found):
        for file in files[:3]:
            if len(here) == len(topics):
                break
            with contextlib.suppress(UnreadableBagError, OSError):  # whoever checks that file is told
                parser = parse_bag(file)
                infos = parser._infos()  # noqa: SLF001
                here.update({t.name: parser for t in topics
                             if t.name not in here and t.name in infos and infos[t.name].message_count})
    return found


def message_span(view: TopicView) -> tuple[int, int | None, int | None]:
    """How many messages a topic has in its view's time range, and the times of the first and the last."""
    info = view._info
    if info.message_count and (info.first_time_ns is None or info.last_time_ns is None):
        info = _count_window(parse_bag(view._bag_path), [info], view._start_time_ns, view._end_time_ns)[info.name]
    return info.message_count, info.first_time_ns, info.last_time_ns


def _count_window(
    parser: MCAPParser, topics: list[TopicInfo], start_ns: int | None, end_ns: int | None,
) -> dict[str, TopicInfo]:
    """``topics`` by name, each with its count, rate and first and last time
    in ``[start_ns, end_ns)``. Reads message headers only, and none for a
    topic that lies wholly inside or outside the range."""
    out: dict[str, TopicInfo] = {}
    seen: dict[str, list[int]] = {}  # [count, first, last], for topics to count
    for t in topics:
        first, last = t.first_time_ns, t.last_time_ns
        known = first is not None and last is not None
        if not t.message_count or known and (
            (start_ns is None or first >= start_ns) and (end_ns is None or last < end_ns)
        ):
            out[t.name] = t
        elif not known or (
            (start_ns is None or last >= start_ns) and (end_ns is None or first < end_ns)
        ):
            seen[t.name] = [0, 0, 0]
    if seen:
        for name, ts, _ in parser.iter_sizes(list(seen), start_ns, end_ns):
            stats = seen[name]
            if not stats[0]:
                stats[1] = ts
            stats[0] += 1
            stats[2] = ts  # messages come in log-time order
    for t in topics:
        if t.name not in out:
            n, first, last = seen.get(t.name, (0, 0, 0))
            out[t.name] = replace(
                t, message_count=n, frequency_hz=_rate_hz(n, (last - first) / 1e9),
                first_time_ns=first if n else None, last_time_ns=last if n else None,
            )
    return out


def _window_text(bag: BagMetadata, start_ns: int | None, end_ns: int | None) -> str:
    """``t=[1.0s, 2.0s]``: a range in seconds from the start of the recording."""
    lo = 0.0 if start_ns is None else (start_ns - bag.start_time_ns) / 1e9
    hi = bag.duration_sec if end_ns is None else (end_ns - bag.start_time_ns) / 1e9
    return f"t=[{round(lo, 3)}s, {round(hi, 3)}s]"


# Three years: longer than any recording, far below any clock time in seconds.
_LOOKS_LIKE_EPOCH = 1e8

_TIME_TEXT = re.compile(r"([-+]?(?:\d+\.?\d*|\.\d+)(?:e[-+]?\d+)?)\s*([a-zµ]*)")
_TIME_UNITS = {
    1e-9: ("ns",),
    1e-6: ("us", "µs"),
    1e-3: ("ms", "msec", "millisecond", "milliseconds"),
    1.0: ("", "s", "sec", "secs", "second", "seconds"),
    60.0: ("m", "min", "mins", "minute", "minutes"),
    3600.0: ("h", "hr", "hrs", "hour", "hours"),
}


def _parse_time(t: str | float | None, open_end: float = math.inf) -> float | None:
    """A ``time_slice`` argument in seconds; None for None or ``open_end``."""
    value = None
    if t is None:
        return None
    if isinstance(t, str):
        m = _TIME_TEXT.fullmatch(t.strip().lower())
        factor = next((f for f, names in _TIME_UNITS.items() if m and m.group(2) in names), None)
        if factor is not None:
            value = float(m.group(1)) * factor
    elif isinstance(t, timedelta):
        value = t.total_seconds()
    elif isinstance(t, np.timedelta64):
        value = float(t / np.timedelta64(1, "s"))
    elif hasattr(t, "__float__"):
        value = float(t)
    if value == open_end:
        return None
    if value is None or not math.isfinite(value):
        raise ValueError(
            f"{t!r} isn't a time. Use seconds from the bag's start (10, 1.5) or text "
            f"such as '10s', '5 seconds', '500ms', '1.5min' or '2h'."
        )
    return value


def _seconds(t: float | None) -> str:
    return "None" if t is None else f"{t:.12g} s"


def _hz_text(topic: TopicInfo) -> str:
    return rate_text(topic.frequency_hz) if topic.frequency_hz else "?"


def _format_size(size_bytes: int) -> str:
    """Format byte size to human-readable string."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} PB"


def _combine_chunks(chunk: pl.DataFrame, schema) -> pl.DataFrame:
    """``chunk`` with every column of ``schema`` and its own, each as the
    supertype of the two dtypes, a missing one null: how
    :meth:`TopicView.to_polars` combines chunks."""
    return concat_chunks([pl.DataFrame(schema=schema), chunk])


def _rewrite_ipc(src: Path, dst: Path, schema):
    """Copy Arrow IPC file ``src`` to ``dst`` with each batch widened to
    ``schema``, one batch in memory at a time. Returns the open writer,
    so the caller can keep appending."""
    import pyarrow as pa
    import pyarrow.ipc as ipc

    writer = None
    try:
        with pa.OSFile(str(src), "rb") as source:
            reader = ipc.open_file(source)
            for i in range(reader.num_record_batches):
                batch = pl.from_arrow(reader.get_batch(i))
                table = to_arrow(_combine_chunks(batch, schema))
                if writer is None:
                    writer = ipc.new_file(str(dst), table.schema)
                writer.write_table(table)
    except BaseException:
        if writer is not None:
            writer.close()
        raise
    return writer


def _rows_to_frame(rows: list[dict[str, Any]]) -> pl.DataFrame:
    """One DataFrame from flattened message rows, its schema inferred
    from every row. polars' default reads only the first 100: a field
    first seen after that is dropped, an int-then-float field is
    truncated to int, a bool-then-int field turns 3 into False, and a
    null-then-str field raises."""
    return _narrow(pl.DataFrame(rows, infer_schema_length=None))


def _narrow(df: pl.DataFrame) -> pl.DataFrame:
    """``df`` with its Int128 columns as UInt64. polars reads a uint64
    field as Int128 once a value is 2**63 or more. NumPy, Arrow and Pandas
    don't have that type, and converting to it ends in a PanicException, which
    isn't an Exception."""
    wide = [c for c, t in df.schema.items() if t == getattr(pl, "Int128", None) and not (df[c].min() or 0) < 0]
    return df.with_columns(pl.col(wide).cast(pl.UInt64)) if wide else df


def to_arrow(df: pl.DataFrame):
    """``df.to_arrow()`` for a table of message fields (see :func:`_narrow`)."""
    return _narrow(df).to_arrow()


# Kept under its old name; the rules live with the parser now.
_flatten_dict = flatten_into
