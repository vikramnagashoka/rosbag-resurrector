"""BagFrame — the core data abstraction for rosbag analysis.

Provides a pandas-like API for working with robotics bag data:
lazy loading, topic selection, time slicing, conversion to
Polars/Pandas DataFrames, and integrated health checking.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Callable, Iterator

import numpy as np
import polars as pl

from resurrector.core.exceptions import LargeTopicError, UndecodableTopic, UndecodableTopicError
from resurrector.ingest.parser import (
    BagMetadata, MCAPParser, Message, TopicInfo, parse_bag, resolve_bag_path,
    flatten_into, get_image_array, get_compressed_image_array, left_out,
)
from resurrector.ingest.health_check import BagHealthReport, HealthChecker, HealthConfig

logger = logging.getLogger("resurrector.core.bag_frame")

_WARNED_LEFT_OUT: set[tuple[str, str]] = set()  # (bag, topic) already warned about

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


def warn_left_out(views) -> None:
    """:meth:`TopicView.warn_left_out` for each view that has it."""
    for view in views:
        warn = getattr(view, "warn_left_out", None)
        if warn is not None:
            warn()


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
            process(chunk)
    """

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
        self._cached_df: pl.DataFrame | None = None
        self._left_out: dict[str, tuple[str, str]] | None = None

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
        """Total number of messages on this topic in the bag."""
        return self._topic_info.message_count

    @property
    def frequency_hz(self) -> float | None:
        """Average publish rate in Hz between the topic's own first and last
        message, or ``None`` if not computable (fewer than two messages, or
        all at one time)."""
        return self._topic_info.frequency_hz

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
        found = parse_bag(self._bag_path).undecodable_topics([self._topic_name])
        return found[0].reason if found else None

    def left_out_fields(self) -> dict[str, str]:
        """Message fields that aren't columns in this topic's tables, and what they hold.

        A table has one column per number, string or bool, and one per
        element of a numeric list of up to 128 values. Longer lists (a
        LaserScan's ``ranges``), lists of strings (joint names) or messages
        (``/tf``'s ``transforms``), covariances and raw bytes stay in
        :meth:`iter_messages`. Read from the topic's first messages, so
        it's cheap on any bag.

        Example::

            bf["/lidar/scan"].left_out_fields()
            # {'ranges': '360 numbers', 'intensities': '360 numbers'}
        """
        return {name: what for name, (_, what) in self._find_left_out().items()}

    def _find_left_out(self) -> dict[str, tuple[str, str]]:
        if self._left_out is None:
            found: dict[str, tuple[str, str]] = {}
            size = 0
            for i, msg in enumerate(self.iter_messages()):
                for name, what in left_out(msg.data).items():
                    found.setdefault(name, what)
                size += len(msg.raw_data or b"")
                if i >= 19 or size > 8_000_000:
                    break
            self._left_out = found
        return self._left_out

    def warn_left_out(self) -> None:
        """Log one warning per topic naming the data its tables leave out.
        Raw bytes (pixels, points) and covariances are left to the docs."""
        key = (str(self._bag_path), self._topic_name)
        if key in _WARNED_LEFT_OUT:
            return
        _WARNED_LEFT_OUT.add(key)
        named = {n: what for n, (kind, what) in self._find_left_out().items()
                 if kind != "bytes" and not n.endswith("covariance")}
        if named:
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
                that can't be read.

        Example::

            for ts, frame in bf["/camera/rgb"].iter_images():
                PIL.Image.fromarray(frame).save(f"frame_{ts}.png")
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
                damaged, first = damaged + 1, first or msg.timestamp_ns
        if damaged:
            logger.warning("%d frame(s) on %s couldn't be decoded and were skipped (first at %d).",
                           damaged, self._topic_name, first)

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
            numbers become ``field.0``, ``field.1`` ...;
            :meth:`left_out_fields` names what isn't in the table.

        Example::

            # Streaming downsample of a large topic to 1 Hz
            buckets = []
            for chunk in bf["/imu/data"].iter_chunks(chunk_size=10_000):
                ds = chunk.group_by_dynamic(
                    "timestamp_ns", every=f"{10**9}i",  # integer ns index
                ).agg(pl.exclude("timestamp_ns").mean())
                buckets.append(ds)
            # Chunks can have different columns, so concatenate diagonally.
            full = pl.concat(buckets, how="diagonal_relaxed")
        """
        parser = parse_bag(self._bag_path)
        undecodable = parser.undecodable_topics([self._topic_name])
        if undecodable:
            raise UndecodableTopicError(undecodable)
        return self._iter_chunks(parser, chunk_size)

    def _iter_chunks(self, parser: MCAPParser, chunk_size: int) -> Iterator[pl.DataFrame]:
        # Rows come straight from the parser: the same rows as flattening
        # each iter_messages() dict, built without the dict where it can.
        buffer: list[dict[str, Any]] = []
        rows = parser.iter_rows(
            topics=[self._topic_name],
            start_time_ns=self._start_time_ns,
            end_time_ns=self._end_time_ns,
        )
        for _topic, row in rows:
            buffer.append(row)
            if len(buffer) >= chunk_size:
                yield _rows_to_frame(buffer)
                buffer = []
        if buffer:
            yield _rows_to_frame(buffer)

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
                df = cache.scan().filter(pl.col("x") > 0).collect()

        Explicit usage::

            cache = bf["/imu/data"].materialize_ipc_cache()
            try:
                df = cache.scan().filter(pl.col("x") > 0).collect()
            finally:
                cache.close()
        """
        import tempfile
        import pyarrow.ipc as ipc

        made: list[Path] = []

        def new_path() -> Path:
            tmp = tempfile.NamedTemporaryFile(
                prefix=f"resurrector_{self._topic_name.lstrip('/').replace('/', '_')}_",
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
                table = chunk.to_arrow()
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
            in the table (see :meth:`left_out_fields`).

        Raises:
            LargeTopicError: if ``message_count > LARGE_TOPIC_THRESHOLD``
                and ``force`` is False. The exception message points at
                the streaming alternatives.

        Example::

            df = bf["/imu/data"].to_polars()
            big = bf["/camera/rgb"].to_polars(force=True)  # only if you have RAM
        """
        if self._cached_df is not None:
            return self._cached_df

        if (
            not force
            and self._topic_info.message_count > LARGE_TOPIC_THRESHOLD
        ):
            raise LargeTopicError(
                topic_name=self._topic_name,
                message_count=self._topic_info.message_count,
                threshold=LARGE_TOPIC_THRESHOLD,
            )

        self.warn_left_out()
        # Fold chunks one at a time instead of building a list — even
        # when force=True, we shouldn't double-buffer (raw chunks list
        # plus the concatenated DataFrame).
        result: pl.DataFrame | None = None
        for chunk in self.iter_chunks():
            if chunk.height == 0:
                continue
            result = chunk if result is None else pl.concat(
                [result, chunk], how="diagonal_relaxed"
            )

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
            df_pd.plot.line(x="timestamp_ns", y="linear_acceleration.x")
        """
        return self.to_polars(force=force).to_pandas()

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
        return self._topic_info.message_count

    def __repr__(self) -> str:
        freq = f"{self._topic_info.frequency_hz:.1f}Hz" if self._topic_info.frequency_hz else "unknown Hz"
        return (
            f"TopicView('{self._topic_name}', type={self._topic_info.message_type}, "
            f"count={self._topic_info.message_count}, freq={freq})"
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
            ``.bag`` (ROS 1) and ``.db3`` (ROS 2 SQLite) are
            auto-converted to MCAP via the official ``mcap`` and
            ``ros2 bag convert`` CLIs respectively.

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

    def __init__(self, path: str | Path):
        """Open a bag for analysis. Reads metadata only — message payloads stay on disk.

        Raises:
            FileNotFoundError: If the path doesn't exist.

        Example::

            bf = BagFrame("~/.resurrector/demo_sample.mcap")
        """
        if not Path(path).exists():
            raise FileNotFoundError(f"Bag file not found: {path}")
        self._path = resolve_bag_path(path)

        self._parser = parse_bag(self._path)
        self._metadata: BagMetadata | None = None
        self._health_reports: dict[str, BagHealthReport] = {}  # by config

    @property
    def path(self) -> Path:
        """Filesystem path to the bag file."""
        return self._path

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
        return [t.name for t in self.topics]

    @property
    def duration_sec(self) -> float:
        """Bag duration in seconds (end - start)."""
        return self.metadata.duration_sec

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
        topic_info = self._find_topic(topic_name)
        return TopicView(self._path, topic_name, topic_info)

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
        for t in self.topics:
            if t.name == name:
                return t
        available = ", ".join(self.topic_names)
        raise KeyError(f"Topic '{name}' not found. Available: {available}")

    def info(self) -> str:
        """Print and return a human-readable summary of the bag.

        Like ``pandas.DataFrame.info()`` — shows the bag's name, health
        score, duration, size, and a per-topic table (name, type, count,
        frequency, health). Side effect: prints to stdout. Also returns
        the same text as a string for convenience.

        Returns:
            The full summary as a single string (already printed).

        Example::

            bf.info()
        """
        meta = self.metadata
        health = self.health_report()

        lines = []
        lines.append(f"RosBag Resurrector — {self._path.name}")
        lines.append(f"Health Score: {health.score}/100 ({len(health.warnings)} warnings)")
        lines.append(
            f"Duration: {meta.duration_sec:.1f}s | "
            f"Size: {_format_size(self._path.stat().st_size)} | "
            f"Topics: {len(meta.topics)}"
        )
        lines.append("")

        # Topic table
        header = f"{'Topic':<30} {'Type':<25} {'Count':>8} {'Freq(Hz)':>10} {'Health':>8}"
        lines.append(header)
        lines.append("-" * len(header))
        for topic in meta.topics:
            freq = f"{topic.frequency_hz:.1f}" if topic.frequency_hz else "?"
            topic_health = health.topic_scores.get(topic.name)
            if topic_health:
                if topic_health.empty:
                    health_str = "EMPTY"
                elif topic_health.score >= 90:
                    health_str = "OK"
                elif topic_health.score >= 70:
                    health_str = f"WARN({topic_health.score})"
                else:
                    health_str = f"BAD({topic_health.score})"
            else:
                health_str = "?"
            lines.append(
                f"{topic.name:<30} {topic.message_type:<25} "
                f"{topic.message_count:>8,} {freq:>10} {health_str:>8}"
            )

        output = "\n".join(lines)
        print(output)
        return output

    def time_slice(self, start: str | float, end: str | float) -> "BagFrame":
        """Return a view of the bag restricted to a time range.

        The returned ``TimeslicedBagFrame`` quacks like a ``BagFrame``
        for the API surface used in analysis (``[topic]``, ``sync``,
        ``topic_names``, etc.) but every read is bounded to the
        ``[start, end)`` window. Useful for "I only care about the
        manipulation segment" workflows without re-recording.

        Args:
            start: Start time, relative to bag start. Accepts a float
                (seconds) or a string like ``"10s"``, ``"1.5min"``,
                ``"500ms"``, ``"2h"``.
            end: End time, same format.

        Returns:
            A time-restricted view that supports the standard analysis API.

        Example::

            chunk = bf.time_slice("10s", "30s")
            df = chunk["/imu/data"].to_polars()
            chunk.sync(["/imu/data", "/joint_states"])
        """
        start_sec = _parse_time(start)
        end_sec = _parse_time(end)
        return TimeslicedBagFrame(self, start_sec, end_sec)

    def health_report(
        self, config: HealthConfig | None = None, *, progress: Callable[[int], None] | None = None,
    ) -> BagHealthReport:
        """Compute a 0-100 quality score for the bag plus per-topic breakdowns.

        Finds missing messages (single drops and time gaps), rate drops,
        timestamps that step back (log times in the file, ``header.stamp``
        on types that start with a Header), topics that start late, end
        early or recorded nothing, and message-size anomalies. Each topic is
        judged against its own typical (median) interval and size. Every
        point off 100 has an issue that explains it. Topics with fewer than
        10 messages, no steady rate, or latched ones like ``/tf_static``
        aren't judged on rate, gaps, start or end.

        One streaming pass over message headers: memory is bounded by
        ``num_topics x constant`` regardless of bag size. Cached per config.

        Args:
            config: Your own thresholds, for this call. Defaults to
                :class:`HealthConfig`'s.
            progress: Called every 100,000 messages with the count so far.
                Raise from it to stop the pass.

        Returns:
            ``BagHealthReport`` with ``.score`` (0-100), ``.issues`` (list
            of typed findings), ``.recommendations`` (suggested next steps),
            and ``.topic_scores`` (per-topic breakdown).

        Example::

            r = bf.health_report()
            print(f"Score: {r.score}/100 — {len(r.issues)} issues")
            for issue in r.issues:
                print(f"  [{issue.severity.value}] {issue.message}")

            from resurrector.ingest.health_check import HealthConfig
            r = bf.health_report(config=HealthConfig(gap_multiplier=3.0))
        """
        from resurrector.ingest.health_check import (
            EXACT_MESSAGES, TopicHealthState, update_state,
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

        # The median interval and size of the bigger topics, from the index;
        # a smaller one is judged by the median of all its messages.
        typical = self._parser.typical_timing()
        states: dict[str, TopicHealthState] = {}
        for ti in self.metadata.topics:
            interval_ns, size = typical.get(ti.name, (None, None))
            if ti.message_count <= EXACT_MESSAGES:
                interval_ns = size = None
            states[ti.name] = TopicHealthState(interval_ns=interval_ns, typical_size=size)

        # Timestamps, sizes and header.stamp only, so payloads are never read.
        seen = 0
        for topic, timestamp_ns, size, stamp_ns in self._parser.iter_timing():
            seen += 1
            if progress is not None and seen % 100_000 == 0:
                progress(seen)
            state = states.get(topic)
            if state is None:
                # Topic not in metadata (shouldn't happen normally) — skip.
                continue
            update_state(state, topic, timestamp_ns, size, config, None, stamp_ns)

        # Cached only once the pass finishes. A few configs at most: someone
        # sweeping thresholds shouldn't pile up reports.
        if len(self._health_reports) >= 8:
            self._health_reports.pop(next(iter(self._health_reports)))
        report = self._health_reports[key] = checker.run_streaming(
            states=states,
            bag_start_ns=self.metadata.start_time_ns,
            bag_end_ns=self.metadata.end_time_ns,
        )
        return report

    def sync(
        self,
        topics: list[str],
        method: str = "nearest",
        tolerance_ms: float = 50.0,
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
            tolerance_ms: Maximum time difference for matching (ms).
            anchor: Topic to use as the time reference. Defaults to the
                highest-frequency topic.
            engine: ``"eager"`` (load every topic, v0.3.x behavior),
                ``"streaming"`` (per-topic bounded buffers), or
                ``"auto"`` (eager when all topics are under
                ``LARGE_TOPIC_THRESHOLD``, streaming otherwise — the default).
            out_of_order: streaming-only. ``"error"`` (raise on
                regression — the default), ``"warn_drop"`` (drop the
                regression with a log warning), or ``"reorder"``
                (bounded watermark reorder buffer).
            boundary: streaming-only, interpolate-only. ``"null"``
                (default), ``"drop"``, ``"hold"``, or ``"error"`` —
                see ``synchronize()`` for details.
            max_buffer_messages: streaming-only, per-topic cap. Tripped
                raises :class:`SyncBufferExceededError`.
            max_lateness_ms: streaming-only. Watermark lateness window
                for the ``reorder`` policy. Ignored otherwise.

        Returns:
            A unified Polars DataFrame with columns prefixed by topic name.
            Non-anchor numeric columns are Float64, NaN where unmatched;
            the full dtype rules, and where the streaming engine differs
            from eager, are in the :mod:`resurrector.core.sync` docstring.

        Raises:
            SyncOutOfOrderError, SyncBufferExceededError,
                SyncBoundaryError, SyncSchemaDriftError: streaming engine
                only; see :func:`resurrector.core.sync.synchronize`.
        """
        from resurrector.core.sync import synchronize
        topic_views = {name: self[name] for name in topics}
        return synchronize(
            topic_views,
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
            output: Output directory. Created if missing. For ``lerobot``
                it must not exist or be empty.
            sync: When True, time-align all topics before writing using
                ``sync_method``. Ignored for ``lerobot``, which always
                resamples causally onto its fps grid.
            sync_method: ``nearest`` / ``interpolate`` / ``sample_and_hold``.
            downsample_hz: Resample to this rate before writing. For
                ``lerobot``, the dataset fps, rounded to an integer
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
                ``"stratified"`` — not yet implemented (v0.6 candidate).
            task: ``lerobot`` only — task label stored on every frame
                (defaults to the bag's file stem).
            action_topics: ``lerobot`` only — topics whose numeric fields
                become the ``action`` vector instead of ``observation.state``.
            skip_undecodable: Leave out topics whose message type can't be
                decoded (see :meth:`undecodable_topics`) and export the rest,
                instead of raising. A warning names the topics left out.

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
                topic filter matches none of the bag's topics, or a random
                split is asked to write ``lerobot``.
            TopicNotFoundError: A topic isn't in the bag (also a
                ``KeyError`` and a ``ValueError``); nothing is written.
            EmptyExportError: None of the topics has a message in the
                exported range (also a ``ValueError``); nothing is written.
            ImportError: The format's optional dependency is missing
                (``[all-exports]`` for zarr / rlds, ``[lerobot]`` on
                Python 3.12+ for lerobot). Raised before anything is
                written, split or not.
            FileExistsError: ``lerobot`` into a non-empty directory.
            ExportError: The format couldn't write some columns (see
                ``resurrector.core.export.ExportError``). Raised once that
                file is written; later topics and splits are not exported.
            LeRobotFrameShapeError, LeRobotFrameFormatError: ``lerobot``
                with camera frames LeRobot can't store. Raised before the
                dataset directory is created when the first frame shows
                it; a later bad frame removes the partial dataset.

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
        from resurrector.core.export import Exporter, apply_topic_filter, resolve_preset
        from resurrector.core.splits import split_export, validate_split_ratios

        resolved = resolve_preset(
            preset_name=preset,
            format=format,
            sync=sync,
            sync_method=sync_method,
            downsample_hz=downsample_hz,
            topics=topics,
        )

        # Topic filter (from preset) only applies if user didn't supply explicit topics
        if resolved["topics"] is None:
            topic_filter = resolved.pop("topic_filter")
            topic_names = apply_topic_filter(self, topic_filter)
            if not topic_names and topic_filter:
                kind = {"images": "image", "non-images": "non-image"}.get(topic_filter, topic_filter)
                raise ValueError(
                    f"The {preset!r} preset exports {kind} topics, and "
                    f"{self._path.name} has none (topics: "
                    f"{', '.join(self.topic_names) or 'none'})."
                )
        else:
            topic_names = resolved["topics"]
            resolved.pop("topic_filter")

        selected = list(topic_names) if topic_names is not None else self.topic_names
        undecodable = self.undecodable_topics(selected)
        if undecodable:
            if not skip_undecodable:
                raise UndecodableTopicError(undecodable, export=True)
            left_out = {t.topic for t in undecodable}
            topic_names = [t for t in selected if t not in left_out]
            if not topic_names:
                raise UndecodableTopicError(undecodable)
            logger.info(
                "Not exporting %s: the message type can't be decoded",
                ", ".join(sorted(left_out)),
            )

        # Split path: compute splits, export each into its own subdir
        if split is not None:
            validate_split_ratios(split)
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
        )

    def __repr__(self) -> str:
        return (
            f"BagFrame('{self._path.name}', "
            f"duration={self.metadata.duration_sec:.1f}s, "
            f"topics={len(self.topics)}, "
            f"messages={self.metadata.message_count:,})"
        )

    def _repr_html_(self) -> str:
        """Rich HTML representation for Jupyter notebooks."""
        from resurrector.core.topic_groups import get_topic_group

        meta = self.metadata
        try:
            health = self.health_report()
            score = health.score
            n_warnings = len(health.warnings)
        except Exception:
            score = None
            n_warnings = 0

        # Health badge color
        if score is not None:
            if score >= 90:
                badge_color, badge_bg = "#fff", "#28a745"
            elif score >= 70:
                badge_color, badge_bg = "#000", "#ffc107"
            else:
                badge_color, badge_bg = "#fff", "#dc3545"
            badge = (
                f'<span style="background:{badge_bg};color:{badge_color};'
                f'padding:2px 8px;border-radius:4px;font-weight:bold">'
                f'{score}/100</span>'
            )
        else:
            badge = '<span style="color:#888">?</span>'

        # Header
        html = f"""
        <div style="font-family:sans-serif;border:1px solid #ddd;border-radius:8px;padding:16px;max-width:800px">
        <h3 style="margin:0 0 8px 0">🤖 {meta.path.name}</h3>
        <div style="margin-bottom:12px">
            Health: {badge}
            &nbsp;|&nbsp; Duration: <b>{meta.duration_sec:.1f}s</b>
            &nbsp;|&nbsp; Size: <b>{_format_size(self._path.stat().st_size)}</b>
            &nbsp;|&nbsp; Topics: <b>{len(meta.topics)}</b>
            &nbsp;|&nbsp; Messages: <b>{meta.message_count:,}</b>
        </div>
        <table style="border-collapse:collapse;width:100%;font-size:13px">
        <tr style="background:#f8f9fa">
            <th style="text-align:left;padding:6px;border-bottom:2px solid #dee2e6">Topic</th>
            <th style="text-align:left;padding:6px;border-bottom:2px solid #dee2e6">Type</th>
            <th style="text-align:left;padding:6px;border-bottom:2px solid #dee2e6">Group</th>
            <th style="text-align:right;padding:6px;border-bottom:2px solid #dee2e6">Count</th>
            <th style="text-align:right;padding:6px;border-bottom:2px solid #dee2e6">Hz</th>
            <th style="text-align:center;padding:6px;border-bottom:2px solid #dee2e6">Health</th>
        </tr>
        """

        for topic in meta.topics:
            freq = f"{topic.frequency_hz:.1f}" if topic.frequency_hz else "?"
            group = get_topic_group(topic.name)
            if score is not None:
                th = health.topic_scores.get(topic.name)
                if th and th.empty:
                    h_icon = "empty"
                elif th and th.score >= 90:
                    h_icon = "✅"
                elif th and th.score >= 70:
                    h_icon = f"⚠️ {th.score}"
                elif th:
                    h_icon = f"❌ {th.score}"
                else:
                    h_icon = "?"
            else:
                h_icon = "?"

            html += f"""
            <tr style="border-bottom:1px solid #eee">
                <td style="padding:4px 6px;font-family:monospace">{topic.name}</td>
                <td style="padding:4px 6px;color:#666">{topic.message_type}</td>
                <td style="padding:4px 6px;color:#888;font-size:12px">{group}</td>
                <td style="padding:4px 6px;text-align:right">{topic.message_count:,}</td>
                <td style="padding:4px 6px;text-align:right">{freq}</td>
                <td style="padding:4px 6px;text-align:center">{h_icon}</td>
            </tr>"""

        html += "</table></div>"
        return html


class TimeslicedBagFrame:
    """A time-filtered view of a BagFrame."""

    def __init__(self, parent: BagFrame, start_sec: float, end_sec: float):
        self._parent = parent
        self._start_sec = start_sec
        self._end_sec = end_sec
        self._start_ns = parent.metadata.start_time_ns + int(start_sec * 1e9)
        self._end_ns = parent.metadata.start_time_ns + int(end_sec * 1e9)

    @property
    def path(self) -> Path:
        return self._parent.path

    @property
    def topics(self) -> list[TopicInfo]:
        return self._parent.topics

    @property
    def topic_names(self) -> list[str]:
        return self._parent.topic_names

    @property
    def duration_sec(self) -> float:
        return self._end_sec - self._start_sec

    def __getitem__(self, topic_name: str) -> TopicView:
        topic_info = self._parent._find_topic(topic_name)
        return TopicView(
            self._parent._path, topic_name, topic_info,
            start_time_ns=self._start_ns,
            end_time_ns=self._end_ns,
        )

    def sync(self, topics: list[str], **kwargs) -> pl.DataFrame:
        from resurrector.core.sync import synchronize
        topic_views = {name: self[name] for name in topics}
        return synchronize(topic_views, **kwargs)

    def __repr__(self) -> str:
        return (
            f"TimeslicedBagFrame('{self._parent._path.name}', "
            f"t=[{self._start_sec:.1f}s, {self._end_sec:.1f}s])"
        )


def _parse_time(t: str | float) -> float:
    """Parse a time value to seconds."""
    if isinstance(t, (int, float)):
        return float(t)
    t = t.strip().lower()
    if t.endswith("s"):
        t = t[:-1]
        if t.endswith("m"):
            # "ms" — already stripped 's'
            return float(t[:-1]) / 1000.0
        return float(t)
    elif t.endswith("min"):
        return float(t[:-3]) * 60.0
    elif t.endswith("m"):
        return float(t[:-1]) * 60.0
    elif t.endswith("h"):
        return float(t[:-1]) * 3600.0
    return float(t)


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
    return pl.concat([pl.DataFrame(schema=schema), chunk], how="diagonal_relaxed")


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
                table = _combine_chunks(batch, schema).to_arrow()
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
    return pl.DataFrame(rows, infer_schema_length=None)


# Kept under its old name; the rules live with the parser now.
_flatten_dict = flatten_into
