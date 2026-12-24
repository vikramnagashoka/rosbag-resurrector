"""Time-range trim of a bag file.

Produces a new MCAP (or other format) containing only the messages
inside [start_sec, end_sec] for the selected topics. Used by the
dashboard's brush-to-trim UX.

For MCAP output the original schemas, channels, and message bytes are
preserved byte-for-byte — this is critical because the trimmed file
needs to be re-openable by any MCAP-aware tool (PlotJuggler, Foxglove,
ros2 bag) without quirks.

It is what a recording started at the window's start would hold, and that
includes messages published before: a latched topic (``/tf_static``,
``/map``, ``/robot_description``) hands its latest one to whoever
subscribes later. Without them the trimmed bag has no static transforms and
no map, so they are kept, at the window's start.

For other formats (Parquet, CSV, MP4) we delegate to the existing
``Exporter`` after time-slicing.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, Iterator

from resurrector.core.exceptions import DamagedBagError, EmptyExportError, TopicNotFoundError, bag_problem
from resurrector.core.export import first_missing_dir, refuse_to_overwrite_source, remove_empty_dirs
from resurrector.core.output_folder import refuse_to_replace_file
from resurrector.core.paths import user_path
from resurrector.ingest import fast_mcap
from resurrector.ingest.parser import _mcap_messages, _reader, _summary, _to_cdr, parse_bag

logger = logging.getLogger("resurrector.core.trim")


SUPPORTED_FORMATS = {"mcap", "parquet", "csv", "hdf5", "numpy", "zarr", "mp4"}
_TABLE_ENDINGS = {
    "parquet": {".parquet"}, "csv": {".csv"}, "hdf5": {".h5", ".hdf5"}, "numpy": {".npz"}, "zarr": {".zarr"},
}
_FILE_ENDINGS = {".mcap", ".mp4"}.union(*_TABLE_ENDINGS.values())


# rosbag2 writes the publishers' QoS as YAML: durability 1 up to Humble, by name since.
_TRANSIENT_LOCAL = re.compile(r"durability:\s*(?:1|transient_local)\b")


def _is_latched(channel) -> bool:
    """Whether a late subscriber gets this topic's latest message: ROS 2's
    transient local durability, ROS 1's latching. The log topics have it too,
    but an old log line isn't state."""
    if channel.topic in ("/rosout", "/rosout_agg"):
        return False
    return (
        channel.topic.endswith("/tf_static")
        or channel.metadata.get("latching") == "1"
        or _TRANSIENT_LOCAL.search(channel.metadata.get("offered_qos_profiles", "")) is not None
    )


def _messages(f, reader, summary, channel_ids: list[int], start_ns: int | None,
              end_ns: int | None) -> Iterator[fast_mcap.RawMessage]:
    """The channels' messages in log-time order, with the file's own bytes."""
    if fast_mcap.can_read(summary):
        yield from fast_mcap.iter_raw(f, summary, channel_ids, start_ns, end_ns)
        return
    topics = [summary.channels[c].topic for c in channel_ids]
    for _, channel, msg in _mcap_messages(f, reader, summary, topics, start_ns, end_ns):
        yield fast_mcap.RawMessage(channel.id, msg.sequence, msg.log_time, msg.publish_time, msg.data)


def _latched_before(f, reader, summary, channel_ids: list[int], start_ns: int) -> list[fast_mcap.RawMessage]:
    """The messages that latched topics still offered at ``start_ns``, oldest first.

    One per channel, except on ``/tf_static``: every node with a static
    transform publishes there, so the latest message for each child frame.
    """
    from resurrector.core.scene import parse_tf_message

    decoded = _summary(f, reader).channels  # where a ROS 1 channel knows its CDR form
    latest: dict[Any, tuple[int, fast_mcap.RawMessage]] = {}  # and its position
    try:
        for n, m in enumerate(_messages(f, reader, summary, channel_ids, None, start_ns)):
            keys: list[Any] = []
            if summary.channels[m.channel_id].topic.endswith("/tf_static"):
                to_cdr = _to_cdr(decoded[m.channel_id])
                cdr = m.data if to_cdr is None else to_cdr(m.data)
                keys = [(summary.channels[m.channel_id].topic, tf.child_frame)
                        for tf in parse_tf_message(cdr, is_static=True)]
            latest.update(dict.fromkeys(keys or [m.channel_id], (n, m)))
    except DamagedBagError as e:
        logger.warning("Latched messages from before the trim may be missing or old: %s", bag_problem(e))
    return [m for _, m in sorted(dict(latest.values()).items())]


def trim_to_mcap(
    source_path: str | Path,
    output_path: str | Path,
    start_sec: float,
    end_sec: float,
    topics: list[str] | None = None,
    overwrite: bool = False,
) -> Path:
    """Copy a time-range slice of a bag to a new MCAP, preserving schemas.

    The source's original encoding, message_encoding, channels, and
    raw message bytes are written verbatim — no decode/re-encode round
    trip.

    A latched topic's latest message from before the window (every static
    transform, for ``/tf_static``) is written at the window's start, where a
    recording started then would have it. Its publish time stays the
    original one, and a log line names the topics. The source is only read.

    Args:
        source_path: Source bag (MCAP; legacy formats auto-converted).
        output_path: Destination .mcap path.
        start_sec: Inclusive start, in seconds from the source's
            ``start_time_ns``.
        end_sec: Exclusive end, same reference. At the bag's end or past it,
            the last message is included.
        topics: Optional allowlist. If None, every topic is preserved.
        overwrite: Replace a file that is at ``output_path`` already.
            Without it that raises: it may be another recording. The source
            itself is refused either way.

    Returns:
        The output path. The file appears there only once it is complete.

    Raises:
        EarlierExportError: ``output_path`` is there already (a
            ``FileExistsError``).
        ValueError: The output is the source bag itself, or the range is
            empty.
        TopicNotFoundError: One of ``topics`` isn't in the bag.
        EmptyExportError: No message in the range, so no file is written.
            (A latched topic on its own still gets its message from before.)
    """
    from mcap.writer import Writer

    if end_sec <= start_sec:
        raise ValueError(
            f"end_sec ({end_sec}) must be greater than start_sec ({start_sec})"
        )

    source = user_path(source_path)
    output = user_path(output_path)

    # Resolve via parse_bag so legacy formats are auto-converted to MCAP.
    parser = parse_bag(source)
    refuse_to_overwrite_source(output, source, parser.path)
    metadata = parser.get_metadata()
    known = [t.name for t in metadata.topics]
    if missing := [t for t in topics or [] if t not in known]:
        raise TopicNotFoundError(missing, known, source)
    refuse_to_replace_file(output, overwrite)
    created = first_missing_dir(output.parent)
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_name(f".{output.name}.partial")
    bag_start_ns = metadata.start_time_ns
    target_start_ns = bag_start_ns + round(start_sec * 1e9)
    target_end_ns: int | None = bag_start_ns + round(end_sec * 1e9)
    if target_end_ns >= metadata.end_time_ns:
        target_end_ns = None  # as BagFrame.time_slice, which the other formats use

    topic_filter = set(topics) if topics else None
    written = 0

    # parse_bag may have produced a converted MCAP file; use the parser's
    # path attribute so we read from the converted file.
    mcap_path = parser.path

    try:
        with open(mcap_path, "rb") as src_f, open(partial, "wb") as dst_f:
            reader = _reader(src_f)
            writer = Writer(dst_f)
            writer.start(profile=reader.get_header().profile)

            # Copy schemas first; we register a schema in the destination
            # for every distinct (encoding, name) pair we encounter, mapping
            # source schema_id -> dest schema_id. The parser's summary has a
            # ROS 1 bag's in their ROS 2 form; this is the file's own.
            summary = reader.get_summary()

            src_schema_to_dst: dict[int, int] = {}
            for sch in summary.schemas.values():
                dst_id = writer.register_schema(
                    name=sch.name,
                    encoding=sch.encoding,
                    data=sch.data,
                )
                src_schema_to_dst[sch.id] = dst_id

            src_channel_to_dst: dict[int, int] = {}
            for ch in summary.channels.values():
                if topic_filter is not None and ch.topic not in topic_filter:
                    continue
                dst_id = writer.register_channel(
                    topic=ch.topic,
                    message_encoding=ch.message_encoding,
                    schema_id=src_schema_to_dst.get(ch.schema_id, 0),
                    metadata=dict(ch.metadata),
                )
                src_channel_to_dst[ch.id] = dst_id

            def copy(m: fast_mcap.RawMessage, log_time: int) -> None:
                nonlocal written
                writer.add_message(
                    channel_id=src_channel_to_dst[m.channel_id],
                    log_time=log_time,
                    publish_time=m.publish_time,
                    data=m.data,
                    sequence=m.sequence,
                )
                written += 1

            latched = [c for c in src_channel_to_dst if _is_latched(summary.channels[c])]
            carried = _latched_before(src_f, reader, summary, latched, target_start_ns) if latched else []
            for m in carried:
                copy(m, target_start_ns)
            for m in _messages(src_f, reader, summary, list(src_channel_to_dst), target_start_ns, target_end_ns):
                copy(m, m.log_time)

            writer.finish()
        # Messages carried over from before don't make an empty window a
        # recording, except of topics that only publish once.
        past_the_end = target_start_ns > metadata.end_time_ns
        if written == len(carried) and (past_the_end or not carried or len(latched) < len(src_channel_to_dst)):
            raise EmptyExportError(list(topics or known), source)
        os.replace(partial, output)
        if carried:
            logger.warning(
                "%s starts with the latest %s from before %.3f s, as a recording started there would.",
                output.name, ", ".join(sorted({summary.channels[m.channel_id].topic for m in carried})),
                start_sec,
            )
    finally:
        partial.unlink(missing_ok=True)
        remove_empty_dirs(output.parent, created)

    logger.info(
        "Trimmed %s [%s..%s sec] -> %s (%d messages)",
        source.name, start_sec, end_sec, output, written,
    )
    return output


def trim_target(output_path: str | Path, topics: list[str], format: str) -> tuple[Path, bool]:
    """Where :func:`trim_to_format` writes, and whether that's one file.

    Only an export's own ending makes a name a file: ``run_1.5s`` is a
    folder, and so is any folder that's there already, unless it's the Zarr
    store to replace."""
    output = user_path(output_path)
    if format in ("mcap", "mp4"):
        return output, True
    zarr_store = format == "zarr" and any((output / n).exists() for n in ("zarr.json", ".zgroup"))
    if output.suffix.lower() not in _FILE_ENDINGS or output.is_dir() and not zarr_store:
        return output, False
    if len(set(topics)) == 1 and output.suffix.lower() in _TABLE_ENDINGS.get(format, ()):
        return output, True
    return output.with_suffix(""), False


def trim_to_format(
    source_path: str | Path,
    output_path: str | Path,
    start_sec: float,
    end_sec: float,
    topics: list[str],
    format: str,
    overwrite: bool = False,
) -> Path:
    """Trim a bag and export the slice to any supported format.

    For ``mcap`` we copy raw messages via :func:`trim_to_mcap`, which also
    keeps what latched topics published before the window. Every other
    format time-slices the BagFrame and runs the existing Exporter, so it
    holds the window's own rows only.

    ``mcap``, ``mp4`` and one topic of a table format named like a file
    (``clip.csv``) write that file, and ``overwrite`` allows replacing one
    that's there. Everything else writes one file per topic into a folder,
    as :meth:`Exporter.export` does, with its ``overwrite``; ``clip.csv`` for several topics is the
    folder ``clip``, not files loose beside it. Returns the file or the
    folder (see :func:`trim_target`).
    """
    if format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported trim format: {format}. "
            f"Supported: {sorted(SUPPORTED_FORMATS)}"
        )

    if end_sec <= start_sec:
        raise ValueError(
            f"end_sec ({end_sec}) must be greater than start_sec ({start_sec})"
        )

    if format == "mcap":
        return trim_to_mcap(source_path, output_path, start_sec, end_sec, topics, overwrite)

    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(source_path)
    sliced = bf.time_slice(start_sec, end_sec)

    if format == "mp4":
        # Video export takes a single image topic.
        from resurrector.core.export import Exporter
        if len(topics) != 1:
            raise ValueError(
                f"mp4 export requires exactly one image topic, got {len(topics)}"
            )
        topic = topics[0]
        view = sliced[topic]
        if not view.is_image_topic:
            raise ValueError(
                f"Topic '{topic}' is not an image topic; cannot export to MP4"
            )
        return Exporter().export_video(view, output_path, overwrite=overwrite)

    # All other formats go through the standard streaming exporter.
    from resurrector.core.export import Exporter
    output, is_file = trim_target(output_path, topics, format)
    if is_file:
        return _export_one_file(sliced, topics, format, output, overwrite)
    return Exporter()._export(
        sliced, topics, format, output, overwrite=overwrite, sync=False, downsample_hz=None)


def _export_one_file(sliced, topics: list[str], format: str, output: Path, overwrite: bool) -> Path:
    """One topic's table, in the file the caller named. Its folder is not an
    export's own, so nothing else in it is looked at and no listing is kept."""
    from resurrector.core.export import ExportError, Exporter, check_export

    topics = check_export(sliced, topics, format, None)
    refuse_to_replace_file(output, overwrite)
    created = first_missing_dir(output.parent)
    output.parent.mkdir(parents=True, exist_ok=True)
    # Beside the file, so the move is within one disk: whole or not at all.
    stage = Path(tempfile.mkdtemp(prefix=f".{output.name}.partial-", dir=output.parent))

    def place() -> None:
        [written] = stage.iterdir()
        if output.is_dir():
            shutil.rmtree(output)  # an older Zarr store: trim_target takes no other folder for a file
        os.replace(written, output)

    try:
        try:
            Exporter()._write(sliced, topics, format, stage, name=output.stem)
        except ExportError as e:  # some columns failed; the file has the rest
            place()
            e.__init__(e.failures, output, e.format)
            raise
        place()
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        remove_empty_dirs(output.parent, created)
    return output
