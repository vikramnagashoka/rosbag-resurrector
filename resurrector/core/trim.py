"""Time-range trim of a bag file.

Produces a new MCAP (or other format) containing only the messages
inside [start_sec, end_sec] for the selected topics. Used by the
dashboard's brush-to-trim UX.

For MCAP output the original schemas, channels, and message bytes are
preserved byte-for-byte — this is critical because the trimmed file
needs to be re-openable by any MCAP-aware tool (PlotJuggler, Foxglove,
ros2 bag) without quirks. Its attachments (a calibration file) and metadata
records come along too, whatever the window and topics.

It is what a recording started at the window's start would hold, and that
includes messages published before: a latched topic (``/tf_static``,
``/map``, ``/robot_description``) hands its latest one to whoever
subscribes later. Without them the trimmed bag has no static transforms and
no map, so they are kept, at the window's start.

For other formats (Parquet, CSV, MP4) we delegate to the existing
``Exporter`` after time-slicing.
"""

from __future__ import annotations

import io
import logging
import os
import struct
import zlib
from pathlib import Path
from typing import Iterable, Iterator

from mcap.data_stream import ReadDataStream
from mcap.opcode import Opcode
from mcap.records import Attachment, Metadata
from mcap.stream_reader import MAGIC_SIZE

from resurrector.core.exceptions import EmptyExportError, TopicNotFoundError, UndecodableTopicError
from resurrector.core.export import refuse_to_overwrite_source
from resurrector.core.output_folder import output_file, refuse_to_replace_file
from resurrector.core.paths import user_path
from resurrector.core.topic_names import topic_list
from resurrector.core.units import number, sec_to_ns
from resurrector.ingest import fast_mcap
from resurrector.ingest.latched import is_latched
from resurrector.ingest.parser import _mcap_messages, _reader, add_schemas, parse_bag
from resurrector.ingest.scanner import check_mcap_name

logger = logging.getLogger("resurrector.core.trim")

_RECORD_HEAD = struct.Struct("<BQ")  # opcode, length


SUPPORTED_FORMATS = {"mcap", "parquet", "csv", "hdf5", "numpy", "zarr", "mp4"}
_TABLE_ENDINGS = {
    "parquet": {".parquet"}, "csv": {".csv"}, "hdf5": {".h5", ".hdf5"}, "numpy": {".npz"}, "zarr": {".zarr"},
}
_FILE_ENDINGS = {".mcap", ".mp4"}.union(*_TABLE_ENDINGS.values())


def _messages(f, reader, summary, channel_ids: list[int], start_ns: int | None,
              end_ns: int | None) -> Iterator[fast_mcap.RawMessage]:
    """The channels' messages in log-time order, with the file's own bytes."""
    if fast_mcap.can_read(summary):
        yield from fast_mcap.iter_raw(f, summary, channel_ids, start_ns, end_ns)
        return
    topics = [summary.channels[c].topic for c in channel_ids]
    for _, channel, msg in _mcap_messages(f, reader, summary, topics, start_ns, end_ns):
        yield fast_mcap.RawMessage(channel.id, msg.sequence, msg.log_time, msg.publish_time, msg.data)


def _attached(f, summary) -> Iterator[tuple[int, bytes]]:
    """``(opcode, bytes)`` of each attachment and metadata record of the file."""
    stats, index = summary.statistics, [*summary.attachment_indexes, *summary.metadata_indexes]
    offsets: Iterable[int] = (i.offset for i in index)
    if stats is None or stats.attachment_count + stats.metadata_count > len(index):  # a writer may leave these out
        offsets = _record_offsets(f)
    for offset in offsets:
        f.seek(offset)
        opcode, length = _RECORD_HEAD.unpack(f.read(_RECORD_HEAD.size))
        if opcode in (Opcode.ATTACHMENT, Opcode.METADATA):
            yield opcode, f.read(length)


def _record_offsets(f) -> Iterator[int]:
    """Where each record before the file's summary starts."""
    at = MAGIC_SIZE
    while True:
        f.seek(at)
        head = f.read(_RECORD_HEAD.size)
        if len(head) < _RECORD_HEAD.size:
            return
        opcode, length = _RECORD_HEAD.unpack(head)
        if opcode in (Opcode.DATA_END, Opcode.FOOTER):
            return
        yield at
        at += len(head) + length


def _copy_attached(f, summary, writer, name: str) -> None:
    """The file's attachments, one in memory at a time, and its metadata
    records. Not rosbag2's own record: it has the counts and the length of
    the whole recording, which ``ros2 bag info`` would show for the clip."""
    damaged = 0
    for opcode, data in _attached(f, summary):
        crc = int.from_bytes(data[-4:], "little") if opcode == Opcode.ATTACHMENT else 0
        try:
            if crc and zlib.crc32(data[:-4]) != crc:
                raise ValueError("its checksum doesn't match")
            record = (Attachment if opcode == Opcode.ATTACHMENT else Metadata).read(ReadDataStream(io.BytesIO(data)))
        except Exception:  # the mcap library has no one error for a record that doesn't parse
            damaged += 1
            continue
        if isinstance(record, Attachment):
            writer.add_attachment(record.create_time, record.log_time, record.name, record.media_type, record.data)
        elif record.name != "rosbag2":
            writer.add_metadata(record.name, record.metadata)
    if damaged:
        logger.warning("%s doesn't have %s of the recording: damaged there.",
                       name, "an attachment or metadata record" if damaged == 1 else
                       f"{damaged} attachments or metadata records")


def _checked_range(start_sec: float, end_sec: float) -> tuple[float, float]:
    start_sec, end_sec = number("start_sec", start_sec, None), number("end_sec", end_sec, None)
    if end_sec <= start_sec:
        raise ValueError(
            f"end_sec ({end_sec}) must be greater than start_sec ({start_sec})"
        )
    return start_sec, end_sec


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
        ValueError: The output is the source bag itself or doesn't end in
            .mcap (``BagEndingError``), the range is empty or has a NaN, or
            ``topics`` is an empty list.
        TopicNotFoundError: One of ``topics`` isn't in the bag.
        UndecodableTopicError: The definition of one of ``topics`` was in a part of
            the bag that is damaged, so nothing could read the copy's messages.
        EmptyExportError: No message in the range, so no file is written.
            (A latched topic on its own still gets its message from before.)
    """
    from mcap.writer import Writer

    topics = topic_list(topics)
    start_sec, end_sec = _checked_range(start_sec, end_sec)

    source = user_path(source_path)
    output = user_path(output_path)
    check_mcap_name(output)

    # Resolve via parse_bag so legacy formats are auto-converted to MCAP.
    parser = parse_bag(source)
    refuse_to_overwrite_source(output, source, parser.path)
    metadata = parser.get_metadata()
    known = [t.name for t in metadata.topics]
    if missing := [t for t in topics or [] if t not in known]:
        raise TopicNotFoundError(missing, known, source)
    if lost := [t for t in parser.undecodable_topics(topics) if t.damaged]:
        raise UndecodableTopicError(lost)
    refuse_to_replace_file(output, overwrite)
    bag_start_ns = metadata.start_time_ns
    target_start_ns = bag_start_ns + max(sec_to_ns(start_sec), 0)
    target_end_ns: int | None = bag_start_ns + sec_to_ns(end_sec)
    if target_end_ns >= metadata.end_time_ns:
        target_end_ns = None  # as BagFrame.time_slice, which the other formats use

    topic_filter = set(topics) if topics else None
    written = 0

    # parse_bag may have produced a converted MCAP file; use the parser's
    # path attribute so we read from the converted file.
    mcap_path = parser.path

    with output_file(output, overwrite) as partial:
        with open(mcap_path, "rb") as src_f, open(partial, "wb") as dst_f:
            reader = _reader(src_f)
            writer = Writer(dst_f)
            writer.start(profile=reader.get_header().profile)

            # Copy schemas first; we register a schema in the destination
            # for every distinct (encoding, name) pair we encounter, mapping
            # source schema_id -> dest schema_id. The parser's summary has a
            # ROS 1 bag's in their ROS 2 form; this is the file's own.
            summary = reader.get_summary()
            add_schemas(src_f, summary)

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

            def copy(channel_id: int, log_time: int, publish_time: int, data: bytes, sequence: int) -> None:
                nonlocal written
                writer.add_message(
                    channel_id=src_channel_to_dst[channel_id], log_time=log_time, publish_time=publish_time,
                    data=data, sequence=sequence,
                )
                written += 1

            kept = [summary.channels[c] for c in src_channel_to_dst]
            latched = [ch for ch in kept if is_latched(ch.topic, ch.metadata)]
            carried = parser.latched_raw(target_start_ns, sorted({ch.topic for ch in latched}))
            for channel, _, _, sequence, data, _, _, publish_time in carried:
                copy(channel.id, target_start_ns, publish_time, data, sequence)
            for m in _messages(src_f, reader, summary, list(src_channel_to_dst), target_start_ns, target_end_ns):
                copy(m.channel_id, m.log_time, m.publish_time, m.data, m.sequence)
            _copy_attached(src_f, summary, writer, output.name)

            writer.finish()
        # Messages carried over from before don't make an empty window a
        # recording, except of topics that only publish once.
        past_the_end = target_start_ns > metadata.end_time_ns
        if written == len(carried) and (past_the_end or not carried or len(latched) < len(src_channel_to_dst)):
            raise EmptyExportError(list(topics or known), source)

    if carried:
        logger.warning(
            "%s starts with the latest %s from before %.3f s, as a recording started there would.",
            output.name, ", ".join(sorted({channel.topic for channel, *_ in carried})), start_sec,
        )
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
    start_sec, end_sec = _checked_range(start_sec, end_sec)
    topics = topic_list(topics)

    if format == "mcap":
        return trim_to_mcap(source_path, output_path, start_sec, end_sec, topics, overwrite)

    from resurrector.core.bag_frame import BagFrame

    bf = BagFrame(source_path)
    sliced = bf.time_slice(start_sec, end_sec)
    topics = topics or bf.topic_names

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
    failed = None
    with output_file(output, overwrite) as partial:
        stage = partial.parent / "table"  # the writers name the files themselves
        stage.mkdir()
        try:
            Exporter()._write(sliced, topics, format, stage, name=output.stem)
        except ExportError as e:  # some columns failed; the file has the rest
            if os.path.lexists(output):  # and the one that is there may have all
                e.withhold(output)
                raise
            failed = e
        [written] = stage.iterdir()
        os.rename(written, partial)
    if failed is not None:
        failed.__init__(failed.failures, output, failed.format)
        raise failed
    return output
