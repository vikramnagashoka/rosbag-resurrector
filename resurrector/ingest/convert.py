"""Convert recordings that aren't MCAP, so there is one format to read.

- A ROS 1 ``.bag`` goes through ``mcap convert``, or through the ``rosbags``
  package (the ``[ros1]`` extra) when the mcap command-line tool isn't there.
  Both write the same file: ROS 1 messages in MCAP, which
  :mod:`resurrector.ingest.ros1msg` reads.
- A ROS 2 ``.db3`` file, and a rosbag2 folder of them, goes through
  ``ros2 bag convert``: before ROS 2 Iron a ``.db3`` doesn't hold its message
  definitions, and the ROS install that recorded it has them all. Without ROS
  the message names ``rosbags-convert``, for the user to run: it knows only
  ROS's own message types, so what it leaves out is theirs to decide.

The copy is kept beside the recording under the recording's whole name plus
``.mcap`` (``run.bag.mcap``), so it never collides with a ``run.mcap`` that is
another recording. It carries the recording's modification time, which is how
a recording that changed since is noticed and converted again. It is written
in a scratch folder and moved into place once complete.
"""

from __future__ import annotations

import importlib.metadata
import importlib.util
import json
import logging
import os
import shlex
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import threading
from contextlib import closing
from functools import lru_cache
from pathlib import Path
from typing import Iterator

from resurrector.core.exceptions import BagNotFoundError, ConversionError, UnreadableBagError
from resurrector.core.paths import ROS_INSTALL_ROOT, user_path
from resurrector.ingest.scanner import (
    CONVERTING_PREFIX, ROS2_BAG_MARKER, is_ros2_bag_directory, missing_note, recording_ctime_ns,
    recording_mtime_ns, recording_name, recording_size, ros2_shards,
)

logger = logging.getLogger("resurrector.ingest.convert")

# One conversion at a time in a process: the dashboard opens a bag from
# several requests at once, and only the first should convert it.
_CONVERTING = threading.Lock()


def needs_conversion(path: Path) -> bool:
    """True if this path is a legacy format we can convert but not natively read.

    Accepts either single files (``.bag``, ``.db3``) or directories
    that look like ROS 2 bag directories (containing ``metadata.yaml``).
    """
    path = user_path(path)
    if path.is_dir():
        return is_ros2_bag_directory(path)
    return path.suffix.lower() in {".bag", ".db3"}


def converted_path(path: Path) -> Path:
    """Where the MCAP copy of a recording goes."""
    path = user_path(path)
    if path.is_dir():
        path = path.resolve()  # "." has no name
        return path.with_name(f"{path.name}.db3.mcap")
    return path.with_name(f"{path.name}.mcap")


def is_converted_copy(path: Path) -> bool:
    """Whether ``path`` is the MCAP copy of a recording that is still beside
    it, so a folder scan doesn't list one recording twice."""
    if path.suffix.lower() != ".mcap":
        return False
    source = path.with_suffix("")
    if source.suffix.lower() in {".bag", ".db3"}:
        if source.is_file():
            return True
        return source.suffix.lower() == ".db3" and needs_conversion(source.with_suffix(""))
    source = path.with_suffix(".bag")
    return source.is_file() and _converted_by_hand(source) == path


def converted_copy(path: Path) -> Path | None:
    """The MCAP copy of the recording as it is now, if there is one."""
    path = user_path(path)
    copy = converted_path(path)
    if copy.is_file() and recording_mtime_ns(copy) == recording_mtime_ns(path) and not _replaced_since(path, copy):
        if path.is_dir() and missing_note(path):
            # Losing an older shard doesn't change the newest file's time.
            # Let _convert_ros2 name the missing part, as for a first open.
            return None
        return copy
    return _converted_by_hand(path)


def _replaced_since(path: Path, copy: Path) -> bool:
    """Whether the recording was written after its MCAP copy, as one copied
    again with its own size and time is (``rsync -a``, ``scp -p``). A rename
    or a new tag counts too, so that costs one more conversion. False where
    the recording can't be converted again anyway, and for a change time that
    is still to come, which each new copy would be older than."""
    written = recording_ctime_ns(path)
    return (written is not None and (recording_ctime_ns(copy) or 0) < written < time.time_ns()
            and os.access(copy.parent, os.W_OK) and missing_converter(path) is None)


def missing_converter(path: Path) -> ConversionError | None:
    """The error converting ``path`` would end in here because a program it
    needs isn't installed, or None. Starts nothing."""
    path = user_path(path)
    if path.suffix.lower() == ".bag" and not path.is_dir():
        if shutil.which("mcap") is not None or importlib.util.find_spec("rosbags") is not None:
            return None
        return _no_ros1_converter(path)
    return _no_ros2(path) if shutil.which("ros2") is None else None


def converted_mcap(path: Path) -> Path:
    """The MCAP copy of a ``.bag``, ``.db3`` or rosbag2 folder, converting it
    unless a copy of the recording as it is now exists.

    Raises:
        ConversionError: it couldn't be converted.
        FileNotFoundError: ``path`` doesn't exist.
    """
    path = user_path(path)
    if not path.exists():
        raise BagNotFoundError(path, "Source bag")
    copy = converted_path(path)
    with _CONVERTING:
        existing = converted_copy(path)
        if existing is not None:
            return existing
        try:
            return _convert(path, copy)
        except ConversionError as e:
            # Copied here together with its recording, by something that didn't
            # keep modification times, from a machine that has the converter.
            if e.missing and copy.is_file() and recording_mtime_ns(copy) >= recording_mtime_ns(path):
                if _holds(copy, path) is not False:
                    return copy
                logger.warning("%s holds another recording than %s, so it isn't read for it.", copy.name, path.name)
            raise


def convert_to_mcap(path: Path, output: Path | None = None) -> Path:
    """Convert a .bag, .db3 file, or ROS 2 bag directory to MCAP.

    Args:
        path: Source file or ROS 2 bag directory.
        output: Destination .mcap path, replaced if it exists. Defaults to
            :func:`converted_path`: the source's name + .mcap, beside it.

    Raises:
        ConversionError: If the converter is missing or fails. Nothing is
            left behind, and an existing ``output`` is untouched.
        FileNotFoundError: If ``path`` doesn't exist.
    """
    path = user_path(path)
    if not path.exists():
        raise BagNotFoundError(path, "Source bag")
    if path.is_file() and path.suffix.lower() == ".mcap":
        return path
    if not needs_conversion(path):
        raise ConversionError(path, "it isn't a .bag or .db3 recording")
    if output is not None:
        from resurrector.core.export import refuse_to_overwrite_source

        refuse_to_overwrite_source(output, path)
    with _CONVERTING:
        return _convert(path, converted_path(path) if output is None else user_path(output))


def _converted_by_hand(source: Path) -> Path | None:
    """``run.mcap`` beside ``run.bag``, if ``mcap convert run.bag run.mcap``
    wrote it: it says it holds ROS 1 data, it's complete, it's no older, and
    it has the messages the .bag has now."""
    if source.suffix.lower() != ".bag" or source.is_dir():
        return None
    mcap = source.with_suffix(".mcap")
    try:
        if mcap.stat().st_mtime_ns < source.stat().st_mtime_ns:
            return None
        with open(mcap, "rb") as f:
            head = f.read(25)  # magic, the header record's opcode and length, its profile
            f.seek(-8, os.SEEK_END)
            tail = f.read()
    except OSError:
        return None
    ros1 = head[8:9] == b"\x01" and head[17:] == b"\x04\0\0\0ros1"
    return mcap if ros1 and head[:8] == tail == b"\x89MCAP0\r\n" and _holds(mcap, source) else None


def _holds(mcap: Path, source: Path) -> bool | None:
    """Whether an MCAP file has the messages of the recording it seems to be a
    copy of, by their number and times. File times don't tell: a recording
    moved into the place of another can be older than that one's copy. None
    if the recording has no index to compare with."""
    from resurrector.ingest.parser import MCAPParser

    try:
        copy = MCAPParser(mcap).get_metadata()
    except UnreadableBagError:
        return False
    if source.suffix.lower() == ".bag" and not source.is_dir():
        st = source.stat()
        index = _ros1_index(source, st.st_size, st.st_mtime_ns, st.st_ino)
        return None if index is None else index == (copy.message_count, copy.start_time_ns, copy.end_time_ns)
    times = _ros2_times(source)
    # Only within them: messages of a type that wasn't known where it was converted are missing.
    return None if times is None else (
        not copy.message_count or times[0] <= copy.start_time_ns <= copy.end_time_ns <= times[1])


@lru_cache(maxsize=256)
def _ros1_index(path: Path, *_file_as_it_is: int) -> tuple[int, int, int] | None:
    """``(messages, first time, last time)`` of a ``.bag``, in ns, by the
    index at its end; None if it has none, as one that was cut off."""
    def records(buf: bytes) -> Iterator[tuple[dict[bytes, bytes], bytes]]:
        at = 0
        while at < len(buf):
            (size,) = struct.unpack_from("<I", buf, at)
            fields, end = {}, at + 4 + size
            at += 4
            while at < end:
                (size,) = struct.unpack_from("<I", buf, at)
                name, _, value = buf[at + 4:at + 4 + size].partition(b"=")
                fields[name] = value
                at += 4 + size
            (size,) = struct.unpack_from("<I", buf, at)
            yield fields, buf[at + 4:at + 4 + size]
            at += 4 + size

    count, times = 0, []
    try:
        with open(path, "rb") as f:
            if f.read(13) != b"#ROSBAG V2.0\n":
                return None
            (index,) = struct.unpack("<Q", next(records(f.read(4096)))[0][b"index_pos"])
            if not index:
                return None
            f.seek(index)
            for fields, data in records(f.read()):
                if fields[b"op"] == b"\x06":  # one chunk: its times, and (connection, messages) pairs
                    count += sum(struct.unpack(f"<{len(data) // 4}I", data)[1::2])
                    for sec, nsec in map(struct.Struct("<II").unpack, (fields[b"start_time"], fields[b"end_time"])):
                        times.append(sec * 10**9 + nsec)
    except (struct.error, KeyError, StopIteration, OSError):
        return None
    return count, min(times, default=0), max(times, default=0)


def _ros2_times(path: Path) -> tuple[int, int] | None:
    """The first and last time of a ``.db3`` recording's messages, in ns;
    None if it can't be read (compressed) or has none."""
    times: list[int] = []
    try:
        for file in ros2_shards(path) if path.is_dir() else [path]:
            with closing(sqlite3.connect(f"{file.resolve().as_uri()}?mode=ro&immutable=1", uri=True)) as db:
                for which in ("min", "max"):  # one at a time, so SQLite takes each from the index
                    times += [t for (t,) in db.execute(f"SELECT {which}(timestamp) FROM messages") if t is not None]
    except sqlite3.Error:
        return None
    return (min(times), max(times)) if times else None


def _convert(path: Path, output: Path) -> Path:
    if why := _no_recording(path):
        raise ConversionError(path, why)
    try:
        scratch = Path(tempfile.mkdtemp(prefix=CONVERTING_PREFIX, dir=output.parent))
    except OSError as e:
        raise ConversionError(path, (
            f"it has to be converted to MCAP first, and the copy can't be written to "
            f"{output.parent} ({e.strerror or e}). Copy the recording to a folder you can write to."
        )) from e
    try:
        changed = recording_mtime_ns(path)
        logger.info("Converting %s to %s", path, output)
        convert = _convert_ros1 if path.suffix.lower() == ".bag" and not path.is_dir() else _convert_ros2
        converted = convert(path, scratch)
        os.utime(converted, ns=(changed, changed))
        os.replace(converted, output)
    except OSError as e:
        raise ConversionError(path, f"converting it to MCAP failed ({e.strerror or e}).") from e
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return output


def _run(path: Path, argv: list[str], size: int) -> subprocess.CompletedProcess:
    """Run a converter. Its time limit only catches a hang: 10 minutes, plus
    what the recording takes at 5 MB/s, slower than any disk it's likely on."""
    limit = 600 + size / 5e6
    try:
        return subprocess.run(argv, capture_output=True, text=True, errors="replace", check=False, timeout=limit)
    except subprocess.TimeoutExpired as e:
        raise ConversionError(path, (
            f"{argv[0]} was still converting it to MCAP after {limit / 60:.0f} minutes, so it was stopped."
        )) from e


def _failure(argv: list[str], result: subprocess.CompletedProcess) -> str:
    """``mcap convert failed: <the last thing it said>``."""
    said = [line.strip() for line in (result.stderr or result.stdout or "").splitlines() if line.strip()]
    # rosbag2's, after its errors, and all it said before it crashed.
    said = [line for line in said if line != "closing." and not line.startswith("[INFO]")]
    reason = said[-1][:300].rstrip(".") if said else f"exit code {result.returncode}"
    command = " ".join(argv[:3 if argv[0] == "ros2" else 2])
    return f"{command} failed: {reason.removeprefix('Error: ')}"


# ---------------------------------------------------------------- ROS 1


def _convert_ros1(path: Path, scratch: Path) -> Path:
    out = scratch / "converted.mcap"
    if shutil.which("mcap") is not None:
        argv = ["mcap", "convert", str(path), str(out)]
        result = _run(path, argv, path.stat().st_size)
        if result.returncode != 0 or not out.exists():
            raise ConversionError(path, f"{_failure(argv, result)}. {_ROS1_REPAIR}")
        return out
    try:
        from rosbags.rosbag1 import Reader, ReaderError
    except ImportError:
        raise _no_ros1_converter(path) from None
    try:
        _write_ros1(Reader(path), out)
    except (ReaderError, AssertionError, ValueError, EOFError) as e:
        raise ConversionError(path, f"converting it to MCAP failed: {str(e).rstrip('.')}. {_ROS1_REPAIR}") from e
    return out


def _no_ros1_converter(path: Path) -> ConversionError:
    from resurrector.core.capabilities import ros1_convert_install

    how = ros1_convert_install()
    return ConversionError(path, (
        "a ROS 1 bag has to be converted to MCAP first, which takes the [ros1] extra or the mcap "
        "command-line tool (https://mcap.dev/guides/cli). To add one: "
        + how["install_command"] + (f"\n{how['install_note']}" if how.get("install_note") else "")
    ), missing="mcap")


_ROS1_REPAIR = ("If the recording was cut off, rosbag reindex rebuilds it "
                "on a machine with ROS 1.")


def _write_ros1(reader, out: Path) -> None:
    """Copy a ROS 1 bag into MCAP as ``mcap convert`` lays it out: message
    bytes as they are, one chunk in memory at a time."""
    from mcap.writer import CompressionType, Writer

    with reader, open(out, "wb") as f:
        writer = Writer(f, compression=CompressionType.ZSTD)
        writer.start(profile="ros1", library="resurrector")
        channels: dict[int, int] = {}
        for c in reader.connections:
            definition = getattr(c.msgdef, "data", c.msgdef)  # a plain string before rosbags 0.10.7
            package, _, name = c.msgtype.replace("/msg/", "/").partition("/")
            schema = writer.register_schema(f"{package}/{name}", "ros1msg", definition.encode())
            metadata = {"topic": c.topic}
            if c.ext.callerid is not None:
                metadata["callerid"] = c.ext.callerid
            if c.ext.latching is not None:
                metadata["latching"] = str(int(c.ext.latching))
            channels[c.id] = writer.register_channel(c.topic, "ros1", schema, metadata)
        counts = dict.fromkeys(channels, 0)
        for c, time_ns, data in reader.messages():
            writer.add_message(channels[c.id], log_time=time_ns, data=bytes(data), publish_time=time_ns,
                               sequence=counts[c.id])
            counts[c.id] += 1
        writer.finish()


# ---------------------------------------------------------------- ROS 2


def ros2_setup() -> Path | None:
    """The setup file of the newest ROS 2 installed here, if any."""
    return max(ROS_INSTALL_ROOT.glob("*/setup.bash"), default=None)


def ros2_mcap_plugin() -> str:
    """The apt package that lets the ROS 2 on PATH write MCAP."""
    return f"ros-{os.environ.get('ROS_DISTRO') or '<distro>'}-rosbag2-storage-mcap"


# The first rosbags that converts a .db3 file without its folder. The [ros1]
# extra asks for the same one.
ROSBAGS_NEEDED = (0, 11, 2)
UV_INSTALL = "https://docs.astral.sh/uv/getting-started/installation/"


def files_opened(path: Path) -> list[Path]:
    """What opening the bag at ``path`` reads: the bag, the files of a rosbag2
    folder and the converted copy. Each can be a link that leads anywhere."""
    if not needs_conversion(path):
        return [path]
    return [path, *(ros2_shards(path) if path.is_dir() else ()), *filter(None, [converted_copy(path)])]


def rosbags_convert() -> tuple[str, list[str]]:
    """How this install gets and starts ``rosbags-convert``, which converts a
    ``.db3`` without ROS: the command that installs it ("" when it's here, or
    needs no install), and the words that run it."""
    from resurrector.core import invocation

    needed = ".".join(map(str, ROSBAGS_NEEDED))
    if invocation.install_kind() in {"frozen", *invocation.TEMPORARY_KINDS}:
        return "", ["uvx", "--from", f"rosbags>={needed}", "rosbags-convert"]  # nothing installs into these
    try:
        found = tuple(int(n) for n in importlib.metadata.version("rosbags").split(".")[:3])
    except (importlib.metadata.PackageNotFoundError, ValueError):
        found = ()
    script = Path(sys.executable).with_name("rosbags-convert" + (".exe" if invocation.WINDOWS else ""))
    # A user-site install has its scripts elsewhere.
    run = [str(script)] if script.is_file() else [sys.executable, "-m", "rosbags.convert"]
    return ("" if found >= ROSBAGS_NEEDED else invocation.extra_install_command("ros1")), run


def rosbags_copy(path: Path) -> Path:
    """The folder the suggested ``rosbags-convert`` command writes."""
    path = path.absolute()
    return path.with_name(f"{recording_name(path)}_mcap")


def _recorded_with(path: Path) -> str | None:
    """The ROS 2 whose message definitions a ``.db3`` recording needs, or None
    when it holds its own, as one from Iron or later does."""
    file = next((p for p in ros2_shards(path) if p.suffix == ".db3"), None) if path.is_dir() else path
    try:
        with closing(sqlite3.connect(f"{file.resolve().as_uri()}?mode=ro&immutable=1", uri=True)) as db:
            tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if "message_definitions" in tables and db.execute("SELECT 1 FROM message_definitions").fetchone():
                return None
            distro = db.execute("SELECT ros_distro FROM schema").fetchone() if "schema" in tables else None
    except (AttributeError, sqlite3.Error):  # compressed, or damaged
        distro = None
    return distro[0] if distro and distro[0] in {"foxy", "galactic"} else "humble"


def _no_ros2(path: Path) -> ConversionError:
    from resurrector.core.invocation import shell_line

    why = "opening a .db3 recording takes ROS 2, and ros2 isn't on PATH. "
    setup = ros2_setup()
    if setup:
        return ConversionError(path, f"{why}Run source {setup}, then try again.", missing="ros2")
    install, argv = rosbags_convert()
    distro, copy = _recorded_with(path), rosbags_copy(path)
    argv += ["--src", str(path.absolute()), "--dst", str(copy), "--dst-storage", "mcap"]
    if distro:
        argv += ["--src-typestore", f"ros2_{distro}"]
    lines = [f"{why}Without ROS 2, convert it with rosbags-convert, then open {copy}:"]
    if install:
        lines.append(install)
    lines.append(shell_line(argv))
    lines.append(f"If it stops with an error, delete {copy} before you run it again.")
    if argv[0] == "uvx" and not shutil.which("uvx"):
        lines.append(f"uvx comes with uv: {UV_INSTALL}")
    if distro:
        lines.append(
            "A recording from before ROS 2 Iron holds no message definitions, so only ROS's own message types "
            f"convert, as --src-typestore has them: name the ROS 2 that recorded it if that isn't {distro.capitalize()}. "
            "To leave out a type of yours, add --exclude-msgtype and its name. To keep it, open the recording with "
            f"Resurrector where that ROS 2 and your workspace are sourced, and bring back {converted_path(path).name}.")
    return ConversionError(path, "\n".join(lines), missing="ros2")


def _no_recording(path: Path) -> str | None:
    """Why ``path`` is no recording whatever would convert it, as its size and
    first bytes tell: the first empty file, one that something else wrote, or
    a ``.db3`` that was cut off. Asked before a converter is looked for, which
    can't help."""
    for file in ros2_shards(path) if path.is_dir() else [path]:
        start, what = {".db3": (b"SQLite format 3\0", "an SQLite database, as a .db3 recording is"),
                       ".bag": (b"#ROSBAG V", "a ROS 1 bag")}.get(file.suffix.lower(), (None, None))
        if start is None:
            continue
        name = "it" if file == path else file.name
        with open(file, "rb") as f:
            head, size = f.read(100), os.fstat(f.fileno()).st_size
        if not head:
            return f"{name} is empty (0 bytes)."
        if not head.startswith(start):
            return f"{name} isn't {what}, or its start is damaged."
        # An SQLite header holds the page size (1 stands for 64 KiB) and how many pages there are,
        # which is up to date if the two change counters are the same.
        page = int.from_bytes(head[16:18], "big")
        whole = (65536 if page == 1 else page) * int.from_bytes(head[28:32], "big")
        if file.suffix.lower() == ".db3" and head[24:28] == head[92:96] and size < whole:
            return f"{name} is cut off: {size:,} of its {whole:,} bytes are there. {_recover(file)}"
    return None


def _recover(file: Path) -> str:
    return (f"Copy it again from where it was recorded if you can. "
            f"If not, sqlite3 {shlex.quote(str(file))} .recover | sqlite3 fixed.db3 may get part of it back.")


def _damaged_db3(path: Path) -> str | None:
    """What's wrong with the first of a recording's ``.db3`` files that SQLite
    can't read, or None. Reads the files whole, so ask only after a failure:
    all ros2 says then is that no storage could be initialized."""
    for file in ros2_shards(path) if path.is_dir() else [path]:
        if file.suffix.lower() != ".db3":
            continue
        try:
            with closing(sqlite3.connect(f"{file.resolve().as_uri()}?mode=ro&immutable=1", uri=True)) as db:
                [(found,)] = db.execute("PRAGMA quick_check(1)").fetchall()
        except sqlite3.Error as e:
            found = str(e)
        if found != "ok":
            return (f"{'it' if file == path else file.name} is damaged ({' '.join(found.split())[:200]}). "
                    f"{_recover(file)}")
    return None


def _convert_ros2(path: Path, scratch: Path) -> Path:
    from resurrector.core.invocation import shell_line

    if path.is_dir() and (note := missing_note(path)):
        raise ConversionError(path, (
            f"{note[0].lower()}{note[1:]} Copy it there. To read the files that are there without it, let ROS 2 "
            f"list them again: {shell_line(['ros2', 'bag', 'reindex', '-s', 'sqlite3', str(path.absolute())])}"))
    if shutil.which("ros2") is None:
        raise _no_ros2(path)
    source = path
    if path.is_dir() and any(p.suffix == ".zstd" for p in ros2_shards(path)):
        # ros2 decompresses into the bag's own folder. Links to its files in
        # the scratch folder keep the recording as it is.
        source = scratch / "source"
        source.mkdir()
        for p in (path / ROS2_BAG_MARKER, *ros2_shards(path)):
            (source / p.name).symlink_to(p.resolve())
    options = scratch / "options.yaml"
    uri = scratch / "converted"
    # JSON is YAML too. Compressed or split input comes out as one plain file.
    options.write_text(json.dumps(
        {"output_bags": [{"uri": str(uri), "storage_id": "mcap", "all": True}]}))
    argv = ["ros2", "bag", "convert", "-i", str(source), "-o", str(options)]
    result = _run(path, argv, recording_size(path))
    if "plugin with storage id 'mcap'" in (result.stderr or ""):
        raise ConversionError(path, (
            f"this ROS 2 can't write MCAP yet. Install its plugin, then try again: "
            f"sudo apt install {ros2_mcap_plugin()}"
        ), missing="ros2-mcap-plugin")
    files = sorted(uri.glob("*.mcap"))
    if result.returncode != 0 or len(files) != 1:
        raise ConversionError(path, _damaged_db3(path) or f"{_failure(argv, result)}.")
    unknown = sorted({line.partition("missing for ")[2].partition(":")[0]
                      for line in result.stderr.splitlines() if "definition file(s) missing for " in line})
    if unknown:
        logger.warning(
            "%s was converted without the definitions of %s, which this ROS 2 doesn't know. Source the "
            "workspace that has them (source install/setup.bash), delete %s and open it again, or load "
            "them with resurrector.load_decoders (--decoders).",
            path.name, ", ".join(unknown), converted_path(path).name)
    return files[0]
