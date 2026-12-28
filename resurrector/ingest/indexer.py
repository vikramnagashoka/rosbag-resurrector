"""Build and manage a DuckDB index of all scanned bag files.

The index persists at ~/.resurrector/index.db and enables fast
SQL-based searching and filtering across large bag collections.

Thread safety: a single ``threading.Lock`` serializes all access to the
underlying DuckDB connection. DuckDB allows a connection to be used
from multiple threads as long as calls don't interleave; the lock
enforces that contract so the bridge, dashboard, and scanner can all
safely share one BagIndex instance.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import shlex
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from math import ceil
from pathlib import Path
from typing import Any, TypeVar

import duckdb
import numpy as np
import pyarrow as pa

from resurrector.core.exceptions import ConversionError, DamagedBagError, UnreadableBagError, bag_problem
from resurrector.core.invocation import code_version, command_prefix
from resurrector.core.paths import default_index_path, user_path
from resurrector.core.units import number, whole_number
from resurrector.ingest.health_check import BagHealthReport
from resurrector.ingest.migrations import SCHEMA_VERSION, apply_pending, current_version
from resurrector.ingest.parser import BagMetadata
from resurrector.ingest.scanner import FINGERPRINT_BYTES, ScannedFile, recording_ctime_ns, recording_mtime_ns, recording_size

logger = logging.getLogger("resurrector.ingest.indexer")


def index_holder(error: Exception) -> str | None:
    """Who has the index open, when that's why DuckDB couldn't open it:
    "another process (PID 123)", or "another process" where the PID isn't
    known. None for any other error."""
    text = str(error)
    if "different configuration" in text:  # read-only and for writing in one process: DuckDB takes one or the other
        return "this process"
    if not any(s in text for s in ("Conflicting lock", "Could not set lock", "being used by another process")):
        return None
    pid = re.search(r"\(PID (\d+)\)", text)
    return f"another process (PID {pid[1]})" if pid else "another process"


_NOT_OURS = "is not a resurrector index"
_REFUSED = re.compile(r"(?i)permission denied|operation not permitted|read-only file system|attached in read-only mode")


def index_problem(path: Path, error: Exception, db_flag: str = "", option: str = "--db") -> tuple[str, str] | None:
    """Why the index at ``path`` can't be used and what to do about it, for an
    error that opening, reading or writing it raised. None when the error isn't
    about the file.

    Tags, notes and datasets live only in the index, so the advice never
    deletes it. ``db_flag`` is the option that names this index, for the
    commands in the advice (empty for the default one), and ``option`` how the
    caller is told of another index (Python code has no ``--db``).
    """
    text = str(error)
    if who := index_holder(error):
        return (f"{who} has it open, such as a Python session or a dataset export",
                f"Try again when it's done, or pass another index with {option}.")
    if re.search(r"(?i)no space left|not enough space on the disk|quota exceeded", text):
        return "the disk is full", f"Free some space, or pass an index on another disk with {option}."
    if refused := _REFUSED.search(text):
        why = "it's read-only" if "mode" in refused[0] else refused[0].lower()
        return why, f"Pass an index in a folder you can write to with {option}."
    if path.is_dir():
        return "it's a folder", f"Pass an index file with {option}, such as {shlex.quote(str(path / 'index.db'))}."
    if "version number" in text:
        from resurrector.core.invocation import frozen_name, install_kind, package_upgrade_command

        # Upgrading Resurrector doesn't help: pip keeps the DuckDB it has. The
        # desktop app and a venv share the default index, each with its own.
        upgrade = package_upgrade_command("duckdb")
        if upgrade is not None:
            fix = f"Upgrade DuckDB with: {upgrade}"
        else:
            whose = frozen_name() if install_kind() == "frozen" else "This temporary copy"
            fix = f"{whose} brings its own DuckDB: start a newer one, or pass another index with {option}."
        return f"a newer DuckDB than this install's {duckdb.__version__} wrote it", fix
    if not (isinstance(error, (duckdb.FatalException, duckdb.InternalException, duckdb.SerializationException))
            or re.search(r"(?i)corrupt|checksum|enough bytes|attempted to read|not a valid DuckDB|WAL file", text)
            or _NOT_OURS in text):
        return None
    aside = {p: f"mv {shlex.quote(str(p))} {shlex.quote(str(p) + '.damaged')}" for p in (path, Path(f"{path}.wal"))
             if p.exists() or p == path}
    rebuild = " && ".join([*aside.values(), f"{command_prefix()} scan FOLDER{db_flag}"])
    if "not a valid DuckDB" in text or _NOT_OURS in text:
        # It may be someone's data, or an index that lost its first bytes.
        return "it isn't a resurrector index", (
            f"Pass another path with {option}. If it was your index, start a new one: {rebuild}")
    if len(aside) == 2:  # what the .wal adds may be all that is damaged
        return "it's damaged", ("Put the changes made last aside, which may be all that is damaged, and try again: "
                                f"{aside[Path(f'{path}.wal')]}")
    return "it's damaged", f"Build it again, without its tags, notes and datasets: {rebuild}"


# Held to open, set up or close an index. The threads of a process share DuckDB's
# open file: one that opens it while another closes it gets "Unique file handle
# conflict", and two that make the tables at once leave them half made.
index_lock = threading.Lock()

# Held to put a bag in the index. Of two scans at once in the dashboard, each
# with its own BagIndex, both could take a bag for the same one that was moved,
# and the first one's entry went to the second.
_upsert_lock = threading.Lock()


def _open_file(path: Path, read_only: bool) -> duckdb.DuckDBPyConnection:
    """``duckdb.connect`` for an index, and for nothing else. DuckDB opens a
    .json, .csv or .parquet as an empty database in memory, which kept nothing
    of a scan that said "Indexed 1 of 1", a .db3 recording through SQLite, and
    another program's database, which then had these tables too."""
    if str(path) == ":memory:":
        return duckdb.connect(":memory:")
    with contextlib.suppress(OSError), open(path, "rb") as f:  # DuckDB says why it can't be read
        if f.read(12)[8:] != b"DUCK":
            raise duckdb.IOException(f'"{path}" {_NOT_OURS}')
    conn = duckdb.connect(str(path), read_only=read_only)
    try:
        tables = {name for (name,) in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
        if tables and not tables & {"bags", "datasets"}:
            raise duckdb.IOException(f'"{path}" {_NOT_OURS}')
    except BaseException:
        conn.close()
        raise
    return conn


def connect_index(path: Path, read_only: bool = False, wait_sec: float = 0.0) -> duckdb.DuckDBPyConnection:
    """``duckdb.connect``, trying again for ``wait_sec`` while another process
    has the file open. DuckDB lets one process at a time open it for writing,
    and most hold it for well under a second. A new index has its tables."""
    start = time.monotonic()
    said = False
    is_new = str(path) != ":memory:" and not path.exists()
    if str(path) != ":memory:" and not read_only:
        # What stands in the way of these stops the open below too, which says so.
        with contextlib.suppress(OSError, duckdb.Error), index_lock:
            if is_new or path.stat().st_nlink > 1:
                _sweep(path)
            if is_new and not Path(f"{path}.wal").exists():  # DuckDB would add an old .wal to it
                _make_index(path)
    while True:
        try:
            with index_lock:
                return _open_file(path, read_only)
        except (duckdb.IOException, duckdb.ConnectionException) as e:
            holder, waited = index_holder(e), time.monotonic() - start
            if holder is None and is_new:
                _remove_index(path)  # begun on a full disk; it would read as damaged from then on
            is_new = False  # someone else's now
            if holder is None or waited >= wait_sec:
                raise
            if waited > 3 and not said:
                logger.warning("Waiting for the index: %s has %s open.", holder, path)
                said = True
        time.sleep(0.05)


def next_id(conn: duckdb.DuckDBPyConnection, counter: str, table: str) -> int:
    """The next ID of ``counter`` that ``table`` doesn't hold. DuckDB loses
    the counters of a writer killed before it closed the index, and they then
    give out IDs that are taken. Looked at here and not once per open: after a
    reload DuckDB 1.x says the same for "2 is next" and "2 was the last"."""
    # fetchall: after fetchone the read stays open, and DuckDB then refuses the
    # CHECKPOINT of the next BagIndex this process makes on a new index.
    [[new]] = conn.execute(f"SELECT nextval('{counter}')").fetchall()
    [[top]] = conn.execute(f"SELECT coalesce(max(id), 0) FROM {table}").fetchall()
    if new <= top:
        [[new]] = conn.execute(f"SELECT max(nextval('{counter}')) FROM range({top - new + 1})").fetchall()
    return new


def _make_index(path: Path) -> None:
    """An empty index that is whole from the moment it has its name. DuckDB
    1.5 writes new tables beside the file first and can't always read them
    back from there, so a first `scan` killed in those few milliseconds left
    an index that no command could open."""
    new = path.with_name(f".{path.name}.{os.getpid()}-{uuid.uuid4().hex[:12]}.new")
    try:
        index = object.__new__(BagIndex)  # only its tables
        index.conn = duckdb.connect(str(new))
        try:
            index._set_up()  # noqa: SLF001
        finally:
            index.conn.close()
        try:
            os.link(new, path)  # unlike a rename, never over one that another program made meanwhile
        except FileExistsError:
            pass
        except OSError:  # a disk without links
            if not path.exists():
                new.rename(path)
    finally:
        _remove_index(new)


def _sweep(path: Path) -> None:
    """Delete what a program that was killed in :func:`_make_index` left: an
    index without its name yet, or a second name of this one."""
    try:
        names = os.listdir(path.parent)
    except OSError:  # a folder can be written to without being readable
        return
    for left in map(path.with_name, names):
        maker = re.fullmatch(re.escape(f".{path.name}.") + r"(\d+)-\w+\.new(\.wal)?", left.name)
        if maker:
            with contextlib.suppress(OSError):
                if time.time() - left.stat().st_mtime > 60 or not _is_running(int(maker[1])):
                    left.unlink()


def _is_running(pid: int) -> bool:
    """Whether another program of this machine has that number. Yes where there is no asking."""
    if pid == os.getpid():
        return False
    if os.name == "nt":  # there os.kill(pid, 0) is a Ctrl-C
        return True
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, OverflowError):
        return False
    except OSError:
        pass
    return True


def _remove_index(path: Path) -> None:
    for p in (path, Path(f"{path}.wal")):
        with contextlib.suppress(OSError):
            p.unlink()


@contextlib.contextmanager
def ctrl_c_stops() -> Iterator[None]:
    """DuckDB answers a Ctrl+C that comes while it works with an error of its
    own. A loop over bags takes that for something wrong with the bag, and goes on."""
    try:
        yield
    except duckdb.InterruptException:
        raise KeyboardInterrupt from None


@ctrl_c_stops()
def index_bag(
    index: "BagIndex | Callable[[], BagIndex]", scanned: ScannedFile, frame_offsets: bool = False,
) -> tuple[int, BagHealthReport | DamagedBagError]:
    """Read a scanned bag, health check included, and write it to ``index``.

    The bag is read to its end before anything is written. One with a damaged
    part is indexed without a score, for the rest of it. One that can't be
    read at all raises, and if the index knows it, the reason takes the place
    of its score. Its image topics' frame offsets are cached too with
    ``frame_offsets``.

    ``index`` may be a function that opens it: it's called once the bag is
    read, and the index closed right after the write. Another process can't
    use an index that's open, and reading a big bag takes minutes.

    Returns the bag's ID and its health report, or for a bag with damaged
    parts the error that says which.
    """
    from resurrector.core.bag_frame import BagFrame

    unreadable = None
    try:
        bf = BagFrame(scanned.path)
        report = bf.health_report()
    except DamagedBagError as e:
        report, unreadable = e, None if e.before or e.after else e
    except UnreadableBagError as e:
        unreadable = e
    except ConversionError as e:
        if e.missing or isinstance(e.__cause__, OSError):
            raise  # about this machine, not the bag
        unreadable = e
    opened = index if isinstance(index, BagIndex) else index()
    try:
        if unreadable:
            opened.set_unreadable(scanned, bag_problem(unreadable))
            raise unreadable
        return _write_bag(opened, scanned, bf, report, frame_offsets), report
    finally:
        if opened is not index:
            opened.close()


def _write_bag(
    index: "BagIndex", scanned: ScannedFile, bf, report: BagHealthReport | DamagedBagError, frame_offsets: bool,
) -> int:
    from resurrector.ingest.frame_index import IMAGE_TOPIC_TYPES, build_frame_offsets

    bag_id = index.upsert_bag(scanned, bf.metadata)
    damage = f"{report.what} The rest of it reads." if isinstance(report, DamagedBagError) else None
    index.drop_other_copy(bag_id, scanned, damage)
    # The bag's own score last: a scan doesn't read a bag again that has one, or is known to be damaged.
    if isinstance(report, DamagedBagError):
        for topic in bf.topics:
            index.update_topic_health(bag_id, topic.name, None)
        index.update_health_score(bag_id, None, damage, scanned.ctime_ns)
    else:
        for topic, health in report.topic_scores.items():
            index.update_topic_health(bag_id, topic, None if health.empty else health.score)
        index.update_health_score(bag_id, report.score, ctime_ns=scanned.ctime_ns)
    if frame_offsets:
        images = [t.name for t in bf.topics if t.message_type in IMAGE_TOPIC_TYPES]
        build_frame_offsets(index, bag_id, scanned.path, topics=images)
    return bag_id


def _recording_changed(
    scanned: ScannedFile, fingerprint: str, size: int, mtime: float, ctime_ns: int | None, digest: str | None,
) -> bool:
    """Can frames or a digest in this entry belong to a previous copy?"""
    # Removing an older shard leaves both the newest file times and metadata.yaml unchanged.
    if fingerprint != scanned.fingerprint or size != scanned.size_bytes:
        return True
    if digest and scanned.sha256_full:
        return digest != scanned.sha256_full
    if mtime == scanned.mtime and ctime_ns == scanned.ctime_ns:
        return False
    # For a small file the fingerprint covers every byte. For a ROS 2
    # folder it covers only metadata.yaml, regardless of the folder size.
    return scanned.size_bytes > FINGERPRINT_BYTES or scanned.path.is_dir()


def _scored_by(score: int | None, ctime_ns: int | None) -> str | None:
    """What ``bag_scores.scored_by`` says of a bag: this version, the score
    it gave or "damaged", and which file that was, by its change time. Another
    file can have the same name, size and modification time: a good copy of a
    damaged bag, and a damaged copy of a good one.

    0.9 writes a new score and leaves this as it is, so without the score in
    it 0.9's would pass for ours. None for a damaged bag on a system without
    change times (Windows): it is read again on every scan. A good bag isn't,
    so there a damaged copy with the same size and time passes for it."""
    if score is None and ctime_ns is None:
        return None
    return f"{code_version()}:{'damaged' if score is None else score}:{ctime_ns or ''}"


# The bags as get_bag, list_bags and search give them. A bag with a score reads
# whole: 0.9 gave it one after the file was replaced, and left our word on it.
# scored_ctime_ns is which file the score or the damage is about (_scored_by).
_BAGS = ("(SELECT bags.*, CASE WHEN bags.health_score IS NULL THEN s.damage END AS damage, "
         "try_cast(split_part(s.scored_by, ':', -1) AS BIGINT) AS scored_ctime_ns "
         "FROM bags LEFT JOIN bag_scores s ON s.bag_id = bags.id)")
_INDEXED_COPY = f"SELECT id, fingerprint, path, size_bytes, mtime, scored_ctime_ns, sha256_full FROM {_BAGS}"


def search_terms(query: str) -> list[str]:
    """The terms of a search, split at spaces but not inside double quotes, which go."""
    return [t.replace('"', "") if t.count('"') % 2 == 0 else t for t in re.findall(r'(?:"[^"]*"|\S)+', query)]


# The filters of a search, and what each looks like.
BAG_FILTERS = {"topic": "topic:/imu/data", "health": "health:>80", "tag": "tag:task:pick",
               "after": "after:2026-01-01", "before": "before:2026-02-01"}


def named_filter(term: str) -> tuple[str, str] | None:
    """A search term as ``(filter, value)``, or None for plain text, which is part
    of a path. ValueError for a filter there isn't, or a value it can't take."""
    name, _, value = term.partition(":")
    if name == term or not re.fullmatch(r"[A-Za-z_]{2,}", name):  # C:\bags, run_12:30.mcap
        return None
    name = "topic" if name == "has_topic" else name
    if name not in BAG_FILTERS:
        raise ValueError(f"Unknown filter {name!r} in {term!r}. Use topic, health, after, before or tag.")
    _bag_filter(name, value)
    return name, value


def _bag_filter(name: str, value: str) -> tuple[str, list[Any]]:
    """One of BAG_FILTERS as a SQL condition on ``bags b`` and its parameters."""
    if name == "health":
        score = re.fullmatch(r"(>=|<=|>|<|=?)(\d+)", value)
        if score is None or int(score[2]) > 100:
            raise ValueError(f"Can't read {f'health:{value}'!r}. Write a score from 0 to 100, "
                             f"such as health:>80, health:<=50 or health:100.")
        return f"b.health_score {score[1] or '='} ?", [int(score[2])]  # one of the five above
    if not value.strip():
        raise ValueError(f"{f'{name}:'!r} has no value. Write it as {BAG_FILTERS[name]}, without a space.")
    if name == "topic":
        return "EXISTS (SELECT 1 FROM topics t WHERE t.bag_id = b.id AND t.name = ?)", [value]
    if name == "tag":
        key, _, tagged = value.partition(":")
        if not key:
            raise ValueError(f"{f'tag:{value}'!r} names no tag. Write it as {BAG_FILTERS['tag']}.")
        return (f"EXISTS (SELECT 1 FROM tags tg WHERE tg.bag_id = b.id AND tg.key = ?{' AND tg.value = ?' if tagged else ''})",
                [key, tagged] if tagged else [key])
    return f"b.start_time_ns {'>=' if name == 'after' else '<'} ?", [_parse_date_to_ns(value)]


def _in_path(text: str) -> tuple[str, list[Any]]:
    return "b.path ILIKE ? ESCAPE '\\'", ["%" + re.sub(r"([\\%_])", r"\\\1", text) + "%"]  # typed as they are


def _all_of(filters: list[tuple[str, list[Any]]]) -> tuple[str, list[Any]]:
    # SAFETY: every condition is a string written above; what the user typed is
    # only ever a parameter. Treat the result as trusted-by-construction.
    return " AND ".join(sql for sql, _ in filters) or "1=1", [p for _, params in filters for p in params]


class BagIndex:
    """Persistent DuckDB index of bag files and their topics.

    All public methods are thread-safe; they acquire a single lock
    around the shared connection.
    """

    def __init__(self, db_path: str | Path | None = None, read_only: bool = False, wait_sec: float = 0.0):
        """Open (and, unless ``read_only``, create and migrate) the index.

        ``db_path`` defaults to :func:`resurrector.core.paths.default_index_path`:
        ``RESURRECTOR_DB_PATH``, else ``<RESURRECTOR_HOME>/index.db``, which is
        ``~/.resurrector/index.db`` when neither is set.

        ``read_only=True`` opens an existing index without writing to it, for
        callers that only search (the agent tools). DuckDB shares a file
        across processes only when every process opens it read-only, so a
        read-only open still fails while another process holds it read-write.

        ``wait_sec`` is how long to keep trying while another process has the
        index open. By default the open fails at once.

        When it can't be used, :func:`index_problem` says why in words.
        """
        self.db_path = user_path(db_path) if db_path else default_index_path()
        self._lock = threading.Lock()
        self._bags = _BAGS
        if read_only:
            self.conn = connect_index(self.db_path, read_only=True, wait_sec=wait_sec)
            if current_version(self.conn) < 2:
                self._bags = "(SELECT *, NULL AS damage FROM bags)"
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = connect_index(self.db_path, wait_sec=wait_sec)
        with index_lock:
            is_new = self.conn.execute("SELECT 1 FROM duckdb_tables() LIMIT 1").fetchone() is None
            try:
                self._set_up()
            except BaseException:
                self.conn.close()
                if is_new:  # as in connect_index
                    _remove_index(self.db_path)
                raise

    def _set_up(self) -> None:
        """Make or upgrade the tables, all of it or nothing, and write them
        into the file. DuckDB 1.5 can't replay a WAL that creates the tables
        and then writes rows, so a first `scan` or `watch` killed before
        close() (Ctrl+C on watch, a closed terminal) left an index no command
        could open. A kill in the 1 to 2 ms between the two still does that to
        an index from before 0.4, whose upgrade changes a table:
        :func:`index_problem` then says how to get it back, with everything in
        it. Not on every open: a CHECKPOINT fails while another
        connection of this process is writing, so the Library failed to load
        during a scan. A DatasetManager can be that connection here: then
        closing the index writes the tables."""
        if current_version(self.conn) >= SCHEMA_VERSION:
            self._init_schema()
            return
        self.conn.begin()
        try:
            self._init_schema()
            self.conn.commit()
        except BaseException:
            with contextlib.suppress(duckdb.Error):  # a commit that failed has already rolled back
                self.conn.rollback()
            raise
        try:
            self.conn.execute("CHECKPOINT")
        except duckdb.TransactionException as e:
            if "other write transactions" not in str(e):
                raise

    def _init_schema(self):
        """Create tables if they don't exist, then apply any pending migrations.

        Order matters: CREATE the v0.3.x base schema first (so an
        upgrading user's existing tables are referenced unchanged),
        then run apply_pending() to ALTER them forward. Brand-new
        databases hit the same code path — they get the v0.3.x base
        and then the migrations promote them to current.
        """
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS bags (
                id INTEGER PRIMARY KEY,
                path VARCHAR UNIQUE,
                format VARCHAR,
                sha256 VARCHAR,
                size_bytes BIGINT,
                duration_sec DOUBLE,
                start_time_ns BIGINT,
                end_time_ns BIGINT,
                message_count INTEGER,
                health_score INTEGER,
                mtime DOUBLE,
                indexed_at TIMESTAMP DEFAULT current_timestamp
            )
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS topics (
                id INTEGER PRIMARY KEY,
                bag_id INTEGER,
                name VARCHAR,
                message_type VARCHAR,
                message_count INTEGER,
                frequency_hz DOUBLE,
                health_score INTEGER,
                UNIQUE(bag_id, name)
            )
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS tags (
                id INTEGER PRIMARY KEY,
                bag_id INTEGER,
                key VARCHAR,
                value VARCHAR,
                UNIQUE(bag_id, key, value)
            )
        """)
        # Create sequences for auto-incrementing IDs
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS bag_id_seq START 1
        """)
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS topic_id_seq START 1
        """)
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS tag_id_seq START 1
        """)
        # Frame embeddings for semantic image search
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS frame_embeddings (
                id INTEGER PRIMARY KEY,
                bag_id INTEGER NOT NULL,
                topic VARCHAR NOT NULL,
                timestamp_ns BIGINT NOT NULL,
                frame_index INTEGER NOT NULL,
                embedding DOUBLE[512] NOT NULL,
                indexed_at TIMESTAMP DEFAULT current_timestamp,
                UNIQUE(bag_id, topic, timestamp_ns)
            )
        """)
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS frame_embedding_id_seq START 1
        """)

        # Frame offset cache — enables O(1) seek to any image frame.
        # Built during `resurrector scan` for image topics, and lazily on
        # first dashboard/search access for bags scanned on older versions.
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS frame_offsets (
                bag_id INTEGER NOT NULL,
                topic VARCHAR NOT NULL,
                frame_index INTEGER NOT NULL,
                timestamp_ns BIGINT NOT NULL,
                PRIMARY KEY (bag_id, topic, frame_index)
            )
        """)

        # Persistent annotations on timestamps in topic data.
        # Rendered in the dashboard Plotly explorer as pinned notes.
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS annotations (
                id INTEGER PRIMARY KEY,
                bag_id INTEGER NOT NULL,
                topic VARCHAR,
                timestamp_ns BIGINT NOT NULL,
                text VARCHAR NOT NULL,
                created_at TIMESTAMP DEFAULT current_timestamp,
                updated_at TIMESTAMP DEFAULT current_timestamp
            )
        """)
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS annotation_id_seq START 1
        """)

        # Apply any schema migrations (e.g. sha256 -> fingerprint rename
        # for users upgrading from v0.3.x).
        apply_pending(self.conn)

    def up_to_date(self, scanned: ScannedFile, frame_offsets: bool = False) -> bool:
        """Whether the index holds this bag as it is on disk, scored by this
        version of resurrector, so that reading it again would change nothing.
        With ``frame_offsets``, its cameras' frame times too. A
        ``sha256_full`` that ``scanned`` brings is kept."""
        from resurrector.ingest.frame_index import IMAGE_TOPIC_TYPES

        with self._lock:
            row = self.conn.execute(
                "SELECT b.id, b.health_score, s.scored_by, b.sha256_full FROM bags b JOIN bag_scores s ON s.bag_id = b.id "
                "WHERE b.path = ? AND b.fingerprint = ? AND b.size_bytes = ? AND b.mtime = ?",
                [str(scanned.path), scanned.fingerprint, scanned.size_bytes, scanned.mtime]).fetchone()
            if row is None or row[2] is None or row[2] != _scored_by(row[1], scanned.ctime_ns):
                return False
            if frame_offsets and self.conn.execute(
                    "SELECT 1 FROM topics t WHERE bag_id = ? AND message_count > 0 AND list_contains(?, message_type) "
                    "AND NOT EXISTS (SELECT 1 FROM frame_offsets o WHERE o.bag_id = t.bag_id AND o.topic = t.name)",
                    [row[0], sorted(IMAGE_TOPIC_TYPES)]).fetchone():
                return False
            if scanned.sha256_full is not None:
                if row[3] is not None and row[3] != scanned.sha256_full:
                    return False
                self.conn.execute("UPDATE bags SET sha256_full = ? WHERE id = ?", [scanned.sha256_full, row[0]])
            return True

    def to_read(self, files: list[ScannedFile], frame_offsets: bool = False) -> list[ScannedFile]:
        """The ones of ``files`` that aren't :meth:`up_to_date`, those at a
        path the index doesn't know first: a recording that made room for a
        new one of its name (``latest.mcap``) is then found under its new
        name before the new one is read, and takes its tags along."""
        new = [f for f in files if not self.up_to_date(f, frame_offsets)]
        known = set(self.bag_paths().values())
        return sorted(new, key=lambda f: str(f.path) in known)

    def upsert_bag(self, scanned: ScannedFile, metadata: BagMetadata) -> int:
        """Insert or update a bag in the index. Returns the bag ID.

        A bag that was moved or renamed keeps its ID, and with it its tags,
        notes and place in datasets. So does one that grew
        or was recorded again under the same name, unless the index knows
        what is there now under another name. Cached frames require matching
        contents or unchanged file times.
        """
        with _upsert_lock, self._lock:
            here = self.conn.execute(f"{_INDEXED_COPY} WHERE path = ?", [str(scanned.path)]).fetchone()
            moved = None if here and here[1] == scanned.fingerprint else self._moved_from(scanned)
            existing = moved or here
            bag_id = existing[0] if existing else next_id(self.conn, "bag_id_seq", "bags")
            if moved and here:
                # Two known bags traded names. This one's place is taken until
                # its own file is scanned; if that is gone, it shows as missing.
                aside = scanned.path.with_name(f"{scanned.path.stem} (replaced {here[0]}){scanned.path.suffix}")
                self.conn.execute("UPDATE bags SET path = ? WHERE id = ?", [str(aside), here[0]])
            # The bag and its topics together, or a scan stopped in between
            # leaves a bag that looks indexed and has no topics.
            self.conn.begin()
            try:
                if not here or moved:
                    self._datasets_follow(moved[2] if moved else None, scanned)
                if existing and _recording_changed(scanned, existing[1], *existing[3:]):
                    self._forget_copy(bag_id)
                self._write_bag(bag_id, scanned, metadata, is_new=not existing)
                self.conn.commit()
            except BaseException:
                # A commit that failed, on a full disk say, has already rolled
                # back, and saying so here would hide why.
                with contextlib.suppress(duckdb.TransactionException):
                    self.conn.rollback()
                raise
            return bag_id

    def _forget_copy(self, bag_id: int) -> None:
        """Discard results specific to a previous copy, even if the new copy can't be read or scored."""
        self.conn.execute("DELETE FROM frame_embeddings WHERE bag_id = ?", [bag_id])
        self.conn.execute("DELETE FROM frame_offsets WHERE bag_id = ?", [bag_id])
        self.conn.execute("UPDATE bags SET sha256_full = NULL, health_score = NULL WHERE id = ?", [bag_id])
        self.conn.execute("UPDATE topics SET health_score = NULL WHERE bag_id = ?", [bag_id])
        self.conn.execute("UPDATE bag_scores SET scored_by = NULL, damage = NULL WHERE bag_id = ?", [bag_id])

    def _moved_from(self, scanned: ScannedFile) -> tuple[int, str, str, int, float, int | None, str | None] | None:
        """Index entry of the bag this file was before it was
        moved or renamed: the same recording at a path where there's no file
        any more, or another recording. One of the same name first, when
        copies of it are gone too."""
        same = self.conn.execute(
            f"{_INDEXED_COPY} WHERE fingerprint = ? AND (size_bytes = ? OR id IN "
            "(SELECT bag_id FROM bag_scores WHERE scored_by LIKE '%:unreadable:%')) "  # its size is of what is there now
            "ORDER BY id", [scanned.fingerprint, scanned.size_bytes]).fetchall()
        gone = [row for row in same if not _is_at(row[2], scanned.fingerprint)]
        gone.sort(key=lambda row: Path(row[2]).name != scanned.path.name)
        return gone[0] if gone else None

    def _datasets_follow(self, old_path: str | None, scanned: ScannedFile) -> None:
        """Point the dataset versions that hold this recording at its new
        path: those with the path the index had for it, and those with its
        fingerprint whose own path leads to it no more."""
        if not self.conn.execute(
                "SELECT 1 FROM duckdb_tables() WHERE table_name = 'dataset_versions'").fetchone():
            return
        for version_id, text in self.conn.execute(
                "SELECT id, config_json FROM dataset_versions WHERE contains(config_json, ?) OR contains(config_json, ?)",
                [scanned.fingerprint, json.dumps(Path(old_path or scanned.path).name)[1:]]).fetchall():
            try:  # 0.9.0 stored anything
                config = json.loads(text)
                refs = [ref for ref in config["bag_refs"] if isinstance(ref["path"], str)]
            except (ValueError, KeyError, TypeError):
                continue
            changed = False
            for ref in refs:
                path = str(user_path(ref["path"]).resolve())
                # A folder's fingerprint in a version is "<size>-<fingerprint>".
                same = ref.get("fingerprint", scanned.fingerprint).rpartition("-")[2] == scanned.fingerprint
                if path != str(scanned.path) and same and (
                        path == old_path or "fingerprint" in ref and not _is_at(path, scanned.fingerprint)):
                    ref["path"], changed = str(scanned.path), True
            if changed:
                self.conn.execute("UPDATE dataset_versions SET config_json = ? WHERE id = ?",
                                  [json.dumps(config), version_id])

    def _write_bag(self, bag_id: int, scanned: ScannedFile, metadata: BagMetadata, is_new: bool) -> None:
        # What was found in another file under this ID, or in a bag 0.9 removed
        # (it knows no bag_scores), says nothing about this one. The damage
        # of a file that begins the same stays for drop_other_copy().
        self.conn.execute(
            "UPDATE bag_scores SET scored_by = NULL, damage = CASE WHEN EXISTS "
            "(SELECT 1 FROM bags WHERE id = $1 AND fingerprint = $2) THEN damage END WHERE bag_id = $1 AND NOT EXISTS "
            "(SELECT 1 FROM bags WHERE id = $1 AND fingerprint = $2 AND mtime = $3)",
            [bag_id, scanned.fingerprint, scanned.mtime])
        if is_new:
            self.conn.execute("""
                INSERT INTO bags (id, path, format, fingerprint, sha256_full,
                    size_bytes, duration_sec, start_time_ns, end_time_ns,
                    message_count, mtime)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, [
                bag_id, str(scanned.path), metadata.format,
                scanned.fingerprint, scanned.sha256_full,
                scanned.size_bytes, metadata.duration_sec, metadata.start_time_ns,
                metadata.end_time_ns, metadata.message_count, scanned.mtime,
            ])
        else:
            self.conn.execute("""
                UPDATE bags SET
                    health_score = CASE WHEN fingerprint = ? AND mtime = ? THEN health_score END,
                    sha256_full = coalesce(?, CASE WHEN fingerprint = ? THEN sha256_full END),
                    path = ?, format = ?, fingerprint = ?, size_bytes = ?,
                    duration_sec = ?, start_time_ns = ?, end_time_ns = ?,
                    message_count = ?, mtime = ?, indexed_at = current_timestamp
                WHERE id = ?
            """, [
                scanned.fingerprint, scanned.mtime, scanned.sha256_full, scanned.fingerprint,
                str(scanned.path), metadata.format, scanned.fingerprint, scanned.size_bytes,
                metadata.duration_sec, metadata.start_time_ns, metadata.end_time_ns,
                metadata.message_count, scanned.mtime, bag_id,
            ])
        # In place: DuckDB refuses a row deleted and inserted again in one transaction.
        held = dict(self.conn.execute("SELECT name, id FROM topics WHERE bag_id = ?", [bag_id]).fetchall())
        for topic in metadata.topics:
            values = [topic.message_type, topic.message_count, topic.frequency_hz]
            if (tid := held.pop(topic.name, None)) is not None:
                self.conn.execute("UPDATE topics SET message_type = ?, message_count = ?, frequency_hz = ? WHERE id = ?",
                                  [*values, tid])
                continue
            tid = next_id(self.conn, "topic_id_seq", "topics")
            self.conn.execute("""
                INSERT INTO topics (message_type, message_count, frequency_hz, id, bag_id, name)
                VALUES (?, ?, ?, ?, ?, ?)
            """, [*values, tid, bag_id, topic.name])
        for tid in held.values():
            self.conn.execute("DELETE FROM topics WHERE id = ?", [tid])

    def update_health_score(self, bag_id: int, score: int | None, damage: str | None = None,
                            ctime_ns: int | None = None):
        """Update the health score for a bag: None for one with a damaged
        part. ``damage`` then says which. ``ctime_ns`` is the file it is
        about (:attr:`ScannedFile.ctime_ns`).
        """
        with self._lock:
            self.conn.execute("UPDATE bags SET health_score = ? WHERE id = ?", [score, bag_id])
            self.conn.execute(
                "INSERT INTO bag_scores VALUES (?, ?, ?) "
                "ON CONFLICT (bag_id) DO UPDATE SET scored_by = excluded.scored_by, damage = excluded.damage",
                [bag_id, _scored_by(score, ctime_ns), damage])

    def set_unreadable(self, scanned: ScannedFile, why: str) -> None:
        """Replace the score of a bag in the index by the reason nothing in
        its file reads now. A bag the index doesn't know stays out of it.

        Its size and time are this file's, so :func:`has_changed` tells when
        that changes. Its fingerprint is still the last good one's: a scan finds that
        recording by its fingerprint if it was moved. No file is up to date
        with this ``scored_by``, so each scan says again what is wrong."""
        with self._lock:
            row = self.conn.execute("SELECT id FROM bags WHERE path = ?", [str(scanned.path)]).fetchone()
            if row is None:
                return
            self._forget_copy(row[0])
            self.conn.execute("UPDATE bags SET size_bytes = ?, mtime = ?, sha256_full = ? WHERE id = ?",
                              [scanned.size_bytes, scanned.mtime, scanned.sha256_full, row[0]])
            self.conn.execute(
                "INSERT INTO bag_scores VALUES (?, ?, ?) "
                "ON CONFLICT (bag_id) DO UPDATE SET scored_by = excluded.scored_by, damage = excluded.damage",
                [row[0], f"{code_version()}:unreadable:{scanned.ctime_ns or ''}", why])

    def drop_other_copy(self, bag_id: int, scanned: ScannedFile, damage: str | None) -> None:
        """Forget what holds for one copy of a recording only, once a copy
        with other ``damage`` takes its place: the list of frames that can be
        read, and the hash over all of the file. The two can have the same
        fingerprint, which covers their first megabyte."""
        with self._lock:
            [[known]] = self.conn.execute(
                "SELECT max(damage) FROM bag_scores WHERE bag_id = ?", [bag_id]).fetchall()
            if known != damage:
                self.conn.execute("DELETE FROM frame_offsets WHERE bag_id = ?", [bag_id])
                self.conn.execute("UPDATE bags SET sha256_full = ? WHERE id = ?", [scanned.sha256_full, bag_id])

    def update_topic_health(self, bag_id: int, topic_name: str, score: int | None):
        """Update the health score for a specific topic (None: it recorded no messages)."""
        with self._lock:
            self.conn.execute(
                "UPDATE topics SET health_score = ? WHERE bag_id = ? AND name = ?",
                [score, bag_id, topic_name],
            )

    def add_tag(self, bag_id: int, key: str, value: str = ""):
        """Add a tag to a bag."""
        with self._lock:
            tid = next_id(self.conn, "tag_id_seq", "tags")
            self.conn.execute("""
                INSERT INTO tags (id, bag_id, key, value)
                VALUES (?, ?, ?, ?)
                ON CONFLICT DO NOTHING
            """, [tid, bag_id, key, value])

    def remove_tag(self, bag_id: int, key: str, value: str | None = None):
        """Remove a tag from a bag."""
        with self._lock:
            if value is not None:
                self.conn.execute(
                    "DELETE FROM tags WHERE bag_id = ? AND key = ? AND value = ?",
                    [bag_id, key, value],
                )
            else:
                self.conn.execute(
                    "DELETE FROM tags WHERE bag_id = ? AND key = ?",
                    [bag_id, key],
                )

    def get_bag(self, bag_id: int) -> dict[str, Any] | None:
        """Get a bag by ID."""
        if not abs(bag_id) < 2**63:
            return None  # more than an ID column holds
        with self._lock:
            row = self.conn.execute(
                f"SELECT * FROM {self._bags} b WHERE id = ?", [bag_id]
            ).fetchone()
            if row is None:
                return None
            cols = [desc[0] for desc in self.conn.description]
            bag = dict(zip(cols, row))
            bag["topics"] = self._get_topics_locked(bag_id)
            bag["tags"] = self._get_tags_locked(bag_id)
            return bag

    def get_bag_by_path(self, path: str | Path) -> dict[str, Any] | None:
        """Get a bag by file path."""
        with self._lock:
            row = self.conn.execute(
                f"SELECT * FROM {self._bags} b WHERE path = ?", [str(user_path(path))]
            ).fetchone()
            if row is None:
                return None
            cols = [desc[0] for desc in self.conn.description]
            bag = dict(zip(cols, row))
            bag["topics"] = self._get_topics_locked(bag["id"])
            bag["tags"] = self._get_tags_locked(bag["id"])
            return bag

    def _get_topics_locked(self, bag_id: int) -> list[dict[str, Any]]:
        """Return topics for a bag. Caller must already hold the lock."""
        rows = self.conn.execute(
            "SELECT * FROM topics WHERE bag_id = ? ORDER BY name", [bag_id]
        ).fetchall()
        cols = [desc[0] for desc in self.conn.description]
        return [dict(zip(cols, row)) for row in rows]

    def _get_tags_locked(self, bag_id: int) -> list[dict[str, str]]:
        """Return tags for a bag. Caller must already hold the lock."""
        rows = self.conn.execute(
            "SELECT key, value FROM tags WHERE bag_id = ? ORDER BY key", [bag_id]
        ).fetchall()
        return [{"key": r[0], "value": r[1]} for r in rows]

    # Backwards-compat wrappers for any external callers of the old names.
    def _get_topics(self, bag_id: int) -> list[dict[str, Any]]:
        with self._lock:
            return self._get_topics_locked(bag_id)

    def _get_tags(self, bag_id: int) -> list[dict[str, str]]:
        with self._lock:
            return self._get_tags_locked(bag_id)

    def list_bags(
        self,
        after: str | None = None,
        before: str | None = None,
        has_topic: str | None = None,
        min_health: int | None = None,
        tag_filter: str | None = None,
        limit: int | None = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """Bags that pass every filter given, newest first.

        At most ``limit`` of them (None: all); :meth:`count_bags` with the
        same filters says how many there are.
        """
        where, params = self._list_filters(after, before, has_topic, min_health, tag_filter)
        return self._select_bags(where, params, limit, offset)

    def count_bags(
        self,
        after: str | None = None,
        before: str | None = None,
        has_topic: str | None = None,
        min_health: int | None = None,
        tag_filter: str | None = None,
    ) -> int:
        """How many bags pass every filter given (:meth:`list_bags` without its limit)."""
        where, params = self._list_filters(after, before, has_topic, min_health, tag_filter)
        with self._lock:
            return self.conn.execute(f"SELECT COUNT(*) FROM bags b WHERE {where}", params).fetchone()[0]

    @staticmethod
    def _list_filters(
        after: str | None, before: str | None, has_topic: str | None,
        min_health: int | None, tag_filter: str | None,
    ) -> tuple[str, list[Any]]:
        """The filters as a SQL condition on ``bags b`` and its parameters."""
        given = {"after": after, "before": before, "topic": has_topic, "tag": tag_filter,
                 "health": None if min_health is None else f">={ceil(number('min_health', min_health, finite=True))}"}
        return _all_of([_bag_filter(name, value) for name, value in given.items() if value is not None])

    def _select_bags(
        self, where: str, params: list[Any], limit: int | None, offset: int = 0,
    ) -> list[dict[str, Any]]:
        """Bags matching ``where`` (built here, never user text), newest
        first, each with its topics and tags."""
        limit = _NO_LIMIT if limit is None else whole_number("limit", limit, 0)
        offset = whole_number("offset", offset, 0)
        with self._lock:
            rows = self.conn.execute(f"""
                SELECT * FROM {self._bags} b
                WHERE {where}
                ORDER BY b.start_time_ns DESC, b.id
                LIMIT ? OFFSET ?
            """, [*params, limit, offset]).fetchall()

            cols = [desc[0] for desc in self.conn.description]
            results = []
            for row in rows:
                bag = dict(zip(cols, row))
                bag["topics"] = self._get_topics_locked(bag["id"])
                bag["tags"] = self._get_tags_locked(bag["id"])
                results.append(bag)
            return results

    def search(self, query: str | list[str], limit: int | None = 100) -> list[dict[str, Any]]:
        """Search bags using a simple query language. Newest first, at most
        ``limit`` of them (None: all).

        Supported syntax:
            - topic:/camera/rgb — has this topic
            - health:>80 — health score above 80 (also >=, <, <= and a plain number)
            - tag:task:pick_and_place — has this tag
            - after:2025-01-01 — recorded after date
            - before:2025-06-01 — recorded before date
            - Free text — matches against path

        A term with a space in it goes in quotes: ``tag:"note:night run"``.
        ``query`` can also be the list of terms, without quotes.
        """
        where, params = _all_of([
            _bag_filter(*named) if (named := named_filter(term)) else _in_path(term)
            for term in (search_terms(query) if isinstance(query, str) else query)])
        return self._select_bags(where, params, limit)

    def count(self) -> int:
        """Return total number of indexed bags."""
        with self._lock:
            return self.conn.execute("SELECT COUNT(*) FROM bags").fetchone()[0]

    def bag_paths(self) -> dict[int, str]:
        """Every indexed bag's path, by ID."""
        with self._lock:
            return dict(self.conn.execute("SELECT id, path FROM bags ORDER BY id").fetchall())

    def file_state(self, bag_id: int) -> str | None:
        """``"missing"`` if the bag's file is gone (:func:`is_missing`),
        ``"changed"`` if it isn't the one that was scanned (:func:`has_changed`), else None."""
        bag = self.get_bag(bag_id)
        return None if bag is None else "missing" if is_missing(bag["path"]) else "changed" if has_changed(bag) else None

    def missing_bags(self) -> list[dict[str, Any]]:
        """Indexed bags whose file is gone (:func:`is_missing`), with what
        :meth:`remove_bag` would delete along with each: ``id``, ``path`` and
        the number of ``tags``, ``notes`` and ``embeddings``. Changes nothing."""
        with self._lock:
            rows = self.conn.execute("""
                SELECT b.id, b.path,
                       (SELECT COUNT(*) FROM tags t WHERE t.bag_id = b.id) AS tags,
                       (SELECT COUNT(*) FROM annotations a WHERE a.bag_id = b.id) AS notes,
                       (SELECT COUNT(*) FROM frame_embeddings f WHERE f.bag_id = b.id) AS embeddings
                FROM bags b ORDER BY b.path
            """).fetchall()
            cols = [desc[0] for desc in self.conn.description]
        return [dict(zip(cols, row)) for row in rows if is_missing(row[1])]

    def validate_paths(self) -> list[dict[str, Any]]:
        """Check all indexed bags for stale paths (file moved/deleted).

        Returns list of bags with missing files. Marks them in the index
        with health_score = -1 to indicate unavailable.
        """
        stale: list[dict[str, Any]] = []
        with self._lock:
            rows = self.conn.execute("SELECT id, path FROM bags").fetchall()
            for bag_id, path_str in rows:
                if is_missing(path_str):
                    stale.append({"id": bag_id, "path": path_str})
                    self.conn.execute(
                        "UPDATE bags SET health_score = -1 WHERE id = ?", [bag_id]
                    )
        return stale

    def remove_stale(self) -> int:
        """Remove all bags whose files no longer exist on disk. Returns count removed."""
        stale = self.validate_paths()
        for entry in stale:
            self.remove_bag(entry["id"])
        return len(stale)

    def remove_bag(self, bag_id: int):
        """Remove a bag and everything stored about it: topics, tags, notes, frame data."""
        with self._lock:
            self.conn.execute("DELETE FROM annotations WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM frame_offsets WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM frame_embeddings WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM topics WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM tags WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM bag_scores WHERE bag_id = ?", [bag_id])
            self.conn.execute("DELETE FROM bags WHERE id = ?", [bag_id])

    # --- Frame embedding methods ---

    def upsert_frame_embeddings(
        self,
        bag_id: int,
        topic: str,
        timestamps_ns: list[int],
        frame_indices: list[int],
        embeddings: list[list[float]],
    ) -> int:
        """Add frame embeddings, keeping any already stored for the same
        times. Returns how many were given."""
        if not timestamps_ns:
            return 0
        with self._lock:
            cur = self.conn.cursor()
            try:
                _insert_embeddings(cur, bag_id, topic, np.asarray(timestamps_ns), np.asarray(frame_indices),
                                   np.asarray(embeddings, dtype=np.float64), "ON CONFLICT DO NOTHING")
            finally:
                cur.close()
        return len(timestamps_ns)

    def replace_frame_embeddings(
        self, bag_id: int, topic: str, batches: Iterable[tuple[np.ndarray, np.ndarray, np.ndarray]],
    ) -> int:
        """Store a topic's embeddings in place of the ones it has.

        One transaction, so the old ones go only if all the new ones get in.
        DuckDB holds about 13 KB per embedding until it ends: 230 MB for an
        hour of a moving camera at 5 Hz, within DuckDB's own memory limit.

        ``batches`` gives (timestamps_ns, frame_indices, embeddings) arrays,
        and may be read twice. Returns how many embeddings were stored.
        """
        delete = "DELETE FROM frame_embeddings WHERE bag_id = ? AND topic = ?"
        with self._lock:
            # A cursor: DuckDB 2 won't take an Arrow table while the
            # connection still has a half-read result.
            cur = self.conn.cursor()
            try:
                for in_one_step in (True, False):
                    try:
                        cur.execute("BEGIN")
                        cur.execute(delete, [bag_id, topic])
                        if not in_one_step:
                            cur.execute("COMMIT")
                            cur.execute("BEGIN")
                        count = 0
                        for timestamps_ns, frame_indices, embeddings in batches:
                            _insert_embeddings(cur, bag_id, topic, timestamps_ns, frame_indices, embeddings)
                            count += len(timestamps_ns)
                        cur.execute("COMMIT")
                        return count
                    except duckdb.ConstraintException:
                        # DuckDB before 1.2 refuses a key that the same
                        # transaction deleted.
                        cur.execute("ROLLBACK")
                        if not in_one_step:
                            raise
            finally:
                cur.close()  # rolls back what isn't committed
        raise AssertionError("unreachable")

    def has_frame_embeddings(self, bag_id: int, topic: str | None = None) -> bool:
        """Check if a bag already has frame embeddings indexed."""
        with self._lock:
            if topic:
                row = self.conn.execute(
                    "SELECT COUNT(*) FROM frame_embeddings WHERE bag_id = ? AND topic = ?",
                    [bag_id, topic],
                ).fetchone()
            else:
                row = self.conn.execute(
                    "SELECT COUNT(*) FROM frame_embeddings WHERE bag_id = ?",
                    [bag_id],
                ).fetchone()
            return row[0] > 0

    def count_frame_embeddings(self, bag_id: int | None = None, topic: str | None = None) -> int:
        """Count frame embeddings, optionally of one bag, or one topic of it."""
        with self._lock:
            return self.conn.execute(
                "SELECT COUNT(*) FROM frame_embeddings WHERE bag_id = coalesce(?, bag_id) AND topic = coalesce(?, topic)",
                [bag_id, topic],
            ).fetchone()[0]

    def frame_embedding_counts(self) -> dict[int, dict[str, int]]:
        """Embeddings per topic for every bag that has any: ``{bag_id: {topic: count}}``."""
        with self._lock:
            rows = self.conn.execute(
                "SELECT bag_id, topic, COUNT(*) FROM frame_embeddings GROUP BY bag_id, topic ORDER BY bag_id, topic"
            ).fetchall()
        counts: dict[int, dict[str, int]] = {}
        for bag_id, topic, n in rows:
            counts.setdefault(bag_id, {})[topic] = n
        return counts

    def search_embeddings(
        self,
        query_embedding: list[float],
        top_k: int = 20,
        bag_id: int | None = None,
        min_similarity: float = 0.15,
    ) -> list[dict[str, Any]]:
        """The frames closest to a query by cosine similarity, best first.

        Each row has ``total_matches``, how many frames reached
        ``min_similarity`` before the ``top_k`` cut.
        """
        with self._lock:
            return _rows(self.conn.execute(f"""
                WITH scored AS ({_SCORED})
                SELECT s.*, b.path AS bag_path, coalesce(b.start_time_ns, 0) AS bag_start_ns,
                       COUNT(*) OVER () AS total_matches
                FROM scored s JOIN bags b ON b.id = s.bag_id
                WHERE similarity >= ?
                ORDER BY similarity DESC, bag_id, topic, timestamp_ns
                LIMIT ?
            """, [query_embedding, bag_id, min_similarity, top_k]))

    def search_clips(
        self,
        query_embedding: list[float],
        max_gap_ns: int,
        top_k: int = 10,
        bag_id: int | None = None,
        min_similarity: float = 0.15,
        share_of_best: float = 0.9,
    ) -> list[dict[str, Any]]:
        """Runs of frames that match a query, best average similarity first.

        A frame matches when it reaches ``min_similarity`` and
        ``share_of_best`` of its topic's best similarity. Matching frames on a
        topic join one clip while they are at most ``max_gap_ns`` apart, or
        1.5 times the topic's usual spacing between indexed frames if that is
        longer. Each row has ``total_clips``, the count before the ``top_k`` cut.
        """
        with self._lock:
            return _rows(self.conn.execute(f"""
                WITH scored AS ({_SCORED}),
                spaced AS (
                    SELECT *, timestamp_ns - lag(timestamp_ns) OVER (
                        PARTITION BY bag_id, topic ORDER BY timestamp_ns) AS step
                    FROM scored
                ),
                topics AS (
                    SELECT bag_id, topic, max(similarity) AS best, coalesce(median(step), 0) AS spacing
                    FROM spaced GROUP BY bag_id, topic
                ),
                matching AS (
                    SELECT s.*, t.spacing, s.timestamp_ns - lag(s.timestamp_ns) OVER (
                        PARTITION BY s.bag_id, s.topic ORDER BY s.timestamp_ns) AS gap
                    FROM scored s JOIN topics t ON t.bag_id = s.bag_id AND t.topic = s.topic
                    WHERE s.similarity >= greatest(?, ? * t.best)
                ),
                numbered AS (
                    SELECT *, count(CASE WHEN gap > greatest(?, 1.5 * spacing) THEN 1 END) OVER (
                        PARTITION BY bag_id, topic ORDER BY timestamp_ns) AS clip
                    FROM matching
                ),
                clips AS (
                    SELECT bag_id, topic, min(timestamp_ns) AS start_ns, max(timestamp_ns) AS end_ns,
                           avg(similarity) AS avg_similarity, max(similarity) AS peak_similarity,
                           first(timestamp_ns ORDER BY similarity DESC, timestamp_ns) AS peak_ns,
                           first(frame_index ORDER BY similarity DESC, timestamp_ns) AS peak_frame_index,
                           count(*) AS frame_count
                    FROM numbered GROUP BY bag_id, topic, clip
                )
                SELECT c.*, b.path AS bag_path, coalesce(b.start_time_ns, 0) AS bag_start_ns,
                       count(*) OVER () AS total_clips
                FROM clips c JOIN bags b ON b.id = c.bag_id
                ORDER BY avg_similarity DESC, c.bag_id, c.topic, start_ns
                LIMIT ?
            """, [query_embedding, bag_id, min_similarity, share_of_best, max_gap_ns, top_k]))

    def delete_frame_embeddings(self, bag_id: int, topic: str | None = None):
        """Delete embeddings for a bag (used for re-indexing)."""
        with self._lock:
            if topic:
                self.conn.execute(
                    "DELETE FROM frame_embeddings WHERE bag_id = ? AND topic = ?",
                    [bag_id, topic],
                )
            else:
                self.conn.execute(
                    "DELETE FROM frame_embeddings WHERE bag_id = ?", [bag_id]
                )

    # ----- Frame offset cache (for fast image seek) -----

    def has_frame_offsets(self, bag_id: int, topic: str) -> bool:
        """True if frame offsets are already cached for this (bag, topic)."""
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM frame_offsets WHERE bag_id = ? AND topic = ?",
                [bag_id, topic],
            ).fetchone()
            return row[0] > 0

    def insert_frame_offsets(
        self, bag_id: int, topic: str, offsets: list[tuple[int, int]],
    ) -> None:
        """Bulk-insert (frame_index, timestamp_ns) pairs for a topic.

        Idempotent — existing rows are left untouched.
        """
        if not offsets:
            return
        with self._lock:
            # One statement: a row at a time took 8 s for 6,700 frames.
            self.conn.execute(
                "INSERT OR IGNORE INTO frame_offsets "
                "(bag_id, topic, frame_index, timestamp_ns) SELECT ?, ?, unnest(?), unnest(?)",
                [bag_id, topic, [idx for idx, _ in offsets], [ts for _, ts in offsets]],
            )

    def get_frame_timestamp(
        self, bag_id: int, topic: str, frame_index: int,
    ) -> int | None:
        """Return the timestamp_ns for a specific frame, or None if not cached."""
        with self._lock:
            row = self.conn.execute(
                "SELECT timestamp_ns FROM frame_offsets "
                "WHERE bag_id = ? AND topic = ? AND frame_index = ?",
                [bag_id, topic, frame_index],
            ).fetchone()
            return row[0] if row else None

    def count_frames(self, bag_id: int, topic: str) -> int:
        """Return how many frames are cached for this (bag, topic)."""
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM frame_offsets WHERE bag_id = ? AND topic = ?",
                [bag_id, topic],
            ).fetchone()
            return row[0] if row else 0

    def clear_frame_offsets(self, bag_id: int, topic: str | None = None) -> None:
        """Drop cached frame offsets for a bag (optionally scoped to one topic)."""
        with self._lock:
            if topic:
                self.conn.execute(
                    "DELETE FROM frame_offsets WHERE bag_id = ? AND topic = ?",
                    [bag_id, topic],
                )
            else:
                self.conn.execute(
                    "DELETE FROM frame_offsets WHERE bag_id = ?", [bag_id],
                )

    # ----- Annotations (persistent user notes on plot timestamps) -----

    def add_annotation(
        self, bag_id: int, timestamp_ns: int, text: str, topic: str | None = None,
    ) -> int:
        """Create an annotation. Returns the new annotation id."""
        with self._lock:
            aid = next_id(self.conn, "annotation_id_seq", "annotations")
            self.conn.execute(
                "INSERT INTO annotations (id, bag_id, topic, timestamp_ns, text) "
                "VALUES (?, ?, ?, ?, ?)",
                [aid, bag_id, topic, timestamp_ns, text],
            )
            return aid

    def list_annotations(
        self, bag_id: int, topic: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return annotations for a bag, optionally filtered by topic."""
        with self._lock:
            if topic is None:
                rows = self.conn.execute(
                    "SELECT id, bag_id, topic, timestamp_ns, text, "
                    "created_at, updated_at FROM annotations "
                    "WHERE bag_id = ? ORDER BY timestamp_ns",
                    [bag_id],
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT id, bag_id, topic, timestamp_ns, text, "
                    "created_at, updated_at FROM annotations "
                    "WHERE bag_id = ? AND (topic = ? OR topic IS NULL) "
                    "ORDER BY timestamp_ns",
                    [bag_id, topic],
                ).fetchall()
            return [
                {
                    "id": r[0], "bag_id": r[1], "topic": r[2],
                    "timestamp_ns": r[3], "text": r[4],
                    "created_at": str(r[5]) if r[5] else None,
                    "updated_at": str(r[6]) if r[6] else None,
                }
                for r in rows
            ]

    def update_annotation(self, annotation_id: int, text: str) -> bool:
        """Update an annotation's text. Returns True if it existed."""
        with self._lock:
            self.conn.execute(
                "UPDATE annotations SET text = ?, updated_at = current_timestamp "
                "WHERE id = ?",
                [text, annotation_id],
            )
            # duckdb returns a cursor; check affected rows via subsequent SELECT
            exists = self.conn.execute(
                "SELECT 1 FROM annotations WHERE id = ?", [annotation_id],
            ).fetchone()
            return exists is not None

    def delete_annotation(self, annotation_id: int) -> bool:
        """Delete an annotation. Returns True if it existed before deletion."""
        with self._lock:
            existed = self.conn.execute(
                "SELECT 1 FROM annotations WHERE id = ?", [annotation_id],
            ).fetchone()
            self.conn.execute(
                "DELETE FROM annotations WHERE id = ?", [annotation_id],
            )
            return existed is not None

    def close(self):
        """Close the database connection."""
        with self._lock, index_lock:
            self.conn.close()


_NO_LIMIT = 2**62  # a LIMIT that cuts nothing


def _is_at(path: str, fingerprint: str) -> bool:
    """Whether the recording with this fingerprint is the one at ``path``. One
    that can't be read counts as there."""
    from resurrector.ingest.scanner import fingerprint_of

    if is_missing(path):
        return False
    try:
        return fingerprint_of(Path(path)) == fingerprint
    except OSError:
        return True


def is_missing(path: str | Path) -> bool:
    """Whether the file at ``path`` is gone. One this user may not look at
    isn't: it may well be there."""
    try:
        Path(path).stat()
    except (FileNotFoundError, NotADirectoryError):
        return True
    except OSError:
        return False
    return False


def has_changed(bag: dict[str, Any]) -> bool:
    """Whether an indexed bag's file isn't the one that was scanned, so that
    its score and counts may no longer be true. A bag whose file is gone
    (:func:`is_missing`) or can't be opened hasn't.

    A bag without a score has also changed once its change time has, as a good
    copy with the same size and time shows. That time also moves when a file
    is renamed, tagged or synced, so one with a score stays as it is here:
    the next scan reads it again and says which it was."""
    path = Path(bag["path"])
    if bag.get("mtime") is None:
        return False
    try:
        return (recording_size(path) != bag["size_bytes"]
                or abs(recording_mtime_ns(path) / 1e9 - bag["mtime"]) > 0.001
                or bag.get("health_score") is None
                and bag.get("scored_ctime_ns") not in (None, recording_ctime_ns(path)))
    except (OSError, ValueError):  # ValueError: a recording folder without its files
        return False


_Index = TypeVar("_Index")


def open_to_read(cls: Callable[..., _Index], db_path: str | Path | None = None, wait_sec: float = 0.0) -> _Index:
    """A :class:`BagIndex` or DatasetManager to look things up in. Opened like
    any other, which upgrades an older index, or read-only where this user or
    a sandbox may not write to it (``codex exec`` runs shell commands so)."""
    try:
        return cls(db_path, wait_sec=wait_sec)
    except (duckdb.Error, OSError) as e:
        if not _REFUSED.search(str(e)):
            raise
        return cls(db_path, read_only=True, wait_sec=wait_sec)


class OnDemandIndex:
    """The methods of a :class:`BagIndex` that is open only while one runs.

    For a job that takes minutes and touches the index twice, such as running
    CLIP over a bag. DuckDB lets one process at a time have the file open for
    writing, so holding it all along would stop the dashboard and every other
    command. ``open_index`` opens the index, e.g.
    ``lambda: BagIndex(path, wait_sec=120)``.
    """

    def __init__(self, open_index: Callable[[], BagIndex]):
        self._open_index = open_index

    def __getattr__(self, name: str) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            index = self._open_index()
            try:
                with ctrl_c_stops():
                    return getattr(index, name)(*args, **kwargs)
            finally:
                index.close()
        return call


# Every indexed frame's similarity to a query (parameters: the query, a bag id
# or NULL). DuckDB 2.0 gives NaN for an all-zero embedding (1.x gave -1), and
# NaN compares greater than every number, so it would pass any threshold.
_SCORED = """
    SELECT * FROM (
        SELECT bag_id, topic, timestamp_ns, frame_index,
               list_cosine_similarity(embedding, ?::DOUBLE[512]) AS similarity
        FROM frame_embeddings WHERE bag_id = coalesce(?, bag_id)
    ) WHERE NOT isnan(similarity)
"""


def _rows(result: Any) -> list[dict[str, Any]]:
    cols = [d[0] for d in result.description]
    return [dict(zip(cols, row)) for row in result.fetchall()]


def _insert_embeddings(
    cur: Any, bag_id: int, topic: str, timestamps_ns: np.ndarray, frame_indices: np.ndarray,
    embeddings: np.ndarray, on_conflict: str = "",
) -> None:
    """One INSERT for a batch, read from Arrow: a thousand rows take 30 ms,
    against several seconds for a statement per row."""
    cur.register("new_embeddings", pa.table({
        "timestamp_ns": np.ascontiguousarray(timestamps_ns),
        "frame_index": np.ascontiguousarray(frame_indices),
        "embedding": pa.FixedSizeListArray.from_arrays(pa.array(np.ascontiguousarray(embeddings).ravel()), 512),
    }))
    next_id(cur, "frame_embedding_id_seq", "frame_embeddings")  # the ones after it are free too
    cur.execute(f"""
        INSERT INTO frame_embeddings (id, bag_id, topic, timestamp_ns, frame_index, embedding)
        SELECT nextval('frame_embedding_id_seq'), ?, ?, timestamp_ns, frame_index, embedding
        FROM new_embeddings {on_conflict}
    """, [bag_id, topic])
    cur.unregister("new_embeddings")


def _parse_date_to_ns(date_str: str) -> int:
    """Parse a date string to nanoseconds since epoch."""
    from datetime import datetime, timezone
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m"):
        try:
            dt = datetime.strptime(date_str, fmt).replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1e9)
        except ValueError:
            continue
    raise ValueError(f"Can't read the date {date_str!r}. Write it as 2025-01-31, 2025-01 "
                     f"or 2025-01-31T12:00:00 (UTC).")
