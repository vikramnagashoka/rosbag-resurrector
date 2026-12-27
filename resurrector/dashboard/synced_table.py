"""The rows of a sync, for a page that shows a few of them at a time.

Moving the cursor asks for the rows around another time, and they don't
change until the bag does. So the first request writes the synced table to a
temporary file, and the ones after it read the batch or two they need: a few
milliseconds, where another sync reads every message of every topic again.
Memory: that of ``LOADED_WHOLE`` messages at most, however long the table.
"""

from __future__ import annotations

import tempfile
import threading
from collections.abc import Callable, Iterable, Iterator
from typing import Any

import anyio
import numpy as np
import polars as pl
from fastapi import HTTPException
from starlette.requests import Request

from resurrector.core import sync
from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD, BagFrame, TopicView, to_arrow
from resurrector.core.exceptions import SyncSchemaDriftError
from resurrector.core.streaming import concat_chunks
from resurrector.dashboard.cache import LruCache, file_version

ROWS_PER_BATCH = 10_000

# Topics with no more messages than this together are loaded whole, in up to half
# the time. A sync of more reads them chunk by chunk.
LOADED_WHOLE = 300_000

# What a table keeps in memory when its file can't be written (a full disk).
MAX_IN_MEMORY = 64 * 2**20


class WatchedBag(BagFrame):
    """A bag that stops being read, within a chunk of messages, once the page
    has given up on ``request``. For a route in a worker thread, which nothing
    else tells."""

    def __init__(self, path: str, request: Request):
        super().__init__(path)
        self._request = request

    def __getitem__(self, topic_name: str) -> TopicView:
        view = super().__getitem__(topic_name)
        read = view.iter_chunks

        def chunks(*args: Any) -> Iterator[pl.DataFrame]:
            for chunk in read(*args):
                if anyio.from_thread.run(self._request.is_disconnected):
                    raise HTTPException(499, "The page stopped waiting for this.")
                yield chunk

        view.iter_chunks = chunks
        return view


class SyncedTable:
    """The rows of ``chunks`` in a temporary file, which goes away with the object,
    or with the process, however that ends. Chunks may differ in columns and
    types: :meth:`rows` gives those that all of them have together, after
    ``completed`` (see :func:`~resurrector.core.sync.whole_table_chunks`).
    ``about`` is what an answer says beside the rows. ``stored`` is False when
    the file can't be written (a full disk): then the rows stay in memory, and
    more than ``MAX_IN_MEMORY`` of them is a 507."""

    def __init__(self, chunks: Iterable[pl.DataFrame],
                 completed: Callable[[pl.DataFrame], pl.DataFrame] = lambda df: df):
        self.total, self.about, self.stored = 0, {}, True
        self._completed = completed
        self._lock = threading.Lock()  # the requests share one file position
        self._file, self._size, self._in_memory = None, 0, 0
        # Each batch's rows, or its place and length in the file and its Arrow schema.
        self._batches: list[pl.DataFrame | tuple[int, int, Any]] = []
        first_rows, starts = [], []
        # One row for each run of chunks alike, with the least of every integer:
        # what concat_chunks looks at to choose the columns' types.
        kinds: list[pl.DataFrame] = []
        try:
            for chunk in chunks:
                least = pl.concat([chunk.clear(), chunk.select(pl.col(pl.Int64).min())], how="diagonal")
                if kinds and kinds[-1].schema == least.schema:
                    least = pl.concat([kinds.pop(), least]).with_columns(pl.col(pl.Int64).min()).head(1)
                kinds.append(least)
                for part in chunk.iter_slices(ROWS_PER_BATCH):
                    first_rows.append(self.total)
                    starts.append(part["timestamp_ns"][0])
                    self._keep(part)
                    self.total += part.height
        except BaseException:  # the page left, or no room: whoever has the error has this object too
            if self._file is not None:
                self._file.close()
            raise
        self._columns = concat_chunks(kinds or [pl.DataFrame(schema={"timestamp_ns": pl.Int64})]).clear()
        # Each batch's first row, and its time, to find the batch with a row or a time in it.
        self._first_rows, self._starts = np.array(first_rows, np.int64), np.array(starts, np.int64)

    def _keep(self, rows: pl.DataFrame) -> None:
        if self.stored:
            try:
                return self._write(rows)
            except OSError as e:
                # Not the error itself: it keeps this object, and so the file, until a garbage collection.
                self.stored, self._why = False, str(e)
        self._in_memory += rows.estimated_size()
        if self._in_memory > MAX_IN_MEMORY:
            raise HTTPException(507, (
                f"This synced table is too large to keep in memory, and its temporary file can't be written: "
                f"{self._why}. Free some disk space, or start the dashboard with TMPDIR set to a folder on another disk."))
        self._batches.append(rows)

    def _write(self, rows: pl.DataFrame) -> None:
        # Unbuffered: a buffer that can't be written out fails every later read.
        self._file = self._file or tempfile.TemporaryFile(prefix="resurrector-sync-", buffering=0)
        batch = to_arrow(rows).combine_chunks().to_batches()[0]
        data, start = memoryview(batch.serialize()), self._size
        while data:
            written = self._file.write(data)
            data, self._size = data[written:], self._size + written
        last = self._batches[-1][2] if self._batches else None
        self._batches.append((start, self._size - start, last if batch.schema == last else batch.schema))

    def _batch(self, i: int) -> pl.DataFrame:
        batch = self._batches[i]
        if isinstance(batch, pl.DataFrame):
            return batch
        import pyarrow as pa

        start, size, schema = batch
        with self._lock:
            self._file.seek(start)
            data = self._file.read(size)
        return pl.from_arrow(pa.ipc.read_record_batch(pa.py_buffer(data), schema))

    def rows(self, first: int, n: int) -> pl.DataFrame:
        """``n`` rows from row ``first`` on, or as many as there are."""
        last = min(first + n, self.total)
        if first >= last:
            return self._completed(self._columns)
        i, j = (int(np.searchsorted(self._first_rows, row, side="right")) - 1 for row in (first, last - 1))
        rows = concat_chunks([self._columns, *(self._batch(k) for k in range(i, j + 1))]).cast(dict(self._columns.schema))
        return self._completed(rows.slice(first - int(self._first_rows[i]), last - first))

    def row_at(self, ts: int) -> int:
        """The first row at or after a time."""
        i = int(np.searchsorted(self._starts, ts)) - 1
        return 0 if i < 0 else int(self._first_rows[i]) + int(self._batch(i)["timestamp_ns"].search_sorted(ts))


def sync_to_file(views: dict[str, TopicView], **options: Any) -> SyncedTable:
    """The table of :func:`~resurrector.core.sync.synchronize`, which it takes the options of."""
    def table(engine: str) -> SyncedTable:
        return SyncedTable(*sync.whole_table_chunks(views, engine=engine, **options))

    if sum(view.message_count for view in views.values()) > LOADED_WHOLE:
        try:
            return table("streaming")
        except SyncSchemaDriftError:  # a column's type changed late: that takes all of the topic to see
            if any(view.message_count > LARGE_TOPIC_THRESHOLD for view in views.values()):
                raise
    return table("eager")


# The tables the open notebooks show. Each takes the disk space of its rows.
synced_tables = LruCache(4)


def table_key(path: str, topics: list[str], method: str, tolerance_ms: float | None,
              anchor: str | None = None) -> tuple | None:
    """The recording version and alignment. A copy can keep size and mtime,
    so skip reuse where a change time is unavailable."""
    version = file_version(path, require_change_time=True)
    return (path, version, tuple(topics), method, tolerance_ms, anchor) if version else None
