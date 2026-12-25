"""The rows of a sync, for a page that shows a few of them at a time.

Moving the cursor asks for the rows around another time, and they don't
change until the bag does. So the first request writes the synced table to a
temporary file, and the ones after it read the batch or two they need: a few
milliseconds, where another sync reads every message of every topic again.
"""

from __future__ import annotations

import tempfile
import threading
from collections.abc import Iterator
from typing import Any

import anyio
import numpy as np
import polars as pl
from fastapi import HTTPException
from starlette.requests import Request

from resurrector.core.bag_frame import BagFrame, TopicView, to_arrow
from resurrector.dashboard.cache import LruCache, file_version

ROWS_PER_BATCH = 10_000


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
    """The rows of ``df`` in a temporary file, which goes away with the object,
    or with the process, however that ends. ``about`` is what an answer says beside them. ``stored`` is False when the file
    couldn't be written (a full disk): then they stay in memory."""

    def __init__(self, df: pl.DataFrame, about: dict[str, Any]):
        self.total, self.about, self._schema = df.height, about, df.schema
        self._lock = threading.Lock()  # the requests share one file position
        self.stored = True
        try:
            self._write(df)
        except OSError:
            self.stored, self._df = False, df
        # Each batch's first time, to find the one with a given time in it.
        self._starts = (df["timestamp_ns"].gather_every(ROWS_PER_BATCH).to_numpy() if df.height
                        else np.empty(0, np.int64))

    def _write(self, df: pl.DataFrame) -> None:
        import pyarrow.ipc as ipc

        self._file = tempfile.TemporaryFile(prefix="resurrector-sync-")
        with ipc.new_file(self._file, to_arrow(df.clear()).schema) as writer:
            for part in df.iter_slices(ROWS_PER_BATCH):
                writer.write_table(to_arrow(part).combine_chunks())
        self._reader = ipc.open_file(self._file)

    def _batch(self, i: int) -> pl.DataFrame:
        if not self.stored:
            return self._df.slice(i * ROWS_PER_BATCH, ROWS_PER_BATCH)
        with self._lock:
            return pl.from_arrow(self._reader.get_batch(i))

    def rows(self, first: int, n: int) -> pl.DataFrame:
        """``n`` rows from row ``first`` on, or as many as there are."""
        last = min(first + n, self.total)
        if first >= last:
            return pl.DataFrame(schema=self._schema)
        batches = range(first // ROWS_PER_BATCH, (last - 1) // ROWS_PER_BATCH + 1)
        rows = pl.concat([self._batch(i) for i in batches])
        return rows.slice(first - batches[0] * ROWS_PER_BATCH, last - first)

    def row_at(self, ts: int) -> int:
        """The first row at or after a time."""
        i = int(np.searchsorted(self._starts, ts)) - 1
        return 0 if i < 0 else i * ROWS_PER_BATCH + int(self._batch(i)["timestamp_ns"].search_sorted(ts))


# The tables the open notebooks show. Each takes the disk space of its rows.
synced_tables = LruCache(4)


def table_key(path: str, topics: list[str], method: str, tolerance_ms: float | None,
              anchor: str | None = None) -> tuple | None:
    """The recording version and alignment. A copy can keep size and mtime,
    so skip reuse where a change time is unavailable."""
    version = file_version(path, require_change_time=True)
    return (path, version, tuple(topics), method, tolerance_ms, anchor) if version else None
