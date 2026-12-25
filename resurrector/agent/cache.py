"""On-disk cache of whole-bag passes for the agent tools.

A health report on a 50 GB bag is a full pass over the file. An agent
triaging one incident calls ``bag_summary``, ``health_check`` and
``explain_window`` several times; without a cache each call pays the
pass again. The cache lives on disk under ``$RESURRECTOR_HOME/cache/agent``
(not in the DuckDB index, which another process may hold read-write), so
``resurrector tool`` processes and the MCP server share it.

Key fields: resolved bag path, size, mtime and change time (of a rosbag2
folder's recording files, for a folder), Resurrector version, and the
fingerprint of the decoder definitions loaded in this process. Loading a
``.msg`` folder or editing a loaded ``.msg`` file changes the key, so a
cached "undecodable" summary is never served after the fix.

Writes are atomic (temp file plus rename). The cache keeps the 200 most
recently used entries; a corrupt entry is dropped and recomputed.
"""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger("resurrector.agent.cache")

MAX_ENTRIES = 200


def _version() -> str:
    from resurrector import __version__

    return __version__


def _remove(p: Path) -> None:
    """Delete a cache file; one that can't be deleted (a read-only disk) stays."""
    try:
        p.unlink(missing_ok=True)
    except OSError as e:
        logger.debug("agent cache: can't delete %s: %s", p, e)


class AgentCache:
    """JSON entries keyed by bag identity; see the module docstring."""

    def __init__(self, root: Path, max_entries: int = MAX_ENTRIES):
        self.root = Path(root)
        self.max_entries = max_entries
        self.hits = 0
        self.misses = 0

    def key(self, kind: str, bag_path: Path, extra: str = "") -> str:
        """Cache key for ``kind`` (e.g. ``"health"``) of the bag at ``bag_path``."""
        return self._identity(kind, bag_path, extra)[0]

    def _identity(self, kind: str, bag_path: Path, extra: str = "") -> tuple[str, bool]:
        from resurrector.ingest.custom_decoders import definitions_fingerprint
        from resurrector.ingest.scanner import recording_ctime_ns, recording_mtime_ns, recording_size

        p = Path(bag_path).resolve()
        written = recording_ctime_ns(p)
        raw = "\0".join([
            kind, str(p), str(recording_size(p)), str(recording_mtime_ns(p)), str(written),
            _version(), definitions_fingerprint(), extra,
        ])
        return hashlib.sha256(raw.encode()).hexdigest()[:32], written is not None

    def lookup(self, kind: str, bag_path: Path, *, peek: bool = False) -> tuple[str | None, dict[str, Any] | None]:
        """Bypass the cache without a change time. A replacement can preserve size and mtime."""
        key, reusable = self._identity(kind, bag_path)
        if not reusable:
            return None, None
        return key, self.peek(key) if peek else self.get(key)

    def _file(self, key: str) -> Path:
        return self.root / f"{key}.json"

    def get(self, key: str) -> dict[str, Any] | None:
        f = self._file(key)
        try:
            text = f.read_text()
        except FileNotFoundError:
            self.misses += 1
            return None
        except OSError as e:
            logger.warning("agent cache: can't read %s: %s", f, e)
            self.misses += 1
            return None
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            logger.warning("agent cache: dropping corrupt entry %s", f.name)
            _remove(f)
            self.misses += 1
            return None
        try:
            os.utime(f)  # mark as recently used
        except OSError:
            pass
        self.hits += 1
        return value

    def peek(self, key: str) -> dict[str, Any] | None:
        """Read an entry if present, without counting a hit or miss or marking it used."""
        try:
            return json.loads(self._file(key).read_text())
        except (OSError, json.JSONDecodeError):
            return None

    def put(self, key: str | None, value: dict[str, Any]) -> None:
        if key is None:
            return
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self.root, prefix=".tmp-", suffix=".json")
            with os.fdopen(fd, "w") as fh:
                json.dump(value, fh, separators=(",", ":"), default=str)
            os.replace(tmp, self._file(key))
        except OSError as e:
            # In a read-only sandbox (`codex exec`) that's the setup, on every call; the result is still right.
            expected = e.errno in (errno.EACCES, errno.EPERM, errno.EROFS)
            logger.log(logging.DEBUG if expected else logging.WARNING, "agent cache: can't write %s: %s", key, e)
            return
        self._evict()

    def _evict(self) -> None:
        try:
            entries = [p for p in self.root.glob("*.json") if not p.name.startswith(".")]
        except OSError:
            return
        if len(entries) <= self.max_entries:
            return

        def mtime(p: Path) -> float:
            try:
                return p.stat().st_mtime
            except OSError:
                return 0.0

        entries.sort(key=mtime)
        for p in entries[: len(entries) - self.max_entries]:
            _remove(p)
