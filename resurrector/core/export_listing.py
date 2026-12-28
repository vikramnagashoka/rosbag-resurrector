"""The list of what an export wrote, beside its files.

It names each file with its size, its time and a hash of what is in it, and
says which topics of which recordings they hold. The next export into the
folder tells by it which files are there to replace
(:mod:`~resurrector.core.output_folder`), and ``publish`` what a dataset
holds.

Anyone can edit the list, or send you one. One that no export writes reads
as none, and a name in it that leads out of the folder isn't followed.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from resurrector.core.paths import user_path
from resurrector.core.zarr_stores import store_of

LISTING = ".resurrector-export.json"
# In a split export's folder, about all of its files. Exports with the same
# splits share it.
SPLIT_MANIFEST = "split_manifest.json"
HIDDEN = ".resurrector-partial-"  # what an export is writing, in a folder of its own
# `resurrector publish` writes the dataset card beside an export. It describes
# that export, so a new one takes it away, and doesn't stop for it.
_CARD = "README.md"
# What a file browser puts in a folder by itself.
NOT_FILES = {".DS_Store", "Thumbs.db", "desktop.ini"}

_KINDS = {"files": dict, "tables": dict, "fields_left_out": dict, "settings": dict, "beside": list, "bags": list,
          "topics": list, "fingerprints": list, "windows": list, "splits": list, "skipped_topics": list, "format": str,
          "prefixes": dict, "sync": dict}


def read_json(path: Path) -> Any:
    """None if it can't be read."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):  # nested too deep
        return None


def read_listing(output: str | Path) -> dict[str, Any]:
    """What the last export into ``output`` recorded: ``files`` (path ->
    ``[size, mtime_ns, sha256]``), what it passed as ``about``, ``replaced``
    if it took the place of an earlier one, and ``beside``, the same of the
    earlier exports whose files are still there. ``{}`` if none did, or if
    someone made it into something no export writes."""
    data = read_json(user_path(output) / LISTING)
    return data if is_listing(data) else {}


def is_listing(data: Any) -> bool:
    if not isinstance(data, dict) or "files" not in data:
        return False
    if any(not isinstance(data[key], kind) for key, kind in _KINDS.items() if key in data):
        return False
    texts = [*(t for key in ("bags", "topics", "splits") for t in data.get(key, [])), *data.get("tables", {}).values()]
    return (all(isinstance(s, list) and [type(n) for n in s] == [int, int, str] for s in data["files"].values())
            and all(isinstance(t, str) for t in texts) and all(map(is_listing, data.get("beside", []))))


def files_beside(listing: dict[str, Any]) -> list[str]:
    """The files of earlier exports, and their Zarr stores, that the one with
    this listing left where they are."""
    return sorted(stores_whole(f for part in listing.get("beside", []) for f in part["files"]))


def exports_in(output: str | Path) -> list[dict[str, Any]]:
    """The listing of each export the folder holds, the last one first, with
    the files that are still there and the tables and topics in them."""
    output = user_path(output)
    listing, inside = read_listing(output), Inside(output)
    if not listing:
        return []
    parts = [{k: v for k, v in listing.items() if k not in ("beside", "replaced")}, *listing.get("beside", [])]
    return [only(part, {f: stamp for f, stamp in part["files"].items() if inside(f) and os.path.lexists(output / f)})
            for part in parts]


def only(part: dict[str, Any], files: dict[str, list]) -> dict[str, Any]:
    """An export's listing without what isn't in ``files``."""
    if not part.get("tables"):
        return {**part, "files": files, **({} if files else {"topics": []})}
    there = {"/".join(f.split("/")[:n]) for f in files for n in range(1, f.count("/") + 2)}
    tables = {name: topic for name, topic in part["tables"].items() if name in there}
    topics = [t for t in part.get("topics", []) if t in tables.values()]
    return {**part, "files": files, "tables": tables, "topics": topics}


def write_listing(output: Path, listing: dict[str, Any]) -> None:
    tmp = output / f"{HIDDEN}{uuid.uuid4().hex[:12]}.json"
    try:
        tmp.write_text(json.dumps(listing), encoding="utf-8")
        os.replace(tmp, output / LISTING)
    finally:
        tmp.unlink(missing_ok=True)


class Inside:
    """Whether a listed name is in the output folder. The listing is a file
    anyone can edit; it must not lead elsewhere, through a link either."""

    def __init__(self, output: Path):
        self.output, self.real, self.known = output, output.resolve(), {}

    def __call__(self, name: str) -> bool:
        p = Path(name)
        if p.is_absolute() or ".." in p.parts:
            return False
        if p.parent not in self.known:
            try:
                self.known[p.parent] = (self.output / p.parent).resolve().is_relative_to(self.real)
            except (OSError, ValueError):
                self.known[p.parent] = False
        return self.known[p.parent]


def stamp_of(path: Path) -> list:
    """What a listing says of a file: its size, its time, and a hash of what
    is in it."""
    st = os.lstat(path)
    sha = hashlib.sha256()
    with open(path, "rb", buffering=0) as f:
        while block := f.read(1 << 20):
            sha.update(block)
    return [st.st_size, st.st_mtime_ns, sha.hexdigest()]


def same_file(path: Path, stamp: list, *, verify: bool = True) -> list | None:
    """Return the current stamp for unchanged content.

    A copy or sync can preserve the time of an edited file. Only preflight
    and the recovery journal's explicit time-only comparisons may rely on
    that shortcut. Check the digest before replacing or removing a file.
    """
    try:
        st = os.lstat(path)
        if not stat.S_ISREG(st.st_mode) or st.st_size != stamp[0]:
            return None
        if not verify and st.st_mtime_ns == stamp[1]:
            return stamp
        return now if (now := stamp_of(path))[2] == stamp[2] else None
    except (OSError, ValueError):  # a name no file can have
        return None


def is_card(name: str) -> bool:
    return name.rpartition("/")[2] == _CARD  # one split can have a card of its own


def files_in(root: Path) -> list[str]:
    """Every file under ``root``, relative, except in our own hidden folders."""
    found = []
    for folder, dirs, files in os.walk(root):
        dirs[:] = sorted(d for d in dirs if not d.startswith(HIDDEN))
        found += [(Path(folder) / f).relative_to(root).as_posix() for f in sorted(files)]
    return found


def stores_whole(names: Iterable[str]) -> list[str]:
    """``names`` with each Zarr store named once instead of all its files."""
    return list(dict.fromkeys(store_of(name) or name for name in names))


def some(names: list[str], n: int = 5) -> str:
    """The first ``n`` names, and how many more there are."""
    more = len(names) - n
    return ", ".join(names[:n]) + (f" and {more} more" if more > 0 else "")
