"""What an export has to know of a Zarr store it replaces or removes.

A store is a folder of arrays that people open to add their own (labels, a
mask), which stay when the export is made again. What describes the store
as a whole can't: it lists the arrays that are gone.
"""

from __future__ import annotations

import json
import logging
import shutil
import warnings
from pathlib import Path
from typing import Any

logger = logging.getLogger("resurrector.core.zarr_stores")

# At the top of a store, about all of it. `.zattrs` isn't here: those are the
# attributes someone gave it.
ABOUT_THE_STORE = {"zarr.json", ".zgroup", ".zmetadata"}
_EMPTY_GROUP = {"attributes": {}, "zarr_format": 3, "node_type": "group"}


def store_of(name: str) -> str | None:
    """The store that the file ``name`` is in: ``a.zarr`` for ``a.zarr/x/0``."""
    store, inside, _ = name.partition(".zarr/")
    return f"{store}.zarr" if inside else None


def entry_of(name: str) -> str | None:
    """The array or group at the top of its store that ``name`` is a file of:
    ``a.zarr/x`` for ``a.zarr/x/0``. A file at the top stands for itself."""
    store = store_of(name)
    return store and f"{store}/{name[len(store) + 1:].split('/')[0]}"


def _json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def rows(store: Path) -> int | None:
    """How many rows the arrays of an exported store have."""
    shape = _json(store / "timestamp_ns" / "zarr.json").get("shape") or _json(store / "timestamp_ns" / ".zarray").get("shape")
    return shape[0] if isinstance(shape, list) and shape else None


def format_of(store: Path) -> int | None:
    """2 or 3. One can't be read inside the other."""
    return 3 if (store / "zarr.json").is_file() else 2 if (store / ".zgroup").is_file() else None


def is_consolidated(store: Path) -> bool:
    """Someone gave the store a copy of all its metadata in one place."""
    return (store / ".zmetadata").is_file() or bool(_json(store / "zarr.json").get("consolidated_metadata"))


def was_only_consolidated(group: Path) -> bool:
    """The ``zarr.json`` of an exported store has nothing more in it than
    that copy. (Zarr 2 has a file of its own for it.)"""
    return {k: v for k, v in _json(group).items() if k != "consolidated_metadata"} == _EMPTY_GROUP


def consolidate(store: Path) -> None:
    """Do again what someone did to the store that was here before."""
    try:
        import zarr

        with warnings.catch_warnings():  # Zarr 3: this isn't in the format's specification yet
            warnings.simplefilter("ignore")
            zarr.consolidate_metadata(str(store))
    except Exception as e:
        logger.warning("%s was consolidated and isn't any more (%s). Run zarr.consolidate_metadata(%r) if you need "
                       "that.", store, e, str(store))


def copy_empty(store: Path, to: Path) -> None:
    """``to`` as the store without its arrays, for those of someone's own to
    go into: opened, it is what it was."""
    to.mkdir(parents=True)
    if format_of(store) == 3:
        group = {k: v for k, v in _json(store / "zarr.json").items() if k != "consolidated_metadata"}
        (to / "zarr.json").write_text(json.dumps(group or _EMPTY_GROUP), encoding="utf-8")
    elif (store / ".zgroup").is_file():
        shutil.copy2(store / ".zgroup", to)
