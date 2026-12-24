"""Put an export in its folder whole, and never where it would mix with another.

Every exporter writes into a hidden folder inside the output folder. When
all of it is written, the files move to their names in one go; when the
export fails, is stopped with Ctrl-C or runs out of disk, the hidden folder
is removed and the output folder is as it was. The files it replaces step
aside first and come back if a move fails, and a signal to stop waits until
the moves are done. So a file under its final name is always complete.

``.resurrector-export.json`` in the output folder lists the files an export
wrote, with their sizes and times, and the recordings they are from. Exports
of the same part of the same recordings add up: the same one again replaces
its files, and one of other topics or in another format goes beside them.
An export stops before writing anything, with
:class:`~resurrector.core.exceptions.EarlierExportError`, when

- the folder holds an export of another recording,
- a file it would write is there already and isn't in the list, or changed
  since (someone put it there, or edited it), or holds another topic,
- it would replace only some files of an export made with other settings, or
  in other splits, because old and new files side by side read as one
  dataset (an old ``val`` split inside the new ``train``).

``overwrite`` replaces what is in the way and removes what can't stay. A
file under any other name that isn't in the list, or that changed since, is
never touched. Nor is an array someone added to an export's Zarr store: it
moves to the new one.

A single file the caller names (a trimmed MCAP, a video) has no list beside
it, so one that is there already always needs ``overwrite``
(:func:`output_file`).
"""

from __future__ import annotations

import contextlib
import errno
import glob
import json
import logging
import os
import shutil
import time
import uuid
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any, NamedTuple

from resurrector.core.exceptions import EarlierExportError
from resurrector.core.paths import user_path
from resurrector.core.stopping import HeldSignals

logger = logging.getLogger("resurrector.core.output_folder")

LISTING = ".resurrector-export.json"
_PARTIAL = ".resurrector-partial-"
# A kill -9 leaves its hidden folder behind. A running export writes to
# its own all the time, so one untouched for a day is dead.
_STALE_SECONDS = 24 * 3600
# What a file browser puts in a folder by itself.
_NOT_FILES = {".DS_Store", "Thumbs.db", "desktop.ini"}
# `resurrector publish` writes the dataset card beside an export. It describes
# that export, so a new one takes it away, and doesn't stop for it.
_CARD = "README.md"


@contextlib.contextmanager
def output_folder(
    output: str | Path,
    writes: Iterable[str],
    *,
    overwrite: bool = False,
    about: dict[str, Any] | None = None,
    earlier: Iterable[str] = (),
    alone: bool = False,
) -> Iterator[Path]:
    """Yield an empty folder to write an export into, then move what it
    holds to ``output``.

    Args:
        output: The export's folder. Created if missing.
        writes: Paths under ``output`` this export may write: a file, a
            folder (everything in it), or a name ending in ``*``. An earlier
            export's files outside these would be left over.
        overwrite: Replace what is in the way and remove the earlier
            export's left-over files, instead of raising
            :class:`EarlierExportError`.
        about: Stored in the listing beside the files: format, topics, bags
            and which part of them (``export.export_about``). With
            ``settings``, each file stands for itself, so exports that don't
            contradict each other can share the folder; ``tables`` then has
            to be there from the start.
        earlier: Files another record says an earlier export of the same
            recordings wrote (from before 0.10.0, which kept no listing).
        alone: The export only works in a folder of its own (LeRobot):
            raise ``FileExistsError`` if ``output`` holds anything else.

    An :class:`~resurrector.core.export.ExportError` (some columns couldn't
    be written; the file is otherwise complete) still puts the files in
    place, and its ``output`` then names the final one. Not where they would
    take the place of an earlier export, which may be whole.

    A ``KeyboardInterrupt`` that came once the files were in place has their
    folder as its ``finished``.
    """
    from resurrector.core.export import ExportError, first_missing_dir, remove_empty_dirs

    output = user_path(output)
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(output))
    writes, about = list(writes), about if about is not None else {}
    # Once now, before the work, and once before the files go in: another
    # export may have finished there in between.
    _check(output, writes, about, earlier, overwrite, alone)

    def place() -> None:
        nonlocal placed
        new = _files(stage)
        plan = _check(output, writes, about, earlier, overwrite, alone, new)
        kept = sorted(plan.changed - plan.stay - set(new))
        if alone and kept:
            raise FileExistsError(
                f"{output} holds a dataset with files that changed since it was exported ({some(kept)}), and "
                f"this export would leave them in the new one. Choose another output folder."
            )
        with HeldSignals():
            _place(stage, aside, output, new, plan, kept, about)
            placed = bool(new)

    placed = False
    created = first_missing_dir(output)
    output.mkdir(parents=True, exist_ok=True)
    _sweep(output.glob(f"{_PARTIAL}*"))
    stage = output / f"{_PARTIAL}{uuid.uuid4().hex[:12]}"
    aside = stage.with_name(f"{stage.name}-old")
    try:
        stage.mkdir()
        try:
            yield stage
        except ExportError as e:
            plan = _check(output, writes, about, earlier, overwrite, alone)
            if (plan.ours | plan.changed) - plan.stay or _there(output, _files(stage)):
                e.withhold(output)
            else:
                place()
                e.move(stage, output)
            raise
        place()
    except KeyboardInterrupt as e:
        if placed:
            e.finished = output
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        if placed or not _files(aside):  # after a failure it holds what couldn't be put back
            shutil.rmtree(aside, ignore_errors=True)
        remove_empty_dirs(output, created)


@contextlib.contextmanager
def output_file(output: Path, overwrite: bool, *, suffix: bool = False) -> Iterator[Path]:
    """Yield a hidden path beside ``output`` to write the file at (or the
    folder, for a Zarr store), then give it its name: whole or not at all.
    Raises :class:`EarlierExportError` if ``output`` is there and
    ``overwrite`` isn't given: nothing says what wrote it. With ``suffix``
    the hidden name has the file's own ending, for a writer that goes by it;
    without, no folder scan takes it for a bag."""
    from resurrector.core.export import first_missing_dir, remove_empty_dirs

    refuse_to_replace_file(output, overwrite)
    created = first_missing_dir(output.parent)
    output.parent.mkdir(parents=True, exist_ok=True)
    _sweep(output.parent.glob(f".{glob.escape(output.name)}.*.partial*"))
    # A name of its own: two exports to one file would write into each other's.
    hidden = f".{output.name}.{uuid.uuid4().hex[:12]}.partial"
    partial = output.with_name(f"{hidden}{output.suffix if suffix else ''}")
    aside = output.with_name(f"{hidden}-old")
    placed = False
    try:
        yield partial
        refuse_to_replace_file(output, overwrite)  # another export may have finished there in between
        with HeldSignals():
            if partial.is_dir() and output.is_dir():  # a store takes a store's place in two moves
                os.rename(output, aside)
                try:
                    os.rename(partial, output)
                except BaseException:
                    os.rename(aside, output)
                    raise
            else:
                os.replace(partial, output)
            placed = True
    except KeyboardInterrupt as e:
        if placed:
            e.finished = output
        raise
    except OSError as e:
        if e.filename is not None and str(e.filename) == str(partial):  # say the name that was asked for
            e.filename, e.filename2 = str(output), None
        raise
    finally:
        for done_with in (partial, *([aside] if placed else [])):
            if done_with.is_dir() and not done_with.is_symlink():
                shutil.rmtree(done_with, ignore_errors=True)
            else:
                done_with.unlink(missing_ok=True)
        remove_empty_dirs(output.parent, created)


def read_listing(output: str | Path) -> dict[str, Any]:
    """What the last export into ``output`` recorded: ``files`` (path ->
    ``[size, mtime_ns]``), what it passed as ``about``, ``replaced`` if it
    took the place of an earlier one, and ``beside``, the same of the earlier
    exports whose files are still there. ``{}`` if none did, or if someone
    made it into something no export writes."""
    try:
        data = json.loads((user_path(output) / LISTING).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if _is_listing(data) else {}


_KINDS = {"files": dict, "moving": dict, "tables": dict, "fields_left_out": dict, "settings": dict, "beside": list,
          "bags": list, "topics": list, "fingerprints": list, "windows": list, "splits": list, "skipped_topics": list}


def _is_listing(data: Any) -> bool:
    if not isinstance(data, dict) or "files" not in data:
        return False
    if any(not isinstance(data[key], kind) for key, kind in _KINDS.items() if key in data):
        return False
    stamps = [*data["files"].values(), *data.get("moving", {}).values()]
    texts = [*data.get("bags", []), *data.get("topics", []), *data.get("tables", {}).values()]
    return (all(isinstance(s, list) and len(s) == 2 and all(isinstance(n, int) for n in s) for s in stamps)
            and all(isinstance(t, str) for t in texts) and all(map(_is_listing, data.get("beside", []))))


def files_beside(listing: dict[str, Any]) -> list[str]:
    """The files of earlier exports that the one with this listing left
    where they are."""
    return sorted(f for part in listing.get("beside", []) for f in part["files"])


def note_written(path: Path) -> None:
    """Add a file written later beside an export's (the dataset card) to its
    listing, so the next export replaces it instead of stopping for it. The
    listing is in the file's folder, or one up for one split of an export."""
    for folder in (path.parent, path.parent.parent):
        listing = read_listing(folder)
        name = path.relative_to(folder).as_posix()
        if any(f == name or f.startswith(name[:-len(path.name)]) for f in listing.get("files", {})):
            listing["files"][name] = _stamp(path)
            _write_listing(folder, listing)
            return


class _Plan(NamedTuple):
    """What an export finds in its folder."""
    ours: set[str]  # an earlier export's files, as it wrote them
    changed: set[str]  # and those that changed since
    stay: set[str]  # the ones of both that this export goes beside
    beside: list[dict[str, Any]]  # their listings


def _check(
    output: Path, writes: list[str], about: dict, earlier: Iterable[str], overwrite: bool, alone: bool,
    new: Iterable[str] = (),
) -> _Plan:
    """Raise if this export may not go into ``output`` (see the module's
    docstring). ``new``: the files it wrote, once it has."""
    for name in {w.split("/")[0] for w in writes if "*" not in w.split("/")[0]}:
        _stays_inside(output, output / name)
    listing = read_listing(output)
    ours, changed = _earlier_files(output, listing, earlier)
    beside = [kept for part in _parts(listing) if (kept := _beside(part, writes, about))]
    stay = {f for part in beside for f in part["files"]} & (ours | changed)
    plan = _Plan(ours, changed, stay, beside)
    if not overwrite and (ours or changed):
        if other := _other_recording(listing, about):
            raise EarlierExportError(output, f"{output} holds {other}, so nothing was written.",
                                     sorted(ours | changed), other_recording=True)
    if alone:
        others = [f for f in _files(output) if f not in ours | changed and not Path(f).name.startswith(".")]
        if others:
            raise FileExistsError(
                f"{output} already exists and is not empty (it holds {some(others)}). "
                f"A LeRobot dataset needs a folder of its own: choose another output folder."
            )
    if overwrite:
        return plan
    # What someone added to an earlier export's Zarr store moves to the new
    # one, unless that has an array of the same name.
    known = {_array(f) for f in ours | changed} - {None}
    stores, taken = {a.rpartition("/")[0] for a in known}, known | {_array(f) for f in new}
    added = lambda array: array and array not in taken and array.rpartition("/")[0] in stores
    there = [f for f in _there(output, writes) if f not in ours and not added(_array(f))]
    if there:
        edited, them = set(there) & changed, "it" if len(there) == 1 else "them"
        if not listing:
            why = f". No record says an export wrote {them} (0.9.0 and earlier left none)"
        elif edited == set(there):
            why = f", which changed since an earlier export wrote {them}"
        else:
            why = ", which no earlier export wrote" + (", or which changed since" if edited else "")
        raise EarlierExportError(output, f"{output} already holds {some(there)}{why}, so nothing was written.", there)
    if renamed := _of_other_topics(listing, writes, about):
        name, theirs, mine = renamed[0]
        raise EarlierExportError(output, f"{output} already holds {theirs} in {name}, where this export would write "
                                         f"{mine}, so nothing was written.", [n for n, *_ in renamed])
    if left := [f for f in sorted((ours | changed) - stay) if not _covered(f, writes) and f != _CARD]:
        same = about.get("settings") is not None and all("settings" in p and "splits" not in p for p in _parts(listing))
        what = "an export of this recording with other settings" if same else "an earlier export with files this one doesn't write"
        raise EarlierExportError(
            output, f"{output} holds {what} ({some(left)}), and old and new data would be mixed, "
                    f"so nothing was written.", left, remove=True)
    return plan


def _parts(listing: dict[str, Any]) -> list[dict[str, Any]]:
    """The listing of each export the folder holds, newest first."""
    return [{k: v for k, v in listing.items() if k not in ("beside", "moving", "replaced")},
            *listing.get("beside", [])] if listing else []


def _beside(part: dict[str, Any], writes: list[str], about: dict[str, Any]) -> dict[str, Any] | None:
    """What of an earlier export can stay beside this one, as a listing; None
    for nothing. It is of the same recordings, each of its files stands for
    itself, and this export doesn't replace some of them with other settings."""
    if "settings" not in part or "settings" not in about or "splits" in part or _other_recording(part, about):
        return None
    files = {f: stamp for f, stamp in part["files"].items() if not _covered(f, writes) and f != _CARD}
    replaces = any(_covered(f, writes) for f in part["files"])
    if not files or replaces and part["settings"] != about["settings"]:
        return None
    return {**part, "files": files}


def _of_other_topics(
    listing: dict[str, Any], writes: list[str], about: dict[str, Any],
) -> list[tuple[str, str, str]]:
    """``(file, the topics it holds, those this export would write there)``
    where none is the same: ``/a/b`` and ``/a_b`` alone are both ``a_b``,
    and a synced table or an RLDS dataset has the same names whatever its
    topics are. Nothing for an export that didn't say what is in its files."""
    mine, all_mine, found = about.get("tables"), set(about.get("topics", [])), []
    for part in _parts(listing) if mine is not None else []:
        theirs = part.get("tables")
        if mine and theirs:
            found += [(name, topic, mine[name]) for name, topic in theirs.items() if mine.get(name, topic) != topic]
        elif theirs == mine and part.get("topics") and not all_mine & set(part["topics"]):
            found += [(f, some(part["topics"]), some(about["topics"])) for f in part["files"] if _covered(f, writes)]
    return found


def _other_recording(listing: dict[str, Any], about: dict[str, Any]) -> str | None:
    """What a folder's earlier export is of, unless that's the same part of
    the same recordings this one is of. One that didn't say isn't known to be."""
    made = [(d.get("dataset"), d.get("version")) for d in (listing, about)]
    if made[0] != made[1] and all(None not in m for m in made):  # v1 and V1 are one folder on macOS and Windows
        return f"version {made[0][1]} of dataset {made[0][0]}"
    if not about.get("fingerprints"):
        return None
    names = ", ".join(listing.get("bags", [])[:3])
    if listing.get("fingerprints") == about["fingerprints"]:
        return None if listing.get("windows") == about.get("windows") else f"an export of another part of {names}"
    if not names:
        return "an earlier export that doesn't say which recording it is of"
    if listing.get("bags") == about.get("bags"):
        return f"an export of another {names}, or of this one before it changed"
    return f"an export of {names}"


def _there(output: Path, writes: Sequence[str]) -> list[str]:
    """The files under ``output`` at the paths ``writes`` names. Looks only
    there: the folder may be a home folder."""
    found = []
    for w in writes:
        at = output / w
        if w.endswith("*"):
            entries = sorted(at.parent.glob("*")) if at.parent.is_dir() else []
            at_these = [p for p in entries if p.name.startswith(at.name[:-1])]
        else:
            at_these = [at] if os.path.lexists(at) else []
        for p in at_these:
            files = [p / f for f in _files(p)] if p.is_dir() and not p.is_symlink() else [p]
            found += [f.relative_to(output).as_posix() for f in files if f.name not in _NOT_FILES]
    return found


def refuse_to_replace_file(output: Path, overwrite: bool) -> None:
    """Raise :class:`EarlierExportError` if the file ``output`` is there and
    ``overwrite`` isn't given: nothing says what wrote it."""
    if not overwrite and os.path.lexists(output):
        raise EarlierExportError(output, f"{output} is there already, so nothing was written.", [output.name],
                                 choose="another name")


def _earlier_files(output: Path, listing: dict[str, Any], earlier: Iterable[str]) -> tuple[set[str], set[str]]:
    """The earlier exports' files that are still there: as they wrote them,
    and changed since."""
    stamps: dict[str, list] = {}
    for files in [*(part["files"] for part in _parts(listing)), listing.get("moving", {})]:
        for name, stamp in files.items():
            stamps.setdefault(name, []).append(stamp)
    inside = _Inside(output)
    ours, changed = set(), set()
    for name, known in stamps.items():
        now = _stamp(output / name) if inside(name) else None
        if now is not None:
            (ours if now in known else changed).add(name)
    ours |= {f for f in earlier if f not in changed and inside(f) and (output / f).is_file()}
    return ours, changed


class _Inside:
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


def _stays_inside(output: Path, folder: Path) -> None:
    """Raise if ``folder``, in ``output``, is a link that leads out of it, or
    on another disk: files can't be moved there in one go."""
    if not folder.is_dir():
        return
    where = ("a link to another place" if not folder.resolve().is_relative_to(output.resolve())
             else "on another disk" if folder.stat().st_dev != output.stat().st_dev else None)
    if where:
        raise OSError(errno.EXDEV, f"the folder {folder.relative_to(output)} in it is {where}", str(output))


def _stamp(path: Path) -> list[int] | None:
    try:
        st = os.lstat(path)
    except (OSError, ValueError):  # a name no file can have
        return None
    return [st.st_size, st.st_mtime_ns]


def _array(name: str) -> str | None:
    """The array of a Zarr store that ``name`` is a file of: ``a.zarr/x``
    for ``a.zarr/x/0``. A file at the top of the store stands for itself."""
    store, zarr, rest = name.partition(".zarr/")
    return f"{store}.zarr/{rest.split('/')[0]}" if zarr else None


def _covered(name: str, writes: list[str]) -> bool:
    return any(
        name.startswith(w[:-1]) if w.endswith("*") else name == w or name.startswith(w + "/")
        for w in writes
    )


def _files(root: Path) -> list[str]:
    """Every file under ``root``, relative, except in our own hidden folders."""
    found = []
    for folder, dirs, files in os.walk(root):
        dirs[:] = sorted(d for d in dirs if not d.startswith(_PARTIAL))
        found += [(Path(folder) / f).relative_to(root).as_posix() for f in sorted(files)]
    return found


def _place(
    stage: Path, aside: Path, output: Path, new: list[str], plan: _Plan, kept: list[str], about: dict[str, Any],
) -> None:
    """Move ``new`` from ``stage`` to ``output``, and what it replaces to
    ``aside``. Both or neither: a move that fails takes back the others."""
    if not new:
        return
    # A Zarr store is one thing made of many files: replace it whole, or an
    # older store's extra chunks would show up in the new one.
    stores = {name.split(".zarr/")[0] + ".zarr" for name in new if ".zarr/" in name}
    units = [*sorted(stores), *(n for n in new if not _covered(n, list(stores)))]
    gone = sorted(plan.ours - plan.stay - set(new))
    removed = [f for f in gone if not _covered(f, list(stores))]
    listing = {**about, "files": {name: _stamp(stage / name) for name in new}}
    if plan.beside:
        listing["beside"] = plan.beside
    if (plan.ours - plan.stay) - {_CARD}:
        listing["replaced"] = True
    # Until the moves are done the listing on disk names both sets, so after
    # a `kill -9` or a power cut the next export still knows both for ours.
    moving = {**listing, "moving": {f: _stamp(output / f) for f in plan.ours - plan.stay}}
    strangers = _strangers(output, new) if not plan.ours and not kept else []
    _check_kinds(output, units, stores)

    # All that can run out of disk comes before the first move.
    aside.mkdir()
    drafts = [aside / "moving.json", aside / "listing.json"]
    for draft, content in zip(drafts, (moving, listing)):
        draft.write_text(json.dumps(content), encoding="utf-8")
    done: list[tuple[Path, Path]] = []

    def move(at: Path, to: Path) -> None:
        to.parent.mkdir(parents=True, exist_ok=True)
        os.rename(at, to)
        done.append((at, to))

    def step_aside(name: str) -> None:
        if os.path.lexists(output / name):
            move(output / name, aside / "files" / name)

    yours: list[str] = []
    old_listing = True
    try:
        step_aside(LISTING)
        old_listing = False
        os.rename(drafts[0], output / LISTING)
        for name in [*removed, *units]:
            step_aside(name)
        for name in units:
            move(stage / name, output / name)
        for store in sorted(stores):
            for name in _yours_in(aside / "files" / store, output / store, store, plan):
                move(aside / "files" / store / name, output / store / name)
                yours.append(f"{store}/{name}")
        os.replace(drafts[1], output / LISTING)
    except BaseException:
        if not old_listing:
            (output / LISTING).unlink(missing_ok=True)
        for at, to in reversed(done):
            try:
                os.rename(to, at)
            except OSError as e:
                logger.error("Couldn't put %s back (%s). It is in %s.", at, e.strerror, to)
        for name in units:
            remove_empty_parents(output / name, output)
        for draft in drafts:
            draft.unlink(missing_ok=True)
        raise
    for name in removed:
        remove_empty_parents(output / name, output)

    if removed:
        logger.warning("Removed from %s, left from the export this one replaces: %s.", output, some(removed))
    if kept:
        logger.warning(
            "%s still holds %s. An earlier export wrote %s, but %s changed since, so %s left alone.",
            output, some(kept), *(("it", "it", "it was") if len(kept) == 1 else ("them", "they", "they were")),
        )
    if yours:
        logger.warning("Kept in the new %s: %s, which no export wrote.",
                       "store" if len(stores) == 1 else "stores", some([f"{output.name}/{y}" for y in yours]))
    if strangers:
        logger.warning("%s also holds data this export didn't write: %s.", output, some(strangers))


def _yours_in(old: Path, new: Path, store: str, plan: _Plan) -> list[str]:
    """What someone added to an earlier export's Zarr store or changed in it:
    the arrays and files at the top of the ``old`` one that hold something no
    export wrote, unless the ``new`` one has its own of that name. Nothing of
    a store that no export is known to have made: all of it is in the way."""
    if not old.is_dir() or not any(f.startswith(f"{store}/") for f in plan.ours | plan.changed):
        return []
    return sorted(
        p.name for p in old.iterdir()
        if p.name not in _NOT_FILES and not os.path.lexists(new / p.name)
        and any(f"{store}/{f}" not in plan.ours
                for f in ([f"{p.name}/{f}" for f in _files(p)] if p.is_dir() and not p.is_symlink() else [p.name]))
    )


def _check_kinds(output: Path, units: list[str], stores: set[str]) -> None:
    """Raise if a folder is where a file goes, or a file or a way out of the
    output folder where a folder does."""
    for name in units:
        path = output / name
        for folder in [*(output / p for p in Path(name).parents if p.name), *([path] if name in stores else [])]:
            if os.path.lexists(folder) and not folder.is_dir():
                raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(folder))
            _stays_inside(output, folder)
        if name not in stores and path.is_dir() and not path.is_symlink():
            raise IsADirectoryError(errno.EISDIR, os.strerror(errno.EISDIR), str(path))


def _write_listing(output: Path, listing: dict[str, Any]) -> None:
    tmp = output / f"{_PARTIAL}{uuid.uuid4().hex[:12]}.json"
    try:
        tmp.write_text(json.dumps(listing), encoding="utf-8")
        os.replace(tmp, output / LISTING)
    finally:
        tmp.unlink(missing_ok=True)


def _strangers(output: Path, new: list[str]) -> list[str]:
    """Data files beside the new ones, and in an older split's folders:
    what an export from before 0.10.0, which kept no listing, left there."""
    from resurrector.core.export import EXPORT_SUFFIXES

    folders = [output]
    try:
        folders += [output / s for s in json.loads((output / "split_manifest.json").read_text())["splits"]]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    mine = {n.split(".zarr/")[0] + ".zarr" if ".zarr/" in n else n for n in new}
    found = []
    for folder in folders:
        try:
            names = [p.relative_to(output).as_posix() for p in folder.iterdir() if p.suffix in EXPORT_SUFFIXES]
        except (OSError, ValueError):
            continue
        found += [n for n in names if n not in mine]
    return sorted(found)


def remove_empty_parents(path: Path, top: Path) -> None:
    """Remove the folders between ``path`` and ``top`` that are now empty."""
    d = path.parent
    while d != top and top in d.parents:
        try:
            d.rmdir()
        except OSError:
            return
        d = d.parent


def _sweep(hidden: Iterable[Path]) -> None:
    """Remove what a `kill -9` left behind."""
    for p in hidden:
        try:
            newest = max([p.stat().st_mtime, *(f.stat().st_mtime for f in p.rglob("*"))])
        except OSError:
            continue
        if time.time() - newest > _STALE_SECONDS:
            shutil.rmtree(p, ignore_errors=True) if p.is_dir() else p.unlink(missing_ok=True)


def some(names: list[str], n: int = 5) -> str:
    """The first ``n`` names, and how many more there are."""
    more = len(names) - n
    return ", ".join(names[:n]) + (f" and {more} more" if more > 0 else "")
