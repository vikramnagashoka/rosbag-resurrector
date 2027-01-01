"""Put an export in its folder whole, and never where it would mix with another.

Every exporter writes into a hidden folder inside the output folder. When
all of it is written, the files move to their names in one go; when the
export fails, is stopped with Ctrl-C or runs out of disk, the hidden folder
is removed and the output folder is as it was. So a file under its final
name is always complete.

The files an export replaces step aside first, and come back if anything
stops the moves (:mod:`~resurrector.core.hidden_folder`). One export at a
time looks at the folder and moves its files in
(:mod:`~resurrector.core.folder_lock`), so of several at once each finds
what the ones before it left, as if they had run in turn.

A listing in the output folder (:mod:`~resurrector.core.export_listing`)
names the files an export wrote and the recordings they are from. Exports of
the same part of the same recordings add up: the same one again replaces its
files, and one of other topics or in another format goes beside them, in the
same splits if there are any. An RLDS or LeRobot dataset is a whole folder,
so it needs one of its own. An export stops before writing anything, with
:class:`~resurrector.core.exceptions.EarlierExportError`, when

- the folder holds an export of another recording,
- a file it would write is there already and isn't in the list, or changed
  since (someone put it there, or edited it), or holds a topic that the new
  one doesn't,
- it would replace only some files of an export made with other settings, or
  in other splits, because old and new files side by side read as one
  dataset (an old ``val`` split inside the new ``train``).

``overwrite`` replaces what is in the way and removes what can't stay. A
file under any other name that isn't in the list, or that changed since, is
never touched. Nor is an array someone added to an export's Zarr store: it
moves to the new one. When that has other rows than the array was made for,
only with ``overwrite``.

A single file the caller names (a trimmed MCAP, a video) has no list beside
it, so one that is there already always needs ``overwrite``
(:func:`output_file`).
"""

from __future__ import annotations

import contextlib
import errno
import functools
import json
import logging
import os
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from resurrector.core import zarr_stores
from resurrector.core.exceptions import EarlierExportError
from resurrector.core.export_listing import (
    HIDDEN,
    LISTING,
    NOT_FILES,
    SPLIT_MANIFEST,
    Inside,
    exports_in,
    files_beside,  # noqa: F401  (for those who import it from here)
    files_in,
    is_card,
    only,
    read_listing,
    same_file,
    some,
    stamp_of,
    stores_whole,
    write_listing,
)
from resurrector.core.hidden_folder import Hidden, hidden_folder, remove_empty_parents, settled
from resurrector.core.paths import user_path
from resurrector.core.zarr_stores import entry_of, store_of

logger = logging.getLogger("resurrector.core.output_folder")

_WHOLE_FOLDER = {"rlds": "an RLDS dataset", "lerobot": "a LeRobot dataset"}
_summary: ContextVar[tuple[Path, Path] | None] = ContextVar("export_summary_path", default=None)


@contextlib.contextmanager
def separate_summary(path: Path | None, source: Path) -> Iterator[None]:
    """Reserve the CLI's report name while the exporter plans its files.

    This is where the actual names are known, after preset resolution,
    split selection and skipping undecodable topics.
    """
    token = _summary.set((path, source) if path is not None else None)
    try:
        yield
    finally:
        _summary.reset(token)


def _check_summary(output: Path, writes: list[str], parts: list[dict]) -> None:
    summary = _summary.get()
    if summary is None:
        return
    path, source = summary
    # Keep a summary out of the export's files and any earlier ones beside
    # them. Resolve links and account for case-insensitive filesystems.
    root = Path(output.resolve().as_posix().casefold())
    dest = Path(path.resolve().as_posix().casefold())
    reserved = [LISTING, *writes, *(f for part in parts for f in part["files"])]
    # A second hard link can have an unrelated name outside this folder.
    shared = path.is_file() and path.stat().st_nlink > 1
    conflicts = dest.is_relative_to(root) and (
        dest == root or _covered(dest.relative_to(root).as_posix(), [n.casefold() for n in reserved])
    )
    if shared or conflicts or dest == Path(source.resolve().as_posix().casefold()):
        raise ValueError(f"--json {path} conflicts with the export. Choose another report name or use --json -.")


@contextlib.contextmanager
def output_folder(
    output: str | Path,
    writes: Iterable[str],
    *,
    overwrite: bool = False,
    about: dict[str, Any] | None = None,
    earlier: Iterable[str] = (),
    alone: bool = False,
    join: Callable[[Path, Path, set[str]], None] | None = None,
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
        join: Called as ``join(output, folder, files)`` before the moves when
            files of earlier exports stay beside this one's, to bring a file
            in ``folder`` that is about all of them up to date.

    An :class:`~resurrector.core.export.ExportError` (some columns couldn't
    be written; the file is otherwise complete) still puts the files in
    place, and its ``output`` then names the final one. Not where they would
    take the place of an earlier export, which may be whole.

    A ``KeyboardInterrupt`` that came once the files were in place has their
    folder as its ``finished``.

    The block is one export: what is warned of once for all its splits and
    bags (``topic_names.say_once``) is warned of again by the next.
    """
    from resurrector.core.export import ExportError
    from resurrector.core.topic_names import say_once

    output = user_path(output)
    if output.exists() and not output.is_dir():
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(output))
    writes, about, earlier = list(writes), about if about is not None else {}, list(earlier)
    # Once now, before the work, and once before the files go in: another
    # export may have finished there in between.
    with settled(output):
        _check(output, writes, about, earlier, overwrite, alone)

    def place(replacing: bool = True) -> bool:
        with hidden.signals.passing():
            files = {name: stamp_of(hidden.new / name) for name in files_in(hidden.new)}
        with settled(output, hidden.signals.check):
            hidden.check()
            plan = _check(output, writes, about, earlier, overwrite, alone, hidden.new, files)
            if not replacing and ((plan.ours | plan.changed) - plan.stay or _there(output, list(files))):
                return False
            if join and plan.stay:
                join(output, hidden.new, plan.stay)
                files = {name: stamp_of(hidden.new / name) for name in files}
            if files:
                _place(hidden, output, files, plan, about)
        return True

    with hidden_folder(output, output) as hidden:
        try:
            with say_once(), hidden.signals.passing():
                yield hidden.new
        except ExportError as e:
            if place(replacing=False):
                e.move(hidden.new, output)
            else:
                e.withhold(output)
            raise
        place()


@contextlib.contextmanager
def output_file(output: Path, overwrite: bool, *, suffix: bool = False) -> Iterator[Path]:
    """Yield a hidden path beside ``output`` to write the file at (or the
    folder, for a Zarr store), then give it its name: whole or not at all.
    Raises :class:`EarlierExportError` if ``output`` is there and
    ``overwrite`` isn't given: nothing says what wrote it. With ``suffix``
    the hidden name has the file's own ending, for a writer that goes by it;
    without, no folder scan takes it for a bag."""
    folder = output.parent
    with settled(folder):
        refuse_to_replace_file(output, overwrite)
    with hidden_folder(folder, output) as hidden:
        partial = hidden.new / (output.name if suffix else f"{output.name}.partial")
        try:
            with hidden.signals.passing():
                yield partial
            with settled(folder, hidden.signals.check):
                hidden.check()
                refuse_to_replace_file(output, overwrite)  # another export may have finished there in between
                if partial.is_dir() and output.is_dir():  # a store takes a store's place in two moves
                    wrote = {f"{partial.name}/{f}": stamp_of(partial / f)
                             for f in files_in(partial)}
                    hidden.move([(output.name, hidden.old_name(output.name)), (hidden.new_name(partial.name), output.name)],
                                wrote)
                else:
                    os.replace(partial, output)
                hidden.placed = True
        except OSError as e:
            if e.filename is not None and str(e.filename) == str(partial):  # say the name that was asked for
                e.filename = str(output)
                del e.filename2  # one that is None shows up in the message
            raise


def note_written(path: Path) -> None:
    """Add a file written later beside an export's (the dataset card) to its
    listing, so the next export replaces it instead of stopping for it. The
    listing is in the file's folder, or one up for one split of an export."""
    path = path.parent.resolve() / path.name  # `publish .` in a split's folder
    for folder in (path.parent, path.parent.parent):
        with settled(folder):
            listing = read_listing(folder)
            name = path.relative_to(folder).as_posix()
            if any(f == name or f.startswith(name[:-len(path.name)]) for f in listing.get("files", {})):
                listing["files"][name] = stamp_of(path)
                write_listing(folder, listing)
                return


@dataclass
class _Plan:
    """What an export finds in its folder."""
    ours: set[str]  # the earlier exports' files, as they wrote them
    changed: set[str]  # and those that changed since
    beside: list[dict[str, Any]]  # the listings of what of them this export goes beside
    kept: list[str] = field(default_factory=list)  # changed ones it has no new version of
    # In each Zarr store that it replaces or removes, what someone added or changed.
    yours: dict[str, list[str]] = field(default_factory=dict)
    # Stores without a record (0.9.0 left none): there, what the new one doesn't have.
    unknown: set[str] = field(default_factory=set)
    other_rows: dict[str, str] = field(default_factory=dict)  # and why that may not fit the new rows
    other_settings: list[str] = field(default_factory=list)  # that an export this one replaces was made with

    @functools.cached_property
    def stay(self) -> set[str]:
        return {f for part in self.beside for f in part["files"]}


def _check(
    output: Path, writes: list[str], about: dict, earlier: Iterable[str], overwrite: bool, alone: bool,
    stage: Path | None = None, new: Iterable[str] = (),
) -> _Plan:
    """Raise if this export may not go into ``output`` (see the module's
    docstring). ``new`` are the files it wrote in ``stage``, once it has."""
    for name in {w.split("/")[0] for w in writes if "*" not in w.split("/")[0]}:
        _stays_inside(output, output / name)
    parts = [_respelled(part, output, writes) for part in exports_in(output)]
    _check_summary(output, writes, parts)
    beside = [kept for part in parts if (kept := _beside(part, writes, about))]
    # The second check runs under the folder lock just before the moves.
    # Verify everything that could move, without reading unrelated tables.
    stay = {f for part in beside for f in part["files"]}
    ours, changed = _earlier_files(output, parts, earlier, stay, verify=stage is not None)
    plan = _Plan(ours, changed, beside)
    plan.other_settings = _other_settings([p for p in parts if not _beside(p, writes, about)], about)
    listed, there = ours | changed, _there(output, writes)
    made_by = {store: part for part in [about, *parts] for f in part.get("files", listed) if (store := store_of(f))}
    plan.unknown = {store_of(f) for f in there} - {store_of(f) for f in listed} - {None}
    for store in sorted(({store_of(f) for f in [*(ours - plan.stay), *listed.intersection(there)]} | plan.unknown) - {None}):
        plan.yours[store] = yours = _yours_in(output, store, ours, stage)
        if _covered(store, writes) and any((output / store / name).is_dir() for name in yours):
            if why := _other_rows(made_by.get(store), about, output / store, stage and stage / store):
                plan.other_rows[store] = why
    plan.kept = sorted(f for f in changed - plan.stay - set(new) if store_of(f) not in plan.yours)
    if alone:
        others = [f for f in files_in(output) if f not in listed and not Path(f).name.startswith(".")]
        if others:
            raise FileExistsError(
                f"{output} already exists and is not empty (it holds {some(others)}). "
                f"A LeRobot dataset needs a folder of its own: choose another output folder."
            )
        if new and plan.kept:
            raise FileExistsError(
                f"{output} holds a dataset with files that changed since it was exported ({some(plan.kept)}), and "
                f"this export would leave them in the new one. Choose another output folder."
            )
    if overwrite:
        return plan

    if listed and (other := _other_recording(parts[0] if parts else {}, about)):
        raise EarlierExportError(output, f"{output} holds {other}, so nothing was written.", sorted(listed),
                                 other_recording=True)
    # What someone added to a store moves to the new one, unless that has an array of the same name.
    known = {entry_of(f) for f in [*listed, *new]}
    added = {entry_of(f) for f in there if store_of(f) in plan.yours and store_of(f) not in plan.unknown} - known
    if in_the_way := [f for f in there if f not in plan.ours and entry_of(f) not in added]:
        edited, them = set(in_the_way) & plan.changed, "it" if len(in_the_way) == 1 else "them"
        if edited == set(in_the_way):
            why = f", which changed since an earlier export wrote {them}"
        else:
            why = (f". No record says an export wrote {them} (0.9.0 and earlier left none)"
                   + (", or they changed since" if edited else ""))
        raise EarlierExportError(output, f"{output} already holds {some(in_the_way)}{why}, so nothing was written.",
                                 in_the_way)
    if lost := _topics_lost(parts, writes, about):
        name, theirs, mine = lost[0]
        raise EarlierExportError(output, f"{output} already holds {theirs} in {name}, where this export would write "
                                         f"{mine}, so nothing was written.", [n for n, *_ in lost])
    if left := [f for f in sorted(listed - plan.stay) if not _covered(f, writes) and not is_card(f)]:
        alone_in = next((f"{_WHOLE_FOLDER[p['format']]} needs a folder of its own" for p in [about, *parts]
                         if p.get("format") in _WHOLE_FOLDER), None)
        settings = [p.get("settings") for p in [about, *parts]]
        what = ("an earlier export" if alone_in
                else "an earlier export with files this one doesn't write" if None in settings
                else "an export of this recording split differently" if any(
                    s.get("split") != settings[0].get("split") for s in settings)
                else "an export of this recording with other settings")
        raise EarlierExportError(output, f"{output} holds {what} ({some(stores_whole(left))}), and "
                                         f"{alone_in or 'old and new data would be mixed'}, so nothing was written.",
                                 left, remove=True)
    if plan.other_rows:
        [store, why], *_ = plan.other_rows.items()
        arrays = [f"{s}/{name}" for s in plan.other_rows for name in plan.yours[s]]
        raise EarlierExportError(
            output, f"{output} holds {some(arrays)}, which no export wrote, and the rows of {store} would be other "
                    f"ones ({why}), so nothing was written.", arrays, stays=True)
    return plan


def _respelled(part: dict[str, Any], output: Path, writes: list[str]) -> dict[str, Any]:
    """An export's listing with its names spelled as this export does, on a
    disk where ``Imu.csv`` and ``imu.csv`` are one file (macOS, Windows)."""
    if not (output / LISTING.upper()).exists():
        return part
    mine = {w.casefold(): w for w in writes}

    def spelled(name: str) -> str:
        above = [*(p.as_posix() for p in Path(name).parents if p.name), name]
        found = next((p for p in above if p.casefold() in mine), None)
        return mine[found.casefold()] + name[len(found):] if found else name

    return {**part, **{key: {spelled(name): v for name, v in part[key].items()}
                       for key in ("files", "tables") if key in part}}


def _beside(part: dict[str, Any], writes: list[str], about: dict[str, Any]) -> dict[str, Any] | None:
    """What of an earlier export can stay beside this one, as a listing; None
    for nothing. It is of the same recordings in the same splits, each of its
    files stands for itself, and this export doesn't replace some of them
    with other settings."""
    theirs, mine = part.get("settings"), about.get("settings")
    if theirs is None or mine is None or theirs.get("split") != mine.get("split") or _other_recording(part, about):
        return None
    files = {f: stamp for f, stamp in part["files"].items() if not is_card(f) and f != SPLIT_MANIFEST}
    left = {f: stamp for f, stamp in files.items() if not _covered(f, writes)}
    if not left or len(left) < len(files) and theirs != mine:
        return None
    return only(part, left)


def _other_settings(replaced: list[dict[str, Any]], about: dict[str, Any]) -> list[str]:
    """Which settings of the ``replaced`` exports differ from this one's."""
    mine = about.get("settings")
    return [name for key, name in (("sync", "sync"), ("downsample_hz", "downsampling"), ("split", "split"))
            if mine is not None and any((s := p.get("settings")) is not None and s.get(key) != mine.get(key)
                                        for p in replaced)]


def _topics_lost(parts: list[dict[str, Any]], writes: list[str], about: dict[str, Any]) -> list[tuple[str, str, str]]:
    """``(file, the topics it holds, those this export would write there)``
    where one of the topics would be gone: ``/a/b`` and ``/a_b`` alone are
    both ``a_b``, and a synced table or an RLDS dataset has the same names
    whatever its topics are. Nothing for an export that didn't say what is
    in its files."""
    from resurrector.core.export import topic_of_file

    def topics_in(listing: dict[str, Any], name: str) -> list[str]:
        topic = topic_of_file(listing, name)
        return [topic] if topic else listing.get("topics", [])

    if "tables" not in about:
        return []
    return [(f, some(theirs), some(mine)) for part in parts for f in part["files"]
            if _covered(f, writes) and f != SPLIT_MANIFEST and not is_card(f)
            and not set(theirs := topics_in(part, f)) <= set(mine := topics_in(about, f))]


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


def _other_rows(part: dict[str, Any] | None, about: dict[str, Any], old: Path, new: Path | None) -> str | None:
    """Why an array that fits the rows of the store ``old`` may not fit those
    of the one that takes its place. Before that is written (``new`` is
    None), what the settings say; nothing for a store without a record."""
    before, now = zarr_stores.rows(old), new and zarr_stores.rows(new)
    if part and (other := _other_recording(part, about)):
        return f"it held {other}"
    if None not in (before, now) and before != now:
        return f"{now:,} instead of {before:,}"
    if part is None:
        return None
    return "other export settings" if part.get("settings") != about.get("settings") else None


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
            files = [p / f for f in files_in(p)] if p.is_dir() and not p.is_symlink() else [p]
            found += [f.relative_to(output).as_posix() for f in files if f.name not in NOT_FILES]
    return found


def refuse_to_replace_file(output: Path, overwrite: bool) -> None:
    """Raise :class:`EarlierExportError` if the file ``output`` is there and
    ``overwrite`` isn't given: nothing says what wrote it."""
    if not overwrite and os.path.lexists(output):
        raise EarlierExportError(output, f"{output} is there already, so nothing was written.", [output.name],
                                 choose="another name")


def _earlier_files(output: Path, parts: list[dict[str, Any]], earlier: Iterable[str], stay: set[str],
                   *, verify: bool) -> tuple[set[str], set[str]]:
    """The earlier exports' files, separated into untouched and edited ones."""
    ours, changed = set(), set()
    for part in parts:
        for name, stamp in part["files"].items():
            if name in stay:
                ours.add(name)  # this export leaves the file and its original stamp alone
                continue
            now = same_file(output / name, stamp, verify=verify)
            if now or name.endswith(".zarr/zarr.json") and zarr_stores.was_only_consolidated(output / name):
                ours.add(name)
            else:
                changed.add(name)
    inside = Inside(output)
    ours |= {f for f in earlier if f not in changed and inside(f) and (output / f).is_file()}
    return ours, changed


def _stays_inside(output: Path, folder: Path) -> None:
    """Raise if ``folder``, in ``output``, is a link that leads out of it, or
    on another disk: files can't be moved there in one go."""
    if not folder.is_dir():
        return
    where = ("a link to another place" if not folder.resolve().is_relative_to(output.resolve())
             else "on another disk" if folder.stat().st_dev != output.stat().st_dev else None)
    if where:
        raise OSError(errno.EXDEV, f"the folder {folder.relative_to(output)} in it is {where}", str(output))


def _covered(name: str, writes: list[str]) -> bool:
    return any(
        name.startswith(w[:-1]) if w.endswith("*") else name == w or name.startswith(w + "/")
        for w in writes
    )


def _place(hidden: Hidden, output: Path, new: dict[str, list], plan: _Plan, about: dict[str, Any]) -> None:
    """Move the ``new`` files to ``output``, in place of what the plan says goes."""
    # A Zarr store is one thing made of many files: it is replaced, or
    # removed, whole. An older store's extra chunks would show up in the new one.
    stores = sorted({store for name in new if (store := store_of(name))})
    units = stores_whole(new)
    removed = [name for name in stores_whole(sorted(plan.ours - plan.stay - set(new))) if name not in units]
    yours = {store: names for store in [*units, *removed] if (names := plan.yours.get(store))}
    consolidated = [store for store in dict.fromkeys([*stores, *yours]) if zarr_stores.is_consolidated(output / store)]
    listing = {**about, "files": new}
    if plan.beside:
        listing["beside"] = plan.beside
    if any(not is_card(name) and name != SPLIT_MANIFEST for name in plan.ours - plan.stay):
        listing["replaced"] = True
    strangers = _strangers(output, new) if not plan.ours and not plan.kept else []
    _check_kinds(output, units, stores)

    for store in [name for name in removed if name in yours]:  # stays a store, for what someone put in it
        if not zarr_stores.ABOUT_THE_STORE.intersection(yours[store]):  # Windows can't move theirs onto a file
            zarr_stores.copy_empty(output / store, hidden.new / store)
        units.append(store)
    (hidden.path / LISTING).write_text(json.dumps(listing), encoding="utf-8")
    leaving = [name for name in dict.fromkeys([LISTING, *removed, *units]) if os.path.lexists(output / name)]
    staying = [f"{store}/{name}" for store, names in yours.items() for name in names]
    hidden.move([
        *((name, hidden.new_name(name)) for name in staying),
        *((name, hidden.old_name(name)) for name in leaving),
        *((hidden.new_name(name), name) for name in units),
        (f"{hidden.path.name}/{LISTING}", LISTING),
    ], new)
    hidden.placed = True
    for store in consolidated:
        zarr_stores.consolidate(output / store)
    for name in removed:
        remove_empty_parents(output / name, output)

    if plan.other_settings:
        logger.warning("The export that this one replaces in %s was made with other settings (%s).", output,
                       ", ".join(plan.other_settings))
    if removed:
        logger.warning("Removed from %s, left from the export this one replaces: %s.", output,
                       some([f"the exported arrays in {name}" if name in yours else name for name in removed]))
    if plan.kept:
        logger.warning(
            "%s still holds %s, from an earlier export. %s changed since, so %s left alone.", output, some(plan.kept),
            *(("It", "it was") if len(plan.kept) == 1 else ("They", "they were")),
        )
    if yours:
        rows = "".join(f" The rows of {store} are other ones now ({why}), so check that what you added still fits."
                       for store in yours if (why := plan.other_rows.get(store)))
        why = (". No record says whether an export wrote that (0.9.0 and earlier left none), so delete what isn't yours."
               if plan.unknown.intersection(yours) else ", which no export wrote or which changed since.")
        logger.warning("Kept in %s: %s%s%s", output, some(staying), why, rows)
    if strangers:
        logger.warning("%s also holds data this export didn't write: %s.", output, some(strangers))


def _yours_in(output: Path, store: str, ours: set[str], stage: Path | None) -> list[str]:
    """What someone added to an export's Zarr store or changed in it: the
    arrays and files at the top of it that hold something no export wrote,
    unless the new one in ``stage`` has its own of that name."""
    # With no new store, the root metadata someone changed (its attributes) stays too.
    root = {".zgroup", "zarr.json"} if stage and not (stage / store).exists() else set()

    def files(path: Path) -> list[str]:
        return [f"{path.name}/{f}" for f in files_in(path)] if path.is_dir() and not path.is_symlink() else [path.name]

    return sorted(
        p.name for p in (output / store).iterdir()
        if p.name not in (NOT_FILES | zarr_stores.ABOUT_THE_STORE) - root
        and not (stage and os.path.lexists(stage / store / p.name))
        and any(f"{store}/{f}" not in ours for f in files(p))
    )


def zarr_format_for(store: Path, usual: int) -> int:
    """The Zarr format to write ``store`` in, one of an export's in its hidden
    folder: ``usual``, unless it takes the place of a store in another one
    and what someone added to that, or may have, has to stay readable in it."""
    hidden = next((p for p in store.parents if p.name.startswith(HIDDEN)), None)
    if hidden is None or hidden / "new" not in store.parents:
        return usual
    output, name = hidden.parent, store.relative_to(hidden / "new").as_posix()
    old = zarr_stores.format_of(output / name)
    if old in (None, usual):
        return usual
    listing = read_listing(output)
    listed = {f for part in [listing, *listing.get("beside", [])] for f in part.get("files", []) if store_of(f) == name}
    return old if _yours_in(output, name, listed, None) else usual


def _check_kinds(output: Path, units: list[str], stores: Sequence[str]) -> None:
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


def _strangers(output: Path, new: Iterable[str]) -> list[str]:
    """Data files beside the new ones, and in an older split's folders:
    what an export from before 0.10.0, which kept no listing, left there."""
    from resurrector.core.export import EXPORT_SUFFIXES

    folders = [output]
    try:
        folders += [output / s for s in json.loads((output / SPLIT_MANIFEST).read_text())["splits"]]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    mine = {store_of(n) or n for n in new}
    found = []
    for folder in folders:
        try:
            names = [p.relative_to(output).as_posix() for p in folder.iterdir() if p.suffix in EXPORT_SUFFIXES]
        except (OSError, ValueError):
            continue
        found += [n for n in names if n not in mine]
    return sorted(found)
