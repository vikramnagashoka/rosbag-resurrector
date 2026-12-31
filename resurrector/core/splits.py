"""Train/val/test split helpers for bag-data export.

Produces conventional ML directory layouts (``train/``, ``val/``, ``test/``)
from a single bag, applying one of:

- **time** (default) — chronological. First N% of the bag's time → train,
  next M% → val, last K% → test. Best for time-series; preserves temporal
  locality so val/test contain "future" data the model didn't train on.
- **random** — each row goes to a split at random (fixed seed, so the
  same bag gives the same splits). Disregards temporal locality; only
  valid when row-level independence is OK (rare in robotics).
- **stratified** — not implemented.

A split spec is a dict ``{"train": 0.8, "val": 0.1, "test": 0.1}``. Names
are arbitrary — caller could use ``{"a": 0.5, "b": 0.5}`` for a 2-way split.
Ratios must sum to ~1.0 (1e-6 tolerance).
"""

from __future__ import annotations

import json
import logging
import shutil
import zlib
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from resurrector.core.part import naming, said_before
from resurrector.core.paths import check_name, user_path
from resurrector.core.streaming import quietly
from resurrector.core.topic_names import safe_names
from resurrector.core.units import calling, number

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.export import SyncUsed

logger = logging.getLogger("resurrector.core.splits")

_RATIO_SUM_TOLERANCE = 1e-6

SPLIT_STRATEGIES = ("time", "random")


def validate_split_ratios(split: dict[str, float]) -> dict[str, float]:
    """The split spec with its ratios as floats. ValueError if it is malformed.

    Validations:
    - Empty dict not allowed
    - Each ratio in (0.0, 1.0]
    - Ratios sum to 1.0 within ``_RATIO_SUM_TOLERANCE``
    - Names can be folder names (:func:`~resurrector.core.paths.check_name`),
      no two the same but for case

    Args:
        split: The split-ratios dict to validate.

    Raises:
        ValueError: With a clear message on the first failed check.
    """
    if not split:
        raise ValueError("split must be a non-empty dict like {'train': 0.8, 'val': 0.1, 'test': 0.1}")
    folders: dict[str, str] = {}
    ratios: dict[str, float] = {}
    for name, ratio in split.items():
        check_name("split", name)
        if (other := folders.setdefault(name.casefold(), name)) != name:
            raise ValueError(f"The splits {other!r} and {name!r} would be one folder on macOS and Windows. "
                             f"Rename one of them.")
        try:
            ratios[name] = number("ratio", ratio)
        except ValueError:
            ratios[name] = 0.0
        if not 0.0 < ratios[name] <= 1.0:
            raise ValueError(f"split[{name!r}]={ratio!r} is out of range: a ratio must be numeric, above 0 and at most 1.")
    total = sum(ratios.values())
    if abs(total - 1.0) > _RATIO_SUM_TOLERANCE:
        raise ValueError(
            f"split ratios must sum to 1.0 (within {_RATIO_SUM_TOLERANCE}); "
            f"got {total} for {ratios!r}"
        )
    return ratios


@calling(tolerance_ms="sync_tolerance_ms", anchor="sync_anchor")
def split_export(
    bag_frame: "BagFrame",
    topics: list[str],
    output: Path,
    split: dict[str, float],
    strategy: str = "time",
    *,
    format: str = "parquet",
    sync: bool = False,
    sync_method: str = "nearest",
    downsample_hz: float | None = None,
    task: str | None = None,
    action_topics: Sequence[str] = (),
    overwrite: bool = False,
    sync_tolerance_ms: float | None = None,
    sync_anchor: str | None = None,
    allow_any_action: bool = False,
) -> Path:
    """Materialize a multi-way split of a bag, one subdirectory per split.

    Output structure::

        <output>/
            train/
                <per-format files, same as a single export>
            val/
                ...
            test/
                ...
            split_manifest.json   (records the split ratios + strategy + boundaries
                                   in seconds from the recording's start, for
                                   "random" the rows of each table)

    Both strategies stream: memory is bounded by the chunk size, not the
    topic size. A split with no rows gets no subdirectory. The splits
    appear in ``output`` together, once all are written. Exports with the
    same strategy and ratios add up there by topic and by table format.

    Args:
        bag_frame: The :class:`BagFrame` to split + export.
        topics: List of topic names to include in each split.
        output: Parent output directory; created if missing.
        split: Ratios dict (``{"train": 0.8, ...}``), as
            :func:`validate_split_ratios` accepts it.
        strategy: ``"time"`` (default) or ``"random"``.
        format / sync / sync_method / sync_tolerance_ms / sync_anchor /
        downsample_hz / task / action_topics / allow_any_action:
            Applied to each split the way :meth:`Exporter.export` applies
            them. ``"random"`` assigns rows after syncing and downsampling,
            and can't write ``lerobot`` or ``rlds`` (an episode is a
            contiguous run of frames).
        overwrite: Replace what is in the way, and remove an earlier
            export's files that this one doesn't write (a ``val`` split it
            no longer has), instead of raising: see
            :meth:`~resurrector.core.export.Exporter.export`.

    Returns:
        ``Path`` to ``output`` (same as the single-export case, except the
        directory now contains per-split subdirectories).

    Raises:
        ValueError: For bad ratios, a split name that can't be a folder,
            unknown strategies, or ``"random"`` with ``lerobot`` or ``rlds``.
        NotImplementedError: For ``"stratified"``.
        ImportError: The format's optional dependency is missing (raised
            before anything is written).
        TopicNotFoundError: A topic isn't in the bag (raised before
            anything is written).
        NotAnActionError: An action topic has data that an action has no
            place for, or none has a value in a split's rows (raised before anything is written).
        EarlierExportError: ``output`` holds an export of another
            recording, a file in the way, or an export that was split
            differently or not at all (a ``FileExistsError``; raised before
            anything is written).
        EmptyExportError: No split has any rows.
    """
    from resurrector.core.export import (
        check_export,
        check_one_bag,
        export_about,
        export_names,
        export_tables,
        left_out_of,
        shared_anchor,
        SyncUsed,
        table_settings,
        why_no_rows,
    )
    from resurrector.core.output_folder import SPLIT_MANIFEST, output_folder

    split = validate_split_ratios(split)
    check_strategy(strategy, format)
    if strategy == "time":
        check_one_bag(bag_frame, "A split by time", "Split each bag by itself" + (
            "." if format in ("lerobot", "rlds") else ', or all of them at random (strategy="random").'))
    windows = _time_windows(bag_frame, split) if strategy == "time" else []
    topics = check_export(bag_frame, topics, format, downsample_hz, parts=windows,
                          sync=sync, anchor=sync_anchor, action_topics=action_topics,
                          allow_any_action=allow_any_action, sync_method=sync_method, sync_tolerance_ms=sync_tolerance_ms)
    aligned = {"sync": sync, "sync_method": sync_method, "sync_tolerance_ms": sync_tolerance_ms,
               "sync_anchor": sync_anchor}
    synced = sync and format != "lerobot" and len(topics) > 1
    if error := why_no_rows(bag_frame, topics, sync_anchor if synced else None):
        raise error
    used = SyncUsed(sync_method, sync_tolerance_ms)
    if synced and sync_anchor is None and windows:
        aligned["sync_anchor"] = shared_anchor([(part, topics) for _, part in windows], "split")
    output = user_path(output)
    names = export_names(topics, format, sync)
    writes = [f"{name}/{n}" for name in split for n in names] + [SPLIT_MANIFEST]
    about = {
        **export_about(format, topics, [bag_frame]), "splits": list(split),
        "tables": {f: t for name in split for f, t in export_tables(topics, format, sync, name).items()},
    }
    if format not in ("lerobot", "rlds"):
        about["settings"] = table_settings(topics, **{**aligned, "sync_anchor": sync_anchor}, downsample_hz=downsample_hz,
                                           split=[strategy, *map(list, split.items())])
    with output_folder(
        output, writes, overwrite=overwrite, alone=format == "lerobot", about=about, join=_join_manifests,
    ) as folder:
        if strategy == "time":
            manifest, skipped = _split_export_time(
                bag_frame, topics, folder, split, windows, format=format, name=output.name, **aligned,
                downsample_hz=downsample_hz, task=task, action_topics=action_topics, about=about, used=used,
            )
        else:
            manifest, skipped = _split_export_random(
                bag_frame, topics, folder, split, format=format, **aligned, downsample_hz=downsample_hz, used=used,
            )
        about.update(used.as_listed())
        about["skipped_topics"] = skipped
        about["fields_left_out"] = left_out_of([(bag_frame, topics)], format, about)
        _write_manifest(folder, manifest)
    logger.info("%s-split export to %s: %d splits", strategy.capitalize(), output, len(split))
    return output


def check_strategy(strategy: str, format: str) -> None:
    """Raise for a split strategy there isn't, or that can't write ``format``."""
    if strategy == "stratified":
        raise NotImplementedError(
            "The stratified split isn't implemented. Use 'time' or 'random'."
        )
    if strategy not in SPLIT_STRATEGIES:
        raise ValueError(f"Unknown split strategy {strategy!r}. Use 'time' or 'random'.")
    if strategy == "random" and format in ("lerobot", "rlds"):
        label = {"lerobot": "LeRobot", "rlds": "RLDS"}[format]
        raise ValueError(
            f"A random split can't write {label} datasets: each episode is a "
            f"contiguous run of frames, and a random split scatters them. "
            f"Use split_strategy=\"time\" (--split-strategy time)."
        )


def _split_export_time(
    bag_frame: "BagFrame",
    topics: list[str],
    output: Path,
    split: dict[str, float],
    windows: list[tuple[str, "BagFrame"]],
    *,
    format: str,
    name: str,
    **settings,
) -> tuple[dict, list[dict]]:
    """Chronological split: each named split gets a contiguous time window.
    Returns the manifest, and the topics with no messages in a split."""
    from resurrector.core.exceptions import EmptyExportError
    from resurrector.core.export import Exporter, no_rows, skipped_topics, why_empty

    manifest = {
        "strategy": "time",
        "duration_sec": bag_frame.duration_sec,
        "splits": {},
    }

    skipped = []
    written = 0
    unfinished: dict = {}
    for split_name, sliced in windows:
        start_sec, end_sec = sliced._window_sec  # noqa: SLF001
        folder = output / split_name
        folder.mkdir()
        try:
            with naming(split=split_name):
                empty = Exporter()._write(
                    sliced, topics, format, folder, name=f"{name}_{split_name}", split=split_name, part=split_name,
                    unfinished=unfinished, **settings,
                )
            written += 1
        except EmptyExportError as e:
            empty = why_empty(e, sliced, topics)
            # A short window can hold no messages; that split is just empty.
            shutil.rmtree(folder, ignore_errors=True)
            logger.warning(
                "Split '%s' (%.3fs to %.3fs) has no messages%s; nothing written for it",
                split_name, start_sec, end_sec, f" on the anchor {e.anchor}" if e.anchor else "",
            )
        skipped += skipped_topics(empty, split=split_name)
        manifest["splits"][split_name] = {
            "start_sec": start_sec,
            "end_sec": end_sec,
            "ratio": split[split_name],
        }

    if not written:
        raise no_rows(bag_frame, topics, settings["sync_anchor"] if settings["sync"] else None)
    finish_splits(unfinished)
    return manifest, skipped


def finish_splits(unfinished: dict[str, list[tuple]]) -> None:
    """Complete the datasets of episodes the splits put in ``unfinished``:
    for each one, every split's ``(writer, finish)``. The splits of a dataset
    get the same fields and types, or a model trained on one can't read
    another."""
    for splits in unfinished.values():
        writers = [writer for writer, _ in splits]
        writers[0].match(writers)
        for _, finish in splits:
            finish()


# Every random split draws from this seed, so the same bag and split spec
# always give the same rows in each split.
RANDOM_SPLIT_SEED = 42


def _split_export_random(
    bag_frame: "BagFrame",
    topics: list[str],
    output: Path,
    split: dict[str, float],
    *,
    format: str,
    sync: bool,
    sync_method: str,
    sync_tolerance_ms: float | None,
    sync_anchor: str | None,
    downsample_hz: float | None,
    used: SyncUsed,
) -> tuple[dict, list[dict]]:
    """Random split: each row goes to a split drawn with the split's ratio.
    Returns the manifest, and the topics with no messages.

    Streams in one pass per split instead of materializing a topic: each
    pass re-reads the topic (or the synced table) chunk by chunk, draws a
    label per row from an RNG seeded by :data:`RANDOM_SPLIT_SEED` and the
    stream's name, and keeps the rows labelled for that split. Re-seeding
    per pass gives every row the same label in every pass, so the splits
    partition the rows. Memory is bounded by the chunk size; reading cost
    is one read per split. Rows are assigned after syncing and
    downsampling, so a split holds whole synced rows.
    """
    import numpy as np
    import polars as pl
    from resurrector.core.export import (
        Exporter,
        no_rows,
        nonempty_chunks,
        skipped_topics,
        synced_chunks,
        topic_chunks,
        topics_without_messages,
    )
    from resurrector.core.sync import NanGaps, RowsWithValues, views_of

    split_names = list(split.keys())
    thresholds = np.cumsum([split[n] for n in split_names])
    synced: dict[str, str] = {}  # the topics of the synced table, and how their columns start
    gaps = NanGaps(topics)

    if sync and len(topics) > 1:
        synced = safe_names(topics, quiet=True)
        streams = [("synced", lambda: synced_chunks(
            bag_frame, topics, sync_method, downsample_hz, sync_tolerance_ms, sync_anchor,
            on_anchor=lambda anchor: used.anchors.update({"": anchor}), gaps=gaps))]
    else:
        streams = []
        names = safe_names(topics, files=True)
        for topic, view in views_of(bag_frame, topics).items():
            streams.append((
                names[topic],
                lambda view=view: topic_chunks(view, downsample_hz),
            ))

    manifest = {
        "strategy": "random",
        "seed": RANDOM_SPLIT_SEED,
        "splits": {n: {"ratio": split[n], "rows": 0, "tables": {}} for n in split_names},
    }
    exporter = Exporter()
    for name, make_chunks in streams:
        stream_rows = 0
        for idx, split_name in enumerate(split_names):
            counter = [0]

            def rows_for_split(idx=idx, counter=counter, name=name, make_chunks=make_chunks):
                # zlib.crc32 is stable across runs (hash() of a str isn't).
                rng = np.random.default_rng([RANDOM_SPLIT_SEED, zlib.crc32(name.encode())])
                table, mine = RowsWithValues(synced), RowsWithValues(synced)
                # What there is to say of the whole table was said in the first split's pass.
                for chunk in make_chunks() if idx == 0 else quietly(said_before(make_chunks())):
                    labels = np.searchsorted(thresholds, rng.random(chunk.height), side="right")
                    picked = chunk.filter(pl.Series(np.minimum(labels, len(split_names) - 1) == idx))
                    counter[0] += picked.height
                    table.look(chunk)
                    mine.look(picked)
                    yield picked
                for topic in (t for t in synced if counter[0] and table.of.get(t)):
                    if not mine.of[topic]:
                        logger.warning("Split '%s': No row has a value of %s: those that have one are in the other splits.",
                                       split_names[idx], topic)
                    elif mine.few(topic) and not table.few(topic):
                        logger.warning("Split '%s': Only %s. In all the splits together, %s of %s do.",
                                       split_names[idx], mine.text(topic), f"{table.of[topic]:,}", f"{table.total:,}")

            chunks = nonempty_chunks(rows_for_split())
            if chunks is None:
                continue
            sub_output = output / split_name
            sub_output.mkdir(parents=True, exist_ok=True)
            exporter._stream_dataframe_chunks(chunks, format, sub_output, name, gaps if synced else ())
            manifest["splits"][split_name]["rows"] += counter[0]
            manifest["splits"][split_name]["tables"][name] = counter[0]
            stream_rows += counter[0]
        if not stream_rows:
            logger.warning("'%s' has no messages in the exported range; no file written for it", name)

    if not any(s["rows"] for s in manifest["splits"].values()):
        raise no_rows(bag_frame, topics, sync_anchor if sync else None)
    return manifest, skipped_topics(topics_without_messages(bag_frame, topics))


def _time_windows(
    bag_frame: "BagFrame", split: dict[str, float],
) -> list[tuple[str, "BagFrame"]]:
    """``(split, its slice of the bag)`` in order."""
    from resurrector.core.bag_frame import TimeslicedBagFrame

    boundaries = _cumulative_time_boundaries(split, bag_frame.duration_sec)
    windows, start_sec = [], 0.0
    for i, (name, end_sec) in enumerate(boundaries):
        # time_slice treats a cut at the bag's duration as inclusive. An
        # intermediate cut can round to that same nanosecond (or every cut
        # can be zero). Keep it strictly exclusive until the final split.
        last = i == len(boundaries) - 1
        part = TimeslicedBagFrame(bag_frame, start_sec, None if last else end_sec)
        windows.append((name, part))
        start_sec = end_sec
    return windows


def _cumulative_time_boundaries(
    split: dict[str, float],
    duration: float,
) -> list[tuple[str, float]]:
    """Convert ratio dict to list of ``(split_name, end_sec)`` cumulative boundaries.

    Insertion order of ``split`` decides assignment order — Python 3.7+
    dicts preserve insertion order, so passing
    ``{"train": 0.8, "val": 0.1, "test": 0.1}`` gives chronological
    train → val → test (matching the typical convention).
    """
    boundaries: list[tuple[str, float]] = []
    cumulative = 0.0
    for split_name, ratio in split.items():
        cumulative += ratio
        end_sec = cumulative * duration
        boundaries.append((split_name, end_sec))
    # Pin the last boundary to the exact duration to avoid floating-point drift
    if boundaries:
        last_name, _ = boundaries[-1]
        boundaries[-1] = (last_name, duration)
    return boundaries


def _write_manifest(output: Path, manifest: dict) -> None:
    """Write split_manifest.json next to the per-split subdirectories."""
    from resurrector.core.output_folder import SPLIT_MANIFEST

    (output / SPLIT_MANIFEST).write_text(json.dumps(manifest, indent=2))


def _join_manifests(output: Path, new: Path, files: set[str]) -> None:
    """Count the rows of a random split's tables from earlier exports, whose
    ``files`` stay in ``output``, in the ``new`` manifest too."""
    from resurrector.core.output_folder import SPLIT_MANIFEST

    try:
        before = json.loads((output / SPLIT_MANIFEST).read_text())["splits"]
        manifest = json.loads((new / SPLIT_MANIFEST).read_text())
        for name, split in manifest["splits"].items():
            stay = {Path(f).parts[1].rpartition(".")[0] for f in files if f.startswith(f"{name}/")}
            split["tables"] = {t: n for t, n in before[name]["tables"].items() if t in stay} | split["tables"]
            split["rows"] = sum(split["tables"].values())
    except (OSError, ValueError, KeyError, TypeError, AttributeError):  # a time split's has windows, not rows
        return
    _write_manifest(new, manifest)
