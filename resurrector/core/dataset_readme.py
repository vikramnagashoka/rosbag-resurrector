"""Auto-generate a README.md for exported datasets.

Creates a self-documenting directory with bag sources, topic list,
sync config, and a Python snippet to load the data. The folder may be
copied to another machine, so bags go by name (``dataset_config.json`` has
their paths) and the snippet reads from the README's own folder.

LeRobot exports are described on their own terms: they ignore
``sync_config``, write one episode per bag, and put every frame on a causal uniform grid whose fps is ``downsample_hz``
(default 30). Their README says that instead of listing tabular-export
settings that were never applied.
"""

from __future__ import annotations

import hashlib
import json
import re
import textwrap
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# Reads every file of an export under ``folder``, whatever its layout: one
# file per topic, per bag or per split. tests/test_dataset_readme.py runs each.
_LOADERS = {
    "parquet": ("import polars as pl", """
        data = {p.relative_to(folder).as_posix(): pl.read_parquet(p) for p in sorted(folder.rglob("*.parquet"))}
        for name, table in data.items():
            print(name, table.shape)
    """),
    "csv": ("import polars as pl", """
        data = {p.relative_to(folder).as_posix(): pl.read_csv(p, infer_schema_length=None)
                for p in sorted(folder.rglob("*.csv"))}
        for name, table in data.items():
            print(name, table.shape)
    """),
    "hdf5": ("import h5py", """
        data = {}
        for p in sorted(folder.rglob("*.h5")):
            with h5py.File(p) as f:
                for topic, columns in f.items():
                    # text columns read back as bytes; columns[name].asstr()[:] gives str
                    data[p.relative_to(folder).as_posix()] = {name: columns[name][:] for name in columns}
        for name, columns in data.items():
            print(name, len(columns["timestamp_ns"]), "rows:", ", ".join(columns))
    """),
    "numpy": ("import numpy as np", """
        data = {p.relative_to(folder).as_posix(): dict(np.load(p)) for p in sorted(folder.rglob("*.npz"))}
        for name, columns in data.items():
            print(name, len(columns["timestamp_ns"]), "rows:", ", ".join(columns))
    """),
    "zarr": ("import zarr", """
        data = {}
        for p in sorted(folder.rglob("*.zarr")):
            group = zarr.open_group(str(p), mode="r")
            data[p.relative_to(folder).as_posix()] = {name: group[name][:] for name in group.array_keys()}
        for name, columns in data.items():
            print(name, len(columns["timestamp_ns"]), "rows:", ", ".join(columns))
    """),
    "rlds": ("import tensorflow_datasets as tfds  # pip install tensorflow-datasets", """
        for info in sorted(folder.rglob("dataset_info.json")):
            dataset = tfds.builder_from_directory(str(info.parent)).as_dataset(split="all")
            for episode in dataset:
                print(info.parent.name, episode["episode_metadata"]["bag"].numpy().decode(), len(episode["steps"]))
                for step in episode["steps"].take(1):
                    print(list(step["observation"]))
    """),
}


def loading_code(export_format: str, folder: str, imports: tuple[str, ...] = ()) -> list[str]:
    """Python that reads all of an export's files. ``folder`` is the line
    that sets the ``folder`` variable to where they are, ``imports`` what it
    needs. Empty for a format this doesn't know."""
    if export_format not in _LOADERS:
        return []
    package, body = _LOADERS[export_format]
    return [*imports, package, "", folder, *textwrap.dedent(body).strip("\n").rstrip().split("\n")]


# Hidden where the file is shown as a page.
_CHECKSUM = re.compile(r"\n<!-- checksum ([0-9a-f]{16})\b.*-->\n?")
# What only a file from 0.9.0 or earlier says. Those have no checksum.
_BEFORE_CHECKSUMS = re.compile(r"^\*Card auto-generated\. Edit freely|^## Quick Start\n\n```python$", re.MULTILINE)


def _checksum(text: str) -> str:
    return hashlib.sha256(text.rstrip().encode()).hexdigest()[:16]


def with_checksum(text: str) -> str:
    """``text`` with a last line that tells later on whether someone edited
    it. In the file itself: a folder can be copied without its listing."""
    return (f"{text.rstrip()}\n\n<!-- checksum {_checksum(text)}, so that `resurrector publish` doesn't replace this "
            f"file once you have edited it -->\n")


def has_checksum(text: str) -> bool:
    return _CHECKSUM.search(text) is not None


def was_edited(text: str) -> bool:
    """Whether someone changed a file of ours. One without the checksum was,
    unless it is from 0.9.0 or earlier: no telling then."""
    line = _CHECKSUM.search(text)
    if line is None:
        return not _BEFORE_CHECKSUMS.search(text)
    return _checksum(text[:line.start()] + text[line.end():]) != line[1]


def read_metadata(stored: Any) -> dict[str, Any]:
    """A version's stored metadata: texts, and a list of them as ``tags``.
    Before 0.10.0 any type was stored, such as one tag as a text."""
    def text(value) -> str:
        return "" if value is None else str(value)

    return {
        k: text(v) if k != "tags" else [text(t) for t in (v if isinstance(v, list) else [v] if v else [])]
        for k, v in (stored if isinstance(stored, dict) else {}).items()
    }


def cell(value: Any) -> str:
    """``value`` as one cell of a Markdown table."""
    return " ".join(str(value).split()).replace("|", "\\|")


def citation_section(metadata: dict[str, Any]) -> list[str]:
    return ["## Citation", "", "```", metadata["citation"].strip(), "```", ""] if metadata.get("citation") else []


def generate_dataset_readme(
    output_path: Path,
    dataset_name: str,
    version: str,
    config: dict[str, Any],
    metadata: dict[str, Any],
    manifest: dict[str, str],
    listing: dict[str, Any] | None = None,
    no_data: Mapping[int, Mapping[str, str]] = {},
    not_synced: Sequence[int] = (),
    notes: Sequence[str] = (),
) -> Path:
    """Generate a README.md in the export directory.

    Args:
        output_path: Directory containing exported files.
        dataset_name: Name of the dataset.
        version: Version string.
        config: Dataset config dict.
        metadata: Dataset metadata dict.
        manifest: File manifest {filename: sha256}.
        listing: What the export records about itself
            (``.resurrector-export.json``): which topic each file holds.
        no_data: The bags with nothing to export, by their place in
            ``bag_refs``: the topics with the reasons, as ``listing`` has them.
        not_synced: Places of the bags that only one topic is taken from,
            so ``sync_config`` has nothing to align there.
        notes: What the export did otherwise than the version says.

    Returns:
        Path to the generated README.md.
    """
    bag_refs = config.get("bag_refs", [])
    topics = config.get("topics", [])
    sync_cfg = config.get("sync_config")
    export_format = config.get("export_format", "parquet")
    downsample_hz = config.get("downsample_hz")
    is_lerobot = export_format == "lerobot"
    one_dataset = export_format in ("lerobot", "rlds")  # an episode per bag

    # Determine file listing
    data_files = [f for f in manifest.keys() if not f.endswith(".json")]

    lines = [
        f"# {dataset_name} (v{version})",
        "",
        f"> Generated by [RosBag Resurrector](https://github.com/vikramnagashoka/rosbag-resurrector) "
        f"on {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        "",
    ]

    # Description
    if metadata.get("description"):
        lines.extend([metadata["description"], ""])

    # Metadata table
    rows = {"Robot": metadata.get("robot_type"), "Task": metadata.get("task"),
            "Environment": metadata.get("environment"), "License": metadata.get("license"),
            "Tags": ", ".join(metadata.get("tags") or [])}
    meta_rows = [f"| {name} | {cell(value)} |" for name, value in rows.items() if value]

    if meta_rows:
        lines.extend([
            "## Metadata",
            "",
            "| Field | Value |",
            "|-------|-------|",
            *meta_rows,
            "",
        ])
    lines.extend(citation_section(metadata))

    # Source bags
    from resurrector.core.dataset import bag_folder_names
    from resurrector.core.export import listed_prefixes, topic_of_file
    from resurrector.core.export_listing import some
    from resurrector.core.sync import tolerance_used
    from resurrector.core.units import NO_LIMIT

    folders = None if one_dataset else bag_folder_names(bag_refs)
    lines.extend(["## Source Bags", ""])
    episode = 0
    for i, ref in enumerate(bag_refs):
        path = _bag_name(ref)
        if one_dataset and i in no_data:
            line = f"- `{path}` ({_why_none(no_data[i])}, so no episode)"
        elif one_dataset:
            line = f"- Episode {episode}: `{path}`"
            episode += 1
        elif folders and any(k.startswith(folders[i] + "/") or k.startswith(folders[i] + "\\")
                             for k in manifest):
            line = f"- `{folders[i]}/`: `{path}`"
        elif folders:
            line = f"- `{path}` ({_why_none(no_data.get(i, {}))}, so no `{folders[i]}/` folder)"
        else:
            line = f"- `{path}`"
        start, end = _bound(ref.get("start_time")), _bound(ref.get("end_time"))
        if start or end:
            line += f" (slice: {start or '0s'} → {end or 'end'})"
        if ref.get("topics"):
            line += f" — topics: {', '.join(ref['topics'])}"
        lines.append(line)
        if ref.get("missing_part"):
            lines.append(f"  - {ref['missing_part']}")
    lines.append("")

    # Topics
    if topics:
        lines.extend([
            "## Topics",
            "",
            "| Topic |",
            "|-------|",
            *[f"| `{t}` |" for t in topics],
            "",
        ])

    if config.get("action_topics") and one_dataset:
        lines.extend([f"Actions come from: {', '.join(f'`{t}`' for t in config['action_topics'])}", ""])

    # Configuration
    lines.extend(["## Configuration", ""])
    lines.append(f"- **Export format**: `{export_format}`")
    if is_lerobot:
        lines.extend(_lerobot_config_lines(output_path, downsample_hz, bool(no_data)))
    else:
        if sync_cfg and len(not_synced) == len(bag_refs):
            lines.append("- **Sync**: none, as one topic has nothing to align to")
        elif sync_cfg:
            lines.append(f"- **Sync method**: `{sync_cfg['method']}`")
            used = (listing or {}).get("sync") or {
                **sync_cfg, "tolerance_ms": tolerance_used(sync_cfg["method"], sync_cfg.get("tolerance_ms"))}
            tolerance = used["tolerance_ms"]
            lines.append("- **Sync tolerance**: " + (NO_LIMIT if tolerance == NO_LIMIT else f"`{tolerance}ms`"))
            if used.get("anchor"):
                lines.append(f"- **Anchor topic**: `{used['anchor']}`")
            lines += [f"- **Anchor topic** of `{bag}`: `{anchor}`" for bag, anchor in used.get("anchors", {}).items()]
            if "hold" in (edges := used.get("boundary") or {}):
                held = [f"`{bag}`" for bag, how in edges.items() if how == "hold"] if isinstance(edges, dict) else []
                lines.append(f"- **Outside a topic's own time**{f' ({some(held)})' if held else ''}: its first or last "
                             f"value")
            if not_synced:
                single = some([f"`{_bag_name(bag_refs[i])}`" for i in not_synced])
                lines.append(f"- **Not synced**, as there is only one topic from it: {single}")
        if downsample_hz:
            lines.append(f"- **Downsampled to**: `{downsample_hz}Hz`")
    lines += [f"- **Older version**: {note}" for note in notes]
    lines.append("")

    # Files
    if data_files:
        total_size = sum(
            (output_path / f).stat().st_size
            for f in data_files
            if (output_path / f).exists()
        )
        lines.extend(["## Files", "", f"Total size: **{_format_size(total_size)}**", ""])
        # The name isn't always the topic's own: a_b_2.parquet can be /a_b.
        topic_of = {f: topic_of_file(listing or {}, f) for f in data_files}
        if any(topic_of.values()):
            lines.extend(["| File | Topic | SHA256 (first 12) |", "|------|-------|-------------------|"])
        else:
            lines.extend(["| File | SHA256 (first 12) |", "|------|-------------------|"])
        for f in sorted(data_files):
            topic = f" `{topic_of[f]}` |" if topic_of[f] else " |" if any(topic_of.values()) else ""
            lines.append(f"| `{f}` |{topic} `{manifest.get(f, '?')[:12]}...` |")
        lines.append("")
    if prefixes := listed_prefixes(listing or {}):
        what = "The names in a frame" if is_lerobot else "The synced table's columns"
        lines.extend([f"{what} start with their topic's name. Here:", ""])
        lines.extend([f"- `{topic}`: `{prefix}`" for topic, prefix in prefixes.items()] + [""])

    # Quick start code snippet
    lines.extend([
        "## Quick Start",
        "",
        "Run this in the folder this README is in:",
        "",
        "```python",
    ])

    folder = 'folder = Path(".")  # the folder this README is in'
    if is_lerobot:
        repo_id = "local/" + (re.sub(r"[^A-Za-z0-9_.-]+", "_", dataset_name) or "dataset")
        lines.extend([
            "from lerobot.datasets.lerobot_dataset import LeRobotDataset",
            "",
            f'ds = LeRobotDataset({repo_id!r}, root=".")  # the folder this README is in',
            'print(f"episodes: {ds.num_episodes}, frames: {ds.num_frames}, fps: {ds.fps}")',
            "print(ds[0].keys())",
        ])
    else:
        lines.extend(loading_code(export_format, folder, ("from pathlib import Path", "")))

    lines.extend([
        "```",
        "",
        "---",
        "*Reproducible dataset — see `manifest.json` for file checksums and `dataset_config.json` for full configuration.*",
    ])

    readme_path = output_path / "README.md"
    # Force UTF-8 — the README contains arrows / em-dashes that the
    # Windows cp1252 default encoding can't represent, which made
    # dataset export crash hard on Windows.
    readme_path.write_text(with_checksum("\n".join(lines)), encoding="utf-8")
    return readme_path


def _why_none(reasons: Mapping[str, str]) -> str:
    """Why a bag has nothing in an export, from why each of its topics hasn't."""
    from resurrector.core.export import NO_MESSAGES

    return "; ".join(dict.fromkeys(why for why in reasons.values() if why != NO_MESSAGES)) or f"{NO_MESSAGES} to export"


def _bag_name(ref: dict[str, Any]) -> str:
    return re.split(r"[/\\]", ref.get("path", "?"))[-1]


def _bound(value: str | float | None) -> str:
    """A slice's start or end as text, ``""`` when open."""
    if value is None or value == "":
        return ""
    return value if isinstance(value, str) else f"{value:g}s"


def _lerobot_config_lines(output_path: Path, downsample_hz: float | None, bag_skipped: bool) -> list[str]:
    """Configuration bullets for a LeRobot export.

    ``meta/info.json`` is what LeRobot actually wrote, so its fps and
    totals win; ``downsample_hz`` (the fps the export was asked for) is the
    fallback when the file is missing. ``bag_skipped``: one had no messages.
    """
    from resurrector.core.lerobot_export import DEFAULT_FPS

    episodes = "one per source bag" + (" that has messages" if bag_skipped else "")
    try:
        info = json.loads((output_path / "meta" / "info.json").read_text(encoding="utf-8"))
    except Exception:
        info = {}
    fps = info.get("fps") or int(round(downsample_hz or DEFAULT_FPS))
    lines = [f"- **Frame rate**: `{fps} fps`"]
    if info.get("total_episodes") is not None and info.get("total_frames") is not None:
        lines.append(
            f"- **Episodes**: {info['total_episodes']} ({info['total_frames']} frames), "
            f"{episodes}"
        )
    else:
        lines.append(f"- **Episodes**: {episodes}")
    lines.append(
        "- **Resampling**: every topic is sampled onto a uniform 1/fps grid; "
        "each frame holds the latest sample at or before its timestamp "
        "(causal, except that a field missing from a topic's first frames "
        "holds its first value there; the export logs which frames)"
    )
    return lines


def _format_size(size_bytes: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} PB"
