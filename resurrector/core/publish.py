"""One-click HuggingFace dataset publishing (v0.7 — Feature A).

Takes a dataset directory (typically produced by ``resurrector export`` /
``DatasetManager.materialize``) and publishes it to the HuggingFace Hub with
an **auto-generated dataset card** — the README with YAML frontmatter that HF
renders on the dataset page.

The card is the point. Every published dataset becomes a public HF page that:
- documents the sensor inventory + per-topic stats,
- embeds a QC / quality grade so consumers know if the data is clean,
- credits rosbag-resurrector (top-of-funnel from the exact audience we want).

What it says about the data comes from the dataset: license, citation, tags,
robot and task from the version's metadata, format and topics from its config
or, for a plain export, from the listing the export left. A license nobody
gave isn't made up.

Only the data goes up: local paths stay here. Every ``dataset_config.json``
is uploaded with bag names in place of their paths, and so is any other text
file that names one of those bags by its path.

One repo is one dataset. A folder that only holds datasets in folders of
their own is refused, and so is one with no data in it.

A file an earlier publish put in the repo and this one doesn't have is
removed, or old and new data would load as one dataset. To know which are
ours, each publish leaves ``.resurrector-publish.json`` in the repo: the
files it uploaded and the Hub's id of each one's content. A file that isn't
in it, or that changed since, is never removed.

Design split:
- ``build_dataset_card(...)`` is a **pure function** — no network, fully
  testable. It reads whatever the dataset dir contains (manifest, config,
  LeRobot's ``meta/info.json``) and an optional QC summary, and returns the
  card markdown string.
- ``publish_dataset(...)`` is the thin push: build the card, write it into
  the dir as README.md, upload via ``huggingface_hub``. For a LeRobot
  dataset it then tags the Hub repo with the dataset's codebase version
  (``v3.0``), moving the tag on re-publish, because ``LeRobotDataset``
  refuses an untagged repo. ``dry_run=True`` does everything except the
  network calls (upload and tag), so the path is testable offline.
  It lists the files that would go up.

``huggingface_hub`` is an optional dependency (the ``[publish]`` extra). It's
imported lazily inside ``publish_dataset`` so the card builder — and the rest
of resurrector — never require it.
"""

from __future__ import annotations

import fnmatch
import glob
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

from resurrector.core.exceptions import InvalidRepoIdError, NotADatasetError, PublishError
from resurrector.core.output_folder import note_written, read_listing
from resurrector.core.paths import user_path

_CONFIG_FILE = "dataset_config.json"
_LEROBOT_INFO = "meta/info.json"
# In the Hub repo: which files publish put there (see the module's docstring).
_RECORD = ".resurrector-publish.json"
# Files about the data, not data: they may name a bag by its path.
_ABOUT_SUFFIXES = {".json", ".jsonl", ".md", ".txt", ".html", ".yaml", ".yml"}
# Our own hidden files (an export's listing) and the system's. Not every
# dotfile: a Zarr 2 store's metadata is .zarray and .zgroup.
_NOT_UPLOADED = [f"{prefix}{name}" for prefix in ("", "*/") for name in (".resurrector-*", ".DS_Store", ".git/*")]
# huggingface_hub's own rule for each half of a repo id, ASCII only like the Hub.
_REPO_PART = re.compile(r"[A-Za-z0-9_]([A-Za-z0-9_.-]{0,94}[A-Za-z0-9_])?")

# License ids the Hub knows (https://huggingface.co/docs/hub/repositories-licenses).
# Any other goes in the card as "other" with its own name.
_HUB_LICENSES = frozenset("""
    apache-2.0 mit openrail bigscience-openrail-m creativeml-openrail-m bigscience-bloom-rail-1.0
    bigcode-openrail-m afl-3.0 artistic-2.0 bsl-1.0 bsd bsd-2-clause bsd-3-clause bsd-3-clause-clear
    c-uda cc cc0-1.0 cc-by-2.0 cc-by-2.5 cc-by-3.0 cc-by-4.0 cc-by-sa-3.0 cc-by-sa-4.0 cc-by-nc-2.0
    cc-by-nc-3.0 cc-by-nc-4.0 cc-by-nd-4.0 cc-by-nc-nd-3.0 cc-by-nc-nd-4.0 cc-by-nc-sa-2.0
    cc-by-nc-sa-3.0 cc-by-nc-sa-4.0 cdla-sharing-1.0 cdla-permissive-1.0 cdla-permissive-2.0 wtfpl
    ecl-2.0 epl-1.0 epl-2.0 etalab-2.0 eupl-1.1 eupl-1.2 agpl-3.0 gfdl gpl gpl-2.0 gpl-3.0 lgpl
    lgpl-2.1 lgpl-3.0 isc h-research intel-research lppl-1.3c ms-pl mpl-2.0 odc-by odbl openmdw-1.0
    openrail++ osl-3.0 postgresql ofl-1.1 ncsa unlicense zlib pddl other unknown
""".split())


@dataclass
class PublishResult:
    """Outcome of a publish (or dry run)."""
    repo_id: str
    url: str
    card_path: str
    n_files: int
    dry_run: bool
    files: list[str] = field(default_factory=list)  # what goes up, relative to the folder
    license: str = ""  # "" when none was given
    without_paths: list[str] = field(default_factory=list)  # of files: uploaded with bag names in place of paths
    removed: list[str] = field(default_factory=list)  # an earlier publish's files, now gone from the repo
    left: list[str] = field(default_factory=list)  # data files in the repo that this publish didn't upload

    def to_dict(self) -> dict[str, Any]:
        return {
            "repo_id": self.repo_id,
            "url": self.url,
            "card_path": self.card_path,
            "n_files": self.n_files,
            "dry_run": self.dry_run,
            "files": self.files,
            "license": self.license or None,
            "without_paths": self.without_paths,
            "removed": self.removed,
            "left": self.left,
        }


def check_repo_id(repo_id: str) -> None:
    """Raise :class:`InvalidRepoIdError` unless ``repo_id`` is ``owner/name``
    the way the Hub accepts it. Checked here so a dry run, which works
    without huggingface_hub, catches it too."""
    parts = repo_id.split("/") if isinstance(repo_id, str) else []
    if (len(parts) != 2 or not all(_REPO_PART.fullmatch(p) for p in parts)
            or "--" in repo_id or ".." in repo_id or repo_id.endswith(".git")):
        raise InvalidRepoIdError(repo_id)


def _load_json(path: Path) -> dict[str, Any]:
    try:
        # JSON is UTF-8; the locale default (cp1252 on Windows) would drop
        # a hand-written config whose description isn't ASCII.
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def read_dataset_config(dataset_dir: str | Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return ``(config, metadata)`` from a dataset dir's ``dataset_config.json``.

    ``DatasetManager.export_version`` nests the version config (format,
    topics, bag_refs, ...) under ``"config"`` and the card fields under
    ``"metadata"``. A flat hand-written file is read as the config itself.
    A missing or unreadable file gives ``({}, {})``.
    """
    raw = _load_json(user_path(dataset_dir) / "dataset_config.json")
    config = raw.get("config")
    metadata = raw.get("metadata")
    return (
        config if isinstance(config, dict) else raw,
        metadata if isinstance(metadata, dict) else {},
    )


def _lerobot_codebase_version(dataset_dir: Path) -> str | None:
    """Codebase version of a LeRobot dataset dir (``"v3.0"``), else None."""
    version = _load_json(dataset_dir / "meta" / "info.json").get("codebase_version")
    return version if isinstance(version, str) and version else None


def _tag_codebase_version(api: Any, repo_id: str, tag: str) -> None:
    """Point ``tag`` at the commit just uploaded.

    ``LeRobotDataset(repo_id)`` picks its Hub revision from the repo's
    codebase-version tags and refuses a repo that has none. Re-publishing
    has to move the tag, or LeRobot keeps loading the previous upload.
    Same steps as LeRobot's own ``push_to_hub``.
    """
    existing = {t.name for t in api.list_repo_refs(repo_id, repo_type="dataset").tags}
    if tag in existing:
        api.delete_tag(repo_id, tag=tag, repo_type="dataset")
    api.create_tag(repo_id, tag=tag, repo_type="dataset")


# Per-frame index columns LeRobot adds to every dataset; the card lists the
# features the export actually chose (state, action, cameras).
_LEROBOT_INDEX_FEATURES = frozenset(
    {"timestamp", "frame_index", "episode_index", "index", "task_index"}
)


def _exported_topics(config: dict[str, Any]) -> tuple[list[str], int, int]:
    """Topics the export actually wrote, as ``DatasetManager.export_version`` picks them.

    A bag's own ``topics`` wins over the version's, and an empty or missing
    filter means every topic in the bag.

    Returns:
        ``(named, n_unfiltered, n_bags)``: the union of the filters in
        effect (first-seen order), how many bags were exported with every
        topic, and how many bags there are. Without bag refs the version's
        list stands alone as one selection.
    """
    default = list(config.get("topics") or [])
    refs = config.get("bag_refs") or []
    if not refs:
        selections = [default]
    else:
        selections = [
            list((ref.get("topics") if isinstance(ref, dict) else None) or default)
            for ref in refs
        ]
    named = list(dict.fromkeys(t for sel in selections for t in sel))
    n_unfiltered = sum(1 for sel in selections if not sel)
    return named, n_unfiltered, len(selections)


def _shape_str(shape: Any) -> str:
    if isinstance(shape, (list, tuple)):
        return "x".join(str(d) for d in shape)
    return str(shape)


def _data_files(dataset_dir: Path, manifest: dict[str, Any]) -> list[str]:
    """Data files from ``manifest.json``, else from a walk of the directory.

    ``resurrector export`` writes no manifest; only ``DatasetManager`` does.
    JSON metadata and markdown aren't counted either way.
    """
    if manifest:
        names = list(manifest)
    else:
        names = [
            f.relative_to(dataset_dir).as_posix()
            for f in dataset_dir.rglob("*")
            if f.is_file()
            and not any(part.startswith(".") for part in f.relative_to(dataset_dir).parts)
        ]
    return [f for f in names if not f.endswith(".json") and not f.endswith(".md")]


def _grade_from_score(score: int) -> str:
    if score >= 90:
        return "A (excellent)"
    if score >= 75:
        return "B (good)"
    if score >= 50:
        return "C (usable — review issues)"
    return "D (problems — inspect before training)"


def _uploaded_files(dataset_dir: Path) -> list[str]:
    names = (f.relative_to(dataset_dir).as_posix() for f in sorted(dataset_dir.rglob("*")) if f.is_file())
    return [n for n in names if not any(fnmatch.fnmatch(n, pattern) for pattern in _NOT_UPLOADED)]


def _is_data(name: str) -> bool:
    return PurePosixPath(name).suffix not in (".json", ".md") and PurePosixPath(name).name != ".gitattributes"


def check_dataset_dir(dataset_dir: str | Path) -> None:
    """Raise :class:`NotADatasetError` unless ``dataset_dir`` is one dataset:
    it has data, and isn't a folder of datasets."""
    dataset_dir = user_path(dataset_dir)
    files = _uploaded_files(dataset_dir)
    if not any(_is_data(f) for f in files):
        raise NotADatasetError(dataset_dir)
    if _lerobot_codebase_version(dataset_dir):
        return
    lerobot = [folder for f in files if f.endswith("/" + _LEROBOT_INFO)
               and _lerobot_codebase_version(dataset_dir / (folder := f.removesuffix("/" + _LEROBOT_INFO)))]
    if _CONFIG_FILE not in files and not read_listing(dataset_dir):
        ours = [str(PurePosixPath(f).parent) for f in files if PurePosixPath(f).name == _CONFIG_FILE]
        if inside := sorted({*ours, *lerobot}):
            raise NotADatasetError(dataset_dir, inside)
    if lerobot:  # the splits of one export, for one
        raise NotADatasetError(dataset_dir, lerobot, lerobot=True)


def _format_of(files: Iterable[str]) -> str | None:
    """The format of an export that left no record of it, from its files."""
    from resurrector.core.export import _FORMAT_BY_SUFFIX

    for name in files:
        if PurePosixPath(name).name == "features.json":
            return "rlds"
        for part in PurePosixPath(name).parts:  # a Zarr store is a folder
            if (suffix := PurePosixPath(part).suffix) in _FORMAT_BY_SUFFIX:
                return _FORMAT_BY_SUFFIX[suffix]
    return None


def _table_columns(path: Path, export_format: str) -> tuple | None:
    """What two tables must share to load as one: names and, where the file
    has them, types."""
    try:
        if export_format == "parquet":
            import pyarrow.parquet as pq

            schema = pq.read_schema(path)
            return tuple(zip(schema.names, map(str, schema.types)))
        with open(path, encoding="utf-8") as f:
            return (f.readline(),)
    except Exception:
        return None


def _table_configs(dataset_dir: Path, files: list[str], export_format: str,
                   splits: Iterable[str]) -> dict[str, dict[str, list[str]]]:
    """``{config name: {split: files}}``, one config per table a reader can
    load whole.

    ``load_dataset`` gives all files of a config one schema, and topics
    don't share one. A topic's files in several splits or bags go together
    when their columns are the same; otherwise each file is its own config.
    """
    suffix = f".{export_format}"
    splits = set(splits)
    by_name: dict[str, list[str]] = {}
    for name in files:
        if name.endswith(suffix):
            by_name.setdefault(PurePosixPath(name).stem, []).append(name)

    def split_of(name: str) -> str:
        top = name.split("/")[0]
        return re.sub(r"\W", "_", top) if top in splits else "train"

    configs: dict[str, dict[str, list[str]]] = {}
    for stem, names in by_name.items():
        columns = [_table_columns(dataset_dir / n, export_format) for n in names] if len(names) > 1 else []
        # A CSV has no types: two files can read as int and as float.
        together = len(names) == 1 or None not in columns and len(set(columns)) == 1 and export_format == "parquet"
        for name in names:
            key = stem if together else name.removesuffix(suffix).replace("/", "_")
            configs.setdefault(key, {}).setdefault(split_of(name), []).append(name)
    return configs


def _license_lines(license: str) -> list[str]:
    known = license.lower()
    if known in _HUB_LICENSES:
        return [f"license: {known}"]
    slug = re.sub(r"[^a-z0-9.]+", "-", known).strip("-") or "other"
    return ["license: other", f"license_name: {slug}"]


def build_dataset_card(
    dataset_dir: str | Path,
    repo_id: str,
    qc_summary: dict[str, Any] | None = None,
    license: str | None = None,
    task_categories: list[str] | None = None,
    extra_description: str | None = None,
) -> str:
    """Build the HuggingFace dataset-card markdown for a dataset directory.

    Pure function — no network, no filesystem writes. Reads ``manifest.json``,
    ``dataset_config.json`` and (for LeRobot datasets) ``meta/info.json``
    from the directory if present; tolerates their absence. Without a
    manifest, data files are counted from the directory itself. A LeRobot
    dataset gets episode/frame/fps rows and a feature table from
    ``meta/info.json`` (a bare ``resurrector export --preset lerobot`` dir
    has nothing else to go on) and a ``LeRobotDataset`` loading snippet.
    Parquet and CSV get ``datasets.load_dataset`` with one config per
    table; any other format gets its download and the reader for it. Topics are the ones
    the export used: a bag's own filter wins over the version's, and a bag
    with neither was exported, and is shown, with "all topics".

    Args:
        dataset_dir: Path to the materialized dataset.
        repo_id: Target HF repo, e.g. ``myorg/pick-place-v1``.
        qc_summary: Optional dict from ``QCReport.to_dict()`` — its
            ``summary`` + worst-bag info drive the Quality section.
        license: License id for the YAML frontmatter. ``None`` takes the one
            in the dataset's metadata; with neither, the card says no
            license was given.
        task_categories: HF task tags; defaults to ``["robotics"]``.
        extra_description: Free-text prepended to the body.

    Returns:
        The full card markdown (YAML frontmatter + body).
    """
    from resurrector.core.dataset_readme import loading_code
    from resurrector.core.export import listed_prefixes

    dataset_dir = user_path(dataset_dir)
    manifest = _load_json(dataset_dir / "manifest.json")
    config, metadata = read_dataset_config(dataset_dir)
    task_categories = task_categories or ["robotics"]
    # Attribution / description precedence: explicit arg > config description.
    # For re-hosted CC-BY data this is where the required credit lands.
    if extra_description is None:
        extra_description = metadata.get("description") or config.get("description")

    license = license or metadata.get("license") or config.get("license") or ""

    data_files = _data_files(dataset_dir, manifest)
    listing = read_listing(dataset_dir)  # what a plain export recorded
    # `resurrector export --preset lerobot` writes no dataset_config.json;
    # the LeRobot layout identifies itself.
    export_format = config.get("export_format") or listing.get("format") or (
        "lerobot" if _lerobot_codebase_version(dataset_dir) else _format_of(_uploaded_files(dataset_dir))
    ) or "unknown"
    if config:
        topics, n_unfiltered, n_selections = _exported_topics(config)
    else:
        topics, n_unfiltered, n_selections = list(listing.get("topics") or []), 0, 0
    # meta/info.json is what LeRobot wrote: episode/frame totals and features.
    info = _load_json(dataset_dir / "meta" / "info.json") if export_format == "lerobot" else {}
    bag_refs = config.get("bag_refs") or listing.get("bags") or []
    name = repo_id.split("/")[-1]

    # --- YAML frontmatter (what HF renders into the dataset header) ------
    # JSON strings are YAML strings: a tag such as "a: b" stays one.
    tags = list(dict.fromkeys(["robotics", "ros2", "rosbag", *map(str, metadata.get("tags") or [])]))
    fm = [
        "---",
        *(_license_lines(license) if license else []),
        "tags:",
        *[f"- {tag if re.fullmatch(r'[A-Za-z][A-Za-z0-9_-]*', tag) else json.dumps(tag)}" for tag in tags],
        "task_categories:",
    ]
    for tc in task_categories:
        fm.append(f"- {tc}")
    configs = {}
    if export_format in ("parquet", "csv"):
        configs = _table_configs(dataset_dir, _uploaded_files(dataset_dir), export_format,
                                 listing.get("splits") or _load_json(dataset_dir / "split_manifest.json").get("splits") or ())
        if configs:
            fm.append("configs:")
        for config_name, by_split in configs.items():
            fm += [f"- config_name: {json.dumps(config_name)}", "  data_files:"]
            for split, names in by_split.items():
                fm += [f"  - split: {split}", "    path:", *[f"    - {json.dumps(n)}" for n in names]]
    fm += ["---", ""]

    # --- Body -----------------------------------------------------------
    body = [
        f"# {name}",
        "",
        f"> Published with [RosBag Resurrector]"
        f"(https://github.com/vikramnagashoka/rosbag-resurrector) "
        f"on {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        "",
    ]
    if extra_description:
        body += [extra_description, ""]

    # Overview table
    overview = [("Format", f"`{export_format}`")]
    for label, key in (("Robot", "robot_type"), ("Task", "task"), ("Environment", "environment")):
        if metadata.get(key):
            overview.append((label, str(metadata[key]).replace("|", "\\|")))
    overview.append(("License", license or "none given: ask the author before you use this data"))
    # An export from before 0.10.0 left no record of its bags and topics;
    # what it holds is counted below instead of "0".
    if config or listing or not data_files:
        overview.append(("Source bags", str(len(bag_refs))))
        if n_unfiltered == 0:
            topics_cell = str(len(topics))
        elif n_unfiltered == n_selections:
            topics_cell = "all topics"
        else:
            topics_cell = (
                f"{len(topics)} listed + all topics from "
                f"{n_unfiltered} of {n_selections} bags"
            )
        overview.append(("Topics", topics_cell))
    if info.get("total_episodes") is not None:
        overview.append(("Episodes", str(info["total_episodes"])))
    if info.get("total_frames") is not None:
        overview.append(("Frames", str(info["total_frames"])))
    if info.get("fps"):
        overview.append(("Frame rate", f"{info['fps']} fps"))
    overview.append(("Data files", str(len(data_files))))
    body += [
        "## Overview",
        "",
        "| | |",
        "|---|---|",
        *[f"| {k} | {v} |" for k, v in overview],
        "",
    ]

    # Quality section (the differentiator — consumers see the grade up front)
    if qc_summary:
        summary = qc_summary.get("summary", {})
        n_err = summary.get("n_errors", 0)
        n_warn = summary.get("n_warnings", 0)
        n_bags = summary.get("n_bags", len(bag_refs))
        # Derive a coarse grade from error/warning density.
        if n_err > 0:
            grade = "D (errors present — inspect before training)"
        elif n_warn > n_bags:
            grade = "C (usable — review warnings)"
        elif n_warn > 0:
            grade = "B (good — minor warnings)"
        else:
            grade = "A (clean — no QC issues)"
        body += [
            "## Data quality",
            "",
            f"**Grade: {grade}**",
            "",
            f"- Bags checked: {n_bags}",
            f"- Errors: {n_err}",
            f"- Warnings: {n_warn}",
            "",
            "Quality assessed by `resurrector qc` before publishing "
            "(upstream bag-side checks: schema drift, rate anomalies, "
            "coverage gaps, message drops).",
            "",
        ]

    # Topics
    if topics:
        body += ["## Topics", ""]
        # Which file is which topic's: a_b_2.parquet can be /a_b.
        files_of: dict[str, list[str]] = {}
        for table, t in (listing.get("tables") or {}).items():
            if (dataset_dir / table).exists():
                files_of.setdefault(t, []).append(table)
        prefixes = listed_prefixes(listing)
        for t in topics[:50]:
            files = files_of.get(t, [])
            where = ", ".join(f"`{f}`" for f in files[:3]) + (f" and {len(files) - 3} more" if len(files) > 3 else "")
            body.append(f"- `{t}`" + (f": {where}" if where else f": columns `{prefixes[t]}…`" if t in prefixes else ""))
        if len(topics) > 50:
            body.append(f"- … and {len(topics) - 50} more")
        if n_unfiltered:
            body.append(
                f"- plus every topic in {n_unfiltered} of {n_selections} "
                "source bags (no topic filter)"
            )
        body.append("")

    features = info.get("features")
    if isinstance(features, dict):
        rows = [
            f"| `{key}` | {ft.get('dtype', '?')} | {_shape_str(ft.get('shape', '?'))} |"
            for key, ft in features.items()
            if key not in _LEROBOT_INDEX_FEATURES and isinstance(ft, dict)
        ]
        if rows:
            body += [
                "## Features",
                "",
                "| Feature | Type | Shape |",
                "|---|---|---|",
                *rows,
                "",
            ]

    if metadata.get("citation"):
        body += ["## Citation", "", "```", str(metadata["citation"]).strip(), "```", ""]

    # Load snippet. A LeRobot v3 dataset (episode metadata, MP4 cameras)
    # isn't a plain HF table; LeRobot's own loader is the way in.
    download = f'folder = Path(snapshot_download("{repo_id}", repo_type="dataset"))'
    if export_format == "lerobot":
        load = [
            "from lerobot.datasets.lerobot_dataset import LeRobotDataset",
            f'ds = LeRobotDataset("{repo_id}")',
        ]
    elif export_format in ("parquet", "csv"):
        load = ["from datasets import load_dataset"]
        if len(configs) < 2:
            load.append(f'ds = load_dataset("{repo_id}")')
        else:
            first, *others = configs
            load.append(f'ds = load_dataset("{repo_id}", {json.dumps(first)})')
            shown = ", ".join(others[:20]) + (f" and {len(others) - 20} more" if len(others) > 20 else "")
            load.append(f"# also: {shown}")
    else:
        load = loading_code(export_format, download, (
            "from pathlib import Path", "from huggingface_hub import snapshot_download",
        )) or ["from pathlib import Path", "from huggingface_hub import snapshot_download", download]
    body += [
        "## Loading",
        "",
        "```python",
        *load,
        "```",
        "",
        "---",
        "",
        "*Card auto-generated. Edit freely — re-publishing overwrites it.*",
    ]

    return "\n".join(fm + body)


def publish_dataset(
    dataset_dir: str | Path,
    repo_id: str,
    token: str | None = None,
    private: bool = False,
    qc_summary: dict[str, Any] | None = None,
    license: str | None = None,
    dry_run: bool = False,
    extra_description: str | None = None,
) -> PublishResult:
    """Publish a dataset directory to the HuggingFace Hub.

    Builds the dataset card, writes it as ``README.md`` into the directory,
    and uploads the folder, with bag names in place of their local paths.
    Files an earlier publish put in the repo and this one doesn't have are
    removed from it; nothing else there is. A LeRobot dataset's repo is then tagged
    with its codebase version (e.g. ``v3.0``), which ``LeRobotDataset``
    requires before it will load from the Hub. With ``dry_run=True`` it does
    everything except the network calls (checks the repo id, writes the
    card, lists the files) so the flow is verifiable offline.

    Args:
        dataset_dir: Materialized dataset directory.
        repo_id: Target repo, e.g. ``myorg/pick-place-v1``.
        token: HF token. If None, ``huggingface_hub`` falls back to the
            cached login / ``HF_TOKEN`` env var.
        private: Create the repo private.
        qc_summary: Optional ``QCReport.to_dict()`` for the quality section.
        license: License id. ``None`` takes the one in the dataset's metadata,
            if it has one.
        dry_run: Skip the upload (card is still written locally).

    Returns:
        :class:`PublishResult`.

    Raises:
        FileNotFoundError: dataset_dir doesn't exist.
        InvalidRepoIdError: ``repo_id`` isn't ``owner/name`` (a ``ValueError``).
        NotADatasetError: The folder has no data in it, or holds datasets in
            folders of their own (a ``ValueError``). Nothing is written.
        PublishError: The Hub refused the upload (no token, no write
            access) or can't be reached.
        ImportError: huggingface_hub not installed (only when not dry_run).
    """
    check_repo_id(repo_id)
    dataset_dir = user_path(dataset_dir)
    if not dataset_dir.is_dir():
        raise FileNotFoundError(f"Dataset directory not found: {dataset_dir}")
    check_dataset_dir(dataset_dir)

    card = build_dataset_card(
        dataset_dir, repo_id, qc_summary=qc_summary, license=license,
        extra_description=extra_description,
    )
    card_path = dataset_dir / "README.md"
    # The card carries user-written descriptions; the locale default
    # (cp1252 on Windows) can't encode most non-Latin text.
    card_path.write_text(card, encoding="utf-8")
    note_written(card_path)

    config, metadata = read_dataset_config(dataset_dir)
    files = _uploaded_files(dataset_dir)
    cleaned = _without_paths(dataset_dir, files)
    result = PublishResult(
        repo_id=repo_id, url=f"https://huggingface.co/datasets/{repo_id}", card_path=str(card_path),
        n_files=len(files), dry_run=dry_run, files=files,
        license=license or metadata.get("license") or config.get("license") or "",
        without_paths=sorted(cleaned),
    )
    if dry_run:
        return result

    try:
        from huggingface_hub import HfApi
    except ImportError:
        from resurrector.core.exceptions import MissingExtraError
        raise MissingExtraError("publish", "Publishing", "the huggingface_hub package")

    try:
        api = HfApi(token=token)
        api.create_repo(
            repo_id=repo_id, repo_type="dataset",
            private=private, exist_ok=True,
        )
        there = _repo_files(api, repo_id)
        ours = _published_before(api, repo_id) if _RECORD in there else {}
        result.removed = sorted(f for f, blob in ours.items() if f not in files and there.get(f) == blob)
        result.left = sorted(f for f in there if f not in files and f not in result.removed and f != _RECORD
                             and _is_data(f))
        api.upload_folder(
            folder_path=str(dataset_dir),
            repo_id=repo_id,
            repo_type="dataset",
            ignore_patterns=[*_NOT_UPLOADED, *map(glob.escape, cleaned)],
            delete_patterns=[glob.escape(f) for f in result.removed] or None,
        )
        for name, content in cleaned.items():
            _upload_bytes(api, repo_id, name, content)
        there = _repo_files(api, repo_id)
        _upload_bytes(api, repo_id, _RECORD,
                      json.dumps({"files": {f: there[f] for f in files if f in there}}, indent=1).encode())
        codebase_version = _lerobot_codebase_version(dataset_dir)
        if codebase_version:
            _tag_codebase_version(api, repo_id, codebase_version)
    except Exception as e:
        message = _hub_problem(e, repo_id, token)
        if message is None:
            raise
        raise PublishError(message) from e
    return result


def _upload_bytes(api: Any, repo_id: str, name: str, content: bytes) -> None:
    api.upload_file(path_or_fileobj=content, path_in_repo=name, repo_id=repo_id, repo_type="dataset")


def _repo_files(api: Any, repo_id: str) -> dict[str, str]:
    """``{path: id of its content}`` for every file in the Hub repo."""
    tree = api.list_repo_tree(repo_id, recursive=True, repo_type="dataset")
    return {f.path: f.blob_id for f in tree if hasattr(f, "blob_id")}  # the others are folders


def _published_before(api: Any, repo_id: str) -> dict[str, str]:
    """What the last publish recorded in the repo, in the shape of
    :func:`_repo_files`."""
    path = api.hf_hub_download(repo_id, _RECORD, repo_type="dataset")
    files = _load_json(Path(path)).get("files")
    return files if isinstance(files, dict) else {}


def _without_paths(dataset_dir: Path, files: Iterable[str]) -> dict[str, bytes]:
    """The files that name a bag by its local path, as they go up: with its
    name there instead."""
    about = [f for f in files if PurePosixPath(f).suffix in _ABOUT_SUFFIXES]
    names: dict[str, str] = {}
    cleaned = {}
    for name in about:
        if PurePosixPath(name).name == _CONFIG_FILE:
            config, paths = _config_without_paths(dataset_dir / name)
            names |= {p: _bag_name(p) for p in paths}
            cleaned[name] = config
    # The longest first: one bag's path may start with another's.
    paths = sorted(names, key=len, reverse=True)
    for name in about:
        # A Windows path has its backslashes doubled in JSON.
        old = cleaned.get(name) or (dataset_dir / name).read_bytes()
        new = old
        for path in paths:
            for written in {path, json.dumps(path)[1:-1], json.dumps(path, ensure_ascii=False)[1:-1]}:
                new = new.replace(written.encode(), names[path].encode())
        if new != old:
            cleaned[name] = new
    return cleaned


def _config_without_paths(path: Path) -> tuple[bytes, list[str]]:
    """A ``dataset_config.json`` with each bag's name in place of its path,
    and the paths."""
    raw = _load_json(path)
    config = raw["config"] if isinstance(raw.get("config"), dict) else raw
    refs, paths = [], []
    for ref in config.get("bag_refs") or []:
        named = ref.get("path") if isinstance(ref, dict) else ref
        if isinstance(named, str):
            paths.append(named)
            ref = {**ref, "path": _bag_name(named)} if isinstance(ref, dict) else _bag_name(named)
        refs.append(ref)
    if refs:
        config["bag_refs"] = refs
    return json.dumps(raw, indent=2).encode(), [p for p in paths if _bag_name(p) != p]


def _bag_name(path: str) -> str:
    # The config may have been written on Windows.
    return re.split(r"[/\\]", str(path).rstrip("/\\"))[-1]


def _hub_problem(e: Exception, repo_id: str, token: str | None) -> str | None:
    """What to do about a failed upload, or None if ``e`` isn't the Hub's
    or the network's doing."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    if status == 401 or type(e).__name__ == "LocalTokenNotFoundError":
        if token or _saved_token():
            return ("Hugging Face didn't accept your token. Make a new one with write access at "
                    "https://huggingface.co/settings/tokens, then run `hf auth login` or set HF_TOKEN.")
        return "There is no Hugging Face token. Run `hf auth login`, or set HF_TOKEN."
    if status == 403:
        return (f"Your Hugging Face token can't write to {repo_id}. Check the owner's name, and that the "
                f"token has write access.")
    if type(e).__module__.split(".")[0] not in ("huggingface_hub", "httpx", "httpcore", "requests"):
        return None
    reason = (str(e).strip().splitlines() or [type(e).__name__])[0]
    return f"The upload to {repo_id} failed: {reason}. Run the same command to try again."


def _saved_token() -> str | None:
    try:
        from huggingface_hub import get_token

        return get_token()
    except Exception:
        return None
