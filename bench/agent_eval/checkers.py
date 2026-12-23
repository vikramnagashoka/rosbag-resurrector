"""Grade an agent's ANSWER line and any file a task told it to write.

Every prompt ends with "Finish with one line: `ANSWER: ...`" in a fixed
format, so grading is deterministic: no model judges another model. The
check kinds (``check.kind`` in tasks.yaml):

- ``fields``: ``key=value`` pairs, each with its own rule (``exact``,
  ``exact_int``, ``number`` with ``abs`` or ``rel`` tolerance). A key
  given twice with different values is a hedge and fails. ``3,734`` reads
  as 3734.
- ``number``: one number with ``abs`` or ``rel`` tolerance.
- ``intervals``: a JSON list of ``[start, end]`` pairs; the same count, and
  each pair within ``abs`` of the expected one, in time order.
- ``set``: comma-separated items, compared as a set.
- ``regex``: the answer must match ``pattern``.
- ``utc_time``: an ISO 8601 time within ``abs`` seconds.
- ``parquet_sync``: a Parquet file whose row count and value column match,
  and an answer reporting the number of rows written.
- ``lerobot``: a folder LeRobotDataset loads, with the expected frame
  count, fps, camera and state features, and an answer reporting the
  actual number of frames loaded. Loading needs a Python with
  lerobot (the Resurrector arm's venv), so it runs in a subprocess.

A check returns ``(ok, detail)``; ``detail`` says what differed, in one line.
Anything the agent wrote that can't be read (a string where a number goes,
a list column, a feature without a dtype) is a wrong answer, not a crash.
"""

from __future__ import annotations

import json
import math
import re
import subprocess
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

_ANSWER = re.compile(r"^\W*ANSWER\W*:\s*(.*?)\s*$", re.IGNORECASE)
# Keep comma-separated numeric tokens intact, including malformed ones, so
# n=1,2 cannot pass for n=1. A comma before another key still separates fields.
_PAIR = re.compile(r"""([A-Za-z_][\w]*)\s*=\s*("[^"]*"|'[^']*'|(?:[^\s,;]|,(?=\d))+)""")
_NUM = re.compile(r"[-+]?(?:(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")


def parse_answer(text: str | None) -> str | None:
    """The text after the last ``ANSWER:`` line, with markdown wrapping removed."""
    if not text:
        return None
    found = None
    for line in text.splitlines():
        m = _ANSWER.match(line.strip().strip("`*_ "))
        if m:
            found = m.group(1)
    if found is None:
        return None
    return found.strip().strip("`*_ ").strip()


def _decimal(s: Any) -> Decimal | None:
    """One complete numeric token. Preserve precision for exact message counts."""
    token = str(s).strip().strip("`")
    if not _NUM.fullmatch(token):
        return None
    try:
        return Decimal(token.replace(",", ""))
    except InvalidOperation:
        return None


def _num(s: Any) -> float | None:
    value = _decimal(s)
    if value is None:
        return None
    n = float(value)
    return n if math.isfinite(n) else None


def _close(got: float, want: float, rule: dict) -> bool:
    if "abs" in rule:
        return abs(got - want) <= float(rule["abs"]) + 1e-12
    rel = float(rule.get("rel", 0.0))
    return abs(got - want) <= rel * abs(want) + 1e-12


def check_value(got: Any, want: Any, rule: dict) -> tuple[bool, str]:
    kind = rule.get("kind", "exact")
    if kind == "exact":
        g = str(got).strip().strip("'\"`")
        return g == str(want), f"{g!r} vs {want!r}"
    if kind == "exact_int":
        return _decimal(got) == int(want), f"{got} vs {want}"
    if kind == "number":
        n = _num(got)
        if n is None:
            return False, f"no number in {got!r}"
        return _close(n, float(want), rule), f"{n} vs {want}"
    raise ValueError(f"unknown value rule {kind!r}")


def parse_fields(answer: str) -> dict[str, str]:
    return {k: v[-1] for k, v in parse_fields_all(answer).items()}


def parse_fields_all(answer: str) -> dict[str, list[str]]:
    """Every value given for each key, in order."""
    out: dict[str, list[str]] = {}
    for k, v in _PAIR.findall(answer):
        out.setdefault(k, []).append(v.strip("'\""))
    return out


def check_fields(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    # A second guess outside a key=value token ("n=3 or 4") cannot
    # disappear just because the first token would grade correctly.
    if _PAIR.sub("", answer).strip(" \t,;"):
        return False, "unexpected text outside key=value fields"
    every = parse_fields_all(answer)
    ok, notes = True, []
    for key, rule in spec["fields"].items():
        if key not in every:
            ok = False
            notes.append(f"{key} missing")
            continue
        if len(set(every[key])) > 1:
            ok = False
            notes.append(f"{key} given twice: {every[key][:4]}")
            continue
        good, why = check_value(every[key][0], expected[key], rule)
        ok &= good
        if not good:
            notes.append(f"{key}: {why}")
    return ok, "; ".join(notes) or "all fields match"


def parse_intervals(answer: str) -> list[list[float]] | None:
    try:
        data = json.loads(answer)
        if not isinstance(data, list):
            return None
        for pair in data:
            if not isinstance(pair, list) or len(pair) != 2:
                return None
            if not all(type(v) in (int, float) and math.isfinite(v) for v in pair):
                return None
        return [[float(a), float(b)] for a, b in data]
    except (ValueError, OverflowError, RecursionError):
        return None


def check_intervals(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    got = parse_intervals(answer)
    want = expected["intervals"]
    if got is None:
        return False, "not a JSON list of [start, end] pairs"
    if len(got) != len(want):
        return False, f"{len(got)} intervals vs {len(want)}"
    tol = float(spec.get("abs", 0.01))
    for i, (g, w) in enumerate(zip(got, want)):
        if g[0] > g[1] or (i and g[0] < got[i - 1][1]):
            return False, f"interval {i} out of order: {g}"
        if not (abs(g[0] - w[0]) <= tol + 1e-12 and abs(g[1] - w[1]) <= tol + 1e-12):
            return False, f"interval {i}: {g} vs {w}"
    return True, f"{len(got)} intervals match"


def check_set(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    got = {s.strip().strip("'\"`") for s in answer.split(",") if s.strip()}
    want = set(expected[spec.get("key", "items")])
    return got == want, f"{sorted(got)} vs {sorted(want)}"


def check_regex(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    return bool(re.fullmatch(spec["pattern"], answer)), f"{answer!r} vs /{spec['pattern']}/"


_ISO = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:?\d{2})?")


def check_utc_time(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    """An ISO 8601 time within ``abs`` seconds. Parsed by hand: Python 3.10's
    fromisoformat rejects ``Z`` and fractions that aren't 3 or 6 digits."""
    m = _ISO.search(answer)
    if not m:
        return False, f"no ISO 8601 time in {answer!r}"
    date, clock, frac, tz = m.groups()
    try:
        t = datetime.strptime(f"{date}T{clock}", "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return False, f"unparseable time {m.group(0)!r}"
    seconds = t.timestamp() + (float(frac) if frac else 0.0)
    if tz and tz != "Z":  # no offset means UTC, which the prompt asks for
        sign = -1 if tz[0] == "-" else 1
        hh, mm = int(tz[1:3]), int(tz[-2:])
        seconds -= sign * (hh * 3600 + mm * 60)
    diff = abs(seconds - expected["ns"] / 1e9)
    return diff <= float(spec.get("abs", 1.0)), f"{m.group(0)} is {diff:.3f} s from {expected['utc']}"


def check_parquet_sync(answer: str, expected: dict, spec: dict, workspace: Path) -> tuple[bool, str]:
    """Row count and the value column of the synced table the prompt asked for.

    The pilot accepts several names for the IMU field. A task that
    prescribes a numeric column by name uses ``column_name`` instead.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = workspace / spec["path"]
    if not path.is_file():
        return False, f"{spec['path']} was not written"
    try:
        # Reject a wrong row count before loading any data. Read only the
        # column the task asks for, even if the export includes whole topics.
        with pq.ParquetFile(path) as file:
            rows = file.metadata.num_rows
            if rows != expected["rows"]:
                return False, f"{rows} rows vs {expected['rows']}"
            schema = file.schema_arrow
            if "column_name" in spec:
                column = spec["column_name"]
                if schema.get_field_index(column) < 0:
                    return False, f"expected exactly one column named {column}"
                dtype = schema.field(column).type
                if not (pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype)):
                    return False, f"{column} must be numeric, got {dtype}"
            else:
                pat = re.compile(spec["column"], re.IGNORECASE)
                cols = [c for c in schema.names if pat.search(c)]
                if not cols:
                    return False, f"no column matches /{spec['column']}/ in {schema.names}"
                column = next((c for c in cols if "imu" in c.lower()), cols[0])
            got = file.read(columns=[column]).column(column).to_pylist()
    except Exception as e:  # noqa: BLE001 - any unreadable file fails the task
        return False, f"{spec['path']} isn't readable Parquet: {type(e).__name__}: {e}"
    want = expected["values"]
    rel = float(spec.get("rel", 1e-9))
    for i, (g, w) in enumerate(zip(got, want)):
        try:
            same = g is not None and math.isclose(float(g), w, rel_tol=rel, abs_tol=1e-12)
        except (TypeError, ValueError):
            return False, f"row {i}: {column}={g!r} isn't a number"
        if not same:
            return False, f"row {i}: {column}={g} vs {w}"
    if _decimal(answer) != rows:
        return False, f"ANSWER must report the {rows} rows written, got {answer!r}"
    return True, f"{rows} rows, {column} matches"


LEROBOT_PROBE = r"""
import json, sys
from pathlib import Path
from lerobot.datasets.lerobot_dataset import LeRobotDataset
root = Path(sys.argv[1])
ds = LeRobotDataset(repo_id=f"local/{root.name}", root=root)
feats = {k: {"dtype": v.get("dtype"), "shape": list(v.get("shape") or [])} for k, v in ds.meta.features.items()}
print(json.dumps({"frames": int(ds.num_frames), "fps": ds.meta.fps, "features": feats}))
"""


def probe_lerobot(path: Path, python: str, timeout: float = 300.0) -> dict | str:
    """Load ``path`` with LeRobotDataset in ``python``; the summary dict, or an error string."""
    try:
        # LeRobotDataset needs a writable lock even offline. Keep it separate
        # from the user's Hugging Face cache and the agent's answer directory.
        with TemporaryDirectory(prefix="agent-eval-hf-") as cache:
            env = {"HF_HOME": cache, "HF_HUB_OFFLINE": "1", "PATH": "/usr/bin:/bin"}
            p = subprocess.run([python, "-c", LEROBOT_PROBE, str(path)], capture_output=True, text=True,
                               timeout=timeout, env=env)
    except (OSError, subprocess.SubprocessError) as e:
        return f"probe failed: {e}"
    if p.returncode != 0:
        tail = (p.stderr.strip().splitlines() or ["(no stderr)"])[-1]
        return f"LeRobotDataset can't load it: {tail}"
    try:
        return json.loads(p.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return f"probe printed no JSON: {p.stdout[-200:]!r}"


def judge_lerobot(info: dict, expected: dict, spec: dict) -> tuple[bool, str]:
    """Frame count within ``frames_abs``, a camera feature, and a numeric state feature."""
    feats = info.get("features")
    feats = {k: v if isinstance(v, dict) else {} for k, v in feats.items()} if isinstance(feats, dict) else {}
    dtype = {k: str(v.get("dtype") or "") for k, v in feats.items()}
    visual = [k for k, d in dtype.items() if d in ("image", "video")]
    state = [k for k, d in dtype.items()
             if d.startswith(("float", "int")) and k not in ("timestamp", "frame_index", "episode_index", "index",
                                                             "task_index")]
    notes = []
    tol = int(spec.get("frames_abs", 1))
    frames = _num(info.get("frames"))
    if frames is None or not frames.is_integer() or abs(frames - expected["frames"]) > tol:
        notes.append(f"{info.get('frames')} frames vs {expected['frames']} (+/-{tol})")
    fps = info.get("fps")
    n = _num(fps)
    if n is None or not math.isclose(n, expected["fps"]):
        notes.append(f"fps {fps} vs {expected['fps']}")
    if not visual:
        notes.append("no image or video feature (the camera)")
    if not state:
        notes.append("no numeric state feature (the joint states)")
    return not notes, "; ".join(notes) or f"{info.get('frames')} frames, cameras {visual}, state {state}"


def check(task: dict, answer_text: str | None, expected: dict, workspace: Path,
          lerobot_python: str | None = None) -> tuple[bool, str]:
    """Grade one run: ``(ok, detail)``."""
    spec = task["check"]
    kind = spec["kind"]
    answer = parse_answer(answer_text)
    if kind == "parquet_sync":
        return check_parquet_sync(answer or "", expected, spec, workspace)
    if kind == "lerobot":
        root = workspace / spec["path"]
        if not root.is_dir():
            return False, f"{spec['path']} was not written"
        if not lerobot_python:
            return False, "no Python with lerobot to load the dataset (build the resurrector env)"
        info = probe_lerobot(root, lerobot_python)
        if isinstance(info, str):
            return False, info
        ok, detail = judge_lerobot(info, expected, spec)
        if ok and _decimal(answer) != _decimal(info["frames"]):
            return False, f"ANSWER must report the {info['frames']} frames written, got {answer!r}"
        return ok, detail
    if answer is None:
        return False, "no ANSWER line"
    if kind == "fields":
        return check_fields(answer, expected, spec)
    if kind == "number":
        n = _num(answer)
        if n is None:
            return False, f"no number in {answer!r}"
        return _close(n, float(expected[spec.get("key", "value")]), spec), f"{n} vs {expected}"
    if kind == "intervals":
        return check_intervals(answer, expected, spec)
    if kind == "set":
        return check_set(answer, expected, spec)
    if kind == "regex":
        return check_regex(answer, expected, spec)
    if kind == "utc_time":
        return check_utc_time(answer, expected, spec)
    raise ValueError(f"unknown check kind {kind!r}")
