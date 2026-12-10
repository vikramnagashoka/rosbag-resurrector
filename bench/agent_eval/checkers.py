"""Grade an agent's ANSWER line, or the file a task told it to write.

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
- ``parquet_sync``: a Parquet file whose row count and value column match.
- ``lerobot``: a folder LeRobotDataset loads, with the expected frame
  count and a camera plus a state feature. Loading needs a Python with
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
from pathlib import Path
from typing import Any

_ANSWER = re.compile(r"^\W*ANSWER\W*:\s*(.*?)\s*$", re.IGNORECASE)
# A value: quoted, a number with thousands separators (3,734), or a run up to a space, comma or semicolon.
_PAIR = re.compile(r"([A-Za-z_][\w]*)\s*=\s*(\"[^\"]*\"|'[^']*'|[-+]?\d{1,3}(?:,\d{3})+(?:\.\d+)?(?!\d)|[^\s,;]+)")
_THOUSANDS = re.compile(r"(?<=\d),(?=\d{3}(?!\d))")
_NUM = re.compile(r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?")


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


def _num(s: Any) -> float | None:
    if isinstance(s, (int, float)) and not isinstance(s, bool):
        return float(s)
    m = _NUM.search(_THOUSANDS.sub("", str(s)))
    return float(m.group(0)) if m else None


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
        n = _num(got)
        return n is not None and n == int(want) and float(n).is_integer(), f"{got} vs {want}"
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
    start = answer.find("[")
    if start < 0:
        return None
    try:
        data = json.loads(answer[start:answer.rfind("]") + 1])
    except ValueError:
        return None
    if not isinstance(data, list) or not all(isinstance(p, list) and len(p) == 2 for p in data):
        return None
    try:
        return [[float(a), float(b)] for a, b in data]
    except (TypeError, ValueError):
        return None


def check_intervals(answer: str, expected: dict, spec: dict) -> tuple[bool, str]:
    got = parse_intervals(answer)
    want = expected["intervals"]
    if got is None:
        return False, "not a JSON list of [start, end] pairs"
    if len(got) != len(want):
        return False, f"{len(got)} intervals vs {len(want)}"
    tol = float(spec.get("abs", 0.01))
    for i, (g, w) in enumerate(zip(sorted(got), want)):
        # "not <=" so a NaN (json reads NaN) fails: every comparison with NaN is False.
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

    The prompt fixes the path and which value must be a column, not column
    names (Resurrector names it ``/imu/data__linear_acceleration.x``, a
    script may name it anything with linear_acceleration and x in it). With
    several candidates, the one with imu in its name wins.
    """
    import pyarrow.parquet as pq

    path = workspace / spec["path"]
    if not path.is_file():
        return False, f"{spec['path']} was not written"
    try:
        table = pq.read_table(path)
    except Exception as e:  # noqa: BLE001 - any unreadable file fails the task
        return False, f"{spec['path']} isn't readable Parquet: {type(e).__name__}: {e}"
    pat = re.compile(spec["column"], re.IGNORECASE)
    cols = [c for c in table.column_names if pat.search(c)]
    if len(cols) > 1:
        cols = [c for c in cols if "imu" in c.lower()] or cols
    if not cols:
        return False, f"no column matches /{spec['column']}/ in {table.column_names}"
    if table.num_rows != expected["rows"]:
        return False, f"{table.num_rows} rows vs {expected['rows']}"
    got = table.column(cols[0]).to_pylist()
    want = expected["values"]
    rel = float(spec.get("rel", 1e-9))
    for i, (g, w) in enumerate(zip(got, want)):
        try:
            same = g is not None and math.isclose(float(g), w, rel_tol=rel, abs_tol=1e-12)
        except (TypeError, ValueError):
            return False, f"row {i}: {cols[0]}={g!r} isn't a number"
        if not same:
            return False, f"row {i}: {cols[0]}={g} vs {w}"
    return True, f"{table.num_rows} rows, {cols[0]} matches"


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
        p = subprocess.run([python, "-c", LEROBOT_PROBE, str(path)], capture_output=True, text=True,
                           timeout=timeout, env={"HF_HUB_OFFLINE": "1", "PATH": "/usr/bin:/bin"})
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
    if frames is None or abs(frames - expected["frames"]) > tol:
        notes.append(f"{info.get('frames')} frames vs {expected['frames']} (+/-{tol})")
    fps = info.get("fps")
    if fps is not None and fps != expected["fps"]:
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
        return judge_lerobot(info, expected, spec)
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
