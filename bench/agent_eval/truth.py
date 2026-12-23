"""Expected answers, computed from the bag files so no answer is typed by hand.

Reads with the ``mcap`` reader and ``mcap-ros2-support`` only, never
Resurrector: the eval grades Resurrector's arms, so its ground truth can't
come from Resurrector's own parser. ``crosscheck`` re-reads each real-bag answer's
window with ``rosbags`` as a second, independent reader.

Times are seconds from the bag's first message log time (the summary's
``message_start_time``), which is what every task prompt defines. Each
task in tasks.yaml names a function here and its arguments under
``truth:``; ``answer(task, bags)`` runs it. Answers for real bags take a
pass over a multi-GB file, so they're cached on disk, keyed by the task's
truth spec, the bag's size and mtime, and this file's text (a change to any
truth function recomputes every answer).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable

import numpy as np

TRUTH_FNS: dict[str, Callable[..., dict[str, Any]]] = {}

SEP = "=" * 80


def _truth(fn):
    TRUTH_FNS[fn.__name__] = fn
    return fn


# ---------------------------------------------------------------- reading


def _reader(f, decode: bool = False):
    from mcap.reader import make_reader

    if decode:
        from mcap_ros2.decoder import DecoderFactory

        return make_reader(f, decoder_factories=[DecoderFactory()])
    return make_reader(f)


@lru_cache(maxsize=32)
def _summary_cached(path: str, size: int, mtime: int) -> tuple[int, int, dict[str, int]]:
    with open(path, "rb") as f:
        s = _reader(f).get_summary()
    counts = {}
    for cid, ch in s.channels.items():
        counts[ch.topic] = counts.get(ch.topic, 0) + s.statistics.channel_message_counts.get(cid, 0)
    return s.statistics.message_start_time, s.statistics.message_end_time, counts


def _stat(path: Path) -> tuple[str, int, int]:
    st = Path(path).stat()
    return str(path), st.st_size, st.st_mtime_ns


def bag_start_ns(path: Path) -> int:
    """The bag's first message log time, in ns: time zero for every task."""
    return _summary_cached(*_stat(path))[0]


def topic_counts(path: Path) -> dict[str, int]:
    return dict(_summary_cached(*_stat(path))[2])


def log_times(path: Path, topics: list[str] | None = None) -> dict[str, np.ndarray]:
    """Sorted log times (ns) per topic, without decoding payloads."""
    out: dict[str, list[int]] = {}
    with open(path, "rb") as f:
        for _schema, channel, message in _reader(f).iter_messages(topics=topics, log_time_order=False):
            out.setdefault(channel.topic, []).append(message.log_time)
    return {t: np.sort(np.asarray(v, dtype=np.int64)) for t, v in out.items()}


_INDEX = re.compile(r"^(.*)\[(\d+)\]$")


def get_field(msg: Any, field_path: str) -> Any:
    """``linear_acceleration.x`` or ``position[0]`` from a decoded message."""
    obj = msg
    for part in field_path.split("."):
        m = _INDEX.match(part)
        if m:
            obj = getattr(obj, m.group(1))[int(m.group(2))]
        else:
            obj = getattr(obj, part)
    return obj


def field_values(path: Path, topic: str, field_path: str, decoder: Callable | None = None,
                 start_ns: int | None = None, end_ns: int | None = None) -> tuple[np.ndarray, np.ndarray]:
    """``(log_times_ns, values)`` of one field, decoded by mcap_ros2 (or ``decoder``)."""
    ts, vals = [], []
    with open(path, "rb") as f:
        if decoder is None:
            it = ((m.log_time, d) for _s, _c, m, d in _reader(f, decode=True).iter_decoded_messages(
                topics=[topic], start_time=start_ns, end_time=end_ns, log_time_order=False))
        else:
            it = ((m.log_time, decoder(m.data)) for _s, _c, m in _reader(f).iter_messages(
                topics=[topic], start_time=start_ns, end_time=end_ns, log_time_order=False))
        for t, msg in it:
            ts.append(t)
            vals.append(float(get_field(msg, field_path)))
    order = np.argsort(np.asarray(ts, dtype=np.int64), kind="stable")
    return np.asarray(ts, dtype=np.int64)[order], np.asarray(vals, dtype=np.float64)[order]


def msg_folder_decoder(path: Path, topic: str, msg_dir: Path) -> Callable:
    """A decoder for a topic whose bag schema mcap_ros2 can't read (``ros2idl``).

    Builds the ros2msg text from the ``.msg`` file in ``msg_dir``
    (``<pkg>/msg/<Type>.msg``) plus every dependency block (``MSG: ...``)
    found in the bag's other ros2msg schemas, e.g. std_msgs/Header. That's
    the same information the agent has: the bag and the .msg folder.
    """
    from mcap_ros2._dynamic import generate_dynamic

    with open(path, "rb") as f:
        s = _reader(f).get_summary()
    schema = next(s.schemas[ch.schema_id] for ch in s.channels.values() if ch.topic == topic)
    pkg, _, name = schema.name.split("/")
    text = (Path(msg_dir) / pkg / "msg" / f"{name}.msg").read_text()
    deps: dict[str, str] = {}
    for other in s.schemas.values():
        if other.encoding != "ros2msg":
            continue
        for block in other.data.decode().split(SEP)[1:]:
            head, _, body = block.strip("\n").partition("\n")
            if head.startswith("MSG: "):
                deps.setdefault(head[5:].strip(), body)
    full = text + "".join(f"{SEP}\nMSG: {k}\n{v}\n" for k, v in deps.items())
    return generate_dynamic(schema.name, full)[schema.name]


def _sec(ns: int | np.integer, t0: int) -> float:
    return round((int(ns) - t0) / 1e9, 6)


def _gaps(ts: np.ndarray, factor: float) -> np.ndarray:
    """Indices i where ts[i+1] - ts[i] > factor x the median interval."""
    if len(ts) < 3:
        return np.array([], dtype=int)
    d = np.diff(ts)
    return np.nonzero(d > factor * np.median(d))[0]


# ---------------------------------------------------------------- task answers


@_truth
def drop_window(path: Path, factor: float = 1.5, **_) -> dict[str, Any]:
    """The one topic with drops, from the message before its first drop to the one after its last.

    A drop is an interval between consecutive messages longer than
    ``factor`` x that topic's median interval.
    """
    t0 = bag_start_ns(path)
    hits = {}
    for topic, ts in log_times(path).items():
        g = _gaps(ts, factor)
        if len(g):
            hits[topic] = (ts[g[0]], ts[g[-1] + 1])
    if len(hits) != 1:
        raise ValueError(f"expected exactly one topic with drops, found {sorted(hits)}")
    (topic, (a, b)), = hits.items()
    return {"topic": topic, "start": _sec(a, t0), "end": _sec(b, t0)}


@_truth
def threshold_intervals(path: Path, topic: str, field: str, threshold: float, absolute: bool = True,
                        **_) -> dict[str, Any]:
    """Maximal runs of consecutive messages where (|field| or field) > threshold, as [first, last] times."""
    t0 = bag_start_ns(path)
    ts, v = field_values(path, topic, field)
    m = (np.abs(v) if absolute else v) > threshold
    edges = np.diff(np.concatenate([[0], m.astype(np.int8), [0]]))
    starts, ends = np.nonzero(edges == 1)[0], np.nonzero(edges == -1)[0] - 1
    return {"intervals": [[_sec(ts[a], t0), _sec(ts[b], t0)] for a, b in zip(starts, ends)]}


@_truth
def stall(path: Path, **_) -> dict[str, Any]:
    """The topic with the longest silence relative to its median interval, and its last message before it."""
    t0 = bag_start_ns(path)
    best = None
    for topic, ts in log_times(path).items():
        if len(ts) < 3:
            continue
        d = np.diff(ts)
        i = int(np.argmax(d))
        ratio = d[i] / np.median(d)
        if best is None or ratio > best[0]:
            best = (ratio, topic, ts[i])
    ratio, topic, last = best
    if ratio < 5:
        raise ValueError(f"no stall: the longest silence is {ratio:.1f}x {topic}'s median interval")
    return {"topic": topic, "stall": _sec(last, t0)}


@_truth
def first_gap(path: Path, topic: str, factor: float = 3.0, **_) -> dict[str, Any]:
    """Times of the last message before and the first after the topic's first gap."""
    t0 = bag_start_ns(path)
    ts = log_times(path, [topic])[topic]
    g = _gaps(ts, factor)
    if not len(g):
        raise ValueError(f"{topic} has no gap over {factor}x its median interval")
    return {"before": _sec(ts[g[0]], t0), "after": _sec(ts[g[0] + 1], t0)}


@_truth
def sync_nearest(path: Path, anchor: str, other: str, field: str, tolerance_ms: float, **_) -> dict[str, Any]:
    """Nearest-neighbour sync of ``other`` onto ``anchor``'s times, ties to the later sample.

    One row per anchor message with a match within the tolerance; each row
    carries the matched message's ``field``. The tie rule is Resurrector's
    documented one (CLAUDE.md, streaming sync) and the prompt states it.
    """
    a = log_times(path, [anchor])[anchor]
    ts, vals = field_values(path, other, field)
    tol = int(round(tolerance_ms * 1e6))
    rows = []
    for t in a:
        j = int(np.searchsorted(ts, t, side="right"))  # first sample after t
        cands = [k for k in (j - 1, j) if 0 <= k < len(ts)]
        # Prefer the later sample on a tie: check j (later) first, strict < for j-1.
        best = None
        for k in sorted(cands, reverse=True):
            dist = abs(int(ts[k]) - int(t))
            if best is None or dist < best[0]:
                best = (dist, k)
        if best is not None and best[0] <= tol:
            rows.append(float(vals[best[1]]))
    return {"rows": len(rows), "values": rows}


@_truth
def lerobot_frames(path: Path, topics: list[str], fps: int, **_) -> dict[str, Any]:
    """Frames a ``fps`` grid over the span all ``topics`` cover, plus what the features must hold.

    The span is from the latest first message to the earliest last message.
    The checker allows one frame either way, since a writer may include or
    leave out the grid's end point.
    """
    lt = log_times(path, topics)
    lo = max(int(lt[t][0]) for t in topics)
    hi = min(int(lt[t][-1]) for t in topics)
    frames = int(math.floor((hi - lo) * fps / 1e9)) + 1
    return {"frames": frames, "fps": fps, "topics": topics}


@_truth
def field_mean(path: Path, topic: str, field: str, msg_dir: str | None = None, **_) -> dict[str, Any]:
    decoder = msg_folder_decoder(path, topic, Path(msg_dir)) if msg_dir else None
    _, v = field_values(path, topic, field, decoder=decoder)
    return {"mean": float(np.mean(v)), "n": int(len(v))}


@_truth
def largest_gap(path: Path, topic: str, **_) -> dict[str, Any]:
    t0 = bag_start_ns(path)
    ts = log_times(path, [topic])[topic]
    d = np.diff(ts)
    i = int(np.argmax(d))
    return {"gap": round(int(d[i]) / 1e9, 6), "start": _sec(ts[i], t0)}


@_truth
def field_extrema(path: Path, topic: str, field: str, **_) -> dict[str, Any]:
    """Largest and smallest value, and the log time of the first message holding each."""
    t0 = bag_start_ns(path)
    ts, v = field_values(path, topic, field)
    hi, lo = int(np.argmax(v)), int(np.argmin(v))
    return {"max": float(v[hi]), "min": float(v[lo]), "n": int(len(v)),
            "t_max": _sec(ts[hi], t0), "t_min": _sec(ts[lo], t0)}


@_truth
def window_counts(path: Path, topics: list[str], start: float, end: float, **_) -> dict[str, Any]:
    """Messages per topic with log time in [start, end) seconds from the bag's first log time."""
    t0 = bag_start_ns(path)
    lo, hi = t0 + int(round(start * 1e9)), t0 + int(round(end * 1e9))
    lt = log_times(path, topics)
    return {f"n{i + 1}": int(np.count_nonzero((lt.get(t, np.array([])) >= lo) & (lt.get(t, np.array([])) < hi)))
            for i, t in enumerate(topics)}


@_truth
def topic_rate(path: Path, topic: str, **_) -> dict[str, Any]:
    """(messages - 1) / (last - first log time) on one topic, in Hz."""
    ts = log_times(path, [topic])[topic]
    return {"rate": (len(ts) - 1) / ((int(ts[-1]) - int(ts[0])) / 1e9)}


@_truth
def start_utc(path: Path, **_) -> dict[str, Any]:
    """The first message log time as UTC ISO 8601, and as ns."""
    from datetime import datetime, timezone

    t0 = bag_start_ns(path)
    iso = datetime.fromtimestamp(t0 // 10**9, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return {"utc": f"{iso}.{t0 % 10**9 // 10**6:03d}Z", "ns": t0}


def _wheel_samples(path: Path) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Paired wheel readings, preserving log time as integer nanoseconds."""
    times, left = field_values(path, "/joint_states", "velocity[0]")
    _, right = field_values(path, "/joint_states", "velocity[1]")
    return times, left, right


@_truth
def reverse_delay(path: Path, threshold: float, **_) -> dict[str, Any]:
    commands, speed = field_values(path, "/cmd_vel", "linear.x")
    reverse = commands[speed < 0]
    if not len(reverse):
        raise ValueError("no reverse command")
    command = int(reverse[0])
    ts, left, right = _wheel_samples(path)
    moving = (ts >= command) & (left < threshold) & (right < threshold)
    starts = np.flatnonzero(moving[:-1] & moving[1:])
    if not len(starts):
        raise ValueError("no pair of consecutive reverse wheel readings after the command")
    feedback = int(ts[starts[0]])
    t0 = bag_start_ns(path)
    return {"command": _sec(command, t0), "feedback": _sec(feedback, t0),
            "delay_ms": (feedback - command) / 1e6}


@_truth
def feedback_windows(path: Path, bounds: list[float], **_) -> dict[str, Any]:
    """Count forward commands and classify measured wheel motion in two adjacent windows."""
    t0 = bag_start_ns(path)
    edges = [t0 + round(s * 1e9) for s in bounds]
    commands, speed = field_values(path, "/cmd_vel", "linear.x")
    ts, left, right = _wheel_samples(path)
    result = {}
    for label, start, end in zip("ab", edges[:-1], edges[1:], strict=True):
        inside = (ts >= start) & (ts < end)
        moving = np.any((left[inside] != 0) | (right[inside] != 0))
        result[f"cmd_{label}"] = int(np.count_nonzero((commands >= start) & (commands < end) & (speed > 0)))
        result[f"joints_{label}"] = int(np.count_nonzero(inside))
        result[f"state_{label}"] = "unknown" if not inside.any() else "nonzero" if moving else "zero"
    return result


@_truth
def wheel_difference(path: Path, **_) -> dict[str, Any]:
    ts, left, right = _wheel_samples(path)
    # argmax chooses the first occurrence in log order.
    i = int(np.argmax(np.abs(left - right)))
    return {"time": _sec(ts[i], bag_start_ns(path)), "left": float(left[i]), "right": float(right[i]),
            "difference": float(left[i] - right[i])}


@_truth
def contact_peak(path: Path, topic: str, **_) -> dict[str, Any]:
    """Read force and torque from the same message, even if log times repeat."""
    with path.open("rb") as stream:
        records = _reader(stream, decode=True).iter_decoded_messages(topics=[topic])
        _, _, msg, sample = max(records, key=lambda r: abs(r.decoded_message.wrench.force.z))
    return {"time": _sec(msg.log_time, bag_start_ns(path)), "force": sample.wrench.force.z,
            "torque": sample.wrench.torque.y}


# ---------------------------------------------------------------- cache + dispatch


def _cache_dir() -> Path:
    from bench.agent_eval import runs_home

    return runs_home() / ".cache" / "truth"


@lru_cache(maxsize=1)
def _code_version() -> str:
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:16]


def _key(fn: str, args: dict, path: Path) -> str:
    _, size, mtime = _stat(path)
    blob = json.dumps({"fn": fn, "args": args, "path": str(path), "size": size, "mtime": mtime,
                       "code": _code_version()}, sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:24]


def compute(fn: str, path: Path, args: dict | None = None, use_cache: bool = True) -> dict[str, Any]:
    """Run truth function ``fn`` on ``path``; cached on disk by spec, size and mtime."""
    args = dict(args or {})
    if fn not in TRUTH_FNS:
        raise KeyError(f"unknown truth function {fn!r}; have {sorted(TRUTH_FNS)}")
    cache = _cache_dir() / f"{_key(fn, args, path)}.json"
    if use_cache:
        try:
            return json.loads(cache.read_text())
        except (OSError, ValueError):
            pass
    result = TRUTH_FNS[fn](Path(path), **args)
    if use_cache:
        cache.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps(result))
        os.replace(tmp, cache)
    return result


def answer(task: dict, bags: dict, use_cache: bool = True) -> dict[str, Any]:
    """The expected answer for ``task`` (a tasks.yaml entry) on its bag."""
    spec = dict(task["truth"])
    fn = spec.pop("fn")
    bag = bags[task["bag"]]
    if bag.problem:
        raise FileNotFoundError(f"{task['id']}: bag {task['bag']} unavailable: {bag.problem}")
    if spec.pop("msg_dir", False):
        spec["msg_dir"] = str(bag.msg_dir)
    return compute(fn, bag.path, spec, use_cache=use_cache)


# ---------------------------------------------------------------- second reader


def crosscheck_windows(task: dict, ans: dict, window_sec: float = 2.0) -> list[tuple[float, float]]:
    """Windows (seconds from bag start) that hold the task's answer, for the second reader.

    largest_gap: the gap with a second either side. field_extrema: a second
    either side of the max and of the min. A task with start and end: that
    window. Anything else: the bag's first ``window_sec`` seconds.
    """
    spec = task["truth"]
    fn = spec["fn"]
    if fn == "largest_gap":
        return [(ans["start"] - 1.0, ans["start"] + ans["gap"] + 1.0)]
    if fn == "field_extrema":
        return [(ans["t_max"] - 1.0, ans["t_max"] + 1.0), (ans["t_min"] - 1.0, ans["t_min"] + 1.0)]
    if "start" in spec and "end" in spec:
        return [(float(spec["start"]), float(spec["end"]))]
    return [(0.0, window_sec)]


def crosscheck(task: dict, bags: dict, window_sec: float = 2.0) -> dict[str, Any]:
    """Re-read the windows that hold a real-bag task's answer with rosbags and compare.

    In each window (``crosscheck_windows``): message counts per topic from
    both readers, and for a field task the field's values. Then the answer
    itself from rosbags' reading: the largest gap and its start (t08), the
    max and min (t09), the window counts (t10), the first log time (t12).
    Returns ``{"ok": bool, ...}`` with both readers' numbers.
    """
    from rosbags.highlevel import AnyReader

    spec = task["truth"]
    bag = bags[task["bag"]]
    ans = answer(task, bags)
    topics = spec.get("topics") or ([spec["topic"]] if "topic" in spec else None)
    t0 = bag_start_ns(bag.path)
    windows = crosscheck_windows(task, ans, window_sec)
    out: dict[str, Any] = {"task": task["id"], "windows_sec": windows, "checks": {}}
    ok = True
    rb_times: dict[str, list[int]] = {}
    rb_vals: list[list[float]] = []
    # The .mcap file, not its rosbag2 folder: rosbags 0.11.10's folder mode
    # yields no messages from the construction bags (bench/run.py notes the same).
    with AnyReader([bag.path]) as reader:
        all_topics = topics or sorted({c.topic for c in reader.connections})
        conns = [c for c in reader.connections if c.topic in all_topics]
        mc = log_times(bag.path, all_topics)
        for a, b in windows:
            lo, hi = t0 + int(round(a * 1e9)), t0 + int(round(b * 1e9))
            mcap_counts = {t: int(np.count_nonzero((mc.get(t, np.array([])) >= lo) & (mc.get(t, np.array([])) < hi)))
                           for t in all_topics}
            rb_counts = dict.fromkeys(all_topics, 0)
            vals: list[float] = []
            for conn, t, raw in reader.messages(connections=conns, start=lo, stop=hi):
                rb_counts[conn.topic] += 1
                rb_times.setdefault(conn.topic, []).append(t)
                if "field" in spec and conn.topic == spec.get("topic"):
                    vals.append(float(get_field(reader.deserialize(raw, conn.msgtype), spec["field"])))
            rb_vals.append(vals)
            key = f"[{a:g}, {b:g}) s"
            out["checks"][key] = {"mcap": {t: n for t, n in mcap_counts.items() if n},
                                  "rosbags": {t: n for t, n in rb_counts.items() if n}}
            ok &= mcap_counts == rb_counts
            if "field" in spec:
                _, mv = field_values(bag.path, spec["topic"], spec["field"], start_ns=lo, end_ns=hi)
                same = bool(len(mv) == len(vals) and np.array_equal(np.sort(mv), np.sort(vals)))
                out["checks"][key]["field_values_equal"] = same
                ok &= same
    fn = spec["fn"]
    if fn == "largest_gap":
        ts = np.sort(np.asarray(rb_times.get(spec["topic"], []), dtype=np.int64))
        d = np.diff(ts)
        got = {"gap": round(int(d.max()) / 1e9, 6), "start": _sec(ts[int(np.argmax(d))], t0)} if len(d) else {}
        out["rosbags_answer"] = got
        ok &= got == {"gap": ans["gap"], "start": ans["start"]}
    elif fn == "field_extrema":
        got = {"max": max(rb_vals[0], default=None), "min": min(rb_vals[1], default=None)}
        out["rosbags_answer"] = got
        ok &= got == {"max": ans["max"], "min": ans["min"]}
    elif fn == "window_counts":
        got = {f"n{i + 1}": int(out["checks"][next(iter(out["checks"]))]["rosbags"].get(t, 0))
               for i, t in enumerate(spec["topics"])}
        out["rosbags_answer"] = got
        ok &= got == {k: v for k, v in ans.items() if k.startswith("n")}
    elif fn == "start_utc":
        first = min((min(v) for v in rb_times.values() if v), default=None)
        out["rosbags_answer"] = {"ns": first}
        ok &= first == ans["ns"]
    out["ok"] = bool(ok)
    return out
