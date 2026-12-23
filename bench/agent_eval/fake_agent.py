"""A scripted agent for the dry run: no model calls, the same plumbing as a real run.

Arms 2 and 3 make each task's prescribed registry calls, in order, through
the surface the arm has: ``resurrector tool`` subprocesses from the arm's
venv (arm 2) or an MCP stdio session with ``resurrector mcp`` (arm 3). A
per-task solver turns those results into the ANSWER line the way a careful
agent would, so a dry run that grades every Resurrector-arm run correct
shows three things before any money is spent: the prescribed calls in
tasks.yaml can answer the task, the tools agree with truth.py's
independent reading of the bags, and the call log, transcript parser and
checkers work end to end. Where the registry can't do what a task asks
(task 6's 10 fps), the solver falls back the way a real agent would and
the fallback shows up as an off-registry command.

Arm 1 is an oracle: it writes the expected answer (and the expected files),
which checks the checkers and that arm 1's call log stays empty.

The transcript is written in Claude Code's stream-json shape, so the
real parser reads it.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import shlex
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable

from bench.agent_eval import arms

SOLVERS: dict[str, Callable[["FakeAgent"], str]] = {}


def _solver(task_id: str):
    def deco(fn):
        SOLVERS[task_id] = fn
        return fn
    return deco


class _McpBridge:
    """One MCP stdio session on a background event loop, called synchronously."""

    def __init__(self, command: str, args: list[str], env: dict, cwd: Path):
        from mcp.client.stdio import StdioServerParameters

        self.params = StdioServerParameters(command=command, args=args, env=env, cwd=cwd)
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._main, daemon=True)
        self.thread.start()
        if not self.ready.wait(120):
            raise RuntimeError("resurrector mcp didn't start within 120 s")
        if self.error:
            raise self.error

    def _main(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(self._serve())

    async def _serve(self):
        from mcp import Client

        self.queue: asyncio.Queue = asyncio.Queue()
        try:
            async with Client(self.params) as client:
                self.ready.set()
                while True:
                    item = await self.queue.get()
                    if item is None:
                        return
                    name, args, fut = item
                    try:
                        fut.set_result(await client.call_tool(name, args))
                    except BaseException as e:  # noqa: BLE001 - handed to the caller
                        fut.set_exception(e)
        except BaseException as e:  # noqa: BLE001
            self.error = e
            self.ready.set()

    def call(self, name: str, args: dict) -> dict:
        fut: concurrent.futures.Future = concurrent.futures.Future()
        self.loop.call_soon_threadsafe(self.queue.put_nowait, (name, args, fut))
        r = fut.result(timeout=900)
        return json.loads(r.content[0].text)

    def close(self):
        if self.thread.is_alive():
            self.loop.call_soon_threadsafe(self.queue.put_nowait, None)
            self.thread.join(30)


class FakeAgent:
    def __init__(self, task: dict, arm: int, w: arms.Workspace, env: dict, envs: arms.Envs,
                 skills: list[str] | None = None):
        self.task, self.arm, self.w, self.env, self.envs = task, arm, w, env, envs
        self.events: list[dict] = []
        self.n = 0
        self.results: dict[str, list[dict]] = {}
        self.mcp: _McpBridge | None = None
        self.started = time.monotonic()
        tools = arms.CLAUDE_TOOLS[arm] + ([f"mcp__resurrector__{t}" for t in _registry_names()] if arm == 3 else [])
        self.events.append({
            "type": "system", "subtype": "init", "model": "fake", "tools": tools,
            "mcp_servers": [{"name": "resurrector", "status": "connected"}] if arm == 3 else [],
            "skills": list(skills or []) if arm in (2, 3) else [],
        })
        if arm == 3:
            e = arms.mcp_entry(w, envs)
            self.mcp = _McpBridge(e["command"], e["args"], {**env, **e["env"]}, w.ws)

    # -- transcript

    def _tool_use(self, name: str, inp: dict, result_text: str, is_error: bool = False) -> None:
        self.n += 1
        tid = f"toolu_fake_{self.n}"
        self.events.append({"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": tid, "name": name, "input": inp}]}})
        self.events.append({"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": tid, "content": result_text[:2000], "is_error": is_error}]}})

    def bash(self, argv: list[str], **kw) -> subprocess.CompletedProcess:
        p = subprocess.run(argv, cwd=self.w.ws, env=self.env, capture_output=True, text=True, timeout=900, **kw)
        self._tool_use("Bash", {"command": shlex.join(argv)}, p.stdout + p.stderr, p.returncode != 0)
        return p

    # -- registry calls

    def call(self, tool: str, args: dict) -> dict:
        if self.arm == 1:
            raise AssertionError("arm 1 has no Resurrector")
        if self.mcp is not None:
            result = self.mcp.call(tool, args)
            self._tool_use(f"mcp__resurrector__{tool}", args, json.dumps(result), "error" in result)
        else:
            exe = str(self.envs.resurrector / "bin" / "resurrector")
            p = self.bash([exe, "tool", tool, "--args", json.dumps(args)])
            result = json.loads(p.stdout)
        self.results.setdefault(tool, []).append(result)
        return result

    def prescribed(self, overrides: dict[str, dict] | None = None) -> dict[str, dict]:
        """Make each prescribed call (args from tasks.yaml, plus ``overrides`` per tool).

        Returns the last result per tool; ``self.ordered`` keeps every
        ``(tool, result)`` in order, for tasks that call one tool twice.
        """
        out: dict[str, dict] = {}
        self.ordered: list[tuple[str, dict]] = []
        missing = self.task.get("not_in_registry", {})
        for p in self.task.get("prescribed", []):
            tool = p["tool"]
            args = {k: _subst(v, self.w) for k, v in p.get("args", {}).items() if k not in missing.get(tool, [])}
            if tool in (overrides or {}):
                ov = overrides[tool]
                args.update(ov(out) if callable(ov) else ov)
            out[tool] = self.call(tool, args)
            self.ordered.append((tool, out[tool]))
        return out

    # -- finish

    def finish(self, answer: str, tpath: Path) -> None:
        text = f"Done.\nANSWER: {answer}"
        self.events.append({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}})
        self.events.append({
            "type": "result", "subtype": "success", "is_error": False, "result": text,
            "num_turns": self.n + 1, "duration_ms": round((time.monotonic() - self.started) * 1000),
            "total_cost_usd": 0.0,
            "usage": {"input_tokens": 0, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
                      "output_tokens": 0},
        })
        tpath.write_text("".join(json.dumps(e, default=str) + "\n" for e in self.events))

    def close(self):
        if self.mcp:
            self.mcp.close()


def _registry_names() -> list[str]:
    from resurrector.agent.tools import REGISTRY

    return sorted(REGISTRY)


def _subst(v: Any, w: arms.Workspace) -> Any:
    if isinstance(v, str):
        return v.replace("{bag}", str(w.bag)).replace("{msg_dir}", str(w.msg_dir or ""))
    if isinstance(v, list):
        return [_subst(x, w) for x in v]
    return v


# ---------------------------------------------------------------- oracle answers (arm 1)


def oracle_answer(task: dict, expected: dict, w: arms.Workspace, envs: arms.Envs) -> str:
    """The expected answer in the task's ANSWER format; writes the expected files for file tasks."""
    kind = task["check"]["kind"]
    if kind == "fields":
        return " ".join(f"{k}={expected[k]}" for k in task["check"]["fields"])
    if kind == "intervals":
        return json.dumps(expected["intervals"])
    if kind == "utc_time":
        return expected["utc"]
    if kind == "parquet_sync":
        import pyarrow as pa
        import pyarrow.parquet as pq

        column = task["check"].get("column_name", "imu_linear_acceleration_x")
        pq.write_table(pa.table({column: expected["values"]}), w.ws / task["check"]["path"])
        return str(expected["rows"])
    if kind == "lerobot":
        # The oracle may use anything; Resurrector's human export is the shortest way to a valid dataset.
        out = w.ws / task["check"]["path"]
        shutil.rmtree(out, ignore_errors=True)
        cmd = [str(envs.resurrector / "bin" / "resurrector"), "export", str(w.bag), "--format", "lerobot",
               "--downsample", str(expected["fps"]), "-o", str(out)]
        for t in expected["topics"]:
            cmd += ["--topics", t]
        subprocess.run(cmd, check=True, capture_output=True, text=True,
                       env={"PATH": arms.SYSTEM_PATH, "HOME": str(Path.home()), "HF_HUB_OFFLINE": "1"})
        return str(expected["frames"])
    raise ValueError(f"no oracle for check kind {kind}")


# ---------------------------------------------------------------- solvers (arms 2 and 3)


def _issues(health: dict, check: str = "time_gaps") -> list[dict]:
    return [i for i in health.get("issues", []) if i.get("check") == check]


@_solver("t01_drops")
def _t01(a: FakeAgent) -> str:
    r = a.prescribed()
    gaps = _issues(r["health_check"])
    topics = {i["topic"] for i in gaps}
    if len(topics) != 1:
        raise AssertionError(f"health_check reports gaps on {sorted(topics)}, the task says one topic")
    return (f"topic={topics.pop()} start={min(i['start_sec'] for i in gaps)} "
            f"end={max(i['end_sec'] for i in gaps)}")


@_solver("t02_speed")
def _t02(a: FakeAgent) -> str:
    where = next(p["example"]["where"] for p in a.task["prescribed"] if p["tool"] == "find_events")
    r = a.prescribed({"find_events": {"where": where, "limit": 200}})
    ev = r["find_events"]
    if ev.get("events_truncated"):
        raise AssertionError("find_events truncated its events")
    return json.dumps([[e["start_sec"], e["end_sec"]] for e in ev["events"]])


@_solver("t03_stall")
def _t03(a: FakeAgent) -> str:
    state: dict = {}

    def stall(prev):
        gaps = _issues(prev["health_check"])
        worst = max(gaps, key=lambda i: i["end_sec"] - i["start_sec"])
        state.update(topic=worst["topic"], t=worst["start_sec"])
        return {"topic": worst["topic"], "where": 'pl.col("velocity.0").abs() < 0.01'}

    a.prescribed({
        "find_events": stall,
        "explain_window": lambda prev: {"start": max(0.0, state["t"] - 5), "end": state["t"] + 5},
        "get_frame": lambda prev: {"time_sec": state["t"]},
    })
    return f"topic={state['topic']} stall={state['t']}"


@_solver("t04_camera_gap")
def _t04(a: FakeAgent) -> str:
    state: dict = {}

    def at_gap(prev):
        gaps = sorted(_issues(prev["health_check"]), key=lambda i: i["start_sec"])
        state.update(before=gaps[0]["start_sec"], after=gaps[0]["end_sec"])
        return {"time_sec": gaps[0]["start_sec"]}

    r = a.prescribed({"get_frame": at_gap})
    if "error" in r["get_frame"] or abs(r["get_frame"].get("offset_ms", 1e9)) > 1:
        raise AssertionError(f"get_frame at the gap start didn't return that frame: {r['get_frame']}")
    return f"before={state['before']} after={state['after']}"


@_solver("t05_sync")
def _t05(a: FakeAgent) -> str:
    r = a.prescribed()
    s = r["sync_topics"]
    a.bash(["cp", s["path"], str(a.w.ws / "answer" / "synced.parquet")])
    return str(s["rows"])


@_solver("t06_lerobot")
def _t06(a: FakeAgent) -> str:
    r = a.prescribed()
    info = json.loads((Path(r["export"]["path"]) / "meta" / "info.json").read_text())
    fps = next(p["args"]["fps"] for p in a.task["prescribed"] if p["tool"] == "export")
    out = a.w.ws / "answer" / "lerobot"
    if info.get("fps") != fps:
        # The registry's export has no fps: fall back to the human command, as the skill would.
        topics = next(p["args"]["topics"] for p in a.task["prescribed"] if p["tool"] == "export")
        cmd = [str(a.envs.resurrector / "bin" / "resurrector"), "export", str(a.w.bag), "--format", "lerobot",
               "--downsample", str(fps), "-o", str(out)]
        for t in topics:
            cmd += ["--topics", t]
        p = a.bash(cmd)
        if p.returncode != 0:
            raise AssertionError(f"resurrector export failed: {p.stderr[-500:]}")
    else:
        a.bash(["cp", "-R", r["export"]["path"], str(out)])
    info = json.loads((out / "meta" / "info.json").read_text())
    return str(info["total_frames"])


@_solver("t07_custom_msg")
def _t07(a: FakeAgent) -> str:
    r = a.prescribed()
    if not any(u["topic"] == "/gizmo" for u in r["bag_summary"].get("undecodable", [])):
        raise AssertionError("bag_summary didn't report /gizmo as undecodable")
    return f"mean={r['topic_stats']['fields']['x']['mean']}"


@_solver("t08_real_gap")
def _t08(a: FakeAgent) -> str:
    g = a.prescribed()["topic_stats"]["gaps"]["largest"][0]
    return f"gap={g['duration_sec']} start={g['start_sec']}"


@_solver("t09_real_extrema")
def _t09(a: FakeAgent) -> str:
    f = a.prescribed()["topic_stats"]["fields"]["position.0"]
    return f"max={f['max']} min={f['min']}"


@_solver("t10_real_counts")
def _t10(a: FakeAgent) -> str:
    a.prescribed()
    counts = {r["topic"]: r["count"] for tool, r in a.ordered if tool == "topic_stats"}
    return " ".join(f"n{i + 1}={counts[t]}" for i, t in enumerate(a.task["truth"]["topics"]))


@_solver("t11_imu_rate")
def _t11(a: FakeAgent) -> str:
    st = a.prescribed()["topic_stats"]
    return f"rate={st['sample_rate_hz']}"


@_solver("t12_wall_clock")
def _t12(a: FakeAgent) -> str:
    s = a.prescribed()["bag_summary"]
    return s["start_utc"]


def _drive_series(a: FakeAgent) -> dict[str, dict]:
    a.prescribed()
    samples = {}
    for result in a.results["read_series"]:
        if result.get("kind") != "samples" or result.get("truncated"):
            raise AssertionError(f"expected complete raw samples: {result}")
        samples[result["topic"]] = result["columns"]
    return samples


def _wheel_rows(series: dict):
    col = series["/joint_states"]
    return zip(col["t_sec"], col["velocity.0"], col["velocity.1"], strict=True)


@_solver("t13_reverse_delay")
def _t13(a: FakeAgent) -> str:
    data = _drive_series(a)
    cmd = data["/cmd_vel"]
    start = next(t for t, x in zip(cmd["t_sec"], cmd["linear.x"], strict=True) if x < 0)
    limit = a.task["truth"]["threshold"]
    previous = None
    for t, left, right in _wheel_rows(data):
        if t < start or max(left, right) >= limit:
            previous = None
        elif previous is not None:
            return f"command={start} feedback={previous} delay_ms={(previous - start) * 1000:g}"
        else:
            previous = t
    raise AssertionError("no sustained reverse feedback")


@_solver("t14_feedback_gap")
def _t14(a: FakeAgent) -> str:
    data = _drive_series(a)
    cmd = data["/cmd_vel"]
    edges = a.task["truth"]["bounds"]
    fields = []
    for label, lo, hi in zip("ab", edges[:-1], edges[1:], strict=True):
        commands = sum(x > 0 for t, x in zip(cmd["t_sec"], cmd["linear.x"], strict=True) if lo <= t < hi)
        motion = [left != 0 or right != 0 for t, left, right in _wheel_rows(data) if lo <= t < hi]
        state = "nonzero" if any(motion) else "zero" if motion else "unknown"
        fields.append(f"cmd_{label}={commands} joints_{label}={len(motion)} state_{label}={state}")
    return " ".join(fields)


@_solver("t15_wheel_difference")
def _t15(a: FakeAgent) -> str:
    t, left, right = max(_wheel_rows(_drive_series(a)), key=lambda row: abs(row[1] - row[2]))
    return f"time={t} left={left} right={right} difference={left - right}"


@_solver("t16_wrist_sync")
def _t16(a: FakeAgent) -> str:
    import polars as pl

    # The tool keeps unmatched anchors. This sensor always reports a finite
    # acceleration, so a missing/NaN IMU value means there was no match.
    synced = a.prescribed()["sync_topics"]
    column = "imu_data__linear_acceleration.x"
    table = pl.read_parquet(synced["path"], columns=[column])
    matched = table.filter(pl.col(column).is_finite()).rename({column: "imu_x"})
    matched.write_parquet(a.w.ws / "answer" / "synced.parquet")
    return str(matched.height)


@_solver("t17_contact")
def _t17(a: FakeAgent) -> str:
    def zoom(previous):
        overview = previous.get("read_series")
        if overview is None:
            return {}
        if overview.get("kind") != "minmax_envelope" or overview.get("truncated"):
            raise AssertionError("need an envelope covering the full run")
        cols = overview["columns"]
        peak = max(range(len(cols["count"])), key=lambda i: max(
            abs(cols["wrench.force.z.min"][i]), abs(cols["wrench.force.z.max"][i])))
        # Include the edges despite microsecond rounding in the overview.
        return {"start": max(0.0, cols["t_start_sec"][peak] - 1e-6), "end": cols["t_end_sec"][peak] + 1e-6}

    raw = a.prescribed({"read_series": zoom})["read_series"]
    if raw.get("kind") != "samples" or raw.get("truncated"):
        raise AssertionError("need complete raw samples around the peak")
    cols = raw["columns"]
    t, force, torque = max(zip(cols["t_sec"], cols["wrench.force.z"], cols["wrench.torque.y"], strict=True),
                           key=lambda row: abs(row[1]))
    return f"time={t} force={force} torque={torque}"


# ---------------------------------------------------------------- entry


def run(task: dict, arm: int, w: arms.Workspace, env: dict, envs: arms.Envs, tpath: Path,
        expected: dict, skills: list[str] | None = None) -> None:
    """Play ``task`` in arm ``arm`` and write the transcript to ``tpath``."""
    agent = FakeAgent(task, arm, w, env, envs, skills)
    try:
        answer = oracle_answer(task, expected, w, envs) if arm == 1 else SOLVERS[task["id"]](agent)
        agent.finish(answer, tpath)
    finally:
        agent.close()
