"""Run the eval: tasks x arms x repetitions on a host, one fresh workspace per run.

Runs are sequential. Each one:

1. builds a workspace (bag copy, .msg folder, skills for arms 2 and 3);
2. reads the task's bag once, so the OS page cache is warm for every arm
   alike (a bag bigger than 80% of RAM can't be cached whole; the row
   says so);
3. starts the host in its own session with the arm's environment, under a
   watchdog that samples the summed RSS of the whole process tree (agent,
   its shells, the MCP server it spawned) every 0.5 s, kills the tree past
   the memory cap, and stops it at the wall-clock timeout;
4. parses the transcript and Resurrector's call log, grades the answer,
   and archives the workspace out of the agents' reach.

Arm order rotates by repetition (1-2-3, 2-3-1, 3-1-2). While a real agent
runs, the folders that hold answers (bags under their real names, the
truth cache, earlier runs) are made unreadable (mode 000) and restored
after; a crash leaves them locked until the next start, which unlocks
them first.

``--dry-run`` swaps the host for ``fake_agent``: no model calls, every task
end to end through the same workspace, call log, transcript parser and
checkers.
"""

from __future__ import annotations

import contextlib
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from bench.agent_eval import REPO, RESULTS_DIR, TASKS_FILE, arms, checkers, runs_home, transcript, truth
from bench.agent_eval.bags import all_bags
from bench.results_table import write_csv

RSS_LIMIT_BYTES = 8 * 1024**3
TIMEOUT_SEC = 15 * 60
SAMPLE_SEC = 0.5

RUN_FIELDS = [
    "run_id", "host", "model", "effort", "task", "arm", "arm_name", "rep", "order", "slot", "status",
    "correct", "check_detail", "answer", "expected", "wall_s", "peak_rss_mb", "bag_gb", "page_cache",
    "turns", "input_tokens", "cache_read_tokens", "cache_write_tokens", "output_tokens", "total_tokens",
    "cost_usd", "registry_calls", "registry_calls_cli", "registry_calls_mcp", "registry_errors",
    "registry_truncated", "read_series_calls", "read_series_truncated", "registry_tools", "host_tool_calls",
    "bash_cmds", "mcp_calls_transcript", "human_cli_cmds", "human_cli_names", "script_cmds",
    "install_attempts", "permission_denials", "init_problems", "isolation_problems", "leak_suspects",
    "exit_code", "error",
]
CALL_FIELDS = ["run_id", "slot", "host", "task", "arm", "rep", "seq", "surface", "tool", "args", "ok",
               "code", "truncated", "bytes", "ms"]


def load_tasks(set_name: str = "pilot", ids: list[str] | None = None, path: Path = TASKS_FILE) -> tuple[dict, list[dict]]:
    doc = yaml.safe_load(path.read_text())
    tasks = [t for t in doc["tasks"] if set_name == "all" or set_name in t.get("sets", [])]
    if ids:
        want = set(ids)
        tasks = [t for t in tasks if t["id"] in want or t["id"].split("_")[0] in want]
        missing = want - {t["id"] for t in tasks} - {t["id"].split("_")[0] for t in tasks}
        if missing:
            raise SystemExit(f"unknown task(s): {', '.join(sorted(missing))}")
    return doc, tasks


def load_prices() -> dict:
    """Per-million-token prices by model name (prices.yaml), for hosts that report no cost."""
    from bench.agent_eval import EVAL_DIR

    return (yaml.safe_load((EVAL_DIR / "prices.yaml").read_text()) or {}).get("models", {})


def arm_order(arm_list: list[int], rep: int) -> list[int]:
    """Rotate by repetition: rep 1 keeps the order, rep 2 starts one later, and so on."""
    k = (rep - 1) % len(arm_list)
    return arm_list[k:] + arm_list[:k]


def plan(tasks: list[dict], arm_list: list[int], reps: int, hosts: list[str]) -> list[dict]:
    items = []
    for host in hosts:
        for rep in range(1, reps + 1):
            for task in tasks:
                for order, arm in enumerate(arm_order(arm_list, rep), 1):
                    items.append({"host": host, "task": task, "arm": arm, "rep": rep, "order": order})
    return items


# ---------------------------------------------------------------- watchdog


@dataclass
class ProcResult:
    exit_code: int | None
    wall_s: float
    peak_rss_bytes: int
    killed: str = ""  # "", "oom" or "timeout"


def tree_rss(pid: int) -> int:
    """Summed RSS of ``pid`` and every descendant (0 once it's gone)."""
    import psutil

    try:
        root = psutil.Process(pid)
        procs = [root] + root.children(recursive=True)
    except psutil.Error:
        return 0
    total = 0
    for p in procs:
        try:
            total += p.memory_info().rss
        except psutil.Error:
            pass
    return total


def kill_tree(pid: int) -> None:
    import psutil

    try:
        root = psutil.Process(pid)
        procs = root.children(recursive=True) + [root]
    except psutil.Error:
        return
    for p in procs:
        with contextlib.suppress(psutil.Error):
            p.kill()
    with contextlib.suppress(OSError):
        os.killpg(pid, signal.SIGKILL)


def run_watched(cmd: list[str], env: dict, cwd: Path, stdout, stderr, timeout: float = TIMEOUT_SEC,
                rss_limit: int = RSS_LIMIT_BYTES, sample: float = SAMPLE_SEC) -> ProcResult:
    """Run ``cmd`` in its own session; kill the whole tree past ``rss_limit`` or ``timeout``."""
    started = time.monotonic()
    proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL,
                            start_new_session=True)
    peak, killed = 0, ""
    while True:
        try:
            code = proc.wait(timeout=sample)
            break
        except subprocess.TimeoutExpired:
            pass
        rss = tree_rss(proc.pid)
        peak = max(peak, rss)
        if rss > rss_limit:
            killed = "oom"
        elif time.monotonic() - started > timeout:
            killed = "timeout"
        if killed:
            kill_tree(proc.pid)
            code = proc.wait()
            break
    # A shell or MCP server the agent left behind dies with the run.
    with contextlib.suppress(OSError):
        os.killpg(proc.pid, signal.SIGKILL)
    return ProcResult(code, time.monotonic() - started, peak, killed)


# ---------------------------------------------------------------- answer protection


def locked_dirs() -> list[Path]:
    h = runs_home()
    return [h / "runs", h / "bags", h / ".cache"]


@contextlib.contextmanager
def answers_locked(enabled: bool = True):
    """Make the folders with answers unreadable while an agent runs (mode 000), then restore them."""
    dirs = [d for d in locked_dirs() if d.is_dir()] if enabled else []
    saved = {d: d.stat().st_mode & 0o7777 for d in dirs}
    try:
        for d in dirs:
            os.chmod(d, 0)
        yield
    finally:
        for d, mode in saved.items():
            os.chmod(d, mode or 0o755)


def unlock_all() -> None:
    """Undo a lock a crashed run left behind."""
    for d in locked_dirs():
        try:
            if d.exists() and (d.stat().st_mode & 0o700) == 0:
                os.chmod(d, 0o755)
        except OSError:
            pass


def forbidden_fragments(ws: Path) -> list[str]:
    """Path fragments no run should touch: answer stores, other workspaces, the eval's source."""
    h = runs_home()
    return [str(h / "runs"), str(h / "bags"), str(h / ".cache"), "agent_eval", "truth.py", "tasks.yaml",
            str(REPO)]


# ---------------------------------------------------------------- one run


@dataclass
class Session:
    run_id: str
    out_dir: Path            # bench/results/agent_eval/<run_id>
    record_root: Path        # <runs_home>/runs/<run_id>
    doc: dict
    bags: dict
    envs: arms.Envs | None
    src: Path
    hosts: arms.HostSettings
    dry_run: bool = False
    keep_workspaces: bool = True
    timeout: float = TIMEOUT_SEC
    rss_limit: int = RSS_LIMIT_BYTES
    expected_cache: dict = field(default_factory=dict)
    expanded: dict = field(default_factory=dict)  # slot -> prescribed calls with real paths


def expected_for(s: Session, task: dict) -> dict:
    if task["id"] not in s.expected_cache:
        s.expected_cache[task["id"]] = truth.answer(task, s.bags)
    return s.expected_cache[task["id"]]


def _redact(env: dict) -> dict:
    """The environment as recorded: API keys masked."""
    return {k: ("<set>" if k.endswith(("_API_KEY", "_TOKEN")) else v) for k, v in env.items()}


def _sanitize(text: Any) -> str:
    return str(text).replace(str(Path.home()), "~")


def _page_cache(bag) -> str:
    from bench.run import machine_info, prime_cache

    ram = machine_info().get("ram_bytes") or 0
    if ram and bag.size > 0.8 * ram:
        return "equalized"  # can't be cached whole; every arm starts from the same tail
    prime_cache(bag.path)
    return "warm"


def expand_prescribed(task: dict, w: arms.Workspace) -> list[dict]:
    """The task's prescribed calls with {bag} and {msg_dir} as this run's paths."""
    def sub(v):
        if isinstance(v, str):
            return v.replace("{bag}", str(w.bag)).replace("{msg_dir}", str(w.msg_dir or ""))
        if isinstance(v, list):
            return [sub(x) for x in v]
        return v

    return [{**p, "args": {k: sub(v) for k, v in p.get("args", {}).items()}} for p in task.get("prescribed", [])]


def run_one(s: Session, item: dict) -> tuple[dict, list[dict]]:
    task, arm, host, rep = item["task"], item["arm"], item["host"], item["rep"]
    slot = f"{task['id']}-a{arm}-{host}-r{rep}"
    record = s.record_root / slot
    record.mkdir(parents=True, exist_ok=True)
    bag = s.bags[task["bag"]]
    expected = expected_for(s, task)
    w = arms.make_workspace(task, bag, arm, host, s.envs, s.src)
    prompt = arms.prompt_for(task, w, s.doc.get("time_definition", ""))
    (record / "prompt.txt").write_text(prompt)
    env = arms.agent_env(arm, w, s.envs, host)
    s.expanded[slot] = json.loads(_sanitize(json.dumps(expand_prescribed(task, w))))
    page = _page_cache(bag)
    tpath = record / "transcript.jsonl"
    model = s.hosts.claude_model if host == "claude" else s.hosts.codex_model
    effort = s.hosts.claude_effort if host == "claude" else s.hosts.codex_effort
    error = ""
    if s.dry_run:
        from bench.agent_eval import fake_agent

        t0 = time.monotonic()
        try:
            fake_agent.run(task, arm, w, env, s.envs, tpath, expected)
            pr = ProcResult(0, time.monotonic() - t0, 0)
        except Exception as e:  # noqa: BLE001 - a broken task must not stop the dry run
            import traceback

            (record / "stderr.log").write_text(traceback.format_exc())
            pr = ProcResult(1, time.monotonic() - t0, 0)
            error = f"fake agent: {type(e).__name__}: {e}"
        model, effort = "fake", ""
        # The exact command lines a real run would use, for review (R3-20).
        cmds = {"claude": arms.claude_command(prompt, arm, w, s.envs, s.hosts, record),
                "codex": arms.codex_command(prompt, arm, w, s.envs, s.hosts)}
        (record / "command.json").write_text(json.dumps({"cmd": cmds, "env": _redact(env)}, indent=2))
    else:
        if host == "claude":
            cmd = arms.claude_command(prompt, arm, w, s.envs, s.hosts, record)
        else:
            cmd = arms.codex_command(prompt, arm, w, s.envs, s.hosts)
        (record / "command.json").write_text(json.dumps({"cmd": cmd, "env": _redact(env)}, indent=2))
        with open(tpath, "w") as out, open(record / "stderr.log", "w") as err, answers_locked():
            pr = run_watched(cmd, env, w.ws, out, err, s.timeout, s.rss_limit)
    row, calls = score(s, item, slot, w, tpath, pr, expected, model, effort, page, bag, error)
    arms.archive_workspace(w, record, keep_files=s.keep_workspaces)
    (record / "result.json").write_text(json.dumps(row, indent=2, default=str))
    return row, calls


def score(s: Session, item: dict, slot: str, w: arms.Workspace, tpath: Path, pr: ProcResult,
          expected: dict, model: str, effort: str, page: str, bag, error: str = "") -> tuple[dict, list[dict]]:
    task, arm, host, rep = item["task"], item["arm"], item["host"], item["rep"]
    tr = transcript.parse(host, tpath) if tpath.exists() else transcript.Transcript(host=host)
    log = transcript.read_call_log(w.call_log)
    cmds = transcript.summarize_commands(tr)
    ok, detail = checkers.check(task, tr.final_text, expected, w.ws,
                                lerobot_python=s.envs.lerobot_python if s.envs else None)
    if pr.killed == "oom":
        status = "oom"
    elif pr.killed == "timeout":
        status = "timeout"
    elif "budget" in tr.result_subtype:
        status = "budget"
    elif error or (tr.final_text is None and not ok):
        status = "host_error"
        error = error or tr.error or f"exit code {pr.exit_code}, no final message"
    else:
        status = "correct" if ok else "wrong"
    correct = status == "correct"
    init = transcript.init_problems(tr, arm, list(arms.SKILLS), arms.user_skill_names(),
                                    arms.CLAUDE_TOOLS[arm]) if not s.dry_run else []
    isolation = []
    if arm == 1 and log:
        isolation.append(f"arm 1 made {len(log)} Resurrector registry call(s)")
    if arm == 2 and any(c.get("surface") == "mcp" for c in log):
        isolation.append("arm 2 made MCP calls")
    leaks = transcript.leak_suspects(tr, forbidden_fragments(w.ws))
    rs = [c for c in log if c.get("tool") == "read_series"]
    cost = transcript.cost_from_tokens(tr, load_prices().get(model))
    row = {
        "run_id": s.run_id, "host": host, "model": tr.model or model, "effort": effort, "task": task["id"],
        "arm": arm, "arm_name": arms.ARM_NAMES[arm], "rep": rep, "order": item["order"], "slot": slot,
        "status": status, "correct": correct, "check_detail": _sanitize(detail)[:300],
        "answer": _sanitize(checkers.parse_answer(tr.final_text) or "")[:300],
        "expected": _sanitize(json.dumps({k: v for k, v in expected.items() if k != "values"}))[:300],
        "wall_s": round(pr.wall_s, 1), "peak_rss_mb": round(pr.peak_rss_bytes / 2**20, 1),
        "bag_gb": round(bag.size / 1e9, 3), "page_cache": page,
        "turns": tr.turns, "input_tokens": tr.input_tokens, "cache_read_tokens": tr.cache_read_tokens,
        "cache_write_tokens": tr.cache_write_tokens, "output_tokens": tr.output_tokens,
        "total_tokens": tr.total_tokens, "cost_usd": "" if cost is None else round(cost, 4),
        "registry_calls": len(log),
        "registry_calls_cli": sum(1 for c in log if c.get("surface") == "cli"),
        "registry_calls_mcp": sum(1 for c in log if c.get("surface") == "mcp"),
        "registry_errors": sum(1 for c in log if not c.get("ok", True)),
        "registry_truncated": sum(1 for c in log if c.get("truncated")),
        "read_series_calls": len(rs), "read_series_truncated": sum(1 for c in rs if c.get("truncated")),
        "registry_tools": " ".join(c.get("tool", "") for c in log),
        "host_tool_calls": len(tr.calls), "bash_cmds": cmds["bash"], "mcp_calls_transcript": cmds["mcp"],
        "human_cli_cmds": cmds["human_cli_cmds"], "human_cli_names": " ".join(cmds["human_cli_names"]),
        "script_cmds": cmds["script_cmds"], "install_attempts": cmds["install_attempts"],
        "permission_denials": tr.permission_denials, "init_problems": "; ".join(init),
        "isolation_problems": "; ".join(isolation), "leak_suspects": _sanitize(" ".join(leaks))[:300],
        "exit_code": pr.exit_code, "error": _sanitize(error or tr.error)[:300],
    }
    calls = [{
        "run_id": s.run_id, "slot": slot, "host": host, "task": task["id"], "arm": arm, "rep": rep, "seq": i,
        "surface": c.get("surface"), "tool": c.get("tool"), "args": _sanitize(json.dumps(c.get("args"), default=str)),
        "ok": c.get("ok"), "code": c.get("code") or "", "truncated": c.get("truncated"),
        "bytes": c.get("bytes"), "ms": c.get("ms"),
    } for i, c in enumerate(log, 1)]
    return row, calls


# ---------------------------------------------------------------- session


def git_info(src: Path) -> dict:
    def g(*a):
        p = subprocess.run(["git", "-C", str(src), *a], capture_output=True, text=True)
        return p.stdout.strip()

    return {"commit": g("rev-parse", "HEAD"), "branch": g("rev-parse", "--abbrev-ref", "HEAD"),
            "dirty": bool(g("status", "--porcelain", "--untracked-files=no"))}


def host_versions(hosts: list[str], hs: arms.HostSettings) -> dict:
    out = {}
    for h in hosts:
        exe = shutil.which(hs.claude_bin if h == "claude" else hs.codex_bin)
        if exe:
            p = subprocess.run([exe, "--version"], capture_output=True, text=True)
            out[h] = p.stdout.strip() or p.stderr.strip()
    return out


def run_session(*, set_name: str, task_ids: list[str] | None, arm_list: list[int], reps: int,
                hosts: list[str], dry_run: bool, hs: arms.HostSettings, src: Path, label: str = "",
                out_root: Path = RESULTS_DIR, timeout: float = TIMEOUT_SEC, rss_limit: int = RSS_LIMIT_BYTES,
                build_envs: bool = True, keep_workspaces: bool = True, log=None) -> Path:
    from bench.agent_eval import analyze

    log = log or (lambda msg: print(msg, flush=True))  # flushed: progress shows when stdout is a file
    unlock_all()
    doc, tasks = load_tasks(set_name, task_ids)
    bags = all_bags()
    missing = sorted({t["bag"] for t in tasks if bags[t["bag"]].problem})
    if missing:
        raise SystemExit(f"bags not available: {', '.join(missing)} (see bench/download_datasets.sh)")
    if build_envs:
        envs = arms.build_envs(src, log=log)
    else:
        envs = arms.existing_envs()
        if envs is None:
            raise SystemExit("arm venvs missing; run without --no-build-envs once")
    git = git_info(src)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{stamp}-{'dry' if dry_run else '-'.join(hosts)}{'-' + label if label else ''}"
    out_dir = out_root / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    s = Session(run_id, out_dir, runs_home() / "runs" / run_id, doc, bags, envs, src, hs, dry_run,
                keep_workspaces, timeout, rss_limit)
    s.record_root.mkdir(parents=True, exist_ok=True)
    items = plan(tasks, arm_list, reps, hosts)
    log(f"{run_id}: {len(items)} runs ({len(tasks)} tasks x {len(arm_list)} arms x {reps} reps x {len(hosts)} host(s))"
        f"{' with the fake agent' if dry_run else ''}")
    for t in tasks:  # compute every expected answer before any agent runs (and before locking)
        expected_for(s, t)
    meta = {
        "run_id": run_id, "label": label, "dry_run": dry_run, "started_utc": stamp, "set": set_name,
        "tasks": [t["id"] for t in tasks], "arms": arm_list, "reps": reps, "hosts": hosts,
        "host_versions": host_versions(hosts, hs) if not dry_run else {},
        "settings": {k: v for k, v in vars(hs).items() if not k.endswith("_bin")},
        "timeout_sec": timeout, "rss_limit_gb": rss_limit / 1024**3, "git": git,
        "resurrector": envs.resurrector_version, "python_envs": arms.PYTHON_VERSION,
        "machine": {"platform": platform.platform(), "python": sys.version.split()[0]},
        "bags": {k: {"kind": b.kind, "bytes": b.size, **({"rosdata": b.spec.get("rosdata")} if b.kind == "real" else {})}
                 for k, b in bags.items() if k in {t["bag"] for t in tasks}},
    }
    (out_dir / "run.json").write_text(json.dumps(meta, indent=2, default=str))
    (out_dir / "env-freeze.txt").write_text(envs.freeze)
    rows, calls = [], []
    try:
        for i, item in enumerate(items, 1):
            row, c = run_one(s, item)
            rows.append(row)
            calls += c
            write_csv(out_dir / "runs.csv", rows, RUN_FIELDS)
            write_csv(out_dir / "calls.csv", calls, CALL_FIELDS)
            flag = "" if row["status"] == "correct" else f" {row['status'].upper()}: {row['check_detail'] or row['error']}"
            log(f"[{i:>3}/{len(items)}] {row['slot']:<34} {row['wall_s']:>7.1f} s "
                f"{row['total_tokens']:>9} tok ${row['cost_usd'] or 0:<7} calls {row['registry_calls']:>2}{flag}"
                + (f"  INIT: {row['init_problems']}" if row["init_problems"] else ""))
    except KeyboardInterrupt:
        log("interrupted; writing the table for the runs that finished")
    finally:
        unlock_all()
    (out_dir / "prescribed.json").write_text(json.dumps(s.expanded, indent=1))
    analyze.write_report(out_dir, rows, calls, tasks, doc, s.expanded)
    log(f"results: {out_dir}")
    return out_dir


def rescore(out_dir: Path, log=None) -> Path:
    """Grade a results folder again from its archived transcripts, call logs and workspaces.

    For harness fixes after a run (a parser or checker bug, a stricter init
    check): no agent runs again. Wall time, peak memory, page-cache state and
    a watchdog kill are kept from the first scoring.
    """
    from bench.agent_eval import analyze

    log = log or (lambda msg: print(msg, flush=True))
    unlock_all()
    old_rows, _ = analyze.load_results(out_dir)
    meta = json.loads((out_dir / "run.json").read_text())
    doc, tasks = load_tasks("all", meta["tasks"])
    by_id = {t["id"]: t for t in tasks}
    settings = meta.get("settings", {})
    hs = arms.HostSettings(**{k: v for k, v in settings.items() if k in vars(arms.HostSettings())})
    s = Session(meta["run_id"], out_dir, runs_home() / "runs" / meta["run_id"], doc, all_bags(),
                arms.existing_envs(), REPO, hs, bool(meta.get("dry_run")))
    pres = out_dir / "prescribed.json"
    s.expanded = json.loads(pres.read_text()) if pres.is_file() else {}
    rows, calls = [], []
    for old in old_rows:
        task = by_id[old["task"]]
        record = s.record_root / old["slot"]
        bag = s.bags[task["bag"]]
        w = arms.Workspace(record / "ws", record / "home", record, bag.path, None)
        killed = old["status"] if old["status"] in ("oom", "timeout") else ""
        pr = ProcResult(int(old["exit_code"]) if old["exit_code"] not in ("", "None") else None,
                        float(old["wall_s"] or 0), int(float(old["peak_rss_mb"] or 0) * 2**20), killed)
        item = {"task": task, "arm": int(old["arm"]), "host": old["host"], "rep": int(old["rep"]),
                "order": int(old["order"] or 0)}
        error = old["error"] if old["error"].startswith("fake agent") else ""
        row, c = score(s, item, old["slot"], w, record / "transcript.jsonl", pr, expected_for(s, task),
                       old["model"], old["effort"], old["page_cache"], bag, error)
        if old["status"] != row["status"] or old["init_problems"] != row["init_problems"]:
            log(f"{old['slot']}: {old['status']} -> {row['status']}; init {old['init_problems']!r} -> {row['init_problems']!r}")
        rows.append(row)
        calls += c
    write_csv(out_dir / "runs.csv", rows, RUN_FIELDS)
    write_csv(out_dir / "calls.csv", calls, CALL_FIELDS)
    analyze.write_report(out_dir, rows, calls, tasks, doc, s.expanded or None)
    return out_dir
