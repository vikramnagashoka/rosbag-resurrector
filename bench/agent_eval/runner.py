"""Run the eval: tasks x arms x repetitions on a host, one fresh workspace per run.

Runs are sequential, and only one session runs at a time (a lock file in
``runs_home()``: a second ``run``, ``rescore`` or ``setup`` exits). Each run:

1. builds a workspace (bag copy, .msg folder, skills for arms 2 and 3);
2. reads the task's bag once, so the OS page cache is warm for every arm
   alike (a bag bigger than 80% of RAM can't be cached whole; the row
   says so);
3. starts the host in its own session with the arm's environment, under a
   watchdog that samples the summed RSS of the whole process tree (agent,
   its shells, the MCP server it spawned) every 0.5 s, kills the tree past
   the memory cap, and stops it at the wall-clock timeout. Ctrl-C, SIGTERM
   and SIGHUP kill the tree too;
4. parses the transcript and Resurrector's call log, grades the answer,
   and archives the workspace out of the agents' reach, whatever happened.

A run that breaks the harness (a checker bug, a full disk) is recorded as
``harness_error`` with its traceback, and the session goes on.

Arm order rotates by repetition (1-2-3, 2-3-1, 3-1-2). While a real agent
runs, the folders that hold answers (bags under their real names, the
truth cache, earlier runs and this session's rows) are made unreadable
(mode 000), and in arm 1 the Resurrector venv too; they are restored
after, and at every session start. The rows go to the locked record
(``<runs_home>/runs/<run id>/``) during the session; the copy under
bench/results/agent_eval/ is written at the end, without the answer
columns.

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
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from bench.agent_eval import REPO, RESULTS_DIR, TASKS_FILE, arms, checkers, runs_home, transcript, truth
from bench.agent_eval.bags import all_bags, build_robotics
from bench.results_table import write_csv

RSS_LIMIT_BYTES = 8 * 1024**3
TIMEOUT_SEC = 15 * 60
SAMPLE_SEC = 0.5
LOCK_FILE = "session.lock"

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
# The copy in bench/results leaves out what names an answer: agents in later
# sessions could find the repo. The local record keeps everything.
SECRET_FIELDS = ("answer", "expected", "check_detail", "args")
PUBLIC_RUN_FIELDS = [f for f in RUN_FIELDS if f not in SECRET_FIELDS]
PUBLIC_CALL_FIELDS = [f for f in CALL_FIELDS if f not in SECRET_FIELDS]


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


# ---------------------------------------------------------------- one session at a time


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@contextlib.contextmanager
def session_lock(what: str):
    """Refuse to start while another session holds ``<runs_home>/session.lock``.

    Two sessions at once would unlock each other's answer folders and
    reinstall the venv the other's agents are using. A lock whose process
    is gone is taken over.
    """
    path = runs_home() / LOCK_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            break
        except FileExistsError:
            try:
                held = json.loads(path.read_text())
                pid = int(held["pid"])
            except (OSError, ValueError, KeyError, TypeError):
                held, pid = {}, 0
            if pid and _alive(pid):
                raise SystemExit(f"another agent eval session is running ({held.get('what')}, pid {pid}, since "
                                 f"{held.get('started')}); sessions must not overlap. If that process is gone, "
                                 f"delete {path}.") from None
            path.unlink(missing_ok=True)
    with os.fdopen(fd, "w") as f:
        json.dump({"pid": os.getpid(), "what": what,
                   "started": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}, f)
    try:
        yield
    finally:
        path.unlink(missing_ok=True)


@contextlib.contextmanager
def interrupts_raise():
    """Ctrl-C, SIGTERM and SIGHUP raise KeyboardInterrupt, so the watchdog's ``finally`` kills the agent.

    The host runs in its own session, so a terminal's Ctrl-C reaches only
    the harness; without this a SIGTERM would end the harness and leave the
    agent running with no limits.
    """
    old = {}
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        old[sig] = signal.signal(sig, signal.default_int_handler)
    try:
        yield
    finally:
        for sig, h in old.items():
            signal.signal(sig, h)


# ---------------------------------------------------------------- watchdog


@dataclass
class ProcResult:
    exit_code: int | None
    wall_s: float
    peak_rss_bytes: int
    killed: str = ""  # "", "oom" or "timeout"


def _tree(pid: int) -> list:
    import psutil

    try:
        root = psutil.Process(pid)
        return [root] + root.children(recursive=True)
    except psutil.Error:
        return []


def tree_rss(pid: int, seen: dict[int, float] | None = None) -> int:
    """Summed RSS of ``pid`` and every descendant (0 once it's gone); ``seen`` collects pid -> start time."""
    import psutil

    total = 0
    for p in _tree(pid):
        try:
            total += p.memory_info().rss
            if seen is not None:
                seen.setdefault(p.pid, p.create_time())
        except psutil.Error:
            pass
    return total


def kill_tree(pid: int, seen: dict[int, float] | None = None) -> None:
    """Kill ``pid``, its descendants, its process group, and any process ``seen`` in the tree earlier.

    The last catches a shell or MCP server the agent left behind in another
    process group: once the agent exits they are no longer its children.
    The start time guards against a reused pid.
    """
    import psutil

    for p in reversed(_tree(pid)):
        with contextlib.suppress(psutil.Error):
            p.kill()
    with contextlib.suppress(OSError):
        os.killpg(pid, signal.SIGKILL)
    for spid, started in (seen or {}).items():
        with contextlib.suppress(psutil.Error):
            p = psutil.Process(spid)
            if p.create_time() == started:
                p.kill()


def _hold_interrupts() -> tuple[list[int], dict]:
    """Record instead of raise, for the signals :func:`interrupts_raise` turned into KeyboardInterrupt."""
    held: list[int] = []
    saved: dict = {}
    if threading.current_thread() is not threading.main_thread():
        return held, saved
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        if signal.getsignal(sig) is signal.default_int_handler:
            saved[sig] = signal.signal(sig, lambda signum, frame: held.append(signum))
    return held, saved


def _release_interrupts(saved: dict) -> None:
    for sig, handler in saved.items():
        signal.signal(sig, handler)


def run_watched(cmd: list[str], env: dict, cwd: Path, stdout, stderr, timeout: float = TIMEOUT_SEC,
                rss_limit: int = RSS_LIMIT_BYTES, sample: float = SAMPLE_SEC) -> ProcResult:
    """Run ``cmd`` in its own session; kill the whole tree past ``rss_limit`` or ``timeout``.

    The tree is killed on the way out whatever happens: a normal exit
    (leftover shells and servers), a limit, Ctrl-C or any exception.
    """
    started = time.monotonic()
    # A Ctrl-C or SIGTERM that lands while Popen runs (the agent already
    # started) would raise before the try below, and its finally would never
    # kill the tree. Hold it until we're inside the try.
    held, saved = _hold_interrupts()
    try:
        proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL,
                                start_new_session=True)
    except BaseException:
        _release_interrupts(saved)
        raise
    peak, killed, code, seen = 0, "", None, {}
    try:
        _release_interrupts(saved)
        if held:
            raise KeyboardInterrupt
        while True:
            try:
                code = proc.wait(timeout=sample)
                break
            except subprocess.TimeoutExpired:
                pass
            rss = tree_rss(proc.pid, seen)
            peak = max(peak, rss)
            if rss > rss_limit:
                killed = "oom"
            elif time.monotonic() - started > timeout:
                killed = "timeout"
            if killed:
                break
    finally:
        kill_tree(proc.pid, seen)
        if code is None:
            with contextlib.suppress(subprocess.TimeoutExpired):
                code = proc.wait(timeout=10)
    return ProcResult(code, time.monotonic() - started, peak, killed)


# ---------------------------------------------------------------- answer protection


def locked_dirs() -> list[Path]:
    h = runs_home()
    return [h / "runs", h / "bags", h / ".cache"]


@contextlib.contextmanager
def answers_locked(enabled: bool = True, extra: list[Path] | None = None):
    """Make the folders with answers (and ``extra``) unreadable while an agent runs (mode 000), then restore them."""
    dirs = [d for d in locked_dirs() + list(extra or []) if d.is_dir()] if enabled else []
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
    for d in locked_dirs() + [arms.envs_dir() / "resurrector"]:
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
    skills: list[str] = field(default_factory=list)  # the resurrector-* skills arms 2 and 3 get
    baseline_skills: list[str] | None = None  # other skills in the session's first Claude run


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


def slot_of(item: dict) -> str:
    return f"{item['task']['id']}-a{item['arm']}-{item['host']}-r{item['rep']}"


def run_one(s: Session, item: dict) -> tuple[dict, list[dict]]:
    task, arm, host = item["task"], item["arm"], item["host"]
    slot = slot_of(item)
    record = s.record_root / slot
    record.mkdir(parents=True, exist_ok=True)
    bag = s.bags[task["bag"]]
    expected = expected_for(s, task)
    w = None
    try:
        w = arms.make_workspace(task, bag, arm, host, s.envs, s.src, s.skills)
        row, calls = _play_and_score(s, item, slot, record, w, bag, expected)
    finally:
        if w is not None:
            arms.archive_workspace(w, record, keep_files=s.keep_workspaces)
    (record / "result.json").write_text(json.dumps(row, indent=2, default=str))
    return row, calls


def _play_and_score(s: Session, item: dict, slot: str, record: Path, w: arms.Workspace, bag,
                    expected: dict) -> tuple[dict, list[dict]]:
    task, arm, host = item["task"], item["arm"], item["host"]
    prompt = arms.prompt_for(task, w, s.doc.get("time_definition", ""))
    (record / "prompt.txt").write_text(prompt)
    env = arms.agent_env(arm, w, s.envs, host, s.timeout)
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
            fake_agent.run(task, arm, w, env, s.envs, tpath, expected, s.skills)
            pr = ProcResult(0, time.monotonic() - t0, 0)
        except Exception as e:  # noqa: BLE001 - a broken task must not stop the dry run
            (record / "stderr.log").write_text(traceback.format_exc())
            pr = ProcResult(1, time.monotonic() - t0, 0)
            error = f"fake agent: {type(e).__name__}: {e}"
        model, effort = "fake", ""
        # The exact command lines a real run would use, for review (R3-20).
        cmds = {"claude": arms.claude_command(prompt, arm, w, s.envs, s.hosts, record, s.timeout),
                "codex": arms.codex_command(prompt, arm, w, s.envs, s.hosts)}
        (record / "command.json").write_text(json.dumps({"cmd": cmds, "env": _redact(env)}, indent=2))
    else:
        if host == "claude":
            cmd = arms.claude_command(prompt, arm, w, s.envs, s.hosts, record, s.timeout)
        else:
            cmd = arms.codex_command(prompt, arm, w, s.envs, s.hosts)
            start = arms.codex_prompt_input(arm, w, s.envs, s.hosts, env)
            (record / "codex-start.json").write_text(json.dumps(start, indent=2))
        (record / "command.json").write_text(json.dumps({"cmd": cmd, "env": _redact(env)}, indent=2))
        extra = [s.envs.resurrector] if arm == 1 and s.envs else []  # arm 1 can't reach it by absolute path
        with open(tpath, "w") as out, open(record / "stderr.log", "w") as err, answers_locked(extra=extra):
            pr = run_watched(cmd, env, w.ws, out, err, s.timeout, s.rss_limit)
    return score(s, item, slot, w, tpath, pr, expected, model, effort, page, bag, error, record)


def score(s: Session, item: dict, slot: str, w: arms.Workspace, tpath: Path, pr: ProcResult,
          expected: dict, model: str, effort: str, page: str, bag, error: str = "",
          record: Path | None = None) -> tuple[dict, list[dict]]:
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
    elif error or (not ok and (tr.final_text is None or tr.error)):
        # No final message, or the host's result says it failed (auth, API error, usage limit) and
        # the answer isn't right: the host's failure, not a wrong answer.
        status = "host_error"
        error = error or tr.error or f"exit code {pr.exit_code}, no final message"
    else:
        status = "correct" if ok else "wrong"
    correct = status == "correct"
    init: list[str] = []
    if not s.dry_run and host == "claude":
        base = s.baseline_skills
        if tr.init and base is None:
            s.baseline_skills = sorted(n for n in transcript.init_skills(tr) if not n.startswith("resurrector-"))
        init = transcript.init_problems(tr, arm, s.skills, arms.user_skill_names(), arms.CLAUDE_TOOLS[arm], base)
    elif not s.dry_run and host == "codex":
        start = None
        if record is not None and (record / "codex-start.json").is_file():
            start = json.loads((record / "codex-start.json").read_text())
        init = transcript.codex_init_problems(start, arm, s.skills)
    isolation = []
    if arm == 1:
        if log:
            isolation.append(f"arm 1 made {len(log)} Resurrector registry call(s)")
        named = transcript.resurrector_mentions(tr)
        if named:
            isolation.append(f"arm 1 named resurrector {len(named)}x: {named[0]}")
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
        "isolation_problems": _sanitize("; ".join(isolation))[:300],
        "leak_suspects": _sanitize(" ".join(leaks))[:300],
        "exit_code": pr.exit_code, "error": _sanitize(error or tr.error)[:300],
    }
    calls = [{
        "run_id": s.run_id, "slot": slot, "host": host, "task": task["id"], "arm": arm, "rep": rep, "seq": i,
        "surface": c.get("surface"), "tool": c.get("tool"), "args": _sanitize(json.dumps(c.get("args"), default=str)),
        "ok": c.get("ok"), "code": c.get("code") or "", "truncated": c.get("truncated"),
        "bytes": c.get("bytes"), "ms": c.get("ms"),
    } for i, c in enumerate(log, 1)]
    return row, calls


def error_row(s: Session, item: dict, exc: BaseException) -> dict:
    """The row for a run the harness itself failed on; the traceback goes to the run's record."""
    slot = slot_of(item)
    record = s.record_root / slot
    record.mkdir(parents=True, exist_ok=True)
    (record / "harness_error.txt").write_text("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
    row = dict.fromkeys(RUN_FIELDS, "")
    row.update({"run_id": s.run_id, "host": item["host"], "task": item["task"]["id"], "arm": item["arm"],
                "arm_name": arms.ARM_NAMES[item["arm"]], "rep": item["rep"], "order": item["order"], "slot": slot,
                "status": "harness_error", "correct": False,
                "error": _sanitize(f"{type(exc).__name__}: {exc}")[:300]})
    return row


# ---------------------------------------------------------------- session


def git_info(src: Path) -> dict:
    return arms.source_info(src)


def host_versions(hosts: list[str], hs: arms.HostSettings) -> dict:
    out = {}
    for h in hosts:
        exe = shutil.which(hs.claude_bin if h == "claude" else hs.codex_bin)
        if exe:
            p = subprocess.run([exe, "--version"], capture_output=True, text=True)
            out[h] = p.stdout.strip() or p.stderr.strip()
    return out


def codex_features_on(hs: arms.HostSettings) -> list[str]:
    """Codex features that are on under the eval's flags, from ``codex features list`` (no model call)."""
    import tempfile

    with tempfile.TemporaryDirectory(prefix="agent-eval-codex-") as home:
        auth = Path(os.environ.get("CODEX_HOME", "~/.codex")).expanduser() / "auth.json"
        if auth.exists():
            (Path(home) / "auth.json").symlink_to(auth)
        env = {k: os.environ[k] for k in arms.ENV_ALLOWLIST if k in os.environ}
        env.update({"PATH": os.environ.get("PATH", arms.SYSTEM_PATH), "CODEX_HOME": home})
        feats = arms.codex_features(hs, env)
    return sorted(k for k, v in feats.items() if v)


def publish(out_dir: Path, record_root: Path, rows: list[dict], calls: list[dict], tasks: list[dict], doc: dict,
            expanded: dict | None) -> None:
    """Write the full results to the local record and the answer-free copy to ``out_dir``."""
    from bench.agent_eval import analyze

    record_root.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in ("run.json", "env-freeze.txt"):
        if (out_dir / name).is_file():
            shutil.copyfile(out_dir / name, record_root / name)
    pres = json.dumps(expanded or {}, indent=1)
    write_csv(record_root / "runs.csv", rows, RUN_FIELDS)
    write_csv(record_root / "calls.csv", calls, CALL_FIELDS)
    (record_root / "prescribed.json").write_text(pres)
    analyze.write_report(record_root, rows, calls, tasks, doc, expanded or None, details=True)
    write_csv(out_dir / "runs.csv", rows, PUBLIC_RUN_FIELDS)
    write_csv(out_dir / "calls.csv", calls, PUBLIC_CALL_FIELDS)
    (out_dir / "prescribed.json").write_text(pres)
    analyze.write_report(out_dir, rows, calls, tasks, doc, expanded or None, details=False)


def run_items(s: Session, items: list[dict], log) -> tuple[list[dict], list[dict]]:
    """Run ``items`` in order. A run that breaks the harness becomes a ``harness_error`` row and the
    session goes on; Ctrl-C (or SIGTERM, SIGHUP) stops it and keeps the rows so far."""
    rows: list[dict] = []
    calls: list[dict] = []
    try:
        for i, item in enumerate(items, 1):
            try:
                row, c = run_one(s, item)
            except Exception as e:  # noqa: BLE001 - one broken run must not end an overnight session
                row, c = error_row(s, item, e), []
            rows.append(row)
            calls += c
            # The rows go to the locked record while agents run, never to the repo.
            write_csv(s.record_root / "runs.csv", rows, RUN_FIELDS)
            write_csv(s.record_root / "calls.csv", calls, CALL_FIELDS)
            flag = "" if row["status"] == "correct" else f" {row['status'].upper()}: {row['check_detail'] or row['error']}"
            log(f"[{i:>3}/{len(items)}] {row['slot']:<34} {float(row['wall_s'] or 0):>7.1f} s "
                f"{row['total_tokens']:>9} tok ${row['cost_usd'] or 0:<7} calls {row['registry_calls']:>2}{flag}"
                + (f"  INIT: {row['init_problems']}" if row["init_problems"] else ""))
    except KeyboardInterrupt:
        log("interrupted; writing the table for the runs that finished")
    return rows, calls


def run_session(*, set_name: str, task_ids: list[str] | None, arm_list: list[int], reps: int,
                hosts: list[str], dry_run: bool, hs: arms.HostSettings, src: Path, label: str = "",
                out_root: Path = RESULTS_DIR, timeout: float = TIMEOUT_SEC, rss_limit: int = RSS_LIMIT_BYTES,
                build_envs: bool = True, keep_workspaces: bool = True, log=None) -> Path:
    log = log or (lambda msg: print(msg, flush=True))  # flushed: progress shows when stdout is a file
    with session_lock("dry run" if dry_run else f"run on {','.join(hosts)}"), interrupts_raise():
        return _run_session(set_name, task_ids, arm_list, reps, hosts, dry_run, hs, src, label, out_root, timeout,
                            rss_limit, build_envs, keep_workspaces, log)


def _run_session(set_name, task_ids, arm_list, reps, hosts, dry_run, hs, src, label, out_root, timeout, rss_limit,
                 build_envs, keep_workspaces, log) -> Path:
    unlock_all()
    doc, tasks = load_tasks(set_name, task_ids)
    found = arms.instruction_files()
    if found and not dry_run:
        raise SystemExit("instruction files would apply to every run (R3-15); move them aside first: "
                         + ", ".join(str(p) for p in found))
    bags = build_robotics() if set_name == "robotics" else all_bags()
    missing = sorted({t["bag"] for t in tasks if bags[t["bag"]].problem})
    if missing:
        raise SystemExit(f"bags not available: {', '.join(missing)} (see bench/download_datasets.sh)")
    if build_envs:
        envs = arms.build_envs(src, log=log)
    else:
        envs = arms.existing_envs()
        if envs is None:
            raise SystemExit("arm venvs missing; run without --no-build-envs once")
    mismatch = arms.source_mismatch(envs, src)
    if mismatch and not dry_run:
        raise SystemExit(f"{mismatch}. Run without --no-build-envs to install this tree.")
    codex_on: list[str] = []
    if "codex" in hosts and not dry_run:
        codex_on = codex_features_on(hs)
        still_on = sorted(set(codex_on) & set(arms.CODEX_OFF))
        if still_on:
            raise SystemExit(f"Codex features the eval turns off are still on: {', '.join(still_on)}")
    git = git_info(src)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{stamp}-{'dry' if dry_run else '-'.join(hosts)}{'-' + label if label else ''}"
    out_dir = out_root / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    s = Session(run_id, out_dir, runs_home() / "runs" / run_id, doc, bags, envs, src, hs, dry_run,
                keep_workspaces, timeout, rss_limit, skills=arms.skill_names(src))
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
        "installed_from": envs.source, **({"installed_from_mismatch": mismatch} if mismatch else {}),
        "resurrector": envs.resurrector_version, "python_envs": arms.PYTHON_VERSION, "skills": s.skills,
        "per_call_limits": arms.per_call_limits(timeout, hs),
        "tool_defaults": arms.tool_defaults(envs.lerobot_python),
        **({"codex_features_on": codex_on} if codex_on else {}),
        **({"instruction_files": [_sanitize(p) for p in found]} if found else {}),
        "machine": {"platform": platform.platform(), "python": sys.version.split()[0]},
        "bags": {k: {"kind": b.kind, "bytes": b.size, **({"rosdata": b.spec.get("rosdata")} if b.kind == "real" else {})}
                 for k, b in bags.items() if k in {t["bag"] for t in tasks}},
    }
    (out_dir / "run.json").write_text(json.dumps(meta, indent=2, default=str))
    (out_dir / "env-freeze.txt").write_text(envs.freeze)
    try:
        rows, calls = run_items(s, items, log)
    finally:
        unlock_all()
    publish(out_dir, s.record_root, rows, calls, tasks, doc, s.expanded)
    log(f"results: {out_dir} (full record: {s.record_root})")
    return out_dir


def report(out_dir: Path) -> str:
    """Rewrite a results folder's tables from the local record; the public copy alone can't recompute rules."""
    from bench.agent_eval import analyze

    rows, calls = analyze.load_results(out_dir)
    record_root = runs_home() / "runs" / out_dir.name
    if not (record_root / "runs.csv").is_file():
        return (out_dir / "table.md").read_text() if (out_dir / "table.md").is_file() else ""
    meta = json.loads((out_dir / "run.json").read_text())
    doc, tasks = load_tasks("all", meta.get("tasks"))
    pres = record_root / "prescribed.json"
    expanded = json.loads(pres.read_text()) if pres.is_file() else None
    publish(out_dir, record_root, rows, calls, tasks, doc, expanded)
    return (out_dir / "table.md").read_text()


def rescore(out_dir: Path, log=None, bags: dict | None = None) -> Path:
    """Grade a results folder again from its archived transcripts, call logs and workspaces.

    For harness fixes after a run (a parser or checker bug, a stricter init
    check): no agent runs again. Wall time, peak memory, page-cache state and
    a watchdog kill are kept from the first scoring.
    """
    from bench.agent_eval import analyze

    log = log or (lambda msg: print(msg, flush=True))
    with session_lock("rescore"):
        unlock_all()
        old_rows, _ = analyze.load_results(out_dir)
        meta = json.loads((out_dir / "run.json").read_text())
        doc, tasks = load_tasks("all", meta["tasks"])
        by_id = {t["id"]: t for t in tasks}
        settings = meta.get("settings", {})
        hs = arms.HostSettings(**{k: v for k, v in settings.items() if k in vars(arms.HostSettings())})
        if bags is None:
            bags = build_robotics() if meta.get("set") == "robotics" else all_bags()
        s = Session(meta["run_id"], out_dir, runs_home() / "runs" / meta["run_id"], doc,
                    bags, arms.existing_envs(), REPO, hs,
                    bool(meta.get("dry_run")), skills=meta.get("skills") or arms.skill_names(REPO))
        pres = s.record_root / "prescribed.json"
        if not pres.is_file():
            pres = out_dir / "prescribed.json"
        s.expanded = json.loads(pres.read_text()) if pres.is_file() else {}
        rows, calls = [], []
        for old in old_rows:
            task = by_id[old["task"]]
            item = {"task": task, "arm": int(old["arm"]), "host": old["host"], "rep": int(old["rep"]),
                    "order": int(old["order"] or 0)}
            try:
                record = s.record_root / old["slot"]
                bag = s.bags[task["bag"]]
                w = arms.Workspace(record / "ws", record / "home", record, bag.path, None)
                killed = old["status"] if old["status"] in ("oom", "timeout") else ""
                pr = ProcResult(int(old["exit_code"]) if old["exit_code"] not in ("", "None") else None,
                                float(old["wall_s"] or 0), int(float(old["peak_rss_mb"] or 0) * 2**20), killed)
                error = old["error"] if old["error"].startswith("fake agent") else ""
                row, c = score(s, item, old["slot"], w, record / "transcript.jsonl", pr, expected_for(s, task),
                               old["model"], old["effort"], old["page_cache"], bag, error, record)
            except Exception as e:  # noqa: BLE001 - one unreadable record must not stop the rest
                row, c = error_row(s, item, e), []
            if old["status"] != row["status"] or old["init_problems"] != row["init_problems"]:
                log(f"{old['slot']}: {old['status']} -> {row['status']}; "
                    f"init {old['init_problems']!r} -> {row['init_problems']!r}")
            rows.append(row)
            calls += c
        publish(out_dir, s.record_root, rows, calls, tasks, doc, s.expanded)
    return out_dir
