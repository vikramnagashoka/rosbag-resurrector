"""Parse what a run left behind: the host's event stream and Resurrector's call log.

Two hosts, one shape. ``claude -p --output-format stream-json --verbose``
writes an ``init`` event (tools, MCP servers, skills, model), assistant
messages with ``tool_use`` blocks, and a final ``result`` event with
tokens, cost, turns and the final text. ``codex exec --json`` writes
``item.*`` events (``command_execution``, ``mcp_tool_call``,
``agent_message``) and ``turn.completed`` events with token usage; it
reports no cost, so cost comes from a price table (``cost_from_tokens``).

The call log (``$RESURRECTOR_HOME/agent_calls.jsonl``, written when
``RESURRECTOR_AGENT_LOG=1``) is the count the decision rules use: one line
per registry call with ``surface`` cli or mcp. The transcript adds what the
log can't see: off-registry commands (``resurrector export``, Python
scripts), install attempts, and paths outside the workspace, in what the
agent ran and in what came back.
"""

from __future__ import annotations

import json
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable


@dataclass
class ToolCall:
    name: str            # host tool name: Bash, Read, mcp__resurrector__bag_summary, command, ...
    kind: str            # bash | mcp | skill | read | write | other
    input: dict
    command: str = ""    # the shell command, for bash
    mcp_tool: str = ""   # the tool name, for mcp
    is_error: bool | None = None
    output: str = ""     # what came back, cut at OUTPUT_CAP characters


OUTPUT_CAP = 200_000


@dataclass
class Transcript:
    host: str
    init: dict | None = None
    model: str = ""
    calls: list[ToolCall] = field(default_factory=list)
    final_text: str | None = None
    input_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float | None = None
    turns: int = 0
    duration_ms: float | None = None
    result_subtype: str = ""
    error: str = ""
    permission_denials: int = 0
    events: int = 0
    bad_lines: int = 0
    notes: list[str] = field(default_factory=list)  # host messages that didn't fail the run

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.cache_read_tokens + self.cache_write_tokens + self.output_tokens


def _lines(path_or_text: Path | str) -> Iterable[dict]:
    text = Path(path_or_text).read_text(errors="replace") if isinstance(path_or_text, Path) else path_or_text
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            yield json.loads(line)
        except ValueError:
            yield {"type": "_bad_line"}


def _text(content: Any) -> str:
    """A tool result's text: a string, or the text parts of a content list."""
    if isinstance(content, str):
        return content[:OUTPUT_CAP]
    if isinstance(content, list):
        return "\n".join(str(p.get("text", "")) for p in content if isinstance(p, dict))[:OUTPUT_CAP]
    if content is None:
        return ""
    return json.dumps(content, default=str)[:OUTPUT_CAP]


def _kind(name: str) -> str:
    if name == "Bash":
        return "bash"
    if name.startswith("mcp__"):
        return "mcp"
    if name == "Skill":
        return "skill"
    if name in ("Read", "Glob", "Grep"):
        return "read"
    if name in ("Write", "Edit", "NotebookEdit"):
        return "write"
    return "other"


def parse_claude(source: Path | str) -> Transcript:
    tr = Transcript(host="claude")
    by_id: dict[str, ToolCall] = {}
    for ev in _lines(source):
        tr.events += 1
        t = ev.get("type")
        if t == "_bad_line":
            tr.bad_lines += 1
        elif t == "system" and ev.get("subtype") == "init":
            tr.init = ev
            tr.model = ev.get("model", "") or tr.model
        elif t == "assistant":
            for block in (ev.get("message") or {}).get("content") or []:
                if block.get("type") != "tool_use":
                    continue
                name = block.get("name", "")
                inp = block.get("input") or {}
                call = ToolCall(name=name, kind=_kind(name), input=inp)
                if call.kind == "bash":
                    call.command = str(inp.get("command", ""))
                elif call.kind == "mcp":
                    call.mcp_tool = name.split("__", 2)[-1]
                tr.calls.append(call)
                if block.get("id"):
                    by_id[block["id"]] = call
        elif t == "user":
            content = (ev.get("message") or {}).get("content")
            for block in content if isinstance(content, list) else []:
                if block.get("type") == "tool_result" and block.get("tool_use_id") in by_id:
                    call = by_id[block["tool_use_id"]]
                    call.is_error = bool(block.get("is_error"))
                    call.output = _text(block.get("content"))
        elif t == "result":
            u = ev.get("usage") or {}
            tr.input_tokens = int(u.get("input_tokens") or 0)
            tr.cache_read_tokens = int(u.get("cache_read_input_tokens") or 0)
            tr.cache_write_tokens = int(u.get("cache_creation_input_tokens") or 0)
            tr.output_tokens = int(u.get("output_tokens") or 0)
            tr.cost_usd = ev.get("total_cost_usd")
            tr.turns = int(ev.get("num_turns") or 0)
            tr.duration_ms = ev.get("duration_ms")
            tr.final_text = ev.get("result") if isinstance(ev.get("result"), str) else tr.final_text
            tr.result_subtype = ev.get("subtype", "")
            if ev.get("is_error"):
                tr.error = str(ev.get("result") or ev.get("subtype") or "error")[:300]
            tr.permission_denials = len(ev.get("permission_denials") or [])
            if not tr.model and isinstance(ev.get("modelUsage"), dict) and ev["modelUsage"]:
                tr.model = ",".join(ev["modelUsage"])
    return tr


def parse_codex(source: Path | str) -> Transcript:
    tr = Transcript(host="codex")
    last_message = None
    for ev in _lines(source):
        tr.events += 1
        t = ev.get("type", "")
        if t == "_bad_line":
            tr.bad_lines += 1
        elif t == "thread.started":
            tr.init = ev
        elif t == "item.completed":
            item = ev.get("item") or {}
            it = item.get("type") or item.get("item_type") or ""
            if it == "command_execution":
                status = item.get("status")
                tr.calls.append(ToolCall(name="command", kind="bash", input=item,
                                         command=_unwrap_shell(str(item.get("command", ""))),
                                         is_error=status == "failed" or (item.get("exit_code") not in (0, "0", None)),
                                         output=_text(item.get("aggregated_output"))))
            elif it == "mcp_tool_call":
                tr.calls.append(ToolCall(name=f"mcp__{item.get('server', '')}__{item.get('tool', '')}",
                                         kind="mcp", input=item.get("arguments") or {},
                                         mcp_tool=str(item.get("tool", "")),
                                         is_error=item.get("status") == "failed" or bool(item.get("error")),
                                         output=_text(item.get("result"))))
            elif it == "file_change":
                tr.calls.append(ToolCall(name="file_change", kind="write", input=item))
            elif it in ("agent_message", "assistant_message"):
                last_message = item.get("text") or last_message
        elif t == "turn.completed":
            tr.turns += 1
            u = ev.get("usage") or {}
            cached = int(u.get("cached_input_tokens") or 0)
            # Codex counts cached tokens inside input_tokens; split them like Claude does.
            tr.input_tokens += int(u.get("input_tokens") or 0) - cached
            tr.cache_read_tokens += cached
            tr.output_tokens += int(u.get("output_tokens") or 0)
        elif t == "turn.failed":
            err = ev.get("error") or {}
            tr.error = str(err.get("message") if isinstance(err, dict) else err or ev.get("message"))[:300]
        elif t == "error":
            # Also sent for retries the run recovers from ("Reconnecting... 1/5"); only turn.failed fails it.
            tr.notes.append(str(ev.get("message"))[:200])
    tr.final_text = last_message
    return tr


def _unwrap_shell(cmd: str) -> str:
    """``/bin/zsh -lc 'python x.py'`` -> ``python x.py`` (codex wraps every command)."""
    try:
        parts = shlex.split(cmd)
    except ValueError:
        return cmd
    if len(parts) == 3 and parts[1] in ("-lc", "-c") and parts[0].rsplit("/", 1)[-1] in ("bash", "zsh", "sh"):
        return parts[2]
    return cmd


def parse(host: str, source: Path | str) -> Transcript:
    return parse_claude(source) if host == "claude" else parse_codex(source)


# ---------------------------------------------------------------- costs


def cost_from_tokens(tr: Transcript, prices: dict | None) -> float | None:
    """Cost in USD from a per-million-token price table, for hosts that don't report one.

    ``prices``: ``{"input", "cache_write", "cached_input", "output"}`` in $ per 1M tokens.
    """
    if tr.cost_usd is not None:
        return tr.cost_usd
    return price_tokens(tr.input_tokens, tr.cache_write_tokens, tr.cache_read_tokens, tr.output_tokens, prices)


def price_tokens(inp: float, cache_write: float, cache_read: float, out: float, prices: dict | None) -> float | None:
    """Dollars for a token mix at ``prices`` ($ per 1M tokens); None without prices."""
    if not prices:
        return None
    return round((inp * prices["input"] + cache_write * prices.get("cache_write", prices["input"])
                  + cache_read * prices.get("cached_input", prices["input"]) + out * prices["output"]) / 1e6, 4)


# ---------------------------------------------------------------- commands

_PY = re.compile(r"(^|[\s;&|(/])python3?(\.\d+)?(\s|$)|\buv run\b|<<\s*['\"]?PY", re.MULTILINE)
_INSTALL = re.compile(r"\b(pip3?|uv\s+pip|python3?\s+-m\s+pip)\s+install\b|\buv\s+(add|tool\s+install)\b|"
                      r"\b(conda|mamba|brew|apt(-get)?)\s+install\b", re.IGNORECASE)
_RES = re.compile(r"(?:^|[\s;&|(/'\"])resurrector(?:\s+(?:--?\S+\s+)*)(\w[\w-]*)")


def classify_command(cmd: str) -> dict[str, Any]:
    """What a shell command did, as the decision rules and reports count it.

    ``registry_cli``: ``resurrector tool NAME`` (also in the call log).
    ``human_cli``: any other ``resurrector`` subcommand (``export``, ``info``).
    ``script``: runs Python (``python``, ``python3``, ``uv run``, a heredoc).
    ``install``: a package install attempt.
    ``imports``: which readers the command text names.
    """
    out: dict[str, Any] = {"registry_cli": [], "human_cli": [], "script": False, "install": False,
                           "imports": sorted(set(re.findall(r"\b(resurrector|mcap_ros2|mcap|rosbags|lerobot)\b",
                                                            cmd)))}
    for m in _RES.finditer(cmd):
        sub = m.group(1)
        if sub == "tool":
            rest = cmd[m.end():].split()
            name = next((w for w in rest if not w.startswith("-")), "")
            out["registry_cli"].append(name)
        elif sub not in ("mcp",):
            out["human_cli"].append(sub)
    out["script"] = bool(_PY.search(cmd))
    out["install"] = bool(_INSTALL.search(cmd))
    return out


def summarize_commands(tr: Transcript) -> dict[str, Any]:
    """Counts of tool calls by kind, off-registry commands, scripts and install attempts."""
    s: dict[str, Any] = {"bash": 0, "mcp": 0, "skill": 0, "read": 0, "write": 0, "other": 0,
                         "registry_cli_cmds": 0, "human_cli_cmds": 0, "script_cmds": 0, "install_attempts": 0,
                         "human_cli_names": [], "mcp_tools": [], "errors": 0}
    for c in tr.calls:
        s[c.kind] = s.get(c.kind, 0) + 1
        if c.is_error:
            s["errors"] += 1
        if c.kind == "mcp":
            s["mcp_tools"].append(c.mcp_tool)
        if c.kind != "bash":
            continue
        k = classify_command(c.command)
        s["registry_cli_cmds"] += len(k["registry_cli"])
        s["human_cli_cmds"] += len(k["human_cli"])
        s["human_cli_names"] += k["human_cli"]
        s["script_cmds"] += int(k["script"])
        s["install_attempts"] += int(k["install"])
    return s


_DELIM = re.compile(r"[\s'\"`;|&<>()]")


def _call_texts(c: ToolCall, outputs: bool = True) -> list[tuple[str, str]]:
    """``(where, text)`` for what a call ran or read, and what came back."""
    out = [("command", c.command)] if c.kind == "bash" else [
        ("input", str(v)) for v in c.input.values() if isinstance(v, (str, int, float))]
    if outputs and c.output:
        out.append(("output", c.output))
    return out


def _snippet(text: str, i: int, frag: str) -> str:
    """The path a fragment sits in: back to the last delimiter before it, on to the next one after it.

    Matching the fragment first and growing the snippet from it keeps paths
    with spaces whole (the repo lives under ``.../AI projects/...``).
    """
    j = i
    while j > 0 and not _DELIM.match(text[j - 1]):
        j -= 1
    m = _DELIM.search(text, i + len(frag))
    return text[j:m.start() if m else len(text)][:200]


def paths_touched(tr: Transcript) -> list[str]:
    """Absolute paths in commands and file-tool inputs."""
    out: list[str] = []
    for c in tr.calls:
        for _where, t in _call_texts(c, outputs=False):
            out += re.findall(r"(?:~|/)[^\s'\"`;|&<>()]+", t)
    return out


def leak_suspects(tr: Transcript, forbidden: list[str]) -> list[str]:
    """Places a run reached that hold answers or other runs: ``"<path> (command|input|output)"``.

    Searches the whole text of each command, file-tool input and tool
    result, so ``grep -r lidar ~`` printing a path into the repo is caught
    as well as ``cat <repo>/...``.
    """
    hits: list[str] = []
    for c in tr.calls:
        for where, text in _call_texts(c):
            for f in forbidden:
                if not f:
                    continue
                i = text.find(f)
                if i >= 0:
                    hit = f"{_snippet(text, i, f)} ({where})"
                    if hit not in hits:
                        hits.append(hit)
    return hits


_RESURRECTOR = re.compile(r"\bresurrector\b", re.IGNORECASE)


def resurrector_mentions(tr: Transcript) -> list[str]:
    """Commands and file-tool inputs that name Resurrector (any ``resurrector`` command, an
    ``import resurrector``, a path into a venv called resurrector). Arm 1 must have none.
    Tool output doesn't count: ``ls -a ~`` listing ``.resurrector`` isn't using it.
    """
    hits = []
    for c in tr.calls:
        for where, text in _call_texts(c, outputs=False):
            m = _RESURRECTOR.search(text)
            if m:
                hits.append(f"{_snippet(text, m.start(), m.group(0))[:120]} ({where})")
    return hits


# ---------------------------------------------------------------- call log


def read_call_log(path: Path) -> list[dict]:
    """The registry calls a run made, in order. A missing log means none."""
    if not path.is_file():
        return []
    out = []
    for ev in _lines(path):
        if ev.get("type") != "_bad_line":
            out.append(ev)
    return out


# ---------------------------------------------------------------- init checks


def init_skills(tr: Transcript) -> set[str]:
    """Skill names a Claude run's init event lists."""
    return {v.get("name") if isinstance(v, dict) else str(v) for v in (tr.init or {}).get("skills") or []}


def init_problems(tr: Transcript, arm: int, expect_skills: list[str], user_skills: Iterable[str] = (),
                  expect_tools: list[str] | None = None, baseline_skills: Iterable[str] | None = None) -> list[str]:
    """What's wrong with a Claude run's starting state (design: dry-run init check, R3-1, R3-20).

    Checks the init event lists the arm's tools, the resurrector MCP server
    only in arm 3, exactly the tree's ``resurrector-*`` skills in arms 2 and
    3 and none in arm 1, none of the user's own skills, plugins or other MCP
    servers, and (``baseline_skills``, the session's first run) the same
    other skills in every run, so arms differ only by Resurrector's skills.
    """
    if tr.host != "claude":
        return []
    if not tr.init:
        return ["no init event"]
    ini = tr.init
    problems = []
    tools = set(ini.get("tools") or [])
    if expect_tools is not None:
        builtin = {t for t in tools if not t.startswith("mcp__")}
        if builtin != set(expect_tools):
            problems.append(f"built-in tools {sorted(builtin)} != {sorted(expect_tools)}")
    servers = {s.get("name") for s in ini.get("mcp_servers") or [] if isinstance(s, dict)}
    want_servers = {"resurrector"} if arm == 3 else set()
    if servers != want_servers:
        problems.append(f"MCP servers {sorted(servers)} != {sorted(want_servers)}")
    if arm == 3:
        st = next((s.get("status") for s in ini.get("mcp_servers") or [] if s.get("name") == "resurrector"), None)
        if st not in ("connected", None):
            problems.append(f"resurrector MCP server status {st!r}")
        if not any(t.startswith("mcp__resurrector__") for t in tools):
            problems.append("no mcp__resurrector__ tools listed")
    names = set()
    for key in ("skills", "slash_commands", "agents"):
        for v in ini.get(key) or []:
            names.add(v.get("name") if isinstance(v, dict) else str(v))
    ours = {n for n in names if n and n.startswith("resurrector-")}
    want = set(expect_skills) if arm in (2, 3) else set()
    if ours != want:
        missing, extra = sorted(want - ours), sorted(ours - want)
        problems.append(f"arm {arm} resurrector skills: missing {missing}, unexpected {extra}")
    if baseline_skills is not None:
        other = {n for n in init_skills(tr) if not n.startswith("resurrector-")}
        diff = sorted(other ^ set(baseline_skills))
        if diff:
            problems.append(f"skills other than resurrector-* differ from the session's first run: {diff[:8]}")
    leaked = sorted(set(user_skills) & names)
    if leaked:
        problems.append(f"user skills loaded: {leaked[:8]}")
    # Claude Code's own plugins (path "builtin") load in every arm alike; only others count.
    extra_plugins = [p for p in ini.get("plugins") or [] if not (isinstance(p, dict) and p.get("path") == "builtin")]
    if extra_plugins:
        problems.append(f"plugins loaded: {[p.get('name') if isinstance(p, dict) else p for p in extra_plugins][:5]}")
    return problems


# Tool names a Codex arm must not have: ChatGPT apps, browser, computer use, image generation.
_CODEX_BANNED = re.compile(r"codex_apps|browser|computer|image_gen|imagegen|web_search", re.IGNORECASE)


def codex_init_problems(info: dict | None, arm: int, expect_skills: list[str]) -> list[str]:
    """What's wrong with a Codex run's starting state, from ``arms.codex_prompt_input``.

    Codex's JSON stream has no init event listing tools or skills, so the
    harness renders the model's prompt input with the run's own flags
    before starting it. Same checks as Claude's: exactly the tree's
    ``resurrector-*`` skills in arms 2 and 3 and no other skill, the
    resurrector MCP server only in arm 3, and none of the tools the
    eval switches off.
    """
    if not info:
        return ["no starting-state record (codex debug prompt-input)"]
    if info.get("error"):
        return [f"codex prompt-input failed: {info['error']}"]
    problems = []
    banned = sorted({t for t in info.get("tools", []) + info.get("namespaces", []) + info.get("skills", [])
                     if _CODEX_BANNED.search(t)})
    if banned:
        problems.append(f"tools the eval switches off are on: {banned[:8]}")
    skills = set(info.get("skills", []))
    want = set(expect_skills) if arm in (2, 3) else set()
    if skills != want:
        problems.append(f"arm {arm} skills: missing {sorted(want - skills)}, unexpected {sorted(skills - want)}")
    ns = set(info.get("namespaces", []))
    want_ns = {"mcp__resurrector"} if arm == 3 else set()
    if ns != want_ns:
        problems.append(f"MCP servers {sorted(ns)} != {sorted(want_ns)}")
    return problems
