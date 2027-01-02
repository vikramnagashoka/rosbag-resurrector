"""``resurrector agent install / uninstall / status``: the tools and skills in an agent host.

Where each host keeps the MCP server entry and the skills (paths are under
the workspace, or under the home folder with ``--user``)::

    host    project scope                         user scope (--user)
    ------  ------------------------------------  --------------------------------------------
    claude  .mcp.json  mcpServers.resurrector     `claude mcp add-json --scope user` (reads
                                                  <CLAUDE_CONFIG_DIR or ~>/.claude.json)
            .claude/skills/                       <CLAUDE_CONFIG_DIR or ~/.claude>/skills/
    codex   .codex/config.toml  marker block      <CODEX_HOME or ~/.codex>/config.toml
            .agents/skills/                       ~/.agents/skills/
    cursor  .cursor/mcp.json  mcpServers          ~/.cursor/mcp.json
            .agents/skills/  (shared with codex)  ~/.agents/skills/  (shared with codex)
    vscode  .mcp.json  (shared with claude)       <COPILOT_HOME or ~/.copilot>/mcp-config.json
            .github/skills/                       <COPILOT_HOME or ~/.copilot>/skills/

What one install writes:

- **The server entry** runs this same install by absolute path (frozen app:
  ``sys.executable``; pip, pipx, uv tool: the console script), never a
  bare ``resurrector``: hosts started from the Dock or an editor often lack
  the shell's PATH. ``--command uvx`` writes ``<abs uvx> --from
  rosbag-resurrector==<version> resurrector`` instead (also what ``auto``
  writes when this copy runs from uvx's cache). Args are ``mcp --out
  <workspace>/resurrector_out`` (``--out`` moves it). ``env`` pins ``RESURRECTOR_ALLOWED_ROOTS``
  (home, temp, the workspace or with ``--user`` the server's working
  folder ``.``, RESURRECTOR_HOME and each ``--allow``),
  ``RESURRECTOR_HOME`` when the shell sets it, ``RESURRECTOR_DECODERS``
  with ``--decoders``, ``RESURRECTOR_TOOL_TIMEOUT`` equal to the host
  timeout written, ``RESURRECTOR_WORKSPACE`` (project entries: the folder,
  so the server's hints can name ``agent install --workspace <it>``), and
  ``RESURRECTOR_INSTALLED_BY``: the mark that tells
  this installer's entries from hand-written ones (it also records a
  ``--tool-timeout`` the user gave). PATH is never set: VS Code appends to
  it, Codex replaces it.
- **Codex** gets ``startup_timeout_sec``, ``tool_timeout_sec`` (default 900,
  raised for big bags) and every tool approved (:data:`CODEX_PROMPT_TOOLS`
  lists tools that ask first; none by default).
- **Skills**: the selected folders in ``resurrector/agent/skills/`` (all by default), copied with a
  ``.resurrector-managed`` file (version and content hash). An edited copy,
  a link, or a folder something else wrote is left as it is (the rest is
  installed, and the plan's ``kept`` says what was left); ``--force``
  replaces it. Codex and Cursor share a selection. ``--skills-only``
  skips server configuration and writes the CLI command into each skill.

Merge rules: JSON configs keep every other key (and every other key of our
own entry, and env vars we don't manage), and only our entry's text is put
in and taken out, laid out as the rest of the file is; a file that isn't
plain JSON (comments, trailing commas) is refused with the entry to paste.
TOML: our ``[mcp_servers.resurrector*]`` tables are
found by their headers (Codex's own writer drops comments, so the
``# >>> resurrector >>>`` markers are a courtesy, not the anchor); nothing
else in the file is edited, with no TOML writer dependency, and tomllib
(or tomli) checks that the result parses and that every other setting is
unchanged. An entry this installer didn't write is replaced only with
``--force`` and never removed. A re-install keeps what the earlier one
pinned unless a flag replaces it: allowed roots add up, the timeout,
decoders and output folder stay.

Every command first builds a :class:`Plan` of actions and refusals, so a
refusal writes nothing and ``--print`` shows exactly what would happen.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from resurrector.core import invocation
from resurrector.core.exceptions import AgentConfigError, AgentInstallError
from resurrector.core.paths import (
    ALLOWED_ROOTS_ENV, HOME_ENV, cannot_be_listed, home_root, is_within, resurrector_home, temp_root, user_path,
)

HOSTS = ("claude", "codex", "cursor", "vscode")
HOST_NAMES = {"claude": "Claude Code", "codex": "Codex", "cursor": "Cursor", "vscode": "VS Code Copilot"}
SERVER_NAME = "resurrector"
DIST = invocation.DIST
OUT_DIR_NAME = "resurrector_out"
MANAGED_FILE = ".resurrector-managed"

TOOL_TIMEOUT_ENV = "RESURRECTOR_TOOL_TIMEOUT"
DECODERS_ENV = "RESURRECTOR_DECODERS"
# Marks an entry this installer wrote. Kept in env because every host keeps
# env (Claude Code's `add-json` drops unknown keys, Codex's writer drops
# comments). Its value also records a --tool-timeout the user gave, so a
# later install can tell it from a timeout the installer chose.
INSTALLED_BY_ENV = "RESURRECTOR_INSTALLED_BY"
INSTALLED_BY = "resurrector agent install"
# The folder a project entry was written for. A command run to change that
# entry (`agent install --allow DIR`) has to name it: a new terminal starts in
# the home folder, where the same command would set up a second copy.
WORKSPACE_ENV = "RESURRECTOR_WORKSPACE"
MANAGED_ENV = (INSTALLED_BY_ENV, ALLOWED_ROOTS_ENV, HOME_ENV, DECODERS_ENV, TOOL_TIMEOUT_ENV, WORKSPACE_ENV)
# Keys of a JSON server entry this installer owns; any other key the user
# added (``disabled``, ``alwaysAllow``, ...) survives a re-install.
MANAGED_KEYS = ("type", "command", "args", "env", "timeout")

# Codex: the plan's R5 defaults. Codex's own defaults are 10 s and 60 s.
CODEX_STARTUP_TIMEOUT_SEC = 30
CODEX_TOOL_TIMEOUT_SEC = 900
# Tools Codex asks about on every call (`approval_mode = "prompt"`); the rest
# run without asking (`default_tools_approval_mode = "approve"`). Empty: a
# "prompt" tool always fails under `codex exec` (approval policy never) and
# can't be approved for a session, and Codex's own `auto` mode asks for none
# of these tools (the server marks them non-destructive and closed-world).
# export writes only under --out. Decision D5, pending the user's call.
CODEX_PROMPT_TOOLS: tuple[str, ...] = ()

TOML_BEGIN = "# >>> resurrector >>>"
TOML_END = "# <<< resurrector <<<"
# The two comment lines under TOML_BEGIN (matched by prefix when removing).
TOML_NOTE = ("# Written by `resurrector agent install`", "# mcp_servers.resurrector tables;")
MD_BEGIN = "<!-- >>> resurrector >>> -->"
MD_END = "<!-- <<< resurrector <<< -->"

# --bags sizing: how many of the largest bag files get their message count read.
SIZING_FILES = 20
WALK_ENTRY_CAP = 20_000
TIMEOUT_LOG_DAYS = 7


# Short names used throughout this module and by the CLI.
InstallError = AgentInstallError
ConfigError = AgentConfigError


_ISSUES_URL = "https://github.com/vikramnagashoka/rosbag-resurrector/issues"


# ---------------------------------------------------------------- where things go


@dataclass(frozen=True)
class Target:
    """Where one host keeps its server entry and skills, in one scope."""

    host: str
    scope: str  # "project" | "user"
    config: Path  # JSON or TOML file (claude --user: the .claude.json the CLI writes)
    kind: str  # "json" | "toml" | "claude-cli"
    skills: Path

    @property
    def label(self) -> str:
        return HOST_NAMES[self.host]


def _home() -> Path:
    return Path.home()


def _env_dir(var: str, default: Path) -> Path:
    raw = os.environ.get(var, "").strip()
    return Path(raw).expanduser() if raw else default


def claude_config_dir() -> Path:
    return _env_dir("CLAUDE_CONFIG_DIR", _home() / ".claude")


def claude_user_file() -> Path:
    """The file ``claude mcp add-json --scope user`` writes (checked with Claude Code 2.1.292)."""
    raw = os.environ.get("CLAUDE_CONFIG_DIR", "").strip()
    return Path(raw).expanduser() / ".claude.json" if raw else _home() / ".claude.json"


def target(host: str, scope: str, workspace: Path) -> Target:
    """The config file and skills folder of ``host`` in ``scope`` (see the module table)."""
    if scope == "project":
        ws = workspace
        return {
            "claude": Target("claude", scope, ws / ".mcp.json", "json", ws / ".claude" / "skills"),
            "codex": Target("codex", scope, ws / ".codex" / "config.toml", "toml", ws / ".agents" / "skills"),
            "cursor": Target("cursor", scope, ws / ".cursor" / "mcp.json", "json", ws / ".agents" / "skills"),
            "vscode": Target("vscode", scope, ws / ".mcp.json", "json", ws / ".github" / "skills"),
        }[host]
    home = _home()
    copilot = _env_dir("COPILOT_HOME", home / ".copilot")
    return {
        "claude": Target("claude", scope, claude_user_file(), "claude-cli", claude_config_dir() / "skills"),
        "codex": Target("codex", scope, _env_dir("CODEX_HOME", home / ".codex") / "config.toml", "toml",
                        home / ".agents" / "skills"),
        "cursor": Target("cursor", scope, home / ".cursor" / "mcp.json", "json", home / ".agents" / "skills"),
        "vscode": Target("vscode", scope, copilot / "mcp-config.json", "json", copilot / "skills"),
    }[host]


def _sharers(t: Target, workspace: Path, attr: str) -> list[str]:
    """Hosts in the same scope whose ``attr`` (config or skills) is the same path as ``t``'s."""
    mine = getattr(t, attr)
    return [h for h in HOSTS if getattr(target(h, t.scope, workspace), attr) == mine]


def parse_hosts(values: list[str] | None) -> list[str]:
    """``--for claude,codex --for vscode`` -> ["claude", "codex", "vscode"], in host order."""
    names: list[str] = []
    for v in values or []:
        names += [p.strip().lower() for p in v.split(",") if p.strip()]
    aliases = {"claude-code": "claude", "copilot": "vscode", "vs-code": "vscode", "code": "vscode"}
    names = [aliases.get(n, n) for n in names]
    bad = [n for n in names if n not in HOSTS]
    if bad:
        raise InstallError(f"Unknown host {', '.join(map(repr, bad))}. Use --for with any of: {', '.join(HOSTS)}.")
    return [h for h in HOSTS if h in names]


def host_signs(workspace: Path, scope: str) -> dict[str, list[Path]]:
    """What shows that a host is used here: its folder, its instructions file, and its MCP config outside that folder."""
    if scope == "project":
        names = {
            "claude": [".claude", "CLAUDE.md", ".mcp.json"],
            "codex": [".codex", "AGENTS.md"],
            "cursor": [".cursor"],
            "vscode": [".vscode", ".github/copilot-instructions.md"],
        }
        return {h: [workspace / n for n in names[h]] for h in HOSTS}
    home = _home()
    return {
        "claude": [claude_config_dir(), claude_user_file()],
        "codex": [_env_dir("CODEX_HOME", home / ".codex")],
        "cursor": [home / ".cursor"],
        "vscode": [_env_dir("COPILOT_HOME", home / ".copilot")],
    }


def detect_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts this workspace (or home, for --user) shows signs of (:func:`host_signs`), plus hosts we already installed.

    A host with our entry or skills already counts too, so ``agent install
    --tool-timeout N`` (the hint a tool error gives) reaches every host the
    first install did. VS Code reads ``.mcp.json`` too: one that holds only
    the entry we wrote for VS Code is no sign of Claude Code.
    """
    installed = set(installed_hosts(workspace, scope))
    signs = host_signs(workspace, scope)
    claude = target("claude", scope, workspace)
    if "vscode" in installed and "vscode" in _sharers(claude, workspace, "config") and _only_our_entry(claude):
        signs["claude"].remove(claude.config)
    found = installed | {h for h, paths in signs.items() if any(p.exists() for p in paths)}
    return [h for h in HOSTS if h in found]


def _only_our_entry(t: Target) -> bool:
    """Does ``t``'s JSON config hold the entry this installer wrote and nothing else?"""
    try:
        data = read_json(t.config)
    except ConfigError:
        return False
    return our_entry(t) is not None and list(data) == ["mcpServers"] and list(data["mcpServers"]) == [SERVER_NAME]


def present_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts whose config has an entry this installer wrote, or whose skills folder has our skills.

    Attribute a shared skills folder to its recorded hosts when known. Otherwise
    a Cursor skills-only install would make uninstall parse Codex's config.
    """
    hosts = []
    for h in HOSTS:
        t = target(h, scope, workspace)
        owners = _choices(t).hosts
        if our_entry(t) is not None or ((not owners or h in owners) and managed_skills(t.skills)):
            hosts.append(h)
    return hosts


def installed_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts that have our server entry or our skills in ``scope``.

    When there is no record of which host owns a shared file, a host counts
    by what is its own: Claude Code and VS Code by their skills folder (they share
    ``.mcp.json``), Codex and Cursor by their config (they share
    ``.agents/skills``). Where nothing is shared (most user-scope paths),
    either counts.
    """
    out = []
    for h in HOSTS:
        t = target(h, scope, workspace)
        own_config = len(_sharers(t, workspace, "config")) == 1
        own_skills = len(_sharers(t, workspace, "skills")) == 1
        has_entry = our_entry(t) is not None
        choices = _choices(t)
        has_skills = bool(managed_skills(t.skills) or ((has_entry or h in choices.hosts) and other_skills(t.skills)))
        if (own_config and has_entry) or (own_skills and has_skills) or (
            h in choices.hosts and (has_skills or (choices.hosts[h] and has_entry))
        ):
            out.append(h)
    return out


# ---------------------------------------------------------------- the server command


def _installed_as_distribution() -> bool:
    from importlib import metadata

    try:
        metadata.distribution(DIST)
        return True
    except metadata.PackageNotFoundError:
        return False


def launcher(command: str = "auto") -> list[str]:
    """argv prefix that runs ``resurrector`` for this install (``mcp`` and its flags follow).

    ``auto``: the frozen binary or console script by absolute path
    (:func:`invocation.this_executable`); with neither, ``<python> -m
    resurrector`` when this interpreter has the package installed (an
    editable install works from any folder). ``uvx``: the absolute ``uvx``
    with this exact version pinned.
    """
    from resurrector import __version__

    if command == "uvx":
        uvx = shutil.which("uvx")
        if not uvx:
            raise InstallError("--command uvx needs uv's `uvx` on PATH (https://docs.astral.sh/uv/). "
                               "Install uv, or use the default --command auto.")
        return [os.path.abspath(uvx), "--from", f"{DIST}=={__version__}", "resurrector"]
    if command != "auto":
        raise InstallError(f"--command must be auto or uvx, not {command!r}.")
    exe = invocation.this_executable()
    if exe is not None:
        return [os.path.abspath(str(exe))]
    if _installed_as_distribution():
        return [os.path.abspath(sys.executable), "-m", "resurrector"]
    raise InstallError(
        "This copy of Resurrector runs from a source folder that isn't installed, so a host couldn't start it "
        "from another folder. Install it (pip install -e <folder>) or use --command uvx."
    )


def _abs(p: Path | str) -> str:
    return str(user_path(p).resolve())


# An allowed root of "." is the server's working folder: core.paths
# resolves each root when a call checks a path, so a relative one follows
# the folder the host started the server in.
SERVER_CWD_ROOT = "."


def default_roots(workspace: Path, scope: str) -> list[str]:
    """The defaults ``core.paths.resolve_allowed_roots`` uses: home, temp, the working folder, RESURRECTOR_HOME.

    Project scope pins the workspace as the working folder. User scope
    serves every project, so it writes ``.`` (the server's working folder,
    resolved per call) and a project outside home and temp stays readable,
    as it is for a server started without the env var.
    """
    # HOME=/ written out would be an absolute "/", which counts as the user's own choice.
    roots = [_abs(Path.home())] if home_root() else []
    if (tmp := temp_root()) is not None:
        roots.append(str(tmp))
    roots.append(_abs(workspace) if scope == "project" else SERVER_CWD_ROOT)
    roots.append(_abs(resurrector_home()))
    return roots


def _dedupe(items) -> list:
    seen: set = set()
    out = []
    for i in items:
        if i not in seen:
            seen.add(i)
            out.append(i)
    return out


def _split_paths(value: Any) -> list[str]:
    if not isinstance(value, str):
        return []
    return [p for p in (x.strip() for x in value.split(os.pathsep)) if p]


@dataclass
class ExistingEntry:
    """The parts of an earlier install's entry that a re-install keeps."""

    roots: list[str] = field(default_factory=list)
    decoders: list[str] = field(default_factory=list)
    out_dir: str | None = None  # the --out in the server's args
    workspace: str | None = None  # the folder a project entry was written for
    timeout_sec: int | None = None  # the timeout written, whoever chose it
    user_timeout: int | None = None  # a --tool-timeout the user gave (recorded in INSTALLED_BY_ENV)


def _int_or_none(v: Any) -> int | None:
    try:
        n = int(float(v))
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


_INSTALLED_BY_VALUE = re.compile(rf"{re.escape(INSTALLED_BY)}(?: --tool-timeout (\d+))?")


def installed_by_value(user_timeout: int | None) -> str:
    """The INSTALLED_BY_ENV value: the mark, plus a --tool-timeout the user gave."""
    return INSTALLED_BY + (f" --tool-timeout {user_timeout}" if user_timeout else "")


def existing_settings(t: Target, entry: dict | None) -> ExistingEntry:
    if not entry:
        return ExistingEntry()
    env = entry.get("env") if isinstance(entry.get("env"), dict) else {}
    timeout = None
    if t.kind == "toml":
        timeout = _int_or_none(entry.get("tool_timeout_sec"))
    elif t.host == "claude" and entry.get("timeout") is not None:
        ms = _int_or_none(entry.get("timeout"))
        timeout = ms // 1000 if ms and ms >= 1000 else None
    if timeout is None:
        timeout = _int_or_none(env.get(TOOL_TIMEOUT_ENV))
    m = _INSTALLED_BY_VALUE.fullmatch(str(env.get(INSTALLED_BY_ENV) or ""))
    user_timeout = _int_or_none(m.group(1)) if m else None
    args = [a for a in entry.get("args") or [] if isinstance(a, str)]
    out_dir = args[args.index("--out") + 1] if "--out" in args[:-1] else None
    workspace = env.get(WORKSPACE_ENV)
    return ExistingEntry(_split_paths(env.get(ALLOWED_ROOTS_ENV)), _split_paths(env.get(DECODERS_ENV)), out_dir,
                         workspace if isinstance(workspace, str) else None, timeout, user_timeout)


@dataclass
class Settings:
    """What one install pins (before merging with an earlier entry)."""

    workspace: Path
    scope: str
    launcher: list[str]
    allow: list[str] = field(default_factory=list)
    decoders: list[str] = field(default_factory=list)
    out: str | None = None  # --out
    tool_timeout: int | None = None  # --tool-timeout
    sized_timeout: int | None = None  # from --bags / bags found in the workspace
    sized_by: dict | None = None  # which bag set sized_timeout

    def out_dir(self, existing: ExistingEntry) -> str:
        """--out, else the folder an earlier install (or a hand edit) chose, else the default.

        An earlier entry's default isn't a choice: it moves with a project
        folder that was renamed since.
        """
        base = self.workspace if self.scope == "project" else Path.home()
        default = _abs(base / OUT_DIR_NAME)
        old_default = _abs(Path(existing.workspace) / OUT_DIR_NAME) if existing.workspace else default
        kept = existing.out_dir if existing.out_dir not in (default, old_default) else None
        return self.out or kept or default


@dataclass
class ServerSpec:
    """The server entry for one host, after merging with what was there."""

    command: str
    args: list[str]
    env: dict[str, str]
    timeout_sec: int | None  # the host timeout written, also RESURRECTOR_TOOL_TIMEOUT
    raised_from: int | None = None  # an earlier installer-chosen timeout that sizing raised


def server_spec(t: Target, s: Settings, existing: ExistingEntry) -> ServerSpec:
    roots = _dedupe([*existing.roots, *default_roots(s.workspace, s.scope), *s.allow])
    roots = [r for r in roots if not cannot_be_listed(r)]  # refused, unless another of them holds it
    user_timeout = s.tool_timeout or existing.user_timeout
    env = {INSTALLED_BY_ENV: installed_by_value(user_timeout), ALLOWED_ROOTS_ENV: os.pathsep.join(roots)}
    # The shell's RESURRECTOR_HOME, so the server keeps its cache, call log and
    # decoders where `agent status` (run from that shell) looks. Codex passes
    # MCP servers only an allowlist of env vars, and editors started from the
    # Dock don't have the shell's.
    if os.environ.get(HOME_ENV, "").strip():
        env[HOME_ENV] = _abs(resurrector_home())
    if s.scope == "project":
        env[WORKSPACE_ENV] = _abs(s.workspace)
    decoders = s.decoders or existing.decoders
    if decoders:
        env[DECODERS_ENV] = os.pathsep.join(decoders)
    raised_from = None
    if user_timeout:
        timeout = user_timeout  # the user's --tool-timeout, now or from an earlier install, stays
    elif t.host == "codex":
        # Installer-chosen: the default, raised by sizing; never lowered without --tool-timeout.
        timeout = max(CODEX_TOOL_TIMEOUT_SEC, s.sized_timeout or 0, existing.timeout_sec or 0)
        if existing.timeout_sec and timeout > existing.timeout_sec:
            raised_from = existing.timeout_sec
    else:
        # Claude Code's default is about 28 h; Cursor and VS Code document
        # none. Write one only when asked.
        timeout = existing.timeout_sec
    if timeout:
        env[TOOL_TIMEOUT_ENV] = str(timeout)
    argv = [*s.launcher, "mcp", "--out", s.out_dir(existing)]
    return ServerSpec(command=argv[0], args=argv[1:], env=env, timeout_sec=timeout, raised_from=raised_from)


def _claude_reads(t: Target) -> bool:
    """Whether Claude Code reads ``t``'s config (its own, or the project .mcp.json it shares with VS Code)."""
    return t.host == "claude" or (t.scope == "project" and t.config.name == ".mcp.json")


def json_entry(t: Target, spec: ServerSpec, existing: dict | None) -> dict:
    """The JSON entry: our keys first, then every other key the old entry had."""
    entry: dict[str, Any] = {"type": "stdio", "command": spec.command, "args": spec.args}
    old_env = existing.get("env") if isinstance(existing, dict) and isinstance(existing.get("env"), dict) else {}
    env = {k: v for k, v in old_env.items() if k not in MANAGED_ENV}
    env.update(spec.env)
    entry["env"] = env
    # Claude Code's per-server `timeout` (ms), written whatever host this run
    # targets when Claude Code reads the file: a VS Code-only install into the
    # shared .mcp.json must not drop it. VS Code's reader ignores unknown keys
    # (checked in VS Code 1.148).
    if spec.timeout_sec and _claude_reads(t):
        entry["timeout"] = spec.timeout_sec * 1000
    for k, v in (existing or {}).items():
        if k not in MANAGED_KEYS:
            entry[k] = v
    if t.host == "vscode" and t.scope == "user":
        # The Copilot CLI file: VS Code writes `"tools": ["*"]` on every entry it adds there.
        entry.setdefault("tools", ["*"])
    return entry


def runs_resurrector(entry: Any) -> bool:
    """Whether a server entry runs Resurrector's MCP server (written by this installer or by hand)."""
    if not isinstance(entry, dict):
        return False
    args = [a for a in entry.get("args") or [] if isinstance(a, str)]
    command = str(entry.get("command") or "")
    words = [command, *args]
    return "mcp" in args and any(
        Path(w).stem.lower() == "resurrector" or DIST in w or w == "resurrector" for w in words
    )


def is_our_entry(entry: Any) -> bool:
    """Whether this installer wrote the entry: its env carries :data:`INSTALLED_BY_ENV`.

    Only these are updated without ``--force`` and removed by uninstall; a
    hand-written ``resurrector`` entry is the user's.
    """
    if not isinstance(entry, dict) or not isinstance(entry.get("env"), dict):
        return False
    return str(entry["env"].get(INSTALLED_BY_ENV) or "").startswith(INSTALLED_BY)


def _describe(entry: dict) -> str:
    if not entry.get("command"):
        keys = [f"{k}.{sub}" if isinstance(v, dict) else str(k)
                for k, v in entry.items() for sub in (v if isinstance(v, dict) and v else [None])]
        return f"no command; it sets {', '.join(sorted(keys)) or 'nothing'}"
    return invocation.shell_line([str(entry["command"]),
                                  *[str(a) for a in entry.get("args") or [] if isinstance(a, (str, int))]])


# ---------------------------------------------------------------- JSON files


def _strip_jsonc(text: str) -> str:
    """``text`` without // and /* */ comments or trailing commas (to tell JSONC from broken JSON)."""
    out, i, n, in_str = [], 0, len(text), False
    while i < n:
        c = text[i]
        if in_str:
            out.append(c)
            if c == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if c == '"':
                in_str = False
        elif c == '"':
            in_str = True
            out.append(c)
        elif text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        else:
            out.append(c)
        i += 1
    return re.sub(r",(\s*[}\]])", r"\1", "".join(out))


def read_json(path: Path) -> dict:
    """The config as a dict ({} when missing or empty); ConfigError when it isn't a plain JSON object."""
    try:
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError) as e:
        raise ConfigError(f"Can't read {path}: {e}") from e
    if not text.strip():
        return {}
    try:
        data = json.loads(text)
    except ValueError as e:
        try:
            json.loads(_strip_jsonc(text))
            why = "has comments or trailing commas, which this installer would lose"
        except ValueError:
            why = f"isn't valid JSON ({e})"
        raise ConfigError(f"{path} {why}.") from e
    if not isinstance(data, dict):
        raise ConfigError(f"{path} isn't a JSON object.")
    return data


def _servers_key(data: dict, path: Path) -> dict:
    servers = data.get("mcpServers")
    if servers is None:
        return {}
    if not isinstance(servers, dict):
        raise ConfigError(f"{path}: mcpServers isn't an object.")
    return servers


def _write_text(path: Path, text: str) -> None:
    """Write through a temp file and rename, keeping the old file's mode; follows a symlinked config."""
    dest = path.resolve() if path.is_symlink() else path
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{dest.name}.", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        if dest.exists():
            shutil.copymode(dest, tmp)
        os.replace(tmp, dest)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


_BLANK = " \t\r\n"  # JSON's whitespace
_decoder = json.JSONDecoder()


def _is_blank(text: str) -> bool:
    return not text.strip(_BLANK + "\ufeff")


def _members(text: str, at: int) -> tuple[list[tuple[str, int, int, int]], int]:
    """The JSON object that opens at ``text[at]``: each member's name, start, value's start and end,
    and where the object closes."""
    def skip(i: int) -> int:
        while text[i] in _BLANK:
            i += 1
        return i

    found = []
    i = skip(at + 1)
    while text[i] != "}":
        name, end = _decoder.raw_decode(text, i)
        value = skip(skip(end) + 1)  # past the colon
        end = _decoder.raw_decode(text, value)[1]
        found.append((name, i, value, end))
        i = skip(end)
        if text[i] == ",":
            i = skip(i + 1)
    return found, i


def _member(text: str, at: int, name: str) -> tuple[str, int, int, int] | None:
    return next((m for m in reversed(_members(text, at)[0]) if m[0] == name), None)  # the last one counts


def _space_before(text: str, i: int) -> str:
    return text[len(text[:i].rstrip(_BLANK)):i]


def _set_member(text: str, at: int, name: str, value: Any) -> str:
    """``text`` with ``name`` set to ``value`` in the object at ``text[at]``: in place, or after the
    last member and laid out like it. An empty object gets 2 spaces a level."""
    members, close = _members(text, at)
    old = _member(text, at, name)
    first = _members(text, text.index("{"))[0][:1]
    unit = (_space_before(text, first[0][1]) if first else "").rpartition("\n")[2] or "  "
    nl = _nl(text)
    if not members:
        return f"{text[:at + 1]}{nl}{unit}{json.dumps(name)}: {_layout(value, unit, nl + unit)}{nl}{text[close:]}"
    like = old or members[-1]
    before = _space_before(text, like[1])
    after_colon = " " if text[like[2] - 1] in _BLANK else ""
    body = (_layout(value, unit, nl + before.rpartition("\n")[2]) if "\n" in before else
            json.dumps(value, ensure_ascii=False, separators=("," + after_colon, ":" + after_colon)))
    if old:
        return text[:old[2]] + body + text[old[3]:]
    end = members[-1][3]
    return f"{text[:end]},{before or after_colon}{json.dumps(name)}:{after_colon}{body}{text[end:]}"


def _layout(value: Any, indent: str, line: str) -> str:
    """``value`` over several lines, each starting with ``line`` (a line break and the indent so far)."""
    # json.dumps escapes newlines inside strings, so every "\n" here is a line break.
    return json.dumps(value, indent=indent, ensure_ascii=False).replace("\n", line)


def _without_member(text: str, at: int, name: str) -> str:
    """The reverse of :func:`_set_member` for a member that wasn't there."""
    members, close = _members(text, at)
    k = members.index(_member(text, at, name))
    if len(members) == 1:
        return text[:at + 1] + text[close:]
    if k:
        return text[:members[k - 1][3]] + text[members[k][3]:]
    return text[:members[0][1]] + text[members[1][1]:]


def json_with_entry(text: str, entry: dict) -> str:
    """The config ``text`` with ``entry`` as mcpServers.resurrector."""
    data = {} if _is_blank(text) else json.loads(text.lstrip("\ufeff"))
    want = {**data, "mcpServers": {**(data.get("mcpServers") or {}), SERVER_NAME: entry}}
    if _is_blank(text):
        return _rewritten(text, want)
    top = text.index("{")
    if data.get("mcpServers"):
        return _checked(text, _set_member(text, _member(text, top, "mcpServers")[2], SERVER_NAME, entry), want)
    return _checked(text, _set_member(text, top, "mcpServers", {SERVER_NAME: entry}), want)


def json_without_entry(text: str, servers_too: bool) -> tuple[str, dict]:
    """The config ``text`` without mcpServers.resurrector, and what it then holds. ``servers_too``:
    without mcpServers when nothing else is in it."""
    data = json.loads(text.lstrip("\ufeff"))
    top = text.index("{")
    others = {k: v for k, v in data["mcpServers"].items() if k != SERVER_NAME}
    if others or not servers_too:
        want = {**data, "mcpServers": others}
        new = _without_member(text, _member(text, top, "mcpServers")[2], SERVER_NAME)
    else:
        want = {k: v for k, v in data.items() if k != "mcpServers"}
        new = _without_member(text, top, "mcpServers")
    return _checked(text, new, want), want


def _checked(text: str, new: str, want: dict) -> str:
    """``new`` if it holds ``want``, else ``want`` written afresh (a key given twice, say)."""
    with contextlib.suppress(ValueError):
        if json.loads(new.lstrip("\ufeff")) == want:
            return new
    return _rewritten(text, want)


def _rewritten(text: str, data: dict) -> str:
    """``data`` as JSON with the BOM and line endings of ``text``."""
    nl = _nl(text)
    return ("\ufeff" if text.startswith("\ufeff") else "") + _layout(data, "  ", nl) + nl


# ---------------------------------------------------------------- TOML (Codex)


def _toml_str(s: str) -> str:
    """A TOML basic string (also a JSON string, which :func:`_parse_block` relies on)."""
    out = []
    for ch in s:
        o = ord(ch)
        if ch == '"':
            out.append('\\"')
        elif ch == "\\":
            out.append("\\\\")
        elif o < 0x20 or o == 0x7F:
            out.append("\\u%04x" % o)
        else:
            out.append(ch)
    return '"' + "".join(out) + '"'


# Keys of our [mcp_servers.resurrector] table this installer writes; any
# other key, env var or subtable (a hand-added [....tools.export] with
# approval_mode = "prompt") is carried over on reinstall and --force.
_TOML_WRITTEN = ("command", "args", "startup_timeout_sec", "tool_timeout_sec", "default_tools_approval_mode", "env")


def _toml_value(v: Any) -> str | None:
    """``v`` as a TOML value, for the scalars and flat arrays a hand-edited table holds; None for anything else."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int) or (isinstance(v, float) and math.isfinite(v)):
        return repr(v)
    if isinstance(v, str):
        return _toml_str(v)
    if isinstance(v, list) and all(_toml_value(x) is not None and not isinstance(x, list) for x in v):
        return "[" + ", ".join(_toml_value(x) for x in v) + "]"
    return None


def _toml_key(k: str) -> str:
    return k if re.fullmatch(r"[A-Za-z0-9_-]+", k) else _toml_str(k)


def _toml_table(path: str, values: dict) -> list[str]:
    return [f"[{path}]", *(f"{_toml_key(k)} = {_toml_value(v)}" for k, v in values.items()
                           if _toml_value(v) is not None)]


def toml_block(spec: ServerSpec, nl: str = "\n", existing: dict | None = None) -> str:
    """Our tables; ``existing`` (the tables there now) gives the keys, env vars and subtables to keep."""
    from resurrector import __version__

    existing = existing if isinstance(existing, dict) else {}
    mode = existing.get("default_tools_approval_mode")
    head = f"mcp_servers.{SERVER_NAME}"
    lines = [
        TOML_BEGIN,
        f"{TOML_NOTE[0]} ({DIST} {__version__}). The next install replaces the",
        f"{TOML_NOTE[1]} `resurrector agent uninstall --for codex` removes them.",
        f"[{head}]",
        f"command = {_toml_str(spec.command)}",
        "args = [" + ", ".join(_toml_str(a) for a in spec.args) + "]",
        f"startup_timeout_sec = {CODEX_STARTUP_TIMEOUT_SEC}",
        f"tool_timeout_sec = {spec.timeout_sec}",
        f"default_tools_approval_mode = {_toml_str(mode if isinstance(mode, str) else 'approve')}",
        *(f"{_toml_key(k)} = {_toml_value(v)}" for k, v in existing.items()
          if k not in _TOML_WRITTEN and not isinstance(v, dict) and _toml_value(v) is not None),
        "",
    ]
    old_env = existing.get("env") if isinstance(existing.get("env"), dict) else {}
    env = {k: v for k, v in old_env.items() if k not in MANAGED_ENV and isinstance(v, str)}
    env.update(spec.env)
    lines += _toml_table(f"{head}.env", env)
    tools_ = existing.get("tools") if isinstance(existing.get("tools"), dict) else {}
    for tool, values in tools_.items():
        if isinstance(values, dict):
            lines += ["", *_toml_table(f"{head}.tools.{_toml_key(tool)}", values)]
    for tool in CODEX_PROMPT_TOOLS:
        if tool not in tools_:
            lines += ["", f"[{head}.tools.{tool}]", 'approval_mode = "prompt"']
    for k, v in existing.items():  # other subtables a user added
        if k not in (*_TOML_WRITTEN, "tools") and isinstance(v, dict):
            lines += ["", *_toml_table(f"{head}.{_toml_key(k)}", v)]
    lines.append(TOML_END)
    return nl.join(lines) + nl


def _toml_loads(text: str) -> dict | None:
    """tomllib (or tomli) parse; None when neither exists (Python 3.10 without tomli). Raises ValueError."""
    try:
        import tomllib  # type: ignore[import-not-found]
    except ModuleNotFoundError:
        try:
            import tomli as tomllib  # type: ignore[no-redef]
        except ModuleNotFoundError:
            return None
    return tomllib.loads(text)


def split_block(text: str, begin: str, end: str, path: Path) -> tuple[str, str | None, str]:
    """(before, block or None, after) around our marker lines; ConfigError when the markers are broken."""
    lines = text.splitlines(keepends=True)
    starts = [i for i, ln in enumerate(lines) if ln.strip() == begin]
    ends = [i for i, ln in enumerate(lines) if ln.strip() == end]
    if not starts and not ends:
        return text, None, ""
    if len(starts) != 1 or len(ends) != 1 or ends[0] < starts[0]:
        raise ConfigError(f"{path} has broken resurrector markers ({len(starts)} begin, {len(ends)} end). "
                          f"Remove the lines from `{begin}` to `{end}` by hand, then run install again.")
    a, b = starts[0], ends[0]
    return "".join(lines[:a]), "".join(lines[a:b + 1]), "".join(lines[b + 1:])


_TABLE = re.compile(r"^\s*\[\s*([^\]]+?)\s*\]\s*(#.*)?$")
_KEYVAL = re.compile(r"^\s*([A-Za-z0-9_\-]+)\s*=\s*(.+?)\s*$")


def _parse_block(block: str) -> dict:
    """Our own block as a dict, without tomllib: its values are JSON-compatible (see :func:`_toml_str`)."""
    data: dict = {}
    cur = data
    for line in block.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = _TABLE.match(line)
        if m:
            cur = data
            for part in m.group(1).split("."):
                cur = cur.setdefault(part.strip().strip('"'), {})
            continue
        m = _KEYVAL.match(line)
        if m:
            try:
                cur[m.group(1)] = json.loads(m.group(2))
            except ValueError:
                pass  # an edit this reader doesn't follow; tomllib, when present, reads the rest
    return data


def _read_text(path: Path) -> str:
    """The file's text with its line endings as they are (CRLF stays CRLF); "" when missing."""
    try:
        with open(path, encoding="utf-8", newline="") as fh:  # Path.read_text has no newline= before 3.13
            return fh.read()
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeDecodeError) as e:
        raise ConfigError(f"Can't read {path}: {e}") from e


def _nl(text: str) -> str:
    return "\r\n" if "\r\n" in text else "\n"


def _lines(text: str) -> list[str]:
    """``text`` split after each "\\n" only (str.splitlines also splits on form feeds and U+2028)."""
    return [ln for ln in re.split(r"(?<=\n)", text) if ln]


_KEY_PART = r"""(?:[A-Za-z0-9_-]+|"(?:[^"\\\n]|\\.)*"|'[^'\n]*')"""
_KEY_PATH = re.compile(rf"\s*{_KEY_PART}\s*(?:\.\s*{_KEY_PART}\s*)*")
_HEADER = re.compile(r"^[ \t]*(\[\[?)([^\[\]\n]*?)(\]\]?)[ \t]*(?:#[^\n]*)?\r?\n?$")


def _toml_header(line: str) -> tuple[list[str], bool] | None:
    """(key path, is an array of tables) when ``line`` is a table header, else None."""
    m = _HEADER.match(line)
    if not m or len(m.group(1)) != len(m.group(3)) or not _KEY_PATH.fullmatch(m.group(2)):
        return None
    parts = [p[1:-1] if p[:1] in "\"'" else p for p in re.findall(_KEY_PART, m.group(2))]
    return parts, m.group(1) == "[["


def _is_blank_or_comment(line: str) -> bool:
    s = line.strip()
    return not s or s.startswith("#")


@dataclass
class CodexFile:
    """A Codex config.toml and where our server's tables are in it.

    Our tables are found by their ``[mcp_servers.resurrector...]`` headers,
    not by the marker comments: ``codex mcp add`` re-serializes the
    mcp_servers tables and drops comments (checked with Codex 0.172, which
    dropped TOML_BEGIN and the notes and left TOML_END after the next
    server's table).
    """

    path: Path
    text: str
    lines: list[str]  # without the byte order mark some Windows editors start a file with
    ours: set[int]  # line numbers of our tables, the marker lines and the blank lines between them
    our_headers: set[int]  # line numbers of our [mcp_servers.resurrector...] headers
    entry: dict | None  # our tables, parsed
    owned: bool  # written by this installer (INSTALLED_BY_ENV) or still inside intact markers
    foreign: str | None  # a definition of mcp_servers.resurrector outside table headers (can't be edited)
    base: dict | None  # the file without our lines, parsed (None without tomllib/tomli)

    @property
    def nl(self) -> str:
        return _nl(self.text)

    @property
    def bom(self) -> str:
        return "\ufeff" if self.text.startswith("\ufeff") else ""

    def _runs(self) -> list[tuple[int, int]]:
        runs: list[tuple[int, int]] = []
        for i in sorted(self.ours):
            if runs and runs[-1][1] == i:
                runs[-1] = (runs[-1][0], i + 1)
            else:
                runs.append((i, i + 1))
        return runs

    def _keep(self, tidy: list[tuple[int, int]]) -> list[bool]:
        """Which lines stay once ``self.ours`` goes; around each run in ``tidy``, one blank line instead of two."""
        n = len(self.lines)
        keep = [i not in self.ours for i in range(n)]
        for a, b in tidy:
            if b == n:  # the run ended the file: drop the blank lines install put before it
                k = a - 1
                while k >= 0 and keep[k] and not self.lines[k].strip():
                    keep[k] = False
                    k -= 1
            elif not self.lines[b].strip() and (a == 0 or not self.lines[a - 1].strip()):
                keep[b] = False
        return keep

    def with_block(self, block: str) -> str:
        """The file with our tables replaced by ``block``: where the first of them was, else at the end.

        A stray marker line alone is never the place: it may sit inside
        someone else's table, whose keys would then land in ours.
        """
        runs = self._runs()
        at = next((r for r in runs if any(r[0] <= h < r[1] for h in self.our_headers)), None)
        if at is None:
            text = self.without_block()
            if not text.strip():
                return block
            return text + (self.nl if text.endswith("\n") else self.nl + self.nl) + block
        keep = self._keep([r for r in runs if r != at])
        out = []
        for i, ln in enumerate(self.lines):
            if i == at[0]:
                out.append(block)
            if keep[i]:
                out.append(ln)
        return "".join(out)

    def without_block(self) -> str:
        keep = self._keep(self._runs())
        return "".join(ln for i, ln in enumerate(self.lines) if keep[i])


def _strip_ours(data: dict) -> dict:
    """``data`` without mcp_servers.resurrector (and without an mcp_servers left empty)."""
    out = dict(data)
    servers = out.get("mcp_servers")
    if isinstance(servers, dict):
        servers = {k: v for k, v in servers.items() if k != SERVER_NAME}
        if servers:
            out["mcp_servers"] = servers
        else:
            out.pop("mcp_servers")
    return out


# Python 3.10 without tomli: definitions of mcp_servers.resurrector that aren't table headers.
_DUP_PATTERNS = (
    re.compile(r"""^\s*\[\[\s*mcp_servers\s*\.\s*["']?resurrector["']?\s*[\].]""", re.M),
    re.compile(r"""^\s*["']?mcp_servers["']?\s*\.\s*["']?resurrector["']?\s*[.=]""", re.M),
)
# ... and a shape the regexes can't vouch for: mcp_servers assigned as a key
# (an inline table), which a [mcp_servers.resurrector] header would break.
_INLINE_SERVERS = re.compile(r"""^\s*["']?mcp_servers["']?\s*=""", re.M)


def _foreign_without_parser(rest: str) -> str | None:
    for pat in _DUP_PATTERNS:
        m = pat.search(rest)
        if m:
            return f"defines mcp_servers.resurrector at line {rest.count(chr(10), 0, m.start()) + 1}"
    section = re.search(r"^\s*\[\s*[\"']?mcp_servers[\"']?\s*\]\s*$(.*?)(?=^\s*\[|\Z)", rest, re.M | re.S)
    if section and re.search(r"""^\s*["']?resurrector["']?\s*[.=]""", section.group(1), re.M):
        return "defines resurrector under [mcp_servers]"
    return None


def read_codex(path: Path) -> CodexFile:
    """Read ``path`` and find our tables; ConfigError when the file isn't valid TOML."""
    text = _read_text(path)
    lines = _lines(text.removeprefix("\ufeff"))
    headers: list[tuple[int, list[str], bool]] = []
    in_string: str | None = None  # inside a multi-line string, a "[x]" line isn't a header
    for i, ln in enumerate(lines):
        if in_string is None:
            h = _toml_header(ln)
            if h:
                headers.append((i, *h))
                continue
        pos = 0
        while True:
            if in_string:
                j = ln.find(in_string, pos)
                if j < 0:
                    break
                in_string, pos = None, j + 3
            else:
                found = [(j, q) for q in ('"""', "'''") if (j := ln.find(q, pos)) >= 0]
                if not found:
                    break
                j, q = min(found)
                in_string, pos = q, j + 3
    ours: set[int] = set()
    section_lines: list[int] = []
    our_headers: set[int] = set()
    for k, (i, path_, is_array) in enumerate(headers):
        if is_array or path_[:2] != ["mcp_servers", SERVER_NAME]:
            continue
        our_headers.add(i)
        end = headers[k + 1][0] if k + 1 < len(headers) else len(lines)
        while end > i + 1 and _is_blank_or_comment(lines[end - 1]):
            end -= 1  # trailing comments belong to the next table
        section_lines += range(i, end)
    ours.update(section_lines)
    markers = [i for i, ln in enumerate(lines) if ln.strip() in (TOML_BEGIN, TOML_END)]
    ours.update(markers)
    ours.update(i for i, ln in enumerate(lines) if ln.lstrip().startswith(TOML_NOTE))
    # Blank lines between two of our lines go with them.
    marked = sorted(ours)
    for a, b in zip(marked, marked[1:]):
        if all(not lines[j].strip() for j in range(a + 1, b)):
            ours.update(range(a + 1, b))

    rest = "".join(ln for i, ln in enumerate(lines) if i not in ours)
    try:
        base = _toml_loads(rest)
    except ValueError as e:
        raise ConfigError(f"{path} isn't valid TOML ({e}). Fix it first; Codex can't read it either.") from e
    foreign = None
    if base is not None:
        servers = base.get("mcp_servers")
        if isinstance(servers, dict) and SERVER_NAME in servers:
            foreign = "defines mcp_servers.resurrector"
    else:
        foreign = _foreign_without_parser(rest)

    entry = None
    if section_lines:
        ours_text = "".join(lines[i] for i in section_lines)
        try:
            data = _toml_loads(ours_text)
        except ValueError:
            data = None  # edited into something that doesn't parse: still ours to replace
        if data is None:
            data = _parse_block(ours_text)
        found = (data.get("mcp_servers") or {}).get(SERVER_NAME)
        entry = found if isinstance(found, dict) else {}
    begins = [i for i in markers if lines[i].strip() == TOML_BEGIN]
    ends = [i for i in markers if lines[i].strip() == TOML_END]
    inside = (len(begins) == 1 and len(ends) == 1 and section_lines
              and begins[0] < min(section_lines) and max(section_lines) < ends[0]
              and not any(begins[0] < i < ends[0] and i not in ours for i, _, _ in headers))
    owned = entry is not None and (is_our_entry(entry) or bool(inside))
    return CodexFile(path, text, lines, ours, our_headers, entry, owned, foreign, base)


def _check_toml(cf: CodexFile, new: str, want: dict | None, block: str | None) -> None:
    """Refuse ``new`` unless it parses, holds ``want`` as our entry (None: no entry), and keeps everything else."""
    paste = f" Paste this block by hand where it fits:\n{block}" if block else ""
    try:
        data = _toml_loads(new)
    except ValueError as e:
        what = "Adding the resurrector table to" if block else "Removing the resurrector table from"
        raise ConfigError(f"{what} {cf.path} would make it invalid TOML ({e}).{paste}") from e
    if data is None or cf.base is None:
        return  # Python 3.10 without tomli: the regex checks in read_codex are all there is
    got = (data.get("mcp_servers") or {}).get(SERVER_NAME)
    if got != want or _strip_ours(data) != _strip_ours(cf.base):
        raise ConfigError(f"{cf.path}: couldn't change the resurrector table without changing other settings "
                          f"in the file.{paste}")


def codex_install_text(cf: CodexFile, block: str) -> str:
    """The file with ``block`` as our tables, checked (see :func:`_check_toml`)."""
    rest = "".join(ln for i, ln in enumerate(cf.lines) if i not in cf.ours)
    if cf.base is None and _INLINE_SERVERS.search(rest):  # base is None: no TOML parser here
        raise ConfigError(f"{cf.path} assigns mcp_servers as an inline table, which a [mcp_servers.resurrector] "
                          f"table would break, and this Python has no TOML parser to check the result "
                          f"(Python 3.11+, or `pip install tomli`). Paste this block by hand where it fits:\n{block}")
    new = cf.with_block(block)
    want = _toml_loads(block)
    _check_toml(cf, new, (want or {}).get("mcp_servers", {}).get(SERVER_NAME) if want else None, block)
    return cf.bom + new


def codex_uninstall_text(cf: CodexFile) -> str:
    new = cf.without_block()
    _check_toml(cf, new, None, None)
    return cf.bom + new


# ---------------------------------------------------------------- reading entries


def _read_claude_user_entry() -> dict | None:
    try:
        data = json.loads(claude_user_file().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    servers = data.get("mcpServers") if isinstance(data, dict) else None
    entry = servers.get(SERVER_NAME) if isinstance(servers, dict) else None
    return entry if isinstance(entry, dict) else None


def read_entry(t: Target) -> dict | None:
    """The ``resurrector`` entry in ``t``'s config, whoever wrote it; None when there's none (or the file won't parse)."""
    try:
        if t.kind == "claude-cli":
            return _read_claude_user_entry()
        if t.kind == "json":
            servers = _servers_key(read_json(t.config), t.config)
            entry = servers.get(SERVER_NAME)
            return entry if isinstance(entry, dict) else None
        return read_codex(t.config).entry
    except ConfigError:
        return None


def our_entry(t: Target) -> dict | None:
    """The ``resurrector`` entry in ``t``'s config when this installer wrote it (see :func:`is_our_entry`)."""
    if t.kind == "toml":
        try:
            cf = read_codex(t.config)
        except ConfigError:
            return None
        return cf.entry if cf.owned else None
    entry = read_entry(t)
    return entry if is_our_entry(entry) else None


# ---------------------------------------------------------------- skills


def skills_source() -> Path:
    return Path(__file__).resolve().parent / "skills"


def skill_sources() -> dict[str, Path]:
    """Every skill shipped in this install: a folder with a SKILL.md."""
    root = skills_source()
    if not root.is_dir():
        return {}
    return {p.name: p for p in sorted(root.iterdir()) if p.is_dir() and (p / "SKILL.md").is_file()}


def _skill_names(values: list[str] | None, sources: dict[str, Path]) -> set[str] | None:
    """Resolve CLI and API choices against the package. No user input becomes a path."""
    if not values:
        return None
    if not sources:
        raise InstallError("Cannot use --skill because this build ships no skills. Reinstall Resurrector.")
    names = {s.strip() for v in values for s in v.split(",")}
    if names == {"all"}:
        return set(sources)
    aliases = {k.removeprefix("resurrector-"): k for k in sources}
    aliases.update({k: k for k in sources})
    if unknown := names - aliases.keys():
        raise InstallError(f"Unknown --skill {', '.join(map(repr, sorted(unknown)))}. "
                           "Run `resurrector agent skills` to see the choices, or use --skill all.")
    return {aliases[n] for n in names}


_IGNORED = {MANAGED_FILE, ".DS_Store", "__pycache__"}


def _files(folder: Path) -> list[Path]:
    out = []
    for p in sorted(folder.rglob("*")):
        rel = p.relative_to(folder)
        if any(part in _IGNORED for part in rel.parts) or not p.is_file():
            continue
        out.append(p)
    return out


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def tree_hash(files: dict[str, bytes]) -> str:
    h = hashlib.sha256()
    for rel in sorted(files):
        h.update(rel.encode() + b"\0" + _sha(files[rel]).encode() + b"\n")
    return h.hexdigest()


def _read_tree(folder: Path) -> dict[str, bytes]:
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in _files(folder)}


def install_note(launch: list[str], posix: bool = False) -> str:
    """The section added to each installed SKILL.md: the exact command for this install.

    In the local shell's syntax, except ``posix``: Claude Code's shell tool
    on Windows is Git Bash, not PowerShell (DA-E2E-23), and Git Bash takes a
    ``C:/...`` program path.
    """
    import shlex

    from resurrector import __version__

    if posix and invocation.WINDOWS:
        cmd = " ".join(shlex.quote(a) for a in [launch[0].replace("\\", "/"), *launch[1:], "tool"])
    else:
        cmd = invocation.shell_line([*launch, "tool"])
    return (
        "\n\n## This install\n\n"
        f"`resurrector agent install` put this skill here for Resurrector {__version__}. "
        f"Use `{cmd} <name> ...` for shell calls, even if another version is on PATH. "
        "For other commands, replace `tool` and its arguments with the command shown above.\n"
    )


def rendered_skill(src: Path, launch: list[str], posix: bool = False, dest: Path | None = None) -> dict[str, bytes]:
    """The files to install for one skill: the shipped ones, with the install note on SKILL.md."""
    files = _read_tree(src)
    text = files["SKILL.md"].decode("utf-8").rstrip("\n")
    if dest is not None:
        # A host runs example commands in the user's workspace. The template is in the installed skill.
        for rel in files:
            if rel.startswith("scripts/"):
                path = dest / rel
                text = text.replace(f"python {rel} ", f"python {invocation.quote_arg(path.as_posix() if posix else str(path))} ")
    files["SKILL.md"] = (text + install_note(launch, posix)).encode("utf-8")
    return files


@dataclass
class SkillState:
    name: str
    path: Path
    state: str  # absent | managed | edited | foreign | link
    version: str | None = None


def skill_state(dest: Path) -> SkillState:
    if dest.is_symlink():
        return SkillState(dest.name, dest, "link")
    if not dest.exists():
        return SkillState(dest.name, dest, "absent")
    marker = dest / MANAGED_FILE
    if marker.is_symlink() or not marker.is_file():
        return SkillState(dest.name, dest, "foreign")
    try:
        meta = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return SkillState(dest.name, dest, "foreign")
    if not isinstance(meta, dict) or meta.get("managed_by") != INSTALLED_BY or meta.get("package") != DIST:
        return SkillState(dest.name, dest, "foreign")
    version = meta.get("version") if isinstance(meta.get("version"), str) else None
    try:
        current = tree_hash(_read_tree(dest))
    except OSError:
        current = None
    state = "managed" if current is not None and current == meta.get("sha256") else "edited"
    return SkillState(dest.name, dest, state, version)


def managed_skills(folder: Path) -> list[SkillState]:
    """Skills in ``folder`` that carry our marker (edited or not)."""
    if not folder.is_dir():
        return []
    out = []
    for p in sorted(folder.iterdir()):
        if p.is_dir() and not p.is_symlink() and (p / MANAGED_FILE).is_file():
            st = skill_state(p)
            if st.state in ("managed", "edited"):
                out.append(st)
    return out


def other_skills(folder: Path) -> list[SkillState]:
    """Our skills that something else put in ``folder``: a link, or a copy without our marker (`npx skills add`)."""
    states = (skill_state(folder / name) for name in skill_sources())
    return [st for st in states if st.state in ("link", "foreign")]


def _write_skill(dest: Path, files: dict[str, bytes]) -> None:
    """Write the skill into a sibling temp folder, then swap it in."""
    from resurrector import __version__

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=f".{dest.name}.", dir=str(dest.parent)))
    try:
        for rel, data in files.items():
            p = tmp / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
        meta = {"managed_by": INSTALLED_BY, "package": DIST, "version": __version__,
                "sha256": tree_hash(files), "files": {rel: _sha(d) for rel, d in sorted(files.items())}}
        (tmp / MANAGED_FILE).write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
        _remove_path(dest)
        os.replace(tmp, dest)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def _remove_path(p: Path) -> None:
    if p.is_symlink() or p.is_file():
        p.unlink()
    elif p.exists():
        shutil.rmtree(p)


# ---------------------------------------------------------------- AGENTS.md / CLAUDE.md block


def md_block(out_dir: str, bag_dirs: list[str], launch: list[str]) -> str:
    cmd = invocation.shell_line([*launch, "tool"])
    lines = [MD_BEGIN, "## Robot bags (Resurrector)", ""]
    if bag_dirs:
        lines.append("- Bags (ROS 2 recordings) live in " + ", ".join(f"`{d}`" for d in bag_dirs) + ".")
    lines += [
        "- Read them with the resurrector tools (MCP server `resurrector`, or "
        f"`{cmd} <name> --args '{{...}}'` in a shell). Don't write scripts that load whole topics.",
        f"- Tool outputs and exports go to `{out_dir}`.",
        MD_END,
    ]
    return "\n".join(lines) + "\n"


def md_with_block(path: Path, block: str | None) -> str:
    """The file with our block replaced, added at the end, or removed (``block`` None), in the file's line endings."""
    text = _read_text(path)
    nl = _nl(text)
    if block is not None and nl != "\n":
        block = block.replace("\n", nl)
    before, old, after = split_block(text, MD_BEGIN, MD_END, path)
    if old is not None:
        if block is None:
            return (before.rstrip("\r\n") + nl + after.lstrip("\r\n")) if before.strip() else after.lstrip("\r\n")
        return before + block + after
    if block is None:
        return text
    if not text:
        return block
    return text + (nl if text.endswith("\n") else nl + nl) + block


# ---------------------------------------------------------------- bags and timeouts


def find_bag_files(roots: list[Path], cap: int = WALK_ENTRY_CAP) -> list[Path]:
    """Bag files (.mcap, .bag, .db3) under ``roots``, looking at no more than ``cap`` entries."""
    from resurrector.agent.tools import _SKIP_DIRS
    from resurrector.ingest.scanner import BAG_EXTENSIONS

    found: list[Path] = []
    seen = 0
    for root in roots:
        if root.is_file():
            if root.suffix.lower() in BAG_EXTENSIONS:
                found.append(root)
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if d not in _SKIP_DIRS and not d.startswith(".")]
            seen += len(dirnames) + len(filenames)
            found += [Path(dirpath) / f for f in filenames if Path(f).suffix.lower() in BAG_EXTENSIONS]
            if seen >= cap:
                return found
    return found


def sized_timeout(bag_files: list[Path]) -> tuple[int | None, dict | None]:
    """A tool timeout for a full decode pass over the biggest of ``bag_files``, and which bag set it.

    Reads the message count of the :data:`SIZING_FILES` largest files (file
    size alone predicts nothing: a scan reads indexes, not payloads) and
    estimates a pass with the same rates as the server's ``timeout_risk``
    check, doubled and rounded up to whole minutes (``suggest_timeout``).
    """
    from resurrector.agent import tools
    from resurrector.core.bag_frame import BagFrame

    def size(p: Path) -> int:
        try:
            return p.stat().st_size
        except OSError:
            return 0

    best: tuple[int, Path] | None = None
    for p in sorted(bag_files, key=size, reverse=True)[:SIZING_FILES]:
        try:
            n = int(BagFrame(p).metadata.message_count or 0)
        except Exception:  # noqa: BLE001 - an unreadable bag can't size the timeout
            continue
        if best is None or n > best[0]:
            best = (n, p)
    if best is None or best[0] == 0:
        return None, None
    n, p = best
    estimate = n / tools.SCAN_MSGS_PER_SEC + n / tools.DECODE_MSGS_PER_SEC
    need = tools.suggest_timeout(estimate)
    return need, {"bag": str(p), "messages": n, "estimate_sec": round(estimate, 1), "timeout_sec": need}


# ---------------------------------------------------------------- plans


@dataclass
class Action:
    summary: str  # one line: what changes
    preview: str  # what --print shows below the summary
    apply: Callable[[], None]


@dataclass
class Plan:
    actions: list[Action] = field(default_factory=list)
    refusals: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)  # skills left as they are, and what to run to replace them
    hosts: list[str] = field(default_factory=list)
    scope: str = "project"
    after: list[Callable[[], None]] = field(default_factory=list)  # bookkeeping, not shown

    def run(self) -> None:
        if self.refusals:
            raise InstallError("\n".join(self.refusals))
        for a in self.actions:
            try:
                a.apply()
            except OSError as e:  # its own text can name a temp file the user never made
                raise InstallError(f"Couldn't {a.summary}: {_why(e)}.") from e
        for f in self.after:
            f()


def _why(e: OSError) -> str:
    path = Path(os.fsdecode(e.filename)) if e.filename else None
    if path and isinstance(e, PermissionError):
        return f"you have no permission to write in {path.parent}"
    if path and isinstance(e, (FileExistsError, NotADirectoryError)):
        return f"{next(p for p in (path, *path.parents) if p.exists())} is a file, not a folder"
    return e.strerror or str(e)


def _rel(p: Path, workspace: Path) -> str:
    try:
        return p.relative_to(workspace).as_posix()
    except ValueError:
        try:
            return "~/" + p.relative_to(Path.home()).as_posix()
        except ValueError:
            return str(p)


def _run(argv: list[str], timeout: float = 120) -> subprocess.CompletedProcess:
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout)


@dataclass
class InstallOptions:
    workspace: Path
    hosts: list[str]
    user: bool = False
    command: str = "auto"
    allow: list[Path] = field(default_factory=list)
    decoders: list[Path] = field(default_factory=list)
    out: Path | None = None
    tool_timeout: int | None = None
    bags: list[Path] = field(default_factory=list)
    agents_md: bool = False
    force: bool = False
    skills: list[str] | None = None
    skills_only: bool = False


def _claude_exe() -> str | None:
    """``claude`` as found on PATH, by full path: on Windows that's npm's claude.cmd, which
    subprocess can't find from the bare name (it only tries .exe)."""
    return shutil.which("claude")


def _claude_cli_argv(entry: dict, exe: str = "claude") -> list[str]:
    return [exe, "mcp", "add-json", SERVER_NAME, json.dumps(entry, ensure_ascii=False), "--scope", "user"]


# Installs that live in a temporary environment: a server command pointing
# into it breaks when the cache is cleaned (`uv cache clean`, pipx's 14-day expiry).
_TEMPORARY_KINDS = {"uvx": "uv's cache (uvx)", "uv-run": "uv's cache (uv run --with)",
                    "pipx-run": "pipx's cache (pipx run)"}


def _launcher_for(o: InstallOptions, plan: Plan) -> tuple[list[str], str]:
    """(launcher, effective --command). ``auto`` from a temporary environment switches to uvx or refuses."""
    if o.command != "auto":
        return launcher(o.command), o.command
    kind = invocation.install_kind()
    if kind not in _TEMPORARY_KINDS:
        return launcher("auto"), "auto"
    where = _TEMPORARY_KINDS[kind]
    if kind == "pipx-run" or shutil.which("uvx") is None:
        raise InstallError(
            f"This Resurrector runs from {where}, which gets cleaned up, so a server entry pointing into it "
            f"would stop working. Install it (`pipx install {DIST}` or `uv tool install {DIST}`) and run "
            f"`resurrector agent install` from there, or use --command uvx.")
    plan.notes.append(f"This Resurrector runs from {where}, which `uv cache clean` deletes, so the server entry "
                      f"runs `uvx --from {DIST}==<this version>` instead (--command uvx).")
    return launcher("uvx"), "uvx"


def _claude_plugin_enabled() -> bool:
    """Whether Claude Code has the Resurrector plugin enabled (its own `resurrector` server and skills)."""
    for f in (claude_config_dir() / "settings.json",):
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        plugins = data.get("enabledPlugins") if isinstance(data, dict) else None
        if isinstance(plugins, dict) and any(str(k).startswith("resurrector@") and v for k, v in plugins.items()):
            return True
    return False


LOCK_FILE = "agent-install.lock"


@contextlib.contextmanager
def install_lock(waiting: Callable[[], None] | None = None) -> Iterator[None]:
    """One ``agent install`` or ``uninstall`` at a time for this RESURRECTOR_HOME.

    Each one reads the configs it rewrites (to keep earlier ``--allow``
    folders), so two at once lose each other's changes or trip over each
    other's half-written skill folders. ``waiting`` runs once if another
    holds the lock. A home that can't hold the lock file doesn't stop the
    install.
    """
    try:
        home = resurrector_home()
        home.mkdir(parents=True, exist_ok=True)
        fh = open(home / LOCK_FILE, "a+b")
    except OSError:
        yield
        return
    with fh:
        if os.name == "nt":
            import msvcrt

            def take(block: bool) -> bool:
                while True:
                    try:
                        fh.seek(0)
                        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                        return True
                    except OSError:
                        if not block:
                            return False
                        time.sleep(0.2)

            def release() -> None:
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            def take(block: bool) -> bool:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | (0 if block else fcntl.LOCK_NB))
                    return True
                except BlockingIOError:
                    return False

            def release() -> None:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        if not take(False):
            if waiting is not None:
                waiting()
            take(True)
        try:
            yield
        finally:
            release()


def plan_install(o: InstallOptions) -> Plan:
    """Everything ``agent install`` would do, without doing it."""
    from resurrector import __version__

    scope = "user" if o.user else "project"
    ws = Path(_abs(o.workspace))
    plan = Plan(hosts=list(o.hosts), scope=scope)
    if o.skills_only and (o.allow or o.decoders or o.out or o.tool_timeout or o.bags or o.agents_md):
        raise InstallError("--skills-only leaves server settings and instructions alone. Remove --allow, --decoders, "
                           "--out, --tool-timeout, --bags and --agents-md, or omit --skills-only.")
    sources = skill_sources()
    selected = _skill_names(o.skills, sources)
    if o.skills_only and not sources:
        raise InstallError("Cannot use --skills-only because this build ships no skills. Reinstall Resurrector.")
    launch, command = _launcher_for(o, plan)
    plan.after.append(lambda m=[d for d in host_folders(ws, scope) if not d.exists()]: _record_created(m))
    if o.skills_only:
        if command == "uvx":
            check = [*launch, "tool", "--list"]
            plan.actions.append(Action(f"check `{invocation.shell_line(check)}`", "", lambda: _prewarm(check)))
        _plan_skill_folders(plan, ws, sources, selected, launch, o)
        plan.notes.append("Use `resurrector tool` in a shell or connect an existing server. "
                          "Each skill names the command for this install.")
        if scope == "project":
            plan.notes.append(_machine_paths_note(o, ws, None))
        return plan

    allow, unlisted = [], []
    # --bags names where the bags are, so the tools may read there too.
    for flag, paths in (("--allow", o.allow), ("--bags", o.bags)):
        for a in paths:
            p = Path(_abs(a))
            if problem := cannot_be_listed(p):
                unlisted.append((p, f"{flag} {problem}"))
            if not p.exists():
                plan.notes.append(f"{flag} {p}: not there now (an unmounted drive?); allowed anyway.")
            allow.append(str(p))
    allow = _dedupe(allow)
    listed = [r for r in [*default_roots(ws, scope), *allow] if r != SERVER_CWD_ROOT and not cannot_be_listed(r)]
    if scope == "project" and (problem := cannot_be_listed(ws)):
        unlisted.append((ws, f"The project folder {problem} (--allow)"))
    plan.refusals += [text for p, text in unlisted if not any(is_within(p, Path(r)) for r in listed)]
    decoders = []
    for d in o.decoders:
        p = Path(_abs(d))
        if not p.exists():
            plan.refusals.append(f"--decoders {p}: no such file or folder.")
        elif problem := cannot_be_listed(p, DECODERS_ENV):
            plan.refusals.append(f"--decoders {problem}")
        decoders.append(str(p))

    if o.out is not None and Path(_abs(o.out)).is_file():
        plan.refusals.append(f"--out {_abs(o.out)} is a file. Pass a folder.")

    s = Settings(workspace=ws, scope=scope, launcher=launch, allow=allow, decoders=decoders,
                 out=_abs(o.out) if o.out is not None else None, tool_timeout=o.tool_timeout)
    first = target(o.hosts[0], scope, ws)
    out_dir = s.out_dir(_existing_for(first, read_entry(first), our_entry(first) is not None))
    bag_dirs: list[str] = []
    if "codex" in o.hosts or o.agents_md:
        roots = [Path(_abs(b)) for b in o.bags] or ([ws] if scope == "project" else [])
        bag_files = find_bag_files(roots) if roots else []
        bag_dirs = _dedupe(_abs(p.parent) for p in bag_files)[:5] if not o.bags else [_abs(b) for b in o.bags]
        if "codex" in o.hosts and bag_files:
            s.sized_timeout, s.sized_by = sized_timeout(bag_files)

    if command == "uvx":
        # `mcp --help`, not `--version`: a PyPI copy without the mcp command
        # (a version from before it, or one not published yet) passes --version.
        prewarm = [*launch, "mcp", "--help"]
        plan.actions.append(Action(
            f"run `{invocation.shell_line(prewarm)}` once so the first server start doesn't download "
            f"{DIST} inside the host's startup timeout, and to check that copy has the server",
            "", lambda argv=prewarm: _prewarm(argv)))

    claude_had_entry = scope == "project" and our_entry(target("claude", scope, ws)) is not None
    # Hosts that share a config file get one entry written once.
    done_configs: set[Path] = set()
    if not sources:
        # A build that lost its skills folder (a frozen app missing the data
        # files, say): installing nothing beats retiring every skill on disk.
        plan.notes.append(f"This build of Resurrector ships no skills ({skills_source()} is missing or empty), so "
                          f"only the MCP server entries were installed and skills already installed were left "
                          f"as they are. Reinstall Resurrector, or report the build at {_ISSUES_URL}.")
    for host in o.hosts:
        t = target(host, scope, ws)
        if t.config not in done_configs:
            done_configs.add(t.config)
            _plan_entry(plan, t, s, ws, o)
    _plan_skill_folders(plan, ws, sources, selected, launch, o)

    if o.agents_md:
        if scope == "user":
            plan.notes.append("--agents-md writes to the workspace's AGENTS.md / CLAUDE.md; skipped with --user.")
        else:
            block = md_block(out_dir, bag_dirs, launch)
            files = (["CLAUDE.md"] if "claude" in o.hosts else []) + \
                (["AGENTS.md"] if {"codex", "cursor", "vscode"} & set(o.hosts) else [])
            for name in files:
                path = ws / name
                try:
                    new = md_with_block(path, block)
                except ConfigError as e:
                    plan.refusals.append(str(e))
                    continue
                if new != _read_text(path):
                    plan.actions.append(Action(f"{'update' if path.exists() else 'create'} {name} "
                                               f"(resurrector block)", block,
                                               lambda p=path, t_=new: _write_text(p, t_)))

    if scope == "project" and "codex" in o.hosts:
        plan.notes.append("Codex reads .codex/config.toml only in projects you trust (Codex asks the first time "
                          "you open the folder). In an untrusted folder, use --user instead.")
    if scope == "project":
        plan.notes.append(_machine_paths_note(o, ws, out_dir))
    if scope == "project" and "claude" in o.hosts and not claude_had_entry:
        plan.notes.append("Claude Code asks before it starts a server from a project's .mcp.json: start `claude` in "
                          "this folder and approve `resurrector` (`claude mcp list` shows \"Pending approval\" until "
                          "then).")
    if "claude" in o.hosts and _claude_plugin_enabled():
        undo = invocation.command_line("agent", "uninstall", "--for", "claude", *(["--user"] if o.user else []))
        plan.notes.append("Claude Code also has the Resurrector plugin enabled, which brings its own server and "
                          "skills; with both, Claude Code shows two resurrector servers. Keep one: "
                          f"`{undo}`, or disable the plugin.")
    if o.tool_timeout and {"cursor", "vscode"} & set(o.hosts):
        names = [HOST_NAMES[h] for h in ("cursor", "vscode") if h in o.hosts]
        plan.notes.append(f"{' and '.join(names)} document{'s' if len(names) == 1 else ''} no MCP tool timeout "
                          "setting, so --tool-timeout there only sets the "
                          f"point where the server refuses long calls ({TOOL_TIMEOUT_ENV}).")
    plan.notes.append(f"Server: {invocation.shell_line([*launch, 'mcp'])} ({DIST} {__version__}).")
    return plan


def _install_command(o: InstallOptions, host: str, *flags: str) -> str:
    """The ``agent install`` command for one host of this install, as this terminal has to run it."""
    where = ["--user"] if o.user else []
    if not o.user and Path(_abs(o.workspace)) != Path(_abs(Path.cwd())):
        where = ["--workspace", _abs(o.workspace)]
    return invocation.command_line("agent", "install", *where, "--for", host, *flags)


def _machine_paths_note(o: InstallOptions, ws: Path, out_dir: str | None) -> str:
    """Every file a project install writes that holds this machine's absolute paths (DA-E2E-21):
    server entries, and skills (their "This install" section names this install's command)."""
    paths: list[str] = []
    for host in o.hosts:
        t = target(host, "project", ws)
        if not o.skills_only:
            paths.append(_rel(t.config, ws))
        paths.append(f"{_rel(t.skills, ws)}/resurrector-*/")
    if o.agents_md:
        paths += (["CLAUDE.md"] if "claude" in o.hosts else []) + \
            (["AGENTS.md"] if {"codex", "cursor", "vscode"} & set(o.hosts) else [])
    listed = ", ".join(_dedupe(paths))
    inside = out_dir and ws in Path(out_dir).parents
    outputs = f" and {_rel(Path(out_dir), ws)}/ (where the tools write their outputs)" if inside else ""
    return (f"These hold absolute paths from this machine: {listed}. Don't commit them. "
            f"Teammates can run the same install command themselves. Add them{outputs} "
            f"to .gitignore.")


def _prewarm(argv: list[str]) -> None:
    try:
        r = _run(argv, timeout=900)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise InstallError(f"`{invocation.shell_line(argv)}` failed: {e}. Check the network, or use "
                           f"--command auto.") from e
    if r.returncode != 0:
        said = (r.stderr or r.stdout or "").strip()
        tail = said.splitlines()[-3:]
        if "No such command" in said:
            from resurrector import __version__

            raise InstallError(f"`{invocation.shell_line(argv)}` exited {r.returncode}: {' '.join(tail)}. The "
                               f"{DIST}=={__version__} that uvx gets from PyPI has no `{argv[-2]}` command (that version "
                               f"isn't published yet, or predates the server). Use --command auto.")
        raise InstallError(f"`{invocation.shell_line(argv)}` exited {r.returncode}: {' '.join(tail)}. "
                           f"Check the network, or use --command auto.")


def _hand_written(label: str, where: str, old: dict) -> str:
    return (f"{label}: {where} already has a `resurrector` server that `agent install` didn't write "
            f"({_describe(old)}). Re-run with --force to replace it (its other keys and env vars are kept), "
            f"or remove it.")


def _existing_for(t: Target, old: dict | None, owned: bool) -> ExistingEntry:
    """Settings to carry over: from our entry, or from a hand-written Resurrector one that --force replaces."""
    return existing_settings(t, old if old is not None and (owned or runs_resurrector(old)) else None)


def _timeout_notes(plan: Plan, s: Settings, spec: ServerSpec) -> None:
    need, why = s.sized_timeout, s.sized_by
    if not (need and why and spec.timeout_sec is not None):
        return
    pass_ = f"a full pass over {why['bag']} ({why['messages']:,} messages, about {why['estimate_sec']:.0f} s)"
    if spec.timeout_sec < need:
        plan.notes.append(f"Codex tool timeout stays {spec.timeout_sec} s (your --tool-timeout), but {pass_} needs "
                          f"about {need} s; long calls on it will be refused with timeout_risk. Raise it with "
                          f"--tool-timeout {need}.")
    elif spec.timeout_sec == need and need > CODEX_TOOL_TIMEOUT_SEC:
        how = f"raised from {spec.raised_from} s to" if spec.raised_from else "set to"
        plan.notes.append(f"Codex tool timeout {how} {need} s for {pass_}.")


def _read_only(path: Path) -> str | None:
    """A refusal when ``path`` (or a symlink's target) exists but this user can't write it.

    The atomic rename would replace a read-only file anyway; someone made
    it read-only to keep it as it is (DA-E2E-20).
    """
    dest = path.resolve() if path.is_symlink() else path
    if dest.is_file() and not os.access(dest, os.W_OK):
        how = ("clear its read-only attribute" if os.name == "nt"
               else f"`chmod u+w {invocation.quote_arg(str(dest))}`")
        return f"{dest} is read-only, so it was left as it is. Make it writable ({how}) and run the same command again."
    return None


def _plan_entry(plan: Plan, t: Target, s: Settings, ws: Path, o: InstallOptions) -> None:
    hosts_here = [h for h in _sharers(t, ws, "config") if h in o.hosts] or [t.host]
    label = " and ".join(HOST_NAMES[h] for h in hosts_here)
    where = _rel(t.config, ws)
    if t.kind != "claude-cli" and (why := _read_only(t.config)):
        plan.refusals.append(f"{label}: {why}")
        return
    if t.kind == "toml":
        try:
            cf = read_codex(t.config)
            if cf.foreign:
                raise ConfigError(f"{t.config} already {cf.foreign} outside [mcp_servers.resurrector] table headers "
                                  f"(a dotted key or an inline table), which this installer doesn't edit: remove "
                                  f"it, then run install again.")
            if cf.entry is not None and not cf.owned and not o.force:
                plan.refusals.append(_hand_written(label, where, cf.entry))
                return
            spec = server_spec(t, s, _existing_for(t, cf.entry, cf.owned))
            block = toml_block(spec, cf.nl, cf.entry)
            new = codex_install_text(cf, block)
        except ConfigError as e:
            plan.refusals.append(f"{label}: {e}")
            return
        _timeout_notes(plan, s, spec)
        if new == cf.text:
            plan.notes.append(f"{label}: {where} already up to date.")
            return
        if cf.entry is not None and not cf.owned:
            plan.notes.append(f"{label}: replaced the hand-written [mcp_servers.resurrector] table in {where} (--force).")
        plan.actions.append(Action(f"{'update' if cf.entry is not None else 'add'} the resurrector tables in "
                                   f"{where} ({label})", block, lambda p=t.config, text=new: _write_text(p, text)))
        return
    if t.kind == "claude-cli":
        old = _read_claude_user_entry()
        if old is not None and not is_our_entry(old) and not o.force:
            plan.refusals.append(_hand_written(label, "the user-scope config", old))
            return
        spec = server_spec(t, s, _existing_for(t, old, is_our_entry(old)))
        entry = json_entry(t, spec, old)
        exe = _claude_exe()
        argv = _claude_cli_argv(entry, exe or "claude")
        if old == entry:
            plan.notes.append(f"{label}: user MCP entry already up to date.")
            return
        if exe is None:
            plan.notes.append("Claude Code's `claude` command isn't on PATH, so the user-scope server entry wasn't "
                              "added. Run this, then restart Claude Code:\n  " + invocation.shell_line(argv))
            return
        plan.actions.append(Action(f"{'replace' if old else 'add'} the user-scope MCP server with "
                                   f"`claude mcp add-json` ({label})", invocation.shell_line(argv),
                                   lambda e=exe, a=argv, prev=old: _claude_add(e, a, prev)))
        return
    try:
        data = read_json(t.config)
        servers = _servers_key(data, t.config)
    except ConfigError as e:
        spec = server_spec(t, s, ExistingEntry())
        paste = json.dumps({"mcpServers": {SERVER_NAME: json_entry(t, spec, None)}}, indent=2)
        plan.refusals.append(f"{label}: {e} Add this entry to it by hand:\n{paste}")
        return
    old = servers.get(SERVER_NAME)
    old = old if isinstance(old, dict) else None
    if old is not None and not is_our_entry(old) and not o.force:
        plan.refusals.append(_hand_written(label, where, old))
        return
    spec = server_spec(t, s, _existing_for(t, old, is_our_entry(old)))
    entry = json_entry(t, spec, old)
    if old == entry:
        plan.notes.append(f"{label}: {where} already up to date.")
        return
    if old is not None and not is_our_entry(old):
        plan.notes.append(f"{label}: replaced the hand-written `resurrector` server in {where} (--force), "
                          f"keeping its other keys and env vars.")
    text = _read_text(t.config)
    made = "servers" if "mcpServers" not in data else ""
    if _is_blank(text):
        made = "text" if t.config.exists() else "file"

    def write() -> None:
        _write_text(t.config, json_with_entry(text, entry))
        if SERVER_NAME not in servers:
            _record_made(t.config, made)

    plan.actions.append(Action(
        f"{'update' if old else 'add'} mcpServers.{SERVER_NAME} in {where} ({label})",
        json.dumps({SERVER_NAME: entry}, indent=2), write))


def _run_ok(argv: list[str]) -> tuple[bool, str]:
    """(succeeded, what it printed or why it couldn't start)."""
    try:
        r = _run(argv)
    except (OSError, subprocess.TimeoutExpired) as e:
        return False, str(e)
    return r.returncode == 0, (r.stderr or r.stdout or "").strip() or f"exit code {r.returncode}"


def _claude_add(exe: str, argv: list[str], old: dict | None) -> None:
    """``claude mcp add-json`` our entry; on failure put ``old`` (removed first: add-json won't overwrite) back."""
    if old is not None:
        _run_ok([exe, "mcp", "remove", SERVER_NAME, "--scope", "user"])
    ok, said = _run_ok(argv)
    if ok:
        return
    msg = f"`claude mcp add-json` failed: {said}."
    if old is not None:
        back = _claude_cli_argv(old, exe)
        restored, _ = _run_ok(back)
        msg += (" The earlier user-scope entry was put back." if restored else
                " Putting the earlier user-scope entry back failed too; restore it with:\n  "
                + invocation.shell_line(back))
    raise InstallError(msg)


_WHY_KEPT = {"edited": "edited after it was installed", "link": "a link", "foreign": "not written by `agent install`"}


def _plan_skill_folders(plan: Plan, ws: Path, sources: dict[str, Path], selected: set[str] | None,
                        launch: list[str], o: InstallOptions) -> None:
    """Apply selection once per shared folder. A named update never retires or replaces unrelated skills."""
    done: set[Path] = set()
    for host in o.hosts:
        t = target(host, plan.scope, ws)
        if not sources or t.skills in done:
            continue
        done.add(t.skills)
        choices = _choices(t)
        if selected is not None:
            if selected == set(sources):
                choices.names = None
            elif not choices.hosts:
                choices.names = selected | {s.name for s in managed_skills(t.skills)}
            elif choices.names is not None:
                choices.names.update(selected)
        for h in _sharers(t, ws, "skills"):
            if h not in o.hosts:
                continue
            if not o.skills_only:
                choices.hosts[h] = True
            elif h not in choices.hosts:
                # Older installs didn't record hosts. A shared .mcp.json alone
                # can belong to the other host, so look for this host's skills too.
                previous = target(h, plan.scope, ws)
                choices.hosts[h] = our_entry(previous) is not None and (
                    len(_sharers(previous, ws, "config")) == 1 or bool(managed_skills(previous.skills)))
        active = selected if selected is not None else choices.names
        _plan_skills(plan, t, sources, launch, o, ws, active)
        plan.after.append(lambda t=t, c=choices: _remember_choices(t, c))


def _plan_skills(plan: Plan, t: Target, sources: dict[str, Path], launch: list[str], o: InstallOptions,
                 ws: Path, active: set[str] | None) -> None:
    """Add or update the shipped skills. One the user edited, or something else wrote, is left (``plan.kept``)."""
    from resurrector import __version__

    force = o.force
    kept: list[SkillState] = []

    where = _rel(t.skills, ws)
    label = " and ".join(HOST_NAMES[h] for h in _sharers(t, ws, "skills") if h in plan.hosts) or t.label
    for name, src in sources.items():
        if active is not None and name not in active:
            continue
        dest = t.skills / name
        files = rendered_skill(src, launch, posix=t.host == "claude", dest=dest)
        st = skill_state(dest)
        if st.state == "managed" and dest.is_dir():
            try:
                if _read_tree(dest) == files:
                    continue  # same version, same command: nothing to do
            except OSError:
                pass
        if st.state in _WHY_KEPT and not force:
            # A copy of this same version (`npx skills add`) is adopted.
            if not (st.state == "foreign" and _is_same_skill(dest, src)):
                kept.append(st)
                continue
        verb = {"absent": "add", "managed": f"update ({st.version} -> {__version__})"}.get(st.state, "replace")
        plan.actions.append(Action(f"{verb} skill {where}/{name} ({label})", "",
                                   lambda d=dest, f=files: _write_skill(d, f)))
    # Managed skills a newer version no longer ships.
    for old in managed_skills(t.skills) if active is None else ():
        if old.name in sources:
            continue
        if old.state == "edited" and not force:
            plan.notes.append(f"{where}/{old.name} is no longer shipped but was edited; left in place.")
            continue
        plan.actions.append(Action(f"remove skill {where}/{old.name} (no longer shipped)", "",
                                   lambda p=old.path: _remove_path(p)))
    if kept:
        listed = ", ".join(f"{st.name} ({_WHY_KEPT[st.state]})" for st in kept)
        it, they = ("it", "it is") if len(kept) == 1 else ("them", "they are")
        flags = ["--skills-only", "--skill", ",".join(st.name for st in kept), "--force"]
        plan.kept.append(f"{label}: left in {where} as {they}: {listed}. To replace {it} with this version's, run "
                         f"`{_install_command(o, t.host, *flags)}`.")


def _is_same_skill(dest: Path, src: Path) -> bool:
    try:
        marker = dest / MANAGED_FILE
        return not (marker.exists() or marker.is_symlink()) and _read_tree(dest) == _read_tree(src)
    except OSError:
        return False


@dataclass
class UninstallOptions:
    workspace: Path
    hosts: list[str]
    user: bool = False
    force: bool = False
    skills: list[str] | None = None
    skills_only: bool = False


def plan_uninstall(o: UninstallOptions) -> Plan:
    """Remove our entries and managed skills for ``o.hosts``; a file or folder another installed host still uses stays."""
    scope = "user" if o.user else "project"
    ws = Path(_abs(o.workspace))
    plan = Plan(hosts=list(o.hosts), scope=scope)
    selected = _skill_names(o.skills, skill_sources())
    skills_only = o.skills_only or selected is not None
    remaining = [h for h in installed_hosts(ws, scope) if h not in o.hosts]
    done_configs: set[Path] = set()
    done_skills: set[Path] = set()
    for host in o.hosts:
        t = target(host, scope, ws)
        choices = _choices(t)
        if not skills_only and t.config not in done_configs and choices.hosts.get(host, True):
            done_configs.add(t.config)
            keep = [h for h in _sharers(t, ws, "config") if h in remaining
                    and _choices(target(h, scope, ws)).hosts.get(h, True)]
            if keep:
                plan.notes.append(f"{_rel(t.config, ws)} kept: {HOST_NAMES[keep[0]]} still uses it.")
            else:
                _plan_remove_entry(plan, t, ws)
        if t.skills not in done_skills:
            done_skills.add(t.skills)
            keep = [h for h in _sharers(t, ws, "skills") if h in remaining]
            if keep:
                plan.notes.append(f"{_rel(t.skills, ws)} kept: {HOST_NAMES[keep[0]]} still uses it.")
            else:
                removed = set()
                for st in managed_skills(t.skills):
                    if selected is not None and st.name not in selected:
                        continue
                    if st.state == "edited" and not o.force:
                        plan.notes.append(f"{_rel(st.path, ws)} kept: edited after install (--force removes it).")
                        continue
                    plan.actions.append(Action(f"remove skill {_rel(st.path, ws)}", "",
                                               lambda p=st.path: _remove_path(p)))
                    removed.add(st.name)
                if skills_only and removed:
                    names = choices.names if choices.names is not None else set(skill_sources())
                    choices.names = names - removed
            if not skills_only or choices.names == set():
                for h in o.hosts:
                    if not skills_only or not choices.hosts.get(h):
                        choices.hosts.pop(h, None)
            plan.after.append(lambda t=t, c=choices: _remember_choices(t, c))
    if scope == "project" and not skills_only:
        for name, hosts in (("CLAUDE.md", {"claude"}), ("AGENTS.md", {"codex", "cursor", "vscode"})):
            if not hosts & set(o.hosts) or hosts & set(remaining):
                continue
            path = ws / name
            try:
                new = md_with_block(path, None)
            except ConfigError as e:
                plan.refusals.append(str(e))
                continue
            if new != _read_text(path):
                plan.actions.append(Action(f"remove the resurrector block from {name}", "",
                                           lambda p=path, t_=new: _write_or_delete(p, t_, not t_.strip())))
    if plan.actions:
        # Folders install created (skills folders, .codex/, .cursor/) go when nothing else is in them;
        # a host folder that was there before install stays.
        touched = sorted({*done_skills, *(c.parent for c in done_configs)}, key=lambda p: -len(p.parts))
        stop = ws if scope == "project" else Path(_abs(Path.home()))
        hosts_dirs = host_folders(ws, scope)
        keep = {d for d in hosts_dirs if str(d) not in _created()["folders"]}
        plan.actions.append(Action("remove folders left empty", "",
                                   lambda d=touched, s_=stop, k=keep: _prune_empty_dirs(d, s_, k)))
        plan.after.append(lambda c=hosts_dirs: _forget_removed(c))
    else:
        plan.notes.append("Nothing of Resurrector's to remove" + (f" for {', '.join(o.hosts)}." if o.hosts else "."))
    return plan


def _plan_remove_entry(plan: Plan, t: Target, ws: Path) -> None:
    where = _rel(t.config, ws)
    if t.kind != "claude-cli" and (why := _read_only(t.config)):
        plan.refusals.append(why)
        return
    left = f"{where}: the `resurrector` server there wasn't written by `agent install`; left in place."
    if t.kind == "toml":
        try:
            cf = read_codex(t.config)
            if cf.entry is not None and not cf.owned:
                plan.notes.append(left)
                return
            new = codex_uninstall_text(cf)
        except ConfigError as e:
            plan.refusals.append(str(e))
            return
        if new != cf.text:
            plan.actions.append(Action(f"remove the resurrector tables from {where}", "",
                                       lambda p=t.config, x=new: _write_or_delete(p, x, not x.strip())))
        return
    if t.kind == "claude-cli":
        old = _read_claude_user_entry()
        if old is None:
            return
        if not is_our_entry(old):
            plan.notes.append("Claude Code (user): the `resurrector` server there wasn't written by `agent install`; "
                              "left in place.")
            return
        exe = _claude_exe()
        argv = [exe or "claude", "mcp", "remove", SERVER_NAME, "--scope", "user"]
        if exe is None:
            plan.notes.append("`claude` isn't on PATH; remove the user-scope server with:\n  "
                              + invocation.shell_line(argv))
        else:
            plan.actions.append(Action("remove the user-scope MCP server (`claude mcp remove`)",
                                       invocation.shell_line(argv), lambda a=argv: _claude_remove(a)))
        return
    try:
        data = read_json(t.config)
        servers = _servers_key(data, t.config)
    except ConfigError as e:
        if t.config.exists():
            plan.refusals.append(f"{e} Remove mcpServers.{SERVER_NAME} from it by hand.")
        return
    entry = servers.get(SERVER_NAME)
    if entry is None:
        return
    if not is_our_entry(entry):
        plan.notes.append(left)
        return
    made = _created()["configs"].get(str(t.config), "")
    new, left_in_it = json_without_entry(_read_text(t.config), servers_too=bool(made))
    if made == "text" and not left_in_it:
        new = ""
    empty = made == "file" and not left_in_it

    def write() -> None:
        _write_or_delete(t.config, new, empty)
        _record_made(t.config, "")

    plan.actions.append(Action(f"remove mcpServers.{SERVER_NAME} from {where}" + (" (now empty: deleted)" if empty else ""),
                               "", write))


def _claude_remove(argv: list[str]) -> None:
    ok, said = _run_ok(argv)
    if not ok:
        raise InstallError(f"`claude mcp remove` failed: {said}.")


def _write_or_delete(path: Path, text: str, delete: bool) -> None:
    """Write ``text``, or delete the file when ``delete``. A symlinked config (a dotfile manager's) is
    never unlinked: its target gets ``text``, so our entry leaves the target and the link stays."""
    if delete and not path.is_symlink():
        path.unlink(missing_ok=True)
    else:
        _write_text(path, text)


# What install created, so that uninstall leaves the rest: host folders, and in each JSON config
# the "file", its "text" (it was blank) or mcpServers ("servers").
CREATED_FILE = "agent_created.json"


def host_folders(workspace: Path, scope: str) -> set[Path]:
    """The folders :func:`detect_hosts` looks for. Uninstall removes one only when install created it
    (recorded in :data:`CREATED_FILE`): one that was there before is how a later plain
    ``agent install`` finds its host (DA-E2E-20)."""
    if scope == "project":
        dirs = [workspace / n for n in (".claude", ".codex", ".cursor", ".vscode")]
    else:
        home = _home()
        dirs = [claude_config_dir(), _env_dir("CODEX_HOME", home / ".codex"), home / ".cursor",
                _env_dir("COPILOT_HOME", home / ".copilot")]
    return {Path(_abs(d)) for d in dirs}


def _created() -> dict:
    try:
        data = json.loads((resurrector_home() / CREATED_FILE).read_text(encoding="utf-8"))
        return {"folders": set(data["folders"]), "configs": dict(data["configs"]), "skills": dict(data.get("skills", {}))}
    except (OSError, ValueError, TypeError, KeyError):
        return {"folders": set(), "configs": {}, "skills": {}}


def _save_created(created: dict) -> None:
    try:
        _write_text(resurrector_home() / CREATED_FILE,
                    json.dumps({**created, "folders": sorted(created["folders"])}, indent=2) + "\n")
    except OSError:
        pass  # no record: uninstall keeps what it isn't sure of, the safe side


@dataclass
class _SkillChoices:
    """One physical skills folder, possibly shared. None means follow the full package, [] means server only."""

    names: set[str] | None = None
    hosts: dict[str, bool] = field(default_factory=dict)  # host -> expects a server entry


def _choices(t: Target) -> _SkillChoices:
    try:
        record = _created()["skills"][str(t.skills.resolve())]
        names = record["names"]
        return _SkillChoices(set(names) if names is not None else None, dict(record["hosts"]))
    except (KeyError, TypeError, ValueError):
        return _SkillChoices()


def _remember_choices(t: Target, choices: _SkillChoices) -> None:
    created = _created()
    key = str(t.skills.resolve())
    before = created["skills"].pop(key, None)
    if choices.hosts:
        created["skills"][key] = {"names": sorted(choices.names) if choices.names is not None else None,
                                  "hosts": choices.hosts}
    if created["skills"].get(key) != before:
        _save_created(created)


def _record_made(config: Path, made: str) -> None:
    """Remember what install created of ``config`` ("" for nothing)."""
    created = _created()
    if made != created["configs"].pop(str(config), ""):
        _save_created({**created, "configs": {**created["configs"], **({str(config): made} if made else {})}})


def _record_created(missing: list[Path]) -> None:
    """After install: remember the host folders it created (they didn't exist when it planned)."""
    made = {str(d) for d in missing if d.is_dir()}
    if made:
        created = _created()
        _save_created({**created, "folders": created["folders"] | made})


def _forget_removed(candidates: set[Path]) -> None:
    gone = {str(d) for d in candidates if not d.exists()}
    created = _created()
    if gone & created["folders"]:
        _save_created({**created, "folders": created["folders"] - gone})


def _prune_empty_dirs(paths: list[Path], stop: Path, keep: set[Path] = frozenset()) -> None:
    """Remove each folder in ``paths`` and its parents while they're empty, never ``stop`` or above
    it, and never a folder in ``keep``."""
    keep = {k.resolve() if k.exists() else k for k in keep}
    for p in paths:
        p = p.resolve() if p.exists() else p
        while p != stop and stop in p.parents and p not in keep:
            try:
                p.rmdir()  # only succeeds when empty
            except OSError:
                break
            p = p.parent


# ---------------------------------------------------------------- status


_DIST_INFO = DIST.replace("-", "_") + "-*.dist-info"


def _version_near(exe: str) -> str | None:
    """The Resurrector version installed beside ``exe``, read from files only.

    A console script or venv python ``<prefix>/bin/x`` (``Scripts\\x.exe`` on
    Windows) has ``<prefix>/lib/python*/site-packages/rosbag_resurrector-*.dist-info``;
    a pipx or uv tool link is followed to its venv. The macOS app has
    ``Contents/Info.plist`` beside ``Contents/MacOS/resurrector``.
    """
    p = Path(exe)
    if not p.is_absolute():
        return None
    for parent in list(p.parents)[:2]:
        plist = parent / "Info.plist"
        if parent.name == "Contents" and plist.is_file():
            import plistlib

            try:
                v = plistlib.loads(plist.read_bytes()).get("CFBundleShortVersionString")
            except (OSError, ValueError):
                v = None
            if isinstance(v, str) and v and "__" not in v:
                return v
    try:
        resolved = p.resolve()
    except OSError:
        resolved = p
    for prefix in _dedupe([p.parent.parent, resolved.parent.parent]):
        metas = sorted(prefix.glob(f"lib/python*/site-packages/{_DIST_INFO}/METADATA")) + \
            sorted(prefix.glob(f"Lib/site-packages/{_DIST_INFO}/METADATA"))
        for meta in metas:
            try:
                m = re.search(r"^Version:\s*(\S+)", meta.read_text(encoding="utf-8", errors="replace"), re.M)
            except OSError:
                continue
            if m:
                return m.group(1)
    return None


def _server_version(argv: list[str], here: list[str] | None, cache: dict) -> tuple[str | None, str | None]:
    """(version, problem) for the install a server entry runs, without running anything.

    `agent status` may run in a cloned repo whose .mcp.json names a script
    in the repo; starting it would skip the approval Claude Code asks for
    and the trust Codex requires. So the version comes from the uvx pin,
    from this install when the entry runs it, or from files next to the
    command (:func:`_version_near`); otherwise it's unknown.
    """
    from resurrector import __version__

    key = tuple(argv)
    if key in cache:
        return cache[key]
    m = next((re.fullmatch(rf"{re.escape(DIST)}(?:\[[^\]]*\])?==(.+)", a) for a in argv
              if a.startswith(DIST)), None)
    exe = argv[0]
    if m:  # uvx --from rosbag-resurrector==X: pinned
        result: tuple[str | None, str | None] = (m.group(1), None)
    elif os.path.isabs(exe) and not os.path.exists(exe):
        result = (None, "missing")
    elif here and argv == here:
        result = (__version__, None)
    else:
        result = (_version_near(exe), None)
    cache[key] = result
    return result


def _launch_argv(entry: dict) -> list[str]:
    """The entry's command and args up to ``mcp`` (what runs ``resurrector``)."""
    args = [a for a in entry.get("args") or [] if isinstance(a, str)]
    if "mcp" in args:
        args = args[:args.index("mcp")]
    return [str(entry.get("command") or ""), *args]


def timeout_overruns(days: int = TIMEOUT_LOG_DAYS, limit: int = 20, homes: list[Path] | None = None) -> list[dict]:
    """Calls from the agent call log that ran past the tool timeout or were cancelled near it, newest last.

    Reads ``<home>/agent_calls.jsonl`` for each of ``homes`` (default: this
    shell's RESURRECTOR_HOME) line by line (it can be long when
    RESURRECTOR_AGENT_LOG=1 logs every call) and keeps at most ``limit`` entries.
    """
    from resurrector.agent import tools

    found: list[dict] = []
    for home in _dedupe(homes or [resurrector_home()]):
        found += _overruns_in(home / tools.CALL_LOG_FILE, days, limit)
    found.sort(key=lambda r: str(r["ts"]))
    return found[-limit:]


def _overruns_in(path: Path, days: int, limit: int) -> list[dict]:
    from collections import deque

    from resurrector.agent import tools

    since = datetime.now(timezone.utc) - timedelta(days=days)
    keep: deque = deque(maxlen=limit)
    try:
        fh = open(path, encoding="utf-8", errors="replace")
    except OSError:
        return []
    with fh:
        for line in fh:
            try:
                rec = json.loads(line)
                ts = datetime.fromisoformat(str(rec.get("ts")))
            except (ValueError, TypeError, AttributeError):
                continue
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            # `cancelled` is the host-cancel flag the MCP server logs (a call can finish between
            # its last check and the cancel, so code can be None); code "cancelled" covers older lines.
            cancelled = bool(rec.get("cancelled")) or rec.get("code") == "cancelled"
            if ts < since or not (rec.get("over_timeout") or cancelled):
                continue
            seconds = (rec.get("ms") or 0) / 1000.0
            configured = _int_or_none(rec.get("timeout_sec"))
            where = rec.get("install")  # the flags that name the entry the call came through
            where = [str(f) for f in where] if isinstance(where, list) else []
            if rec.get("over_timeout"):
                need = tools.suggest_timeout(max(seconds, configured or 0))
            else:
                # A cancel well before the timeout is the user or the agent stopping the call; with
                # no timeout configured it can't be told from one (DA-E2E-18). Neither has a fix.
                need = tools.cancel_fix(seconds, configured)
                if need is None:
                    continue
            keep.append({
                "ts": rec.get("ts"), "tool": rec.get("tool"), "seconds": round(seconds, 1),
                "timeout_sec": rec.get("timeout_sec"), "code": rec.get("code"),
                "over_timeout": bool(rec.get("over_timeout")), "cancelled": cancelled,
                "fix": invocation.command_line("agent", "install", *where, "--tool-timeout", str(need)),
            })
    return list(keep)


def status(workspace: Path, probe: bool = True) -> dict:
    """What's installed in the workspace and for the user, and what's wrong with it.

    Reads files only: no server command is run (see :func:`_server_version`).
    """
    from resurrector import __version__

    ws = Path(_abs(workspace))
    try:
        here_argv: list[str] | None = launcher("auto")
    except InstallError:
        here_argv = None
    here = invocation.shell_line(here_argv) if here_argv else None
    report: dict[str, Any] = {"version": __version__, "command": here, "workspace": str(ws),
                              "scopes": {}, "problems": [], "timeout_overruns": []}
    homes = [resurrector_home()]
    cache: dict = {}
    for scope in ("project", "user"):
        hosts = {}
        # A host shows up by what is its own (see installed_hosts); a shared
        # file nobody owns (an entry left in .mcp.json, say) goes to the first host that reads it.
        shown = set(installed_hosts(ws, scope))
        for host in present_hosts(ws, scope):
            t = target(host, scope, ws)
            if not shown & (set(_sharers(t, ws, "config")) | set(_sharers(t, ws, "skills"))):
                shown.add(host)
        for host in HOSTS:
            t = target(host, scope, ws)
            choices = _choices(t)
            if host not in shown and host not in choices.hosts:
                continue
            entry = read_entry(t)
            options = InstallOptions(workspace=ws, hosts=[host], user=scope == "user")
            skills = managed_skills(t.skills)
            info: dict[str, Any] = {"config": str(t.config), "skills_dir": str(t.skills),
                                    "entry": None, "skills": []}
            where = f"{HOST_NAMES[host]} ({scope})"
            if entry is not None:
                argv = _launch_argv(entry)
                env = entry.get("env") if isinstance(entry.get("env"), dict) else {}
                e_info: dict[str, Any] = {"command": invocation.shell_line(argv), "ours": our_entry(t) is not None,
                                          "allowed_roots": _split_paths(env.get(ALLOWED_ROOTS_ENV)),
                                          "timeout_sec": existing_settings(t, entry).timeout_sec}
                if isinstance(env.get(HOME_ENV), str) and env[HOME_ENV].strip():
                    homes.append(Path(env[HOME_ENV]).expanduser())  # where that server logs its calls
                if probe and argv[0]:
                    version, problem = _server_version(argv, here_argv, cache)
                    e_info["version"] = version
                    if problem == "missing":
                        report["problems"].append(
                            f"{where}: the server command {argv[0]} no longer exists (a rebuilt or deleted "
                            f"environment?). Run `{_install_command(options, host)}`.")
                    elif version is not None and version != __version__:
                        report["problems"].append(f"{where}: the server runs {version}, this is {__version__}.")
                info["entry"] = e_info
            elif choices.hosts.get(host, True):
                report["problems"].append(f"{where}: skills are installed but the MCP server entry is missing.")
            others = other_skills(t.skills)
            if host in choices.hosts:
                expected = set(skill_sources()) if choices.names is None else choices.names & skill_sources().keys()
                missing = expected - {st.name for st in skills + others}
                if missing:
                    fix = _install_command(options, host, "--skills-only", "--skill", ",".join(sorted(missing)))
                    report["problems"].append(f"{where}: missing skills {', '.join(sorted(missing))}. Run `{fix}`.")
            elif not (skills or others):
                report["problems"].append(f"{where}: the server entry is there but the skills are missing.")
            for st in skills:
                info["skills"].append({"name": st.name, "version": st.version, "edited": st.state == "edited",
                                       "managed": True})
                if st.version != __version__:
                    edited = st.state == "edited"
                    fix = _install_command(options, host, "--skills-only", "--skill", st.name,
                                           *(["--force"] if edited else []))
                    report["problems"].append(
                        f"{where}: skill {st.name} is {st.version}, this is {__version__}. "
                        + ("It was edited, so install leaves it; to replace it, run " if edited else "To update it, run ")
                        + f"`{fix}`.")
            for st in others:
                info["skills"].append({"name": st.name, "version": None, "edited": False, "managed": False})
            hosts[host] = info
        report["scopes"][scope] = hosts
    with_entry = [scope for scope, hosts in report["scopes"].items() if (hosts.get("claude") or {}).get("entry")]
    if with_entry and _claude_plugin_enabled():
        undo = " or ".join(f"`{invocation.command_line('agent', 'uninstall', '--for', 'claude', *(['--user'] if sc == 'user' else []))}`"
                           for sc in with_entry)
        report["problems"].append(
            f"Claude Code: the Resurrector plugin is enabled and `agent install` wrote a server entry too, so "
            f"Claude Code starts two resurrector servers and loads every skill twice. Keep one: {undo}, or "
            f"disable the plugin.")
    report["timeout_overruns"] = timeout_overruns(homes=homes)
    return report
