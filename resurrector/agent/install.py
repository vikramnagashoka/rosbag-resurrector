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
  rosbag-resurrector==<version> resurrector`` instead. Args are ``mcp
  --out <workspace>/resurrector_out``. ``env`` pins
  ``RESURRECTOR_ALLOWED_ROOTS`` (home, temp, the workspace, RESURRECTOR_HOME
  and each ``--allow``), ``RESURRECTOR_DECODERS`` with ``--decoders``, and
  ``RESURRECTOR_TOOL_TIMEOUT`` equal to the host timeout written. PATH is
  never set: VS Code appends to it, Codex replaces it.
- **Codex** gets ``startup_timeout_sec``, ``tool_timeout_sec`` (default 900,
  raised for big bags), tools approved, and ``export`` / ``load_definitions``
  asking first (:data:`CODEX_PROMPT_TOOLS`).
- **Skills**: every folder in ``resurrector/agent/skills/``, copied with a
  ``.resurrector-managed`` file (version and content hash). An edited copy
  is never overwritten or removed without ``--force``.

Merge rules: JSON configs keep every other key (and every other key of our
own entry, and env vars we don't manage); a file that isn't plain JSON
(comments, trailing commas) is refused with the entry to paste. TOML is
edited only between ``# >>> resurrector >>>`` and ``# <<< resurrector <<<``,
with no TOML writer dependency; tomllib checks the result on 3.11+. A
re-install keeps what the earlier one pinned unless a flag replaces it:
allowed roots add up, the timeout and decoders stay.

Every command first builds a :class:`Plan` of actions and refusals, so a
refusal writes nothing and ``--print`` shows exactly what would happen.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from resurrector.core import invocation
from resurrector.core.paths import ALLOWED_ROOTS_ENV, resurrector_home

HOSTS = ("claude", "codex", "cursor", "vscode")
HOST_NAMES = {"claude": "Claude Code", "codex": "Codex", "cursor": "Cursor", "vscode": "VS Code Copilot"}
SERVER_NAME = "resurrector"
DIST = invocation.DIST
OUT_DIR_NAME = "resurrector_out"
MANAGED_FILE = ".resurrector-managed"

TOOL_TIMEOUT_ENV = "RESURRECTOR_TOOL_TIMEOUT"
DECODERS_ENV = "RESURRECTOR_DECODERS"
MANAGED_ENV = (ALLOWED_ROOTS_ENV, DECODERS_ENV, TOOL_TIMEOUT_ENV)
# Keys of a JSON server entry this installer owns; any other key the user
# added (``disabled``, ``alwaysAllow``, ...) survives a re-install.
MANAGED_KEYS = ("type", "command", "args", "env", "timeout")

# Codex: the plan's R5 defaults. Codex's own defaults are 10 s and 60 s.
CODEX_STARTUP_TIMEOUT_SEC = 30
CODEX_TOOL_TIMEOUT_SEC = 900
# Tools Codex asks about on every call (`approval_mode = "prompt"`); the rest
# run without asking (`default_tools_approval_mode = "approve"`). export can
# write a whole bag to disk; load_definitions changes what every later
# process decodes (decoders.json).
CODEX_PROMPT_TOOLS = ("export", "load_definitions")

TOML_BEGIN = "# >>> resurrector >>>"
TOML_END = "# <<< resurrector <<<"
MD_BEGIN = "<!-- >>> resurrector >>> -->"
MD_END = "<!-- <<< resurrector <<< -->"

# --bags sizing: how many of the largest bag files get their message count read.
SIZING_FILES = 20
WALK_ENTRY_CAP = 20_000
TIMEOUT_LOG_DAYS = 7


class InstallError(Exception):
    """A problem that stops the command before it writes anything."""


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


def detect_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts this workspace (or home, for --user) shows signs of, plus hosts we already installed.

    Project: Claude Code ``.claude/`` or ``CLAUDE.md``; Codex ``.codex/`` or
    ``AGENTS.md``; Cursor ``.cursor/``; VS Code ``.vscode/`` or
    ``.github/copilot-instructions.md``. User: ``~/.claude``, ``~/.codex``,
    ``~/.cursor``, ``~/.copilot``. A host with our entry or skills already
    counts too, so ``agent install --tool-timeout N`` (the hint a tool
    error gives) reaches every host the first install did.
    """
    if scope == "project":
        signs = {
            "claude": [".claude", "CLAUDE.md"],
            "codex": [".codex", "AGENTS.md"],
            "cursor": [".cursor"],
            "vscode": [".vscode", ".github/copilot-instructions.md"],
        }
        found = {h for h, names in signs.items() if any((workspace / n).exists() for n in names)}
    else:
        home = _home()
        found = {h for h, p in {
            "claude": claude_config_dir(), "codex": _env_dir("CODEX_HOME", home / ".codex"),
            "cursor": home / ".cursor", "vscode": _env_dir("COPILOT_HOME", home / ".copilot"),
        }.items() if p.exists()}
    found |= set(installed_hosts(workspace, scope))
    return [h for h in HOSTS if h in found]


def present_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts whose config has our entry or whose skills folder has our skills (shared files count for each)."""
    return [h for h in HOSTS
            if read_entry(target(h, scope, workspace)) is not None
            or managed_skills(target(h, scope, workspace).skills)]


def installed_hosts(workspace: Path, scope: str) -> list[str]:
    """Hosts that have our server entry or our skills in ``scope``.

    Shared files can't say which host wrote them, so a host counts by what
    is its own: Claude Code and VS Code by their skills folder (they share
    ``.mcp.json``), Codex and Cursor by their config (they share
    ``.agents/skills``). Where nothing is shared (most user-scope paths),
    either counts.
    """
    out = []
    for h in HOSTS:
        t = target(h, scope, workspace)
        own_config = len(_sharers(t, workspace, "config")) == 1
        own_skills = len(_sharers(t, workspace, "skills")) == 1
        has_entry = read_entry(t) is not None
        has_skills = bool(managed_skills(t.skills))
        if (own_config and has_entry) or (own_skills and has_skills):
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
    return str(Path(os.path.expanduser(str(p))).resolve())


def default_roots(workspace: Path, scope: str) -> list[str]:
    """Home, temp, the workspace (project scope) and RESURRECTOR_HOME, as absolute paths.

    The same defaults ``core.paths.resolve_allowed_roots`` uses, with the
    workspace standing in for the server's working folder, which each host
    sets differently.
    """
    roots = [_abs(Path.home()), _abs(tempfile.gettempdir())]
    if scope == "project":
        roots.append(_abs(workspace))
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
    timeout_sec: int | None = None


def _int_or_none(v: Any) -> int | None:
    try:
        n = int(float(v))
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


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
    return ExistingEntry(_split_paths(env.get(ALLOWED_ROOTS_ENV)), _split_paths(env.get(DECODERS_ENV)), timeout)


@dataclass
class Settings:
    """What one install pins (before merging with an earlier entry)."""

    workspace: Path
    scope: str
    launcher: list[str]
    allow: list[str] = field(default_factory=list)
    decoders: list[str] = field(default_factory=list)
    tool_timeout: int | None = None  # --tool-timeout
    sized_timeout: int | None = None  # from --bags / bags found in the workspace
    sized_by: dict | None = None  # which bag set sized_timeout

    @property
    def out_dir(self) -> str:
        base = self.workspace if self.scope == "project" else Path.home()
        return _abs(base / OUT_DIR_NAME)


@dataclass
class ServerSpec:
    """The server entry for one host, after merging with what was there."""

    command: str
    args: list[str]
    env: dict[str, str]
    timeout_sec: int | None  # the host timeout written, also RESURRECTOR_TOOL_TIMEOUT


def server_spec(t: Target, s: Settings, existing: ExistingEntry) -> ServerSpec:
    roots = _dedupe([*existing.roots, *default_roots(s.workspace, s.scope), *s.allow])
    env = {ALLOWED_ROOTS_ENV: os.pathsep.join(roots)}
    decoders = s.decoders or existing.decoders
    if decoders:
        env[DECODERS_ENV] = os.pathsep.join(decoders)
    if s.tool_timeout:
        timeout = s.tool_timeout
    elif existing.timeout_sec:
        timeout = existing.timeout_sec  # an earlier install's value (maybe a --tool-timeout) stays
    elif t.host == "codex":
        timeout = max(CODEX_TOOL_TIMEOUT_SEC, s.sized_timeout or 0)
    else:
        # Claude Code's default is about 28 h; Cursor and VS Code document
        # none. Write one only when asked.
        timeout = None
    if timeout:
        env[TOOL_TIMEOUT_ENV] = str(timeout)
    argv = [*s.launcher, "mcp", "--out", s.out_dir]
    return ServerSpec(command=argv[0], args=argv[1:], env=env, timeout_sec=timeout)


def json_entry(t: Target, spec: ServerSpec, existing: dict | None) -> dict:
    """The JSON entry: our keys first, then every other key the old entry had."""
    entry: dict[str, Any] = {"type": "stdio", "command": spec.command, "args": spec.args}
    old_env = existing.get("env") if isinstance(existing, dict) and isinstance(existing.get("env"), dict) else {}
    env = {k: v for k, v in old_env.items() if k not in MANAGED_ENV}
    env.update(spec.env)
    entry["env"] = env
    # Claude Code's per-server `timeout` (ms). The shared .mcp.json also feeds
    # VS Code, whose reader ignores unknown keys (checked in VS Code 1.148).
    if spec.timeout_sec and t.host == "claude":
        entry["timeout"] = spec.timeout_sec * 1000
    for k, v in (existing or {}).items():
        if k not in MANAGED_KEYS:
            entry[k] = v
    if t.host == "vscode" and t.scope == "user":
        # The Copilot CLI file: VS Code writes `"tools": ["*"]` on every entry it adds there.
        entry.setdefault("tools", ["*"])
    return entry


def is_our_entry(entry: Any) -> bool:
    """Whether a ``resurrector`` server entry runs Resurrector's MCP server (ours, or a hand-written one)."""
    if not isinstance(entry, dict):
        return False
    args = [a for a in entry.get("args") or [] if isinstance(a, str)]
    command = str(entry.get("command") or "")
    words = [command, *args]
    return "mcp" in args and any(
        Path(w).stem.lower() == "resurrector" or DIST in w or w == "resurrector" for w in words
    )


# ---------------------------------------------------------------- JSON files


class ConfigError(InstallError):
    """A host config this installer won't edit (bad JSON or TOML, our block broken, a duplicate)."""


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


def _dump_json(data: dict) -> str:
    return json.dumps(data, indent=2, ensure_ascii=False) + "\n"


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


def toml_block(spec: ServerSpec, nl: str = "\n") -> str:
    from resurrector import __version__

    lines = [
        TOML_BEGIN,
        f"# Written by `resurrector agent install` ({DIST} {__version__}). The next install replaces",
        "# everything between these markers; `resurrector agent uninstall --for codex` removes it.",
        f"[mcp_servers.{SERVER_NAME}]",
        f"command = {_toml_str(spec.command)}",
        "args = [" + ", ".join(_toml_str(a) for a in spec.args) + "]",
        f"startup_timeout_sec = {CODEX_STARTUP_TIMEOUT_SEC}",
        f"tool_timeout_sec = {spec.timeout_sec}",
        'default_tools_approval_mode = "approve"',
        "",
        f"[mcp_servers.{SERVER_NAME}.env]",
        *(f"{k} = {_toml_str(v)}" for k, v in spec.env.items()),
    ]
    for tool in CODEX_PROMPT_TOOLS:
        lines += ["", f"[mcp_servers.{SERVER_NAME}.tools.{tool}]", 'approval_mode = "prompt"']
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


def _codex_entry(block: str) -> dict | None:
    data = None
    try:
        data = _toml_loads(block)
    except ValueError:
        data = None
    if data is None:
        data = _parse_block(block)
    entry = (data.get("mcp_servers") or {}).get(SERVER_NAME)
    return entry if isinstance(entry, dict) else None


_DUP_PATTERNS = (
    re.compile(r"""^\s*\[\[?\s*mcp_servers\s*\.\s*["']?resurrector["']?\s*[\].]""", re.M),
    re.compile(r"""^\s*mcp_servers\s*\.\s*["']?resurrector["']?\s*[.=]""", re.M),
)


def _duplicate_outside(outside: str, path: Path) -> str | None:
    """Why the file already defines mcp_servers.resurrector outside our markers (None if it doesn't)."""
    try:
        data = _toml_loads(outside)
    except ValueError as e:
        raise ConfigError(f"{path} isn't valid TOML ({e}). Fix it first; Codex can't read it either.") from e
    if data is not None:
        servers = data.get("mcp_servers")
        if isinstance(servers, dict) and SERVER_NAME in servers:
            return "defines mcp_servers.resurrector"
        return None
    for pat in _DUP_PATTERNS:  # Python 3.10 without tomli: the common spellings
        m = pat.search(outside)
        if m:
            line = outside.count("\n", 0, m.start()) + 1
            return f"defines mcp_servers.resurrector at line {line}"
    section = re.search(r"^\s*\[\s*mcp_servers\s*\]\s*$(.*?)(?=^\s*\[|\Z)", outside, re.M | re.S)
    if section and re.search(r"""^\s*["']?resurrector["']?\s*[.=]""", section.group(1), re.M):
        return "defines resurrector under [mcp_servers]"
    return None


def _read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeDecodeError) as e:
        raise ConfigError(f"Can't read {path}: {e}") from e


def toml_with_block(path: Path, block: str | None) -> str:
    """The file's text with our block replaced (or added at the end, or removed when ``block`` is None)."""
    text = _read_text(path)
    nl = "\r\n" if "\r\n" in text else "\n"
    before, old, after = split_block(text, TOML_BEGIN, TOML_END, path)
    if block is not None:
        dup = _duplicate_outside(before + after, path)
        if dup:
            raise ConfigError(
                f"{path} already {dup} outside the resurrector markers. Two definitions make the file invalid "
                f"for Codex, and this installer doesn't edit outside its markers: remove that table, then run "
                f"install again."
            )
    if old is None and block is None:
        return text
    if old is not None and block is not None:
        new = before + block + after
    elif old is not None:  # remove, with the blank line install put before the block
        new = before + after
        if not after.strip():
            new = before.rstrip("\r\n") + nl if before.strip() else ""
    elif not text:
        new = block
    else:  # add after a blank line
        new = text + (nl if text.endswith("\n") else nl + nl) + block
    if block is not None:
        try:
            _toml_loads(new)
        except ValueError as e:
            raise ConfigError(f"Adding the resurrector table to {path} would make it invalid TOML ({e}). "
                              f"Paste this block by hand where it fits:\n{block}") from e
    return new


def _newline_of(path: Path) -> str:
    try:
        return "\r\n" if b"\r\n" in path.read_bytes() else "\n"
    except OSError:
        return "\n"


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
    """Our ``resurrector`` entry in ``t``'s config, or None (also None for a file we can't parse)."""
    try:
        if t.kind == "claude-cli":
            return _read_claude_user_entry()
        if t.kind == "json":
            servers = _servers_key(read_json(t.config), t.config)
            entry = servers.get(SERVER_NAME)
            return entry if isinstance(entry, dict) else None
        _, block, _ = split_block(_read_text(t.config), TOML_BEGIN, TOML_END, t.config)
        return _codex_entry(block) if block else None
    except ConfigError:
        return None


# ---------------------------------------------------------------- skills


def skills_source() -> Path:
    return Path(__file__).resolve().parent / "skills"


def skill_sources() -> dict[str, Path]:
    """Every skill shipped in this install: a folder with a SKILL.md."""
    root = skills_source()
    if not root.is_dir():
        return {}
    return {p.name: p for p in sorted(root.iterdir()) if p.is_dir() and (p / "SKILL.md").is_file()}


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


def install_note(launch: list[str]) -> str:
    """The section added to each installed SKILL.md: the exact command for this install."""
    from resurrector import __version__

    cmd = invocation.shell_line([*launch, "tool"])
    return (
        "\n\n## This install\n\n"
        f"`resurrector agent install` put this skill here for Resurrector {__version__}. When "
        f"`resurrector` isn't on the shell's PATH, run the tools as `{cmd} <name> ...`.\n"
    )


def rendered_skill(src: Path, launch: list[str]) -> dict[str, bytes]:
    """The files to install for one skill: the shipped ones, with the install note on SKILL.md."""
    files = _read_tree(src)
    text = files["SKILL.md"].decode("utf-8").rstrip("\n")
    files["SKILL.md"] = (text + install_note(launch)).encode("utf-8")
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
    try:
        meta = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return SkillState(dest.name, dest, "foreign")
    if not isinstance(meta, dict):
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
            out.append(skill_state(p))
    return out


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
        meta = {"managed_by": "resurrector agent install", "package": DIST, "version": __version__,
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


def md_block(s: Settings, bag_dirs: list[str], launch: list[str]) -> str:
    cmd = invocation.shell_line([*launch, "tool"])
    lines = [MD_BEGIN, "## Robot bags (Resurrector)", ""]
    if bag_dirs:
        lines.append("- Bags (ROS 2 recordings) live in " + ", ".join(f"`{d}`" for d in bag_dirs) + ".")
    lines += [
        "- Read them with the resurrector tools (MCP server `resurrector`, or "
        f"`{cmd} <name> --args '{{...}}'` in a shell). Don't write scripts that load whole topics.",
        f"- Tool outputs and exports go to `{s.out_dir}`.",
        MD_END,
    ]
    return "\n".join(lines) + "\n"


def md_with_block(path: Path, block: str | None) -> str:
    text = _read_text(path)
    before, old, after = split_block(text, MD_BEGIN, MD_END, path)
    if old is not None:
        if block is None:
            return (before.rstrip("\n") + "\n" + after.lstrip("\n")) if before.strip() else after.lstrip("\n")
        return before + block + after
    if block is None:
        return text
    if not text:
        return block
    return text + ("\n" if text.endswith("\n") else "\n\n") + block


# ---------------------------------------------------------------- bags and timeouts


def find_bag_files(roots: list[Path], cap: int = WALK_ENTRY_CAP) -> list[Path]:
    """Bag files (.mcap, .bag, .db3) under ``roots``, looking at no more than ``cap`` entries."""
    from resurrector.agent.tools import _BAG_SUFFIXES, _SKIP_DIRS

    found: list[Path] = []
    seen = 0
    for root in roots:
        if root.is_file():
            if root.suffix.lower() in _BAG_SUFFIXES:
                found.append(root)
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if d not in _SKIP_DIRS and not d.startswith(".")]
            seen += len(dirnames) + len(filenames)
            found += [Path(dirpath) / f for f in filenames if Path(f).suffix.lower() in _BAG_SUFFIXES]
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
    hosts: list[str] = field(default_factory=list)
    scope: str = "project"

    def run(self) -> None:
        if self.refusals:
            raise InstallError("\n".join(self.refusals))
        for a in self.actions:
            a.apply()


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
    tool_timeout: int | None = None
    bags: list[Path] = field(default_factory=list)
    agents_md: bool = False
    force: bool = False


def _claude_cli_argv(entry: dict) -> list[str]:
    return ["claude", "mcp", "add-json", SERVER_NAME, json.dumps(entry, ensure_ascii=False), "--scope", "user"]


def plan_install(o: InstallOptions) -> Plan:
    """Everything ``agent install`` would do, without doing it."""
    from resurrector import __version__

    scope = "user" if o.user else "project"
    ws = Path(_abs(o.workspace))
    plan = Plan(hosts=list(o.hosts), scope=scope)
    launch = launcher(o.command)

    allow = []
    # --bags names where the bags are, so the tools may read there too.
    for flag, paths in (("--allow", o.allow), ("--bags", o.bags)):
        for a in paths:
            p = Path(_abs(a))
            if not p.exists():
                plan.notes.append(f"{flag} {p}: not there now (an unmounted drive?); allowed anyway.")
            allow.append(str(p))
    allow = _dedupe(allow)
    decoders = []
    for d in o.decoders:
        p = Path(_abs(d))
        if not p.exists():
            plan.refusals.append(f"--decoders {p}: no such file or folder.")
        decoders.append(str(p))

    s = Settings(workspace=ws, scope=scope, launcher=launch, allow=allow, decoders=decoders,
                 tool_timeout=o.tool_timeout)
    bag_dirs: list[str] = []
    if "codex" in o.hosts or o.agents_md:
        roots = [Path(_abs(b)) for b in o.bags] or ([ws] if scope == "project" else [])
        bag_files = find_bag_files(roots) if roots else []
        bag_dirs = _dedupe(_abs(p.parent) for p in bag_files)[:5] if not o.bags else [_abs(b) for b in o.bags]
        if "codex" in o.hosts and bag_files:
            s.sized_timeout, s.sized_by = sized_timeout(bag_files)

    if o.command == "uvx":
        prewarm = [*launch, "--version"]
        plan.actions.append(Action(
            f"run `{invocation.shell_line(prewarm)}` once so the first server start doesn't download "
            f"{DIST} inside the host's startup timeout",
            "", lambda argv=prewarm: _prewarm(argv)))

    # Hosts that share a config file get one entry written once.
    done_configs: set[Path] = set()
    done_skills: set[Path] = set()
    sources = skill_sources()
    if not sources:
        plan.notes.append(f"No skills found in {skills_source()}; installing the MCP server entries only.")
    for host in o.hosts:
        t = target(host, scope, ws)
        if t.config not in done_configs:
            done_configs.add(t.config)
            _plan_entry(plan, t, s, ws, o)
        if t.skills not in done_skills:
            done_skills.add(t.skills)
            _plan_skills(plan, t, sources, launch, o.force, ws)

    if o.agents_md:
        if scope == "user":
            plan.notes.append("--agents-md writes to the workspace's AGENTS.md / CLAUDE.md; skipped with --user.")
        else:
            block = md_block(s, bag_dirs, launch)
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
    if scope == "project" and {"claude", "vscode"} & set(o.hosts):
        plan.notes.append(".mcp.json now holds absolute paths from this machine. Don't commit it, or teammates "
                          "get a server that can't start; they can run `resurrector agent install` themselves.")
    if o.tool_timeout and {"cursor", "vscode"} & set(o.hosts):
        names = " and ".join(HOST_NAMES[h] for h in ("cursor", "vscode") if h in o.hosts)
        plan.notes.append(f"{names} document no MCP tool timeout setting, so --tool-timeout there only sets the "
                          f"point where the server refuses long calls ({TOOL_TIMEOUT_ENV}).")
    plan.notes.append(f"Server: {invocation.shell_line([*launch, 'mcp'])} ({DIST} {__version__}).")
    return plan


def _prewarm(argv: list[str]) -> None:
    try:
        r = _run(argv, timeout=900)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise InstallError(f"`{invocation.shell_line(argv)}` failed: {e}. Check the network, or use "
                           f"--command auto.") from e
    if r.returncode != 0:
        tail = (r.stderr or r.stdout or "").strip().splitlines()[-3:]
        raise InstallError(f"`{invocation.shell_line(argv)}` exited {r.returncode}: {' '.join(tail)}. "
                           f"Check the network, or use --command auto.")


def _plan_entry(plan: Plan, t: Target, s: Settings, ws: Path, o: InstallOptions) -> None:
    hosts_here = [h for h in _sharers(t, ws, "config") if h in o.hosts] or [t.host]
    label = " and ".join(HOST_NAMES[h] for h in hosts_here)
    where = _rel(t.config, ws)
    if t.kind == "toml":
        try:
            _, old_block, _ = split_block(_read_text(t.config), TOML_BEGIN, TOML_END, t.config)
            old = _codex_entry(old_block) if old_block else None
            existing = existing_settings(t, old)
            spec = server_spec(t, s, existing)
            block = toml_block(spec, _newline_of(t.config))
            new = toml_with_block(t.config, block)
        except ConfigError as e:
            plan.refusals.append(f"{label}: {e}")
            return
        need, why = s.sized_timeout, s.sized_by
        if need and why and spec.timeout_sec is not None:
            pass_ = f"a full pass over {why['bag']} ({why['messages']:,} messages, about {why['estimate_sec']:.0f} s)"
            if spec.timeout_sec < need:
                plan.notes.append(f"Codex tool timeout stays {spec.timeout_sec} s, but {pass_} needs about {need} s; "
                                  f"long calls on it will be refused with timeout_risk. Raise it with "
                                  f"--tool-timeout {need}.")
            elif spec.timeout_sec == need and need > CODEX_TOOL_TIMEOUT_SEC:
                plan.notes.append(f"Codex tool timeout set to {need} s for {pass_}.")
        if new == _read_text(t.config):
            plan.notes.append(f"{label}: {where} already up to date.")
            return
        plan.actions.append(Action(f"{'update' if old_block else 'add'} the resurrector block in {where} ({label})",
                                   block, lambda p=t.config, text=new: _write_text(p, text)))
        return
    if t.kind == "claude-cli":
        old = _read_claude_user_entry()
        spec = server_spec(t, s, existing_settings(t, old if is_our_entry(old) else None))
        entry = json_entry(t, spec, old)
        argv = _claude_cli_argv(entry)
        if old == entry:
            plan.notes.append(f"{label}: user MCP entry already up to date.")
            return
        if shutil.which("claude") is None:
            plan.notes.append("Claude Code's `claude` command isn't on PATH, so the user-scope server entry wasn't "
                              "added. Run this, then restart Claude Code:\n  " + invocation.shell_line(argv))
            return
        plan.actions.append(Action(f"{'replace' if old else 'add'} the user-scope MCP server with "
                                   f"`claude mcp add-json` ({label})", invocation.shell_line(argv),
                                   lambda a=argv, had=old is not None: _claude_add(a, had)))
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
    spec = server_spec(t, s, existing_settings(t, old if is_our_entry(old) else None))
    entry = json_entry(t, spec, old)
    if old == entry:
        plan.notes.append(f"{label}: {where} already up to date.")
        return
    if old is not None and not is_our_entry(old):
        plan.notes.append(f"{label}: {where} had a different `resurrector` server ({old.get('command')}); "
                          f"replaced, keeping its other keys.")
    new_data = dict(data)
    new_servers = dict(servers)
    new_servers[SERVER_NAME] = entry
    new_data["mcpServers"] = new_servers
    plan.actions.append(Action(
        f"{'update' if old else 'add'} mcpServers.{SERVER_NAME} in {where} ({label})",
        json.dumps({SERVER_NAME: entry}, indent=2),
        lambda p=t.config, d=new_data: _write_text(p, _dump_json(d))))


def _claude_add(argv: list[str], had: bool) -> None:
    if had:
        _run(["claude", "mcp", "remove", SERVER_NAME, "--scope", "user"])  # add-json refuses to overwrite
    r = _run(argv)
    if r.returncode != 0:
        raise InstallError(f"`claude mcp add-json` failed ({r.returncode}): {(r.stderr or r.stdout).strip()}")


def _plan_skills(plan: Plan, t: Target, sources: dict[str, Path], launch: list[str], force: bool,
                 ws: Path) -> None:
    from resurrector import __version__

    where = _rel(t.skills, ws)
    label = " and ".join(HOST_NAMES[h] for h in _sharers(t, ws, "skills") if h in plan.hosts) or t.label
    for name, src in sources.items():
        dest = t.skills / name
        files = rendered_skill(src, launch)
        st = skill_state(dest)
        if st.state == "managed" and dest.is_dir():
            try:
                if _read_tree(dest) == files:
                    continue  # same version, same command: nothing to do
            except OSError:
                pass
        if st.state == "edited" and not force:
            plan.refusals.append(f"{label}: {where}/{name} was edited after it was installed "
                                 f"({st.version}). Re-run with --force to replace it.")
            continue
        if st.state in ("foreign", "link") and not force:
            if st.state == "foreign" and _is_same_skill(dest, src):
                pass  # e.g. `npx skills add` copied this same version: adopt it
            else:
                kind = "a link" if st.state == "link" else "a folder this installer didn't write"
                plan.refusals.append(f"{label}: {where}/{name} is {kind}. Re-run with --force to replace it.")
                continue
        verb = {"absent": "add", "managed": f"update ({st.version} -> {__version__})"}.get(st.state, "replace")
        plan.actions.append(Action(f"{verb} skill {where}/{name} ({label})", "",
                                   lambda d=dest, f=files: _write_skill(d, f)))
    # Managed skills a newer version no longer ships.
    for old in managed_skills(t.skills):
        if old.name in sources:
            continue
        if old.state == "edited" and not force:
            plan.notes.append(f"{where}/{old.name} is no longer shipped but was edited; left in place.")
            continue
        plan.actions.append(Action(f"remove skill {where}/{old.name} (no longer shipped)", "",
                                   lambda p=old.path: _remove_path(p)))


def _is_same_skill(dest: Path, src: Path) -> bool:
    try:
        return _read_tree(dest) == _read_tree(src)
    except OSError:
        return False


@dataclass
class UninstallOptions:
    workspace: Path
    hosts: list[str]
    user: bool = False
    force: bool = False


def plan_uninstall(o: UninstallOptions) -> Plan:
    """Remove our entries and managed skills for ``o.hosts``; a file or folder another installed host still uses stays."""
    scope = "user" if o.user else "project"
    ws = Path(_abs(o.workspace))
    plan = Plan(hosts=list(o.hosts), scope=scope)
    remaining = [h for h in installed_hosts(ws, scope) if h not in o.hosts]
    done_configs: set[Path] = set()
    done_skills: set[Path] = set()
    for host in o.hosts:
        t = target(host, scope, ws)
        if t.config not in done_configs:
            done_configs.add(t.config)
            keep = [h for h in _sharers(t, ws, "config") if h in remaining]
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
                for st in managed_skills(t.skills):
                    if st.state == "edited" and not o.force:
                        plan.notes.append(f"{_rel(st.path, ws)} kept: edited after install (--force removes it).")
                        continue
                    plan.actions.append(Action(f"remove skill {_rel(st.path, ws)}", "",
                                               lambda p=st.path: _remove_path(p)))
    if scope == "project":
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
        # Folders install created (skills folders, .codex/, .cursor/) go when nothing else is in them.
        touched = sorted({*done_skills, *(c.parent for c in done_configs)}, key=lambda p: -len(p.parts))
        stop = ws if scope == "project" else Path(_abs(Path.home()))
        plan.actions.append(Action("remove folders left empty", "",
                                   lambda d=touched, s_=stop: _prune_empty_dirs(d, s_)))
    else:
        plan.notes.append("Nothing of Resurrector's to remove" + (f" for {', '.join(o.hosts)}." if o.hosts else "."))
    return plan


def _plan_remove_entry(plan: Plan, t: Target, ws: Path) -> None:
    where = _rel(t.config, ws)
    if t.kind == "toml":
        try:
            text = _read_text(t.config)
            new = toml_with_block(t.config, None)
        except ConfigError as e:
            plan.refusals.append(str(e))
            return
        if new != text:
            plan.actions.append(Action(f"remove the resurrector block from {where}", "",
                                       lambda p=t.config, x=new: _write_or_delete(p, x, not x.strip())))
        return
    if t.kind == "claude-cli":
        if is_our_entry(_read_claude_user_entry()):
            argv = ["claude", "mcp", "remove", SERVER_NAME, "--scope", "user"]
            if shutil.which("claude") is None:
                plan.notes.append("`claude` isn't on PATH; remove the user-scope server with:\n  "
                                  + invocation.shell_line(argv))
            else:
                plan.actions.append(Action("remove the user-scope MCP server (`claude mcp remove`)",
                                           invocation.shell_line(argv), lambda a=argv: _run(a)))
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
        plan.notes.append(f"{where}: the `resurrector` entry doesn't run Resurrector's server; left in place.")
        return
    new_servers = {k: v for k, v in servers.items() if k != SERVER_NAME}
    new_data = dict(data)
    new_data["mcpServers"] = new_servers
    empty = not new_servers and set(new_data) == {"mcpServers"}  # nothing but what install added
    plan.actions.append(Action(f"remove mcpServers.{SERVER_NAME} from {where}" + (" (now empty: deleted)" if empty else ""),
                               "", lambda p=t.config, d=new_data, e=empty: _write_or_delete(p, _dump_json(d), e)))


def _write_or_delete(path: Path, text: str, delete: bool) -> None:
    if delete:
        path.unlink(missing_ok=True)
    else:
        _write_text(path, text)


def _prune_empty_dirs(paths: list[Path], stop: Path) -> None:
    """Remove each folder in ``paths`` and its parents while they're empty, never ``stop`` or above it."""
    for p in paths:
        p = p.resolve() if p.exists() else p
        while p != stop and stop in p.parents:
            try:
                p.rmdir()  # only succeeds when empty
            except OSError:
                break
            p = p.parent


# ---------------------------------------------------------------- status


_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


def _server_version(argv: list[str], cache: dict) -> tuple[str | None, str | None]:
    """(version, problem) for the install a server entry runs."""
    key = tuple(argv)
    if key in cache:
        return cache[key]
    m = next((re.fullmatch(rf"{re.escape(DIST)}(?:\[[^\]]*\])?==(.+)", a) for a in argv
              if a.startswith(DIST)), None)
    if m:  # uvx --from rosbag-resurrector==X: pinned, nothing to run
        cache[key] = (m.group(1), None)
        return cache[key]
    exe = argv[0]
    if os.path.isabs(exe) and not os.path.exists(exe):
        cache[key] = (None, "missing")
        return cache[key]
    try:
        r = _run([*argv, "--version"], timeout=30)
        # Rich colours `--version` when FORCE_COLOR is set, splitting the number with escapes.
        out = _ANSI.sub("", (r.stdout or "") + (r.stderr or ""))
        m = re.search(r"resurrector\s+(\S+)", out)
        cache[key] = (m.group(1), None) if r.returncode == 0 and m else (None, f"`--version` exited {r.returncode}")
    except (OSError, subprocess.TimeoutExpired) as e:
        cache[key] = (None, f"couldn't run it ({e})")
    return cache[key]


def _launch_argv(entry: dict) -> list[str]:
    """The entry's command and args up to ``mcp`` (what runs ``resurrector``)."""
    args = [a for a in entry.get("args") or [] if isinstance(a, str)]
    if "mcp" in args:
        args = args[:args.index("mcp")]
    return [str(entry.get("command") or ""), *args]


def timeout_overruns(days: int = TIMEOUT_LOG_DAYS, limit: int = 20) -> list[dict]:
    """Calls from the agent call log that ran past the tool timeout or were cancelled, newest last.

    Reads the log line by line (it can be long when RESURRECTOR_AGENT_LOG=1
    logs every call) and keeps at most ``limit`` entries.
    """
    from collections import deque

    from resurrector.agent import tools

    path = resurrector_home() / tools.CALL_LOG_FILE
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
            need = tools.suggest_timeout(seconds)
            keep.append({
                "ts": rec.get("ts"), "tool": rec.get("tool"), "seconds": round(seconds, 1),
                "timeout_sec": rec.get("timeout_sec"), "code": rec.get("code"),
                "over_timeout": bool(rec.get("over_timeout")), "cancelled": cancelled,
                "fix": invocation.command_line("agent", "install", "--tool-timeout", str(need)),
            })
    return list(keep)


def status(workspace: Path, probe: bool = True) -> dict:
    """What's installed in the workspace and for the user, and what's wrong with it."""
    from resurrector import __version__

    ws = Path(_abs(workspace))
    try:
        here = invocation.shell_line(launcher("auto"))
    except InstallError:
        here = None
    report: dict[str, Any] = {"version": __version__, "command": here, "workspace": str(ws),
                              "scopes": {}, "problems": [], "timeout_overruns": timeout_overruns()}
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
            if host not in shown:
                continue
            t = target(host, scope, ws)
            entry = read_entry(t)
            skills = managed_skills(t.skills)
            info: dict[str, Any] = {"config": str(t.config), "skills_dir": str(t.skills),
                                    "entry": None, "skills": []}
            where = f"{HOST_NAMES[host]} ({scope})"
            if entry is not None:
                argv = _launch_argv(entry)
                e_info: dict[str, Any] = {"command": invocation.shell_line(argv), "ours": is_our_entry(entry),
                                          "allowed_roots": _split_paths((entry.get("env") or {}).get(ALLOWED_ROOTS_ENV)),
                                          "timeout_sec": existing_settings(t, entry).timeout_sec}
                if probe and argv[0]:
                    version, problem = _server_version(argv, cache)
                    e_info["version"] = version
                    if problem == "missing":
                        report["problems"].append(
                            f"{where}: the server command {argv[0]} no longer exists (a rebuilt or deleted "
                            f"environment?). Run `{invocation.command_line('agent', 'install', '--for', host, *(['--user'] if scope == 'user' else []))}`.")
                    elif problem:
                        report["problems"].append(f"{where}: can't check the server command {argv[0]}: {problem}.")
                    elif version != __version__:
                        report["problems"].append(f"{where}: the server runs {version}, this is {__version__}.")
                info["entry"] = e_info
            else:
                report["problems"].append(f"{where}: skills are installed but the MCP server entry is missing.")
            if not skills:
                report["problems"].append(f"{where}: the server entry is there but the skills are missing.")
            for st in skills:
                info["skills"].append({"name": st.name, "version": st.version, "edited": st.state == "edited"})
                if st.version != __version__:
                    report["problems"].append(f"{where}: skill {st.name} is {st.version}, this is {__version__}. "
                                              f"Run install again to update it.")
            hosts[host] = info
        report["scopes"][scope] = hosts
    return report
