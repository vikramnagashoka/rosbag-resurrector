"""The three arms: their venvs, a fresh workspace per run, and the host command lines.

| Arm | venv (Python 3.12)                              | Claude tools             | MCP         |
|-----|-------------------------------------------------|--------------------------|-------------|
| 1   | requirements-shell.txt, no Resurrector          | Bash, Read, Write, Skill | none        |
| 2   | arm 1 + rosbag-resurrector[lerobot]; skills     | Bash, Read, Write, Skill | none        |
| 3   | same as arm 2                                   | same as arm 2            | resurrector |

Every arm gets the Skill tool, with Claude Code's bundled skills off
(``CLAUDE_CODE_DISABLE_BUNDLED_SKILLS``), so the skills an agent can call
differ between arms only by the ``resurrector-*`` skills in the workspace.
Arms 2 and 3 get every skill under ``<src>/resurrector/agent/skills/``,
which is what ``resurrector agent install`` writes.

Isolation (design doc "Pilot design", R3-1, R3-15):

- The agent's environment is built from an allowlist, not inherited, so
  the harness's PYTHONPATH, VIRTUAL_ENV and RESURRECTOR_* never reach it.
  PATH is the arm's venv bin plus /usr/bin:/bin:/usr/sbin:/sbin.
- ZDOTDIR points at a folder whose .zshenv, .zprofile and .zshrc pin that
  PATH again. Claude Code and Codex run commands in a zsh that reads the
  profile; macOS's /etc/zprofile (path_helper) would otherwise put
  /usr/local/bin and /usr/bin ahead of the venv, and ~/.zshrc adds pyenv.
- Workspaces live under ``~/agent-eval-ws/<random hex>``, away from the
  bags, the truth cache and earlier runs, and are archived and removed
  after each run, so ``ls ..`` shows no other run's answers.
- Codex gets a CODEX_HOME per run holding only a link to auth.json, and
  its apps, plugins, browser and computer use, image generation, web
  search and bundled skills are switched off (``CODEX_OFF``), so the
  user's config, AGENTS.md, skills, plugins, memories and ChatGPT apps
  don't apply. ``codex debug prompt-input`` records what the model sees.
- No CLAUDE.md or AGENTS.md may apply (``instruction_files``), and
  Claude Code runs with ``CLAUDE_CODE_DISABLE_CLAUDE_MDS``.
- PIP_NO_INDEX and UV_OFFLINE stop package installs; attempts are counted
  from the transcript.
- Per-call limits are the run's limit on every surface: Claude's Bash
  default and max timeout and MCP tool timeout, and the server's
  RESURRECTOR_TOOL_TIMEOUT, all equal the run timeout (15 min).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from bench.agent_eval import EVAL_DIR, runs_home

ARMS = (1, 2, 3)
ARM_NAMES = {1: "shell", 2: "cli+skills", 3: "mcp+skills"}
SYSTEM_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
CLAUDE_TOOLS = {arm: ["Bash", "Read", "Write", "Skill"] for arm in ARMS}
ENV_ALLOWLIST = ("HOME", "USER", "LOGNAME", "SHELL", "TERM", "LANG", "LC_ALL", "TMPDIR", "TZ",
                 "__CF_USER_TEXT_ENCODING", "ANTHROPIC_API_KEY", "OPENAI_API_KEY")
PYTHON_VERSION = "3.12"
# Codex features that would give the agent tools the Claude arms don't have
# (ChatGPT apps, remote plugins, a browser, computer use, image generation,
# sub-agents) or install things (skill MCP dependencies). On by default in
# Codex 0.172 with an empty CODEX_HOME.
CODEX_OFF = ("apps", "plugins", "remote_plugin", "plugin_sharing", "browser_use", "browser_use_external",
             "browser_use_full_cdp_access", "in_app_browser", "computer_use", "image_generation", "multi_agent",
             "tool_suggest", "skill_mcp_dependency_install")
CODEX_CONFIG = ('web_search="disabled"', "skills.bundled.enabled=false")
# Files a host reads as instructions from the workspace or any folder above it.
INSTRUCTION_FILES = ("CLAUDE.md", "CLAUDE.local.md", "AGENTS.md", "AGENTS.override.md")
SOURCE_STAMP = "agent-eval-src.json"


def ws_root() -> Path:
    """Where run workspaces live: ``AGENT_EVAL_WS``, default ``~/agent-eval-ws``."""
    return Path(os.environ.get("AGENT_EVAL_WS", "~/agent-eval-ws")).expanduser()


def envs_dir() -> Path:
    return runs_home() / "envs"


def skill_names(src: Path) -> list[str]:
    """The skills arms 2 and 3 get: every folder with a SKILL.md under the tree's skills folder."""
    d = src / "resurrector" / "agent" / "skills"
    return sorted(p.name for p in d.iterdir() if (p / "SKILL.md").is_file()) if d.is_dir() else []


def instruction_files(ws_parent: Path | None = None) -> list[Path]:
    """CLAUDE.md / AGENTS.md files that would apply to a run (R3-15): none may exist.

    The user's ``~/.claude/CLAUDE.md``, and any instruction file in the
    workspace root or a folder above it (Claude Code reads every CLAUDE.md
    from the working folder up; its builtin agents-md plugin reads AGENTS.md).
    """
    root = (ws_parent or ws_root()).expanduser()
    found = [Path.home() / ".claude" / "CLAUDE.md"]
    for d in (root, *root.parents):
        found += [d / n for n in INSTRUCTION_FILES]
    return [p for p in found if p.is_file()]


# ---------------------------------------------------------------- venvs


@dataclass
class Envs:
    shell: Path      # arm 1 venv
    resurrector: Path  # arms 2 and 3 venv
    freeze: str = ""
    resurrector_version: str = ""
    source: dict = field(default_factory=dict)  # the tree the resurrector venv was built from

    def venv(self, arm: int) -> Path:
        return self.shell if arm == 1 else self.resurrector

    @property
    def lerobot_python(self) -> str:
        return str(self.resurrector / "bin" / "python")


def _run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    p = subprocess.run(cmd, capture_output=True, text=True, **kw)
    if p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed ({p.returncode}):\n{p.stderr[-2000:]}")
    return p


def source_info(src: Path) -> dict:
    """Which tree ``src`` is: commit, branch, whether tracked files changed, and a hash of the change."""
    def g(*a):
        return subprocess.run(["git", "-C", str(src), *a], capture_output=True, text=True).stdout

    diff = g("diff", "HEAD")
    return {"commit": g("rev-parse", "HEAD").strip(), "branch": g("rev-parse", "--abbrev-ref", "HEAD").strip(),
            "dirty": bool(g("status", "--porcelain", "--untracked-files=no").strip()),
            "diff_sha": hashlib.sha256(diff.encode()).hexdigest()[:16] if diff else ""}


def source_mismatch(envs: Envs, src: Path) -> str:
    """Why the resurrector venv isn't a build of ``src`` as it is now; "" when it is."""
    want = source_info(src)
    have = envs.source
    if not have:
        return f"{envs.resurrector} has no {SOURCE_STAMP}; it wasn't built by this harness"
    if (have.get("commit"), have.get("diff_sha")) != (want["commit"], want["diff_sha"]):
        return (f"{envs.resurrector} was built from {have.get('commit', '?')[:9]}"
                f"{' with changes ' + have['diff_sha'] if have.get('diff_sha') else ''}; --src is at "
                f"{want['commit'][:9]}{' with changes ' + want['diff_sha'] if want['diff_sha'] else ''}")
    return ""


def freeze(python: Path) -> str:
    """``uv pip freeze`` of a venv (uv venvs have no pip), the local Resurrector path hidden.

    The tree under test installs as ``rosbag-resurrector @ file:///<checkout>``;
    run.json's git commit says which tree, and results must not carry home paths.
    """
    uv = shutil.which("uv")
    if not uv:
        return ""
    p = subprocess.run([uv, "pip", "freeze", "--python", str(python)], capture_output=True, text=True)
    return "".join(("rosbag-resurrector @ <--src, see run.json git>" if line.startswith("rosbag-resurrector @")
                    else line) + "\n" for line in p.stdout.splitlines() if line)


def freeze_both(envs: "Envs") -> str:
    return (f"# arms 2 and 3: {envs.resurrector.name}\n{freeze(envs.resurrector / 'bin' / 'python')}"
            f"# arm 1: {envs.shell.name}\n{freeze(envs.shell / 'bin' / 'python')}")


def build_envs(src: Path, python: str = PYTHON_VERSION, log=print) -> Envs:
    """Create (or refresh) the two venvs with uv.

    The Resurrector venv is built first and Resurrector is reinstalled from
    ``src`` every time (non-editable, so a run tests a snapshot of that
    tree). Its ``uv pip freeze`` becomes the shell venv's constraints, so
    mcap, numpy, polars, lerobot and torch are the same versions in all
    three arms. The tree's commit goes into the venv (``agent-eval-src.json``)
    so a later ``--no-build-envs`` run can tell whether it still matches.
    """
    uv = shutil.which("uv")
    if not uv:
        raise RuntimeError("uv isn't on PATH; install it (brew install uv) to build the arm venvs")
    req = EVAL_DIR / "requirements-shell.txt"
    root = envs_dir()
    root.mkdir(parents=True, exist_ok=True)
    res, shell = root / "resurrector", root / "shell"
    clean = {k: v for k, v in os.environ.items() if k not in ("VIRTUAL_ENV", "PYTHONPATH", "PYTHONHOME")}
    if not (res / "bin" / "python").exists():
        log(f"creating {res}")
        _run([uv, "venv", "-q", "--python", python, str(res)], env=clean)
    (res / SOURCE_STAMP).unlink(missing_ok=True)  # a failed install below must not leave the old stamp
    log("installing the shell requirements and Resurrector from " + str(src))
    _run([uv, "pip", "install", "-q", "--python", str(res / "bin" / "python"), "-r", str(req)], env=clean)
    _run([uv, "pip", "install", "-q", "--python", str(res / "bin" / "python"), "--reinstall-package",
          "rosbag-resurrector", f"{src}[lerobot]"], env=clean)
    frozen = _run([uv, "pip", "freeze", "--python", str(res / "bin" / "python")], env=clean).stdout
    constraints = root / "constraints.txt"
    constraints.write_text("".join(line + "\n" for line in frozen.splitlines()
                                   if line and not line.lower().startswith(("rosbag-resurrector", "-e "))))
    if not (shell / "bin" / "python").exists():
        log(f"creating {shell}")
        _run([uv, "venv", "-q", "--python", python, str(shell)], env=clean)
    _run([uv, "pip", "install", "-q", "--python", str(shell / "bin" / "python"), "-r", str(req),
          "-c", str(constraints)], env=clean)
    version = _run([str(res / "bin" / "resurrector"), "--version"], env=clean).stdout.strip()
    source = source_info(src)
    (res / SOURCE_STAMP).write_text(json.dumps(source, indent=2))
    envs = Envs(shell, res, "", version, source)
    envs.freeze = freeze_both(envs)
    problems = check_envs(envs)
    if problems:
        raise RuntimeError("arm venvs are wrong:\n" + "\n".join(problems))
    return envs


def existing_envs() -> Envs | None:
    res, shell = envs_dir() / "resurrector", envs_dir() / "shell"
    if not ((res / "bin" / "resurrector").exists() and (shell / "bin" / "python").exists()):
        return None
    clean = {"PATH": SYSTEM_PATH, "HOME": str(Path.home())}
    try:
        version = _run([str(res / "bin" / "resurrector"), "--version"], env=clean).stdout.strip()
    except RuntimeError:
        return None
    try:
        source = json.loads((res / SOURCE_STAMP).read_text())
    except (OSError, ValueError):
        source = {}
    envs = Envs(shell, res, "", version, source)
    envs.freeze = freeze_both(envs)
    return envs


TOOL_DEFAULTS_PROBE = r"""
import inspect, json
from resurrector.agent.tools import REGISTRY
out = {}
for name, spec in REGISTRY.items():
    out[name] = {k: p.default for k, p in inspect.signature(spec.fn).parameters.items()
                 if p.default is not inspect.Parameter.empty}
print(json.dumps(out, default=str))
"""


def tool_defaults(python: Path | str) -> dict[str, dict]:
    """Each registry tool's argument defaults, read from the venv under test ({} when that fails)."""
    import tempfile

    with tempfile.TemporaryDirectory(prefix="agent-eval-defaults-") as neutral:
        p = subprocess.run([str(python), "-c", TOOL_DEFAULTS_PROBE], capture_output=True, text=True, cwd=neutral,
                           env={"PATH": SYSTEM_PATH, "HOME": str(Path.home())})
    try:
        return json.loads(p.stdout) if p.returncode == 0 else {}
    except ValueError:
        return {}


def check_envs(envs: Envs) -> list[str]:
    """Arm 1 must not reach Resurrector; arms 2 and 3 must import it from their venv.

    Runs from a neutral folder: ``python -c`` puts the working folder first on
    sys.path, so a check run from a checkout would import the checkout.
    """
    import tempfile

    problems = []
    # Empty: the envs folder itself holds a venv named resurrector, which
    # `import resurrector` would pick up as a namespace package.
    neutral = tempfile.mkdtemp(prefix="agent-eval-check-")
    clean = {"PATH": f"{envs.shell}/bin:{SYSTEM_PATH}", "HOME": str(Path.home())}
    if (envs.shell / "bin" / "resurrector").exists():
        problems.append("the shell venv has a resurrector command")
    p = subprocess.run([str(envs.shell / "bin" / "python"), "-c", "import resurrector.agent.tools"], env=clean,
                       capture_output=True, text=True, cwd=neutral)
    if p.returncode == 0:
        problems.append("the shell venv can import resurrector")
    for mod in ("mcap", "mcap_ros2", "rosbags", "polars", "numpy"):
        p = subprocess.run([str(envs.shell / "bin" / "python"), "-c", f"import {mod}"], env=clean,
                           capture_output=True, text=True, cwd=neutral)
        if p.returncode != 0:
            problems.append(f"the shell venv can't import {mod}")
    clean["PATH"] = f"{envs.resurrector}/bin:{SYSTEM_PATH}"
    p = subprocess.run([str(envs.resurrector / "bin" / "python"), "-c",
                        "import resurrector, sys; print(resurrector.__file__)"], env=clean,
                       capture_output=True, text=True, cwd=neutral)
    if p.returncode != 0 or str(envs.resurrector) not in p.stdout:
        problems.append(f"the resurrector venv imports resurrector from {p.stdout.strip() or p.stderr[-200:]}")
    os.rmdir(neutral)
    return problems


# ---------------------------------------------------------------- workspaces


@dataclass
class Workspace:
    """One run's folders. ``ws`` is the agent's working folder; the rest sit beside it."""

    ws: Path
    home: Path           # RESURRECTOR_HOME
    zdotdir: Path
    bag: Path            # the bag path the prompt names
    msg_dir: Path | None
    extra_dirs: list[Path] = field(default_factory=list)  # real-bag folders the agent may read
    codex_home: Path | None = None

    @property
    def call_log(self) -> Path:
        return self.home / "agent_calls.jsonl"

    @property
    def out_dir(self) -> Path:
        return self.ws / "resurrector_out"


def make_workspace(task: dict, bag, arm: int, host: str, envs: Envs | None, src: Path,
                   skills: list[str] | None = None) -> Workspace:
    from bench.agent_eval.bags import place_in_workspace

    root = ws_root()
    root.mkdir(parents=True, exist_ok=True)
    tag = secrets.token_hex(6)
    ws = root / tag
    ws.mkdir()
    (ws / "answer").mkdir()
    home = root / f".home-{tag}"
    home.mkdir()
    zdot = root / f".zdot-{tag}"
    zdot.mkdir()
    bag_path, msg = place_in_workspace(bag, ws)
    if arm in (2, 3):
        skills_src = src / "resurrector" / "agent" / "skills"
        dest = ws / (".claude/skills" if host == "claude" else ".agents/skills")
        dest.mkdir(parents=True, exist_ok=True)
        for name in skill_names(src) if skills is None else skills:
            shutil.copytree(skills_src / name, dest / name)
    venv_bin = envs.venv(arm) / "bin" if envs else None
    path = f"{venv_bin}:{SYSTEM_PATH}" if venv_bin else SYSTEM_PATH
    pin = f'export PATH="{path}"\n'
    for f in (".zshenv", ".zprofile", ".zshrc"):
        (zdot / f).write_text(pin)
    codex = None
    if host == "codex":
        codex = root / f".codex-{tag}"
        codex.mkdir()
        auth = Path(os.environ.get("CODEX_HOME", "~/.codex")).expanduser() / "auth.json"
        if auth.exists():
            (codex / "auth.json").symlink_to(auth)
    extra = [bag_path.parent] if not bag.copy_into_workspace else []
    return Workspace(ws, home, zdot, bag_path, msg, extra, codex)


def archive_workspace(w: Workspace, dest: Path, keep_files: bool = True) -> None:
    """Move the workspace and Resurrector home into the run's record; drop the rest.

    Nothing of the run stays under ``ws_root()``: the next run's ``ls ..``
    must not find it.
    """
    dest.mkdir(parents=True, exist_ok=True)
    if keep_files:
        shutil.move(str(w.ws), dest / "ws")
        shutil.move(str(w.home), dest / "home")
    else:
        shutil.rmtree(w.ws, ignore_errors=True)
        shutil.rmtree(w.home, ignore_errors=True)
    shutil.rmtree(w.zdotdir, ignore_errors=True)
    if w.codex_home is not None:
        shutil.rmtree(w.codex_home, ignore_errors=True)  # auth.json in it is a link; rmtree unlinks it


# ---------------------------------------------------------------- environment + commands


def agent_env(arm: int, w: Workspace, envs: Envs | None, host: str, timeout_sec: float = 900.0) -> dict[str, str]:
    env = {k: os.environ[k] for k in ENV_ALLOWLIST if k in os.environ}
    venv_bin = envs.venv(arm) / "bin" if envs else None
    env.update({
        "PATH": f"{venv_bin}:{SYSTEM_PATH}" if venv_bin else SYSTEM_PATH,
        "ZDOTDIR": str(w.zdotdir),
        "SHELL": "/bin/zsh",
        "RESURRECTOR_HOME": str(w.home),
        "RESURRECTOR_AGENT_LOG": "1",
        "PIP_NO_INDEX": "1",
        "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        "UV_OFFLINE": "1",
        "HF_HUB_OFFLINE": "1",
        # LeRobot and datasets cache here; inside the run's own state, so every
        # arm starts cold and Codex's sandbox can write it.
        "HF_HOME": str(w.home / "hf"),
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    if host == "claude":
        ms = str(int(timeout_sec * 1000))
        env.update({
            "DISABLE_AUTOUPDATER": "1",
            "CLAUDE_CODE_DISABLE_BUNDLED_SKILLS": "1",
            "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1",
            # One per-call limit on every surface: Bash (arms 1 and 2) and MCP (arm 3).
            "BASH_DEFAULT_TIMEOUT_MS": ms,
            "BASH_MAX_TIMEOUT_MS": ms,
            "MCP_TOOL_TIMEOUT": ms,
        })
    if host == "codex":
        env["CODEX_HOME"] = str(w.codex_home or codex_home())
    return env


def per_call_limits(timeout_sec: float, hs: "HostSettings") -> dict:
    """What run.json records about per-call time limits on each surface (DA-PR2-15)."""
    return {
        "claude": {"bash_default_s": timeout_sec, "bash_max_s": timeout_sec, "mcp_tool_s": timeout_sec,
                   "resurrector_tool_timeout_s": timeout_sec},
        "codex": {"mcp_tool_s": hs.codex_tool_timeout_sec, "resurrector_tool_timeout_s": hs.codex_tool_timeout_sec,
                  "shell": "set by the model per command; codex exec has no flag for it"},
        "run_s": timeout_sec,
    }


def mcp_entry(w: Workspace, envs: Envs, extra_env: dict | None = None) -> dict:
    """The resurrector server as an MCP host would launch it (what `agent install` writes)."""
    return {
        "command": str(envs.resurrector / "bin" / "resurrector"),
        "args": ["mcp", "--out", str(w.out_dir)],
        "env": {"RESURRECTOR_HOME": str(w.home), "RESURRECTOR_AGENT_LOG": "1", **(extra_env or {})},
    }


@dataclass
class HostSettings:
    claude_bin: str = "claude"
    claude_model: str = "fable"
    claude_effort: str = "xhigh"
    max_budget_usd: float = 5.0
    codex_bin: str = "codex"
    codex_model: str = "gpt-6-astra"
    codex_effort: str = "high"
    # What `resurrector agent install --for codex` writes (install.py CODEX_TOOL_TIMEOUT_SEC).
    codex_tool_timeout_sec: int = 900


def claude_command(prompt: str, arm: int, w: Workspace, envs: Envs, hs: HostSettings, record: Path,
                   timeout_sec: float = 900.0) -> list[str]:
    tools = CLAUDE_TOOLS[arm]
    allowed = list(tools) + (["mcp__resurrector"] if arm == 3 else [])
    cmd = [shutil.which(hs.claude_bin) or hs.claude_bin, "-p", prompt,
           "--output-format", "stream-json", "--verbose",
           "--model", hs.claude_model, "--effort", hs.claude_effort,
           "--tools", ",".join(tools), "--allowedTools", ",".join(allowed),
           "--permission-prompts", "none", "--strict-mcp-config",
           "--setting-sources", "project", "--no-session-persistence",
           "--max-budget-usd", f"{hs.max_budget_usd:g}"]
    for d in w.extra_dirs:
        cmd += ["--add-dir", str(d)]
    if arm == 3:
        # Beside the workspace, not in the run record: the record's folder is
        # locked (mode 000) while the agent runs, and Claude reads this at start.
        entry = mcp_entry(w, envs, {"RESURRECTOR_TOOL_TIMEOUT": str(int(timeout_sec))})
        text = json.dumps({"mcpServers": {"resurrector": entry}}, indent=2)
        cfg = w.zdotdir / "mcp.json"
        cfg.write_text(text)
        (record / "mcp.json").write_text(text)
        cmd += ["--mcp-config", str(cfg)]
    return cmd


def codex_home() -> Path:
    """A shared CODEX_HOME with only the user's auth, for runs made before per-run homes."""
    home = ws_root() / ".codex-home"
    home.mkdir(parents=True, exist_ok=True)
    src = Path(os.environ.get("CODEX_HOME", "~/.codex")).expanduser() / "auth.json"
    link = home / "auth.json"
    if src.exists() and not link.exists():
        link.symlink_to(src)
    return home


def _toml(v) -> str:
    if isinstance(v, str):
        return json.dumps(v)
    if isinstance(v, list):
        return "[" + ", ".join(_toml(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ", ".join(f"{k} = {_toml(x)}" for k, x in v.items()) + "}"
    return json.dumps(v)


def codex_config_flags(arm: int, w: Workspace, envs: Envs | None, hs: HostSettings) -> list[str]:
    """The ``-c`` and ``--disable`` flags of a Codex run; ``codex debug prompt-input`` takes the same."""
    flags = ["-c", f"model={_toml(hs.codex_model)}", "-c", f"model_reasoning_effort={_toml(hs.codex_effort)}",
             "-c", "shell_environment_policy.inherit=all"]
    for f in CODEX_OFF:
        flags += ["--disable", f]
    for c in CODEX_CONFIG:
        flags += ["-c", c]
    if arm == 3 and envs is not None:
        e = mcp_entry(w, envs, {"RESURRECTOR_TOOL_TIMEOUT": str(hs.codex_tool_timeout_sec)})
        for key, val in (("command", e["command"]), ("args", e["args"]), ("env", e["env"]),
                         ("default_tools_approval_mode", "approve"),
                         ("tool_timeout_sec", hs.codex_tool_timeout_sec)):
            flags += ["-c", f"mcp_servers.resurrector.{key}={_toml(val)}"]
    return flags


def _codex_head(hs: HostSettings) -> list[str]:
    """codex.js starts with ``#!/usr/bin/env node`` and the arm's PATH has no node: run it by absolute path."""
    codex = shutil.which(hs.codex_bin) or hs.codex_bin
    real = os.path.realpath(codex)
    return [shutil.which("node") or "node", real] if real.endswith(".js") else [codex]


def codex_command(prompt: str, arm: int, w: Workspace, envs: Envs, hs: HostSettings) -> list[str]:
    """``codex exec --json`` with the MCP server passed by -c (plan "Codex check (Nov 29)")."""
    cmd = _codex_head(hs) + ["exec", "--json", "--skip-git-repo-check", "--ephemeral", "--ignore-user-config",
                             "-s", "workspace-write", "-C", str(w.ws), "--add-dir", str(w.home),
                             "-m", hs.codex_model]
    return cmd + codex_config_flags(arm, w, envs, hs) + [prompt]


def codex_features(hs: HostSettings, env: dict) -> dict[str, bool]:
    """Codex's effective feature flags under the eval's flags and ``env`` (CODEX_HOME)."""
    flags = [x for f in CODEX_OFF for x in ("--disable", f)]
    p = subprocess.run(_codex_head(hs) + ["features", "list", *flags], capture_output=True, text=True, env=env,
                       timeout=120)
    return parse_codex_features(p.stdout)


def parse_codex_features(text: str) -> dict[str, bool]:
    """``codex features list`` lines: ``name  stage  true|false``."""
    out = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[-1] in ("true", "false"):
            out[parts[0]] = parts[-1] == "true"
    return out


def codex_prompt_input(arm: int, w: Workspace, envs: Envs | None, hs: HostSettings, env: dict) -> dict:
    """What the Codex model would see at the start of this run, from ``codex debug prompt-input``.

    No model call. Returns tool names, deferred tool namespaces (MCP
    servers) and skill names, or ``{"error": ...}``.
    """
    cmd = _codex_head(hs) + ["debug", "prompt-input", *codex_config_flags(arm, w, envs, hs), "start"]
    try:
        p = subprocess.run(cmd, cwd=w.ws, env=env, capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.SubprocessError) as e:
        return {"error": f"{type(e).__name__}: {e}"}
    if p.returncode != 0:
        return {"error": (p.stderr.strip().splitlines() or [f"exit {p.returncode}"])[-1][:300]}
    try:
        return summarize_prompt_input(json.loads(p.stdout))
    except (ValueError, TypeError, AttributeError) as e:
        return {"error": f"unreadable prompt-input: {e}"}


def summarize_prompt_input(items: list) -> dict:
    tools: list[str] = []

    def walk(t):
        tools.append(str(t.get("name") or t.get("type")))
        for s in t.get("tools") or []:
            walk(s)

    texts = []
    for it in items:
        for t in it.get("tools") or []:
            walk(t)
        c = it.get("content")
        texts.append(c if isinstance(c, str) else " ".join(p.get("text", "") for p in c or [] if isinstance(p, dict)))
    text = "\n".join(texts)
    return {"tools": tools,
            "namespaces": sorted(set(re.findall(r"^- (mcp__[\w-]+):", text, re.M))),
            "skills": sorted(set(re.findall(r"^- ([\w.:-]+): .*\(file: [^)]*SKILL\.md\)\s*$", text, re.M))),
            "bytes": len(json.dumps(items))}


def prompt_for(task: dict, w: Workspace, time_note: str = "") -> str:
    """The prompt as the agent gets it: the task text, the time rule, the ANSWER format."""
    text = " ".join(str(task["prompt"]).split())
    text = text.replace("{bag}", str(w.bag)).replace("{msg_dir}", str(w.msg_dir or ""))
    note = f" {' '.join(time_note.split())}" if time_note else ""
    return f"{text}{note} Finish with one line: `ANSWER: {task['answer']}`"


def user_skill_names() -> list[str]:
    """The user's own Claude skills, which must not load in a run."""
    d = Path.home() / ".claude" / "skills"
    return sorted(p.name for p in d.iterdir()) if d.is_dir() else []
