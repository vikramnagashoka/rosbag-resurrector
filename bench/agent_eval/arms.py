"""The three arms: their venvs, a fresh workspace per run, and the host command lines.

| Arm | venv (Python 3.12)                              | Claude tools             | MCP         |
|-----|-------------------------------------------------|--------------------------|-------------|
| 1   | requirements-shell.txt, no Resurrector          | Bash, Read, Write        | none        |
| 2   | arm 1 + rosbag-resurrector[lerobot]; 3 skills   | Bash, Read, Write, Skill | none        |
| 3   | same as arm 2                                   | same as arm 2            | resurrector |

Isolation (design doc "Pilot design", R3-1, R3-15):

- The agent's environment is built from an allowlist, not inherited, so
  the harness's PYTHONPATH, VIRTUAL_ENV and RESURRECTOR_* never reach it.
  PATH is the arm's venv bin plus /usr/bin:/bin:/usr/sbin:/sbin.
- ZDOTDIR points at a folder whose .zprofile and .zshrc pin that PATH
  again. Claude Code and Codex run commands in a zsh that reads the
  profile; macOS's /etc/zprofile (path_helper) would otherwise put
  /usr/local/bin and /usr/bin ahead of the venv, and ~/.zshrc adds pyenv.
- Workspaces live under ``~/agent-eval-ws/<random hex>``, away from the
  bags, the truth cache and earlier runs, and are archived and removed
  after each run, so ``ls ..`` shows no other run's answers.
- Codex gets its own CODEX_HOME holding only a link to auth.json, so the
  user's config, AGENTS.md, skills, plugins and memories don't apply.
- PIP_NO_INDEX and UV_OFFLINE stop package installs; attempts are counted
  from the transcript.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from bench.agent_eval import EVAL_DIR, runs_home

ARMS = (1, 2, 3)
ARM_NAMES = {1: "shell", 2: "cli+skills", 3: "mcp+skills"}
SYSTEM_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
SKILLS = ("resurrector-triage", "resurrector-dataset", "resurrector-custom-messages")
CLAUDE_TOOLS = {1: ["Bash", "Read", "Write"], 2: ["Bash", "Read", "Write", "Skill"],
                3: ["Bash", "Read", "Write", "Skill"]}
ENV_ALLOWLIST = ("HOME", "USER", "LOGNAME", "SHELL", "TERM", "LANG", "LC_ALL", "TMPDIR", "TZ",
                 "__CF_USER_TEXT_ENCODING", "ANTHROPIC_API_KEY", "OPENAI_API_KEY")
PYTHON_VERSION = "3.12"


def ws_root() -> Path:
    """Where run workspaces live: ``AGENT_EVAL_WS``, default ``~/agent-eval-ws``."""
    return Path(os.environ.get("AGENT_EVAL_WS", "~/agent-eval-ws")).expanduser()


def envs_dir() -> Path:
    return runs_home() / "envs"


# ---------------------------------------------------------------- venvs


@dataclass
class Envs:
    shell: Path      # arm 1 venv
    resurrector: Path  # arms 2 and 3 venv
    freeze: str = ""
    resurrector_version: str = ""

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
    three arms.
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
    envs = Envs(shell, res, "", version)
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
    envs = Envs(shell, res, "", version)
    envs.freeze = freeze_both(envs)
    return envs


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

    @property
    def call_log(self) -> Path:
        return self.home / "agent_calls.jsonl"

    @property
    def out_dir(self) -> Path:
        return self.ws / "resurrector_out"


def make_workspace(task: dict, bag, arm: int, host: str, envs: Envs | None, src: Path) -> Workspace:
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
        for name in SKILLS:
            shutil.copytree(skills_src / name, dest / name)
    venv_bin = envs.venv(arm) / "bin" if envs else None
    path = f"{venv_bin}:{SYSTEM_PATH}" if venv_bin else SYSTEM_PATH
    pin = f'export PATH="{path}"\n'
    for f in (".zshenv", ".zprofile", ".zshrc"):
        (zdot / f).write_text(pin)
    extra = [bag_path.parent] if not bag.copy_into_workspace else []
    return Workspace(ws, home, zdot, bag_path, msg, extra)


def archive_workspace(w: Workspace, dest: Path, keep_files: bool = True) -> None:
    """Move the workspace and Resurrector home into the run's record; drop the rest."""
    dest.mkdir(parents=True, exist_ok=True)
    if keep_files:
        shutil.move(str(w.ws), dest / "ws")
        shutil.move(str(w.home), dest / "home")
    else:
        shutil.rmtree(w.ws, ignore_errors=True)
        shutil.rmtree(w.home, ignore_errors=True)
    shutil.rmtree(w.zdotdir, ignore_errors=True)


# ---------------------------------------------------------------- environment + commands


def agent_env(arm: int, w: Workspace, envs: Envs | None, host: str) -> dict[str, str]:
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
        env["DISABLE_AUTOUPDATER"] = "1"
    if host == "codex":
        env["CODEX_HOME"] = str(codex_home())
    return env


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
    codex_tool_timeout_sec: int = 300


def claude_command(prompt: str, arm: int, w: Workspace, envs: Envs, hs: HostSettings, record: Path) -> list[str]:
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
        text = json.dumps({"mcpServers": {"resurrector": mcp_entry(w, envs)}}, indent=2)
        cfg = w.zdotdir / "mcp.json"
        cfg.write_text(text)
        (record / "mcp.json").write_text(text)
        cmd += ["--mcp-config", str(cfg)]
    return cmd


def codex_home() -> Path:
    """A CODEX_HOME with only the user's auth: no config, AGENTS.md, skills or memories apply."""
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


def codex_command(prompt: str, arm: int, w: Workspace, envs: Envs, hs: HostSettings) -> list[str]:
    """``codex exec --json`` with the MCP server passed by -c (plan "Codex check (Nov 29)").

    codex.js starts with ``#!/usr/bin/env node``, and the arm's PATH has no
    node, so it runs under node by absolute path.
    """
    codex = shutil.which(hs.codex_bin) or hs.codex_bin
    real = os.path.realpath(codex)
    head = [shutil.which("node") or "node", real] if real.endswith(".js") else [codex]
    cmd = head + ["exec", "--json", "--skip-git-repo-check", "--ephemeral", "--ignore-user-config",
                  "-s", "workspace-write", "-C", str(w.ws), "--add-dir", str(w.home),
                  "-m", hs.codex_model, "-c", f"model_reasoning_effort={_toml(hs.codex_effort)}",
                  "-c", "shell_environment_policy.inherit=all"]
    if arm == 3:
        e = mcp_entry(w, envs, {"RESURRECTOR_TOOL_TIMEOUT": str(hs.codex_tool_timeout_sec)})
        for key, val in (("command", e["command"]), ("args", e["args"]), ("env", e["env"]),
                         ("default_tools_approval_mode", "approve"),
                         ("tool_timeout_sec", hs.codex_tool_timeout_sec)):
            cmd += ["-c", f"mcp_servers.resurrector.{key}={_toml(val)}"]
    return cmd + [prompt]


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
