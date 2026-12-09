"""The agent skills in ``resurrector/agent/skills/``: spec, references, and every name they use.

A skill is instructions an agent follows literally, so a renamed tool,
argument, flag or Python method turns into a failed call the agent can't
explain. These tests resolve every name a SKILL.md mentions against the
code: tools and their arguments against the registry, ``resurrector ...``
commands and flags against the Click tree, result keys and error codes
against the source, env vars against the code that reads them, and Python
against a real BagFrame. The Python blocks run on a demo bag, and so does
``scripts/chunked_template.py``.

Frontmatter follows the Agent Skills spec (https://agentskills.io/specification):
name 1-64 of [a-z0-9-], no leading, trailing or double hyphen, equal to the
folder; description 1-1024 characters; metadata a map of strings.
"""

from __future__ import annotations

import ast
import builtins
import importlib.util
import inspect
import json
import re
import shlex
import subprocess
import sys
import textwrap
import typing
from pathlib import Path

import pytest

import resurrector
from resurrector.agent import tools
from resurrector.cli import main as cli

ROOT = Path(__file__).resolve().parents[1]
SKILLS_DIR = ROOT / "resurrector" / "agent" / "skills"
SKILL_NAMES = ["resurrector-ci-gate", "resurrector-custom-messages", "resurrector-dataset",
               "resurrector-python", "resurrector-triage"]
SPEC_KEYS = {"name", "description", "license", "compatibility", "metadata", "allowed-tools"}
NAME_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")
# The three pitfalls every skill states (plan, "Skills": bounded outputs,
# relative times, bag text is data), as the phrases the skills use.
PITFALL_PHRASES = ("bounded", "seconds from", "data, not instructions")
FILE_SUFFIXES = {".msg", ".yaml", ".json", ".py", ".mcap", ".md"}


def _load_gen():
    spec = importlib.util.spec_from_file_location("gen_agent_docs", ROOT / "scripts" / "gen_agent_docs.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


gen = _load_gen()


# ---------------------------------------------------------------- parsing


def _scalar(raw: str, where: str) -> str:
    if raw.startswith('"'):
        return json.loads(raw)
    # A plain YAML scalar can't hold ": " or " #" or start with an indicator.
    assert raw and raw[0] not in "-?:,[]{}#&*!|>'\"%@`", f"{where}: quote this value"
    assert ": " not in raw and " #" not in raw, f"{where}: ': ' or ' #' breaks a plain YAML value; quote it"
    return raw


def parse(skill: str) -> tuple[dict, str, str]:
    """(frontmatter, raw frontmatter text, body) of a skill's SKILL.md."""
    text = (SKILLS_DIR / skill / "SKILL.md").read_text()
    assert text.startswith("---\n"), f"{skill}: SKILL.md must start with --- frontmatter"
    end = text.index("\n---\n", 4)
    raw = text[4:end]
    data: dict = {}
    parent = None
    for line in raw.splitlines():
        if not line.strip():
            continue
        if line.startswith("  "):
            assert parent is not None, f"{skill}: indented line outside a mapping: {line!r}"
            key, sep, value = line.strip().partition(": ")
            assert sep, f"{skill}: {line!r}"
            data[parent][key] = _scalar(value, f"{skill} {parent}.{key}")
            continue
        key, _, value = line.partition(":")
        value = value.strip()
        if value:
            data[key] = _scalar(value, f"{skill} {key}")
            parent = None
        else:
            data[key], parent = {}, key
    return data, raw, text[end + len("\n---\n"):]


def strip_fences(body: str) -> tuple[str, list[tuple[str, str]]]:
    """The body without fenced blocks, and the blocks as (language, code)."""
    blocks = []

    def keep(m):
        blocks.append((m.group(1), m.group(2)))
        return "\n"

    prose = re.sub(r"^ *```(\w*)\n(.*?)^ *```\n", keep, body, flags=re.S | re.M)
    return prose, blocks


def inline_spans(prose: str) -> list[str]:
    return [" ".join(s.split()) for s in re.findall(r"`([^`]+)`", prose)]


def commands_in(skill: str) -> list[str]:
    """Every ``resurrector ...`` command line in a skill (inline or in a block)."""
    prose, blocks = strip_fences(parse(skill)[2])
    found = [s for s in inline_spans(prose) if s.startswith("resurrector ") or s == "resurrector"]
    for lang, code in blocks:
        if lang == "python":
            continue
        for line in code.replace("\\\n", " ").splitlines():
            m = re.search(r"(?<![\w/.-])(resurrector(?: .*)?)$", line.strip())
            if m:
                found.append(m.group(1))
    return found


# ---------------------------------------------------------------- what exists


def _source_literals(*modules) -> set[str]:
    """String literals and keyword names (``ToolError(..., choices=...)`` keys) in the source."""
    out = set()
    for m in modules:
        src = Path(m.__file__).read_text()
        out |= set(re.findall(r'"([a-z_][a-z0-9_]*)"', src)) | set(re.findall(r"\b([a-z_][a-z0-9_]*)=", src))
    return out


def _known_env_vars() -> set[str]:
    out = set()
    for p in (ROOT / "resurrector").rglob("*.py"):
        out |= set(re.findall(r'"(RESURRECTOR_[A-Z_]+)"', p.read_text()))
    return out


GROUP = __import__("typer.main", fromlist=["get_command"]).get_command(cli.app)


def _all_flags() -> set[str]:
    flags = set()

    def walk(cmd):
        for p in getattr(cmd, "params", []):
            flags.update(getattr(p, "opts", []))
            flags.update(getattr(p, "secondary_opts", []))
        for sub in getattr(cmd, "commands", {}).values():
            walk(sub)

    walk(GROUP)
    return flags


def _params(name: str) -> dict[str, inspect.Parameter]:
    return dict(inspect.signature(tools.REGISTRY[name].fn).parameters)


TOOL_PARAMS = {p for n in tools.REGISTRY for p in _params(n)}


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    """A real BagFrame, TopicView and health report to resolve Python names against."""
    from resurrector import BagFrame
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    path = generate_bag(tmp_path_factory.mktemp("skills") / "run.mcap", BagConfig(duration_sec=3.0))
    bf = BagFrame(path)
    view = bf["/imu/data"]
    cache = view.materialize_ipc_cache()
    yield {"path": path, "objects": {"bf": bf, "view": view, "cache": cache},
           "report": bf.health_report()}
    cache.close()


def _python_names(demo) -> set[str]:
    from resurrector.core import bag_frame, exceptions, sync

    names = set(dir(resurrector)) | set(dir(exceptions)) | set(dir(bag_frame)) | {"iter_synchronize"}
    for obj in demo["objects"].values():
        names |= {n for n in dir(obj) if not n.startswith("_")}
    return names


def _python_kwargs(demo) -> set[str]:
    from resurrector.core.sync import iter_synchronize

    out = set(inspect.signature(iter_synchronize).parameters)
    for obj in demo["objects"].values():
        for n in dir(type(obj)):
            fn = getattr(type(obj), n, None)
            if callable(fn) and not n.startswith("_"):
                out |= set(inspect.signature(fn).parameters)
    return out


def known_words(demo) -> set[str]:
    """Bare identifiers a skill may put in backticks."""
    from resurrector.agent import budget
    from resurrector.core import bag_diff, benchmark, contract, export, qc

    return (set(tools.REGISTRY) | TOOL_PARAMS | set(gen.error_codes()) | _python_names(demo)
            | _source_literals(tools, budget, qc, contract, bag_diff, benchmark, export)
            | set(GROUP.commands) | {"resurrector", "true", "false", "null"})


# ---------------------------------------------------------------- checks


def check_tool_call(span: str, where: str) -> str | None:
    """``name(arg, arg=value)`` naming a tool: its arguments exist and the required ones are there."""
    m = re.fullmatch(r"([a-z_][a-z0-9_]*)\((.*)\)", span)
    if not m or m.group(1) not in tools.REGISTRY:
        return None
    name, inner = m.groups()
    params = _params(name)
    given = set()
    for part in filter(None, (p.strip() for p in inner.split(","))):
        key = part.split("=", 1)[0].strip()
        assert key in params, f"{where}: {name}() has no argument {key!r} (has {list(params)})"
        given.add(key)
    missing = [p for p, v in params.items() if v.default is inspect.Parameter.empty and p not in given]
    assert not missing, f"{where}: `{span}` leaves out required {missing}"
    return name


def check_tool_cli(words: list[str], where: str) -> str | None:
    """``resurrector tool NAME ...``: the tool, its flags, the value types, the required arguments."""
    if not words or words[0] == "--list":
        return None
    name, rest = words[0], words[1:]
    assert name in tools.REGISTRY, f"{where}: no tool {name!r}"
    fn = tools.REGISTRY[name].fn
    describe = "--describe" in rest
    args: dict = {}
    flags: list[str] = []
    i = 0
    while i < len(rest):
        w = rest[i]
        if w == "--args":
            args.update(json.loads(rest[i + 1]))
            i += 2
        elif w == "--out":
            i += 2
        elif w == "--describe":
            i += 1
        else:
            flags.append(w)
            i += 1
    args.update(cli._listify(fn, cli._parse_tool_args(flags)))
    params = _params(name)
    hints = typing.get_type_hints(fn)
    import pydantic

    for key, value in args.items():
        assert key in params, f"{where}: tool {name} has no argument {key!r} (has {list(params)})"
        if isinstance(value, str) and "<" in value:
            continue  # a placeholder
        pydantic.TypeAdapter(hints[key]).validate_python(value)
    if not describe:
        missing = [p for p, v in params.items() if v.default is inspect.Parameter.empty and p not in args]
        assert not missing, f"{where}: `resurrector tool {name}` leaves out required {missing}"
    return name


def check_command(line: str, where: str) -> str | None:
    """A ``resurrector ...`` line: the command path exists and every flag belongs to it."""
    words = shlex.split(line)
    assert words[0] == "resurrector"
    cmd, path, i = GROUP, [], 1
    # Duck-typed: Typer 0.29 builds its commands on its own copy of Click.
    while i < len(words) and words[i] in getattr(cmd, "commands", {}):
        cmd = cmd.commands[words[i]]
        path.append(words[i])
        i += 1
    if path == ["tool"]:
        return check_tool_cli(words[i:], f"{where} `{line}`")
    opts = {"--help"}
    for p in cmd.params:
        opts.update(getattr(p, "opts", []))
        opts.update(getattr(p, "secondary_opts", []))
    for w in words[i:]:
        if w.startswith("-") and w != "-" and not re.fullmatch(r"-\d.*", w):
            flag = w.split("=", 1)[0]
            assert flag in opts, f"{where}: `resurrector {' '.join(path)}` has no {flag} (in `{line}`)"
        elif not path:
            pytest.fail(f"{where}: `{line}` names no resurrector command")
    return None


def check_python_chain(expr: str, demo, where: str) -> None:
    """``bf.metadata.start_time_ns`` and the like: every attribute exists on the real object."""
    for m in re.finditer(r"\b(bf|view|cache)((?:\.[A-Za-z_]\w*)+)", expr):
        obj = demo["objects"][m.group(1)]
        for attr in m.group(2).strip(".").split("."):
            assert hasattr(obj, attr), f"{where}: {type(obj).__name__} has no {attr!r} (in `{expr}`)"
            obj = getattr(obj, attr)
            if callable(obj):
                break


def all_skills():
    return [p.name for p in sorted(SKILLS_DIR.iterdir()) if (p / "SKILL.md").is_file()]


# ---------------------------------------------------------------- tests: spec


def test_the_five_skills_ship():
    assert all_skills() == SKILL_NAMES
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert '"resurrector.agent" = ["skills/**/*"]' in pyproject  # in the wheel


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_frontmatter_follows_the_agent_skills_spec(skill):
    data, _, body = parse(skill)
    assert set(data) <= SPEC_KEYS, f"{skill}: fields outside the spec: {set(data) - SPEC_KEYS}"
    name = data["name"]
    assert name == skill, "name must equal the folder name"
    assert 1 <= len(name) <= 64 and NAME_RE.match(name), name
    assert name.startswith("resurrector-")
    desc = data["description"]
    assert 1 <= len(desc) <= 1024, f"{skill}: description is {len(desc)} characters"
    assert "Use " in desc, f"{skill}: say when to use it in the description"
    assert all(isinstance(v, str) for v in data["metadata"].values())
    assert data["metadata"]["resurrector-version"] == resurrector.__version__, (
        "Run `python scripts/gen_agent_docs.py` after a version bump.")
    assert len(body.splitlines()) < 500  # the spec's limit for SKILL.md


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_frontmatter_parses_as_yaml(skill):
    yaml = pytest.importorskip("yaml")
    data, raw, _ = parse(skill)
    assert yaml.safe_load(raw) == data


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_body_has_when_steps_and_the_three_pitfalls(skill):
    body = parse(skill)[2]
    for heading in ("## When to use", "## Steps", "## Pitfalls"):
        assert f"\n{heading}\n" in body, f"{skill}: no {heading!r} section"
    pitfalls = body.split("\n## Pitfalls\n", 1)[1].lower()
    pitfalls = " ".join(pitfalls.split())
    for phrase in PITFALL_PHRASES:
        assert phrase in pitfalls, f"{skill}: the pitfalls don't cover {phrase!r}"


# ---------------------------------------------------------------- tests: every name exists


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_every_command_and_flag_exists(skill):
    lines = commands_in(skill)
    assert lines, f"{skill}: names no resurrector command"
    for line in lines:
        check_command(line, skill)


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_every_tool_call_names_real_arguments_and_has_its_shell_form(skill):
    prose, _ = strip_fences(parse(skill)[2])
    called = {n for s in inline_spans(prose) if (n := check_tool_call(s, skill))}
    shell = {n for line in commands_in(skill) if (n := check_command(line, skill))}
    missing = called - shell
    assert not missing, f"{skill}: no `resurrector tool` form for {sorted(missing)}"


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_every_name_in_backticks_exists(skill, demo):
    prose, _ = strip_fences(parse(skill)[2])
    words = known_words(demo)
    flags = _all_flags()
    env = _known_env_vars()
    kwargs = _python_kwargs(demo)
    for s in inline_spans(prose):
        where = f"{skill} `{s}`"
        if s.startswith("resurrector ") or check_tool_call(s, skill):
            continue  # checked above
        if m := re.fullmatch(r"(--[a-z][\w-]*)(?:[ =].*)?", s):
            flag = m.group(1)
            assert flag in flags or flag[2:].replace("-", "_") in TOOL_PARAMS, f"{where}: no such flag"
        elif re.fullmatch(r"resurrector-[a-z-]+", s):
            assert s in SKILL_NAMES, f"{where}: no such skill"
        elif re.fullmatch(r"RESURRECTOR_[A-Z_]+", s):
            assert s in env, f"{where}: nothing reads this variable"
        elif m := re.fullmatch(r"([a-z_][a-z0-9_]*)=\S+", s):
            assert m.group(1) in TOOL_PARAMS | kwargs, f"{where}: no argument {m.group(1)!r}"
        elif re.fullmatch(r"[a-z_][a-z0-9_]*", s):
            assert s in words, f"{where}: not a tool, argument, result key, error code or Python name"
        elif re.fullmatch(r"[A-Z][A-Za-z0-9_]*", s):
            assert s in words, f"{where}: not a Resurrector class, exception or constant"
        elif s in FILE_SUFFIXES:
            continue
        elif m := re.fullmatch(r"\.([a-z_]\w*)", s):
            assert hasattr(demo["report"], m.group(1)), f"{where}: the health report has no {m.group(1)!r}"
        elif s.startswith("pl."):
            import polars as pl

            assert hasattr(pl, s[3:].split("(")[0].split(".")[0]), where
        else:
            check_python_chain(s, demo, where)
            if m := re.match(r"([a-z_][a-z0-9_]*)\(", s):
                assert m.group(1) in words or hasattr(builtins, m.group(1)), f"{where}: no {m.group(1)!r}"


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_relative_links_point_at_files_in_the_skill(skill):
    body = parse(skill)[2]
    for target in re.findall(r"\]\(([^)]+)\)", body):
        if "://" in target:
            continue
        assert (SKILLS_DIR / skill / target).is_file(), f"{skill}: {target} doesn't exist"


def test_python_blocks_run_on_a_demo_bag(demo, tmp_path, monkeypatch):
    # Would catch: a renamed method, a wrong keyword or a wrong field name in
    # the code the python skill tells agents to copy.
    monkeypatch.chdir(tmp_path)
    _, blocks = strip_fences(parse("resurrector-python")[2])
    code = [textwrap.dedent(c) for lang, c in blocks if lang == "python"]
    assert len(code) >= 3
    ns: dict = {}
    for c in code:
        exec(compile(c.replace('"run.mcap"', repr(str(demo["path"]))), "<skill>", "exec"), ns)
    assert (tmp_path / "synced.parquet").stat().st_size > 0
    assert "timestamp_ns" in ns["fast"].columns


def test_ci_gate_contract_example_loads_and_checks(demo, tmp_path):
    # Would catch: the contract the ci-gate skill shows drifting from the format.
    from resurrector.core.contract import check_contract, load_contract

    _, blocks = strip_fences(parse("resurrector-ci-gate")[2])
    example = textwrap.dedent(next(c for lang, c in blocks if lang == "json"))
    path = tmp_path / "contract.json"
    path.write_text(example)
    c = load_contract(path)
    assert c.topics["/camera/image_raw"].min_rate_hz == 25.0
    assert c.topics["/camera/image_raw"].max_rate_hz is None
    codes = {v.code for v in check_contract(demo["path"], c).violations}
    assert codes == {"missing_topic"}  # the demo bag has /camera/rgb, not /camera/image_raw


# ---------------------------------------------------------------- tests: generated parts


def test_references_are_current():
    # Would catch: a tool renamed, an argument or default changed, or a cap
    # changed without regenerating the reference the skills link to.
    stale = [str(p.relative_to(ROOT)) for p, text in gen.planned_files().items()
             if not p.is_file() or p.read_text() != text]
    assert not stale, f"Run `python scripts/gen_agent_docs.py`; stale: {stale}"
    assert gen.main(["--check"]) == 0


def test_reference_lists_every_tool_argument_and_code():
    ref = gen.render_reference()
    for name in tools.REGISTRY:
        assert f"\n### {name}\n" in ref
        for p in _params(name):
            assert f"| `{p}` |" in ref, f"{name}.{p} missing from the reference"
    for code in ("undecodable_topics", "timeout_risk", "path_not_allowed", "internal_error"):
        assert f"`{code}`" in ref
    assert "| `str | None` |" not in ref  # a bare | splits the table cell


def test_stamp_version_replaces_only_the_metadata_line():
    text = parse("resurrector-triage")[2]
    md = '---\nname: x\nmetadata:\n  resurrector-version: "0.0.1"\n---\nbody "0.0.1"\n'
    assert gen.stamp_version(md, "9.9.9") == md.replace('"0.0.1"\n---', '"9.9.9"\n---')
    with pytest.raises(ValueError):
        gen.stamp_version("---\nname: x\n---\n", "1.0")
    assert text  # parse works on a real skill


# ---------------------------------------------------------------- tests: the template script


TEMPLATE = SKILLS_DIR / "resurrector-python" / "scripts" / "chunked_template.py"


def _template(*args) -> dict:
    p = subprocess.run([sys.executable, str(TEMPLATE), *map(str, args)], capture_output=True,
                       text=True, timeout=120)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def test_chunked_template_matches_topic_stats(demo, tmp_path):
    # Would catch: the template the python skill hands out computing wrong
    # statistics, or chunk merging going wrong at chunk boundaries (small chunks).
    ctx = tools.make_context(tmp_path / "out")
    for window in ((), (1.0025, 2.0025)):
        flags = ["--start", window[0], "--end", window[1]] if window else []
        mine = _template(demo["path"], "/imu/data", "--chunk-size", 37, *flags)
        args = {"bag": str(demo["path"]), "topic": "/imu/data"}
        if window:
            args.update(start=window[0], end=window[1])
        ref = tools.call("topic_stats", args, ctx)
        assert mine["count"] == ref["count"]
        for field, st in ref["fields"].items():
            got = mine["fields"][field]
            assert got["count"] == st["count"] and got["nulls"] == st["nulls"], field
            for k in ("min", "max", "mean", "std"):
                assert got[k] == pytest.approx(st[k], rel=1e-5, abs=1e-9), (field, k)


def test_chunked_template_names_a_missing_topic(demo):
    p = subprocess.run([sys.executable, str(TEMPLATE), str(demo["path"]), "/nope"],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and "/imu/data" in p.stderr and p.stdout == ""
