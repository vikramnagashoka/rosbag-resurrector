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
    from resurrector.core import bag_frame, exceptions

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


def _list_fields(module) -> set[str]:
    """``x_total``, ``x_truncated`` and ``x_hint`` for every list ``x`` that ``budget.put_list`` writes."""
    keys = {n.args[1].value for n in ast.walk(ast.parse(Path(module.__file__).read_text()))
            if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "put_list" and isinstance(n.args[1], ast.Constant)}
    assert "health_issues" in keys
    return {f"{k}_{end}" for k in keys for end in ("total", "truncated", "hint")}


def known_words(demo) -> set[str]:
    """Bare identifiers a skill may put in backticks."""
    from resurrector.agent import budget
    from resurrector.core import bag_diff, benchmark, contract, export, qc

    return (set(tools.REGISTRY) | TOOL_PARAMS | set(gen.error_codes()) | _python_names(demo)
            | _source_literals(tools, budget, qc, contract, bag_diff, benchmark, export) | _list_fields(tools)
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
    args.update(cli._listify(fn, cli._parse_tool_args(flags, fn)))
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
    if words[1:2] == ["agent"] and "agent" not in getattr(GROUP, "commands", {}):
        return None  # `resurrector agent` lands with #46; checked in full once both are in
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
    # The oldest release the steps work on (`resurrector tool` arrived in
    # 0.10.0), not the version they ship in: `npx skills add` installs them
    # from the default branch, ahead of a release.
    assert data["metadata"]["resurrector-version"] == gen.SKILLS_MIN_VERSION, (
        "Run `python scripts/gen_agent_docs.py`.")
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
    assert "timestamp_ns" in ns["fast"].columns and ns["fast"].height <= 100
    assert ".limit(100)" in code[1]


def test_ci_folder_example_checks_the_decision_even_on_exit_zero(tmp_path, monkeypatch):
    from mcap_ros2.writer import Writer

    from tests.fixtures.console_script import write_console_script

    _, blocks = strip_fences(parse("resurrector-ci-gate")[2])
    code = textwrap.dedent(next(c for lang, c in blocks if lang == "python"))
    write_console_script(tmp_path / "bin")
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    monkeypatch.setenv("PYTHONPATH", str(ROOT))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    folder = tmp_path / "recordings"
    folder.mkdir()
    with Writer(str(folder / "drive.mcap")) as writer:
        schema = writer.register_msgdef("std_msgs/msg/Int32", "int32 data\n")
        for i in range(120):
            t = 1_780_000_000_000_000_000 + i * 50_000_000
            writer.write_message("/speed", schema, {"data": i}, log_time=t, publish_time=t)
    for topic, passed in [("/speed", True), ("/missing", False)]:
        (tmp_path / "contract.json").write_text(json.dumps({
            "version": 1, "topics": {topic: {"type": "std_msgs/msg/Int32"}},
        }))
        p = subprocess.run([sys.executable, "-c", code], text=True, capture_output=True, cwd=tmp_path, timeout=60)
        assert p.returncode == (0 if passed else 1), p.stderr
        assert json.loads(p.stdout)["passed"] is passed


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


def test_ci_gate_says_which_json_has_the_times(tmp_path):
    # Would catch: sending the agent from `health --json` to health_check for
    # times that the JSON has.
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    says = _flat(parse("resurrector-ci-gate")[2])
    assert "in tool results and in `resurrector health --json`" in says and "`qc` issues carry no times" in says
    bag = generate_bag(tmp_path / "gap.mcap", BagConfig(time_gap=True, gap_topic="/imu/data", gap_start_sec=4.0))
    health, qc = (json.loads(CliRunner().invoke(app, [c, str(bag), "--json", "-"]).stdout) for c in ("health", "qc"))
    [gap] = [i for i in health[str(bag)]["issues"] if i["topic"] == "/imu/data"]
    assert gap["start_sec"] == pytest.approx(4.0, abs=0.1)
    [checked] = qc["bags"]
    assert checked["issues"] and not any("sec" in key or "time" in key for i in checked["issues"] for key in i)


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
    md2 = md + "need resurrector 0.0.1 or newer; pip install rosbag-resurrector==0.0.1; 0.0.1\n"
    assert gen.stamp_version(md2, "9.9.9").endswith(
        "need resurrector 9.9.9 or newer; pip install rosbag-resurrector==9.9.9; 0.0.1\n")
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


@pytest.mark.parametrize("window", [
    {}, {"start": 1.0025, "end": 2.0025},
    # Would catch: another rule for the window's end than topic_stats' on the
    # 5 ms message grid (GAP-19), and a start-only window cut at the bag's end.
    {"start": 1.0, "end": 2.0}, {"start": 0.0}, {"end": 1.0},
])
def test_chunked_template_matches_topic_stats(window, demo, tmp_path):
    # Would catch: the template the python skill hands out computing wrong
    # statistics, or chunk merging going wrong at chunk boundaries (small chunks).
    ctx = tools.make_context(tmp_path / "out")
    flags = [x for k, v in window.items() for x in (f"--{k}", v)]
    mine = _template(demo["path"], "/imu/data", "--chunk-size", 37, *flags)
    ref = tools.call("topic_stats", {"bag": str(demo["path"]), "topic": "/imu/data", **window}, ctx)
    assert mine["count"] == ref["count"] and mine["window"] == ref["window"]
    assert mine["rate_hz"] == pytest.approx(ref["rate_hz"])
    numeric = {f: st for f, st in ref["fields"].items() if "mean" in st}
    assert set(mine["fields"]) == set(numeric) and len(numeric) >= 10
    for field, st in numeric.items():
        got = mine["fields"][field]
        assert got["count"] == st["count"] and got["nulls"] == st["nulls"], field
        assert (got["min"], got["max"]) == (st["min"], st["max"]), field
        for k in ("mean", "std"):
            assert got[k] == pytest.approx(st[k], rel=1e-12, abs=1e-15), (field, k)


@pytest.mark.parametrize("chunk", [7, 1000])
@pytest.mark.parametrize("flags", [(), ("--start", 0.01, "--end", 0.055), ("--fields", "velocity.0", "ticks", "ticks")])
def test_chunked_template_counts_fields_that_start_late_and_64_bit_integers(chunk, flags, tmp_path):
    # Would catch: velocity dropped, or "No numeric field(s) ['velocity.0']",
    # because the first chunk hasn't got it; nulls that depend on the chunk
    # size; std 0.0 for a counter near 2**62; a field named twice counted twice.
    from tests.fixtures.changing_columns import write_joint_state_bag
    from tests.fixtures.typed_bag import FIX, write_typed_bag

    joints = write_joint_state_bag(tmp_path / "late.mcap", 60, velocity=range(40, 60), effort_until=50)
    odd = {3: float("nan"), 4: float("inf"), 5: float("-inf")}
    fix = write_typed_bag(tmp_path / "fix.mcap", {"/fix": FIX}, [
        (i * 1_000_000, "/fix", {"latitude": odd.get(i, 47.0 + i / 8), "accuracy": i / 4, "ticks": 2**62 + i, "sats": -i})
        for i in range(60)])
    ctx = tools.make_context(tmp_path / "out")
    for bag, topic, mine in (joints, "/joint_states", "velocity.0"), (fix, "/fix", "ticks"):
        args = [mine if f in ("velocity.0", "ticks") else f for f in flags]
        window = {"start": 0.01, "end": 0.055} if "--start" in flags else {}
        got = _template(bag, topic, "--chunk-size", chunk, *args)
        want = tools.call("topic_stats", {"bag": str(bag), "topic": topic, **window,
                                          **({"fields": [mine]} if "--fields" in flags else {})}, ctx)
        want = {f: st for f, st in want["fields"].items() if "mean" in st}
        assert set(got["fields"]) == set(want)
        for field, st in want.items():
            mean, std = got["fields"][field].pop("mean"), got["fields"][field].pop("std")
            if field == "ticks":
                # Relative tolerance hides errors larger than the entire range.
                assert mean == 2**62 + (32 if "--start" in flags else 30)
            assert (mean, std) == (pytest.approx(st.pop("mean"), rel=1e-12), pytest.approx(st.pop("std"), rel=1e-12)), field
            assert got["fields"][field] == st, field


def test_template_explains_a_late_numeric_field_missing_from_a_window(tmp_path):
    from tests.fixtures.changing_columns import write_joint_state_bag

    bag = write_joint_state_bag(tmp_path / "late.mcap", 60, velocity=range(40, 60), effort_until=50)
    args = {"bag": str(bag), "topic": "/joint_states", "fields": ["velocity.0"], "end": 0.025}
    ref = tools.call("topic_stats", args, tools.make_context(tmp_path / "out"))
    assert ref["no_value_in_window"] == ["velocity.0"] and ref["fields"]["velocity.0"]["nulls"] == 25
    p = subprocess.run([sys.executable, str(TEMPLATE), str(bag), "/joint_states", "--fields", "velocity.0",
                        "--end", "0.025", "--chunk-size", "7"], capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and "topic_stats" in p.stderr and "no values in this window" in p.stderr
    assert _template(bag, "/joint_states", "--fields", "velocity.0", "--chunk-size", 7)["fields"]["velocity.0"]["count"] == 20


@pytest.mark.parametrize("size", ["0", "-1"])
def test_template_rejects_invalid_chunk_sizes_without_a_traceback(size, demo):
    p = subprocess.run([sys.executable, str(TEMPLATE), str(demo["path"]), "/imu/data", "--chunk-size", size],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and "--chunk-size" in p.stderr and "Traceback" not in p.stderr


def test_chunked_template_has_no_rate_for_one_message(tmp_path):
    # Would catch: count / max(window, 1e-9) giving 1e9 Hz on a one-message bag.
    from tests.fixtures.sync_fixtures import write_sync_fixture

    bag = write_sync_fixture(tmp_path / "one.mcap", [1_700_000_000_000_000_000], [])
    ref = tools.call("topic_stats", {"bag": str(bag), "topic": "/imu/data"}, tools.make_context(tmp_path / "out"))
    mine = _template(bag, "/imu/data")
    assert mine["count"] == ref["count"] == 1
    assert mine["rate_hz"] is None and ref["rate_hz"] is None


@pytest.mark.parametrize("flags,args,says", [
    (["--start", 2, "--end", 1], {"start": 2, "end": 1}, "end (1.0) is before start (2.0)"),
    (["--start", 500], {"start": 500}, "is after the bag ends"),
    (["--start", "nan"], {"start": float("nan")}, "finite"),
    (["--start", 1, "--end", 1], {"start": 1, "end": 1}, "is empty"),
    (["--fields", "nope"], {"fields": ["nope"]}, "No numeric field(s) ['nope'] on /imu/data"),
])
def test_chunked_template_refuses_what_topic_stats_refuses(flags, args, says, demo, tmp_path):
    # Would catch: an empty or wrong answer with exit 0 where topic_stats
    # returns an error (reversed window, start past the end, NaN, unknown field).
    ref = tools.call("topic_stats", {"bag": str(demo["path"]), "topic": "/imu/data", **args},
                     tools.make_context(tmp_path / "out"))
    assert ref["error"]["code"] in ("invalid_arguments", "not_found")
    p = subprocess.run([sys.executable, str(TEMPLATE), str(demo["path"]), "/imu/data", *map(str, flags)],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and p.stdout == "" and says in p.stderr, p.stderr


def test_chunked_template_names_a_missing_topic(demo):
    p = subprocess.run([sys.executable, str(TEMPLATE), str(demo["path"]), "/nope"],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 1 and "/imu/data" in p.stderr and p.stdout == ""


# ---------------------------------------------------------------- tests: version, installs, defaults, caps


def _ver(v: str) -> tuple[int, ...]:
    return tuple(int(x) for x in v.split("."))


def _flat(text: str) -> str:
    return " ".join(text.split())


SKEW = ("**Version.** Released packages need resurrector {v} or newer. For an unreleased source build, "
        "the version number can lag. Check that `resurrector tool --list` includes the tools you need "
        "before continuing. If the command or tools are missing, stop and ask the user to upgrade.")


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_how_to_call_says_what_to_do_on_an_older_install(skill):
    # Would catch: a skill installed from the default branch ahead of a
    # release, run against an install without `resurrector tool` (0.9.0
    # wrote `--json -` to a file named "-"), with no instruction but retry.
    assert _ver(gen.SKILLS_MIN_VERSION) >= (0, 10, 0)  # where `resurrector tool` arrived
    body = parse(skill)[2]
    section = body.split("\n## How to call the tools\n", 1)[1].split("\n## ", 1)[0]
    assert SKEW.format(v=gen.SKILLS_MIN_VERSION) in _flat(section)


def test_source_build_lists_the_tools_the_skills_use():
    from typer.testing import CliRunner

    r = CliRunner().invoke(cli.app, ["tool", "--list"])
    assert r.exit_code == 0
    available = {tool["name"] for tool in json.loads(r.stdout)["tools"]}
    for skill in SKILL_NAMES:
        names = {n for line in commands_in(skill) if (n := check_command(line, skill))}
        assert names and names <= available


INSTALL_RE = re.compile(r"\b(pip install|uv pip install|uv tool install|pipx install|uv add)\s+([^`\n]*)")
REQUIREMENT_RE = re.compile(r'"?rosbag-resurrector(\[[a-z0-9,-]+\])?(==(\d+\.\d+\.\d+|<version>))?"?')


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_every_install_line_installs_resurrector(skill):
    # Would catch: a typo installing whatever owns another name
    # (`pip install rosbag-resurector`), or an unpinned install in the CI
    # snippet right above the pitfall that says to pin it.
    body = parse(skill)[2]
    for m in INSTALL_RE.finditer(body):
        words = [w for w in m.group(2).split() if not w.startswith("-")]
        assert words, f"{skill}: `{m.group(0)}` installs nothing"
        req = words[0]
        assert REQUIREMENT_RE.fullmatch(req), f"{skill}: `{m.group(0)}` doesn't install rosbag-resurrector"
        pin = REQUIREMENT_RE.fullmatch(req).group(3)
        assert pin in ("<version>", gen.SKILLS_MIN_VERSION), f"{skill}: `{m.group(0)}`: pin {gen.SKILLS_MIN_VERSION}"
    _, blocks = strip_fences(body)
    for lang, code in blocks:
        if lang == "yaml" and "pip install" in code:
            assert "rosbag-resurrector==" in code, f"{skill}: pin the version in the CI snippet"


def _click_defaults() -> dict[str, set]:
    out: dict[str, set] = {}

    def walk(cmd):
        for p in getattr(cmd, "params", []):
            for o in getattr(p, "opts", []):
                out.setdefault(o, set()).add(p.default)
        for sub in getattr(cmd, "commands", {}).values():
            walk(sub)

    walk(GROUP)
    return out


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_quoted_defaults_match_the_code(skill):
    # Would catch: "`--rate-tolerance` (default 0.5)" when the option's
    # default is 0.2, and a tool argument's quoted default drifting.
    prose = _flat(strip_fences(parse(skill)[2])[0])
    defaults = _click_defaults()
    found = re.findall(r"`(--[a-z][\w-]*|[a-z_][a-z0-9_]*)` \(default ([^,;)\s]+)", prose)
    for name, value in found:
        if name.startswith("--"):
            allowed = defaults.get(name, set())
        else:
            allowed = {p.default for n in tools.REGISTRY for k, p in _params(n).items() if k == name}
        assert allowed, f"{skill}: `{name}` has no default to quote"
        assert any(str(a) == value or (isinstance(a, (int, float)) and float(value) == a) for a in allowed
                   if not isinstance(a, bool)), f"{skill}: `{name}` (default {value}) but the code says {allowed}"
    if skill == "resurrector-ci-gate":
        assert ("--rate-tolerance", "0.2") in found  # the check is live


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_flags_said_to_belong_to_a_command_do(skill):
    # Would catch: SC1's class of mistake in prose, "`qc` takes
    # `--fail-on-violation`", which only `contract check` has.
    prose = _flat(strip_fences(parse(skill)[2])[0])
    pairs = re.findall(r"`([a-z][a-z -]*)` takes `(--[a-z][\w-]*)`", prose)
    for path, flag in pairs:
        cmd = GROUP
        for word in path.split():
            assert word in getattr(cmd, "commands", {}), f"{skill}: no command `{path}`"
            cmd = cmd.commands[word]
        opts = {o for p in cmd.params for o in getattr(p, "opts", [])}
        assert flag in opts, f"{skill}: `{path}` has no {flag}"
    if skill == "resurrector-ci-gate":
        assert len(pairs) == 4


def _caps() -> dict[tuple[str, str], int]:
    from resurrector.agent import budget
    from resurrector.cli.main import REPORT_JSON_CAP
    from resurrector.core.bag_frame import LARGE_TOPIC_THRESHOLD

    return {
        ("more than", "files"): tools.FIND_BAGS_FILE_CAP,
        ("up to", "bags"): tools.QC_BAG_CAP,
        ("up to", "files"): tools.EXPORT_FILE_CAP,
        ("up to", "types"): tools.LOADED_TYPE_CAP,
        ("up to", "topics"): REPORT_JSON_CAP,
        ("over", "messages"): LARGE_TOPIC_THRESHOLD,
        ("about", "KB"): budget.DEFAULT_MAX_BYTES // 1024,
    }


@pytest.mark.parametrize("skill", SKILL_NAMES)
def test_quoted_caps_match_the_constants(skill):
    # Would catch: FIND_BAGS_FILE_CAP changed to 4000 while the dataset
    # skill still says "more than 5,000 files". A new quoted number needs a
    # line in _caps() naming its constant.
    prose = _flat(strip_fences(parse(skill)[2])[0])
    caps = _caps()
    for phrase, number, unit in re.findall(r"\b(up to|more than|at most|over|about) ([\d,]+) ([A-Za-z]+)", prose):
        key = (phrase, unit)
        assert key in caps, f"{skill}: '{phrase} {number} {unit}' isn't tied to a constant; add it to _caps()"
        assert int(number.replace(",", "")) == caps[key], f"{skill}: '{phrase} {number} {unit}' but the code says {caps[key]}"


def test_python_skill_says_how_to_get_the_library():
    # Would catch: an agent whose `resurrector` came from uv tool, pipx, uvx
    # or the desktop app hitting ModuleNotFoundError with no next step.
    section = _flat(parse("resurrector-python")[2].split("\n## Steps\n", 1)[0])
    assert '`python -c "import resurrector"`' in section
    assert '`pip install "rosbag-resurrector==<version>"`' in section and "`resurrector --version`" in section
    assert "desktop app ships no Python library" in section


def test_python_decoders_go_through_agent_install():
    # Would catch (DA-E2E-24): the skill sending agents to add
    # `resurrector mcp --decoders` to the host config by hand, which the next
    # `agent install` replaces. The flag itself is checked by
    # test_every_command_and_flag_exists once `resurrector agent` exists.
    lines = commands_in("resurrector-custom-messages")
    assert "resurrector agent install --decoders decoders.py" in lines
    assert not [x for x in lines if x.startswith("resurrector mcp")]
    if "agent" in getattr(GROUP, "commands", {}):
        install = GROUP.commands["agent"].commands["install"]
        assert "--decoders" in {o for p in install.params for o in getattr(p, "opts", [])}


def test_dataset_skill_routes_images_to_lerobot_or_export_frames():
    # Would catch (DA-E2E-25): an agent exporting camera topics to Parquet
    # for training and getting headers and sizes, no pixels.
    prose = " ".join(strip_fences(parse("resurrector-dataset")[2])[0].split())
    assert "Only LeRobot exports camera images" in prose and "not the pixels or points" in prose
    assert any(x.startswith("resurrector export-frames ") for x in commands_in("resurrector-dataset"))


def test_custom_messages_skill_covers_definitions_installed_with_ros():
    """Would catch: sending agents to a folder load_definitions refuses without saying what then
    (/opt/ros itself needs no permission: test_agent_tools)."""
    text = _flat(parse("resurrector-custom-messages")[2])
    at = text.index("`/opt/ros/<distro>/share/`")
    assert "path_not_allowed" in text[at:at + 250] and "`hint`" in text[at:at + 250]
