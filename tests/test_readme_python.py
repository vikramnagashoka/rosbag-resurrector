"""Every Python example in the README and in the library's docstrings runs.

The README says Path C runs as pasted on the demo bag and that its other
examples continue from it, so each block runs in a fresh copy of what Path C
leaves behind, in an empty folder. Docstring examples run with ``bf`` as the
demo bag. An example that can't run here is listed below with the reason.
"""

from __future__ import annotations

import ast
import asyncio
import importlib
import importlib.util
import inspect
import pkgutil
import re
import sys
import textwrap
import warnings
from pathlib import Path

import numpy as np
import polars as pl
import pytest

import resurrector
from resurrector.demo.sample_bag import BagConfig, generate_bag

README = Path(__file__).resolve().parents[1] / "README.md"
PATH_C = "### Path C"

# Examples that need something this test can't make, by a line they contain,
# and the module that says whether it's here (None: never).
NEEDS = {
    "FrameSearchEngine(index)": ("the [vision] extra and its CLIP download", None),
    "export_video(": ("the [vision-lite] extra", "cv2"),
    ".plot.line(": ("matplotlib", "matplotlib"),
    '["/gizmo"]': ("a bag with the reader's own message type", None),
}

# Statements left out of an example, which runs without them:
# tests/test_lerobot_export.py covers LeRobot, which needs its extra.
LEFT_OUT = 'preset="lerobot"'

# What a method's example takes as given, by the example's end of name.
MANAGER = "from resurrector import *; mgr = DatasetManager()\n"
DATASET = MANAGER + "mgr.create('pick-place', '')\n"
GIVEN = {
    "DatasetManager.create": MANAGER,
    "DatasetManager.create_version": DATASET,
    "DatasetManager.export_version": DATASET + (
        "mgr.create_version('pick-place', '1.0', [BagRef(\"session_001.mcap\")], topics=['/imu/data'])\n"),
    "DatasetManager.list_datasets": DATASET,
    "sync.iter_synchronize": "class writer: write_table = print\n",
}


def readme_blocks() -> list[tuple[int, str]]:
    text = README.read_text()
    return [(text[:m.start()].count("\n") + 2, m.group(1))
            for m in re.finditer(r"^```python\n(.*?)^```$", text, re.S | re.M)]


def path_c() -> str:
    text = README.read_text()
    return re.search(r"```python\n(.*?)^```$", text[text.index(PATH_C):], re.S | re.M).group(1)


def docstring_examples() -> list[tuple[str, str]]:
    """``(name, code)`` for each indented block after "Example::" (or a line
    ending in "::" under "Examples") in core, bridge and ingest docstrings."""
    found: dict[str, tuple[str, str]] = {}  # by code: an inherited docstring is one example
    for info in pkgutil.walk_packages(resurrector.__path__, "resurrector."):
        if not info.name.startswith(("resurrector.core.", "resurrector.ingest.", "resurrector.bridge.")):
            continue
        try:
            module = importlib.import_module(info.name)
        except ImportError:
            continue  # a module of an extra that isn't installed
        members = [(module.__name__, module)]
        for name, obj in vars(module).items():
            if getattr(obj, "__module__", None) != module.__name__:
                continue
            members.append((f"{module.__name__}.{name}", obj))
            if inspect.isclass(obj):
                members += [(f"{module.__name__}.{name}.{n}", o) for n, o in vars(obj).items()
                            if inspect.isfunction(o) or isinstance(o, (property, classmethod, staticmethod))]
        for name, obj in members:
            doc = inspect.getdoc(obj) if not inspect.ismodule(obj) else None
            if not doc or not re.search(r"^Examples?\b", doc, re.M):
                continue
            section = doc[re.search(r"^Examples?\b", doc, re.M).start():]
            blocks = re.findall(r"::\n\n((?:(?: {4}.*)?\n?)+)", section)
            if blocks:
                code = "\n".join(textwrap.dedent(b) for b in blocks)
                found.setdefault(code, (name, code))
    return sorted(found.values())


@pytest.fixture(scope="module")
def bags(tmp_path_factory):
    """A home with the demo bag, and the files the examples call theirs."""
    home = tmp_path_factory.mktemp("home")
    demo = generate_bag(home / ".resurrector" / "demo_sample.mcap", BagConfig(duration_sec=5.0))
    generate_bag(home / "long.mcap", BagConfig(duration_sec=12.0, camera_hz=2.0))
    (home / "recordings").mkdir()
    (home / "recordings" / "run.mcap").symlink_to(demo)
    msg = home / "ros2_ws" / "src" / "my_pkg" / "msg" / "Vec.msg"
    msg.parent.mkdir(parents=True)
    msg.write_text("float64 x\nfloat64 y\n")
    return home, demo


@pytest.fixture
def run(bags, tmp_path, monkeypatch):
    """``run(code, namespace)`` in an empty folder that holds the user's bags."""
    home, demo = bags
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "rh"))
    monkeypatch.chdir(tmp_path)

    def run(code: str, namespace: dict, where: str) -> dict:
        for line, (needs, module) in NEEDS.items():
            if line in code and (module is None or importlib.util.find_spec(module) is None):
                pytest.skip(f"needs {needs}")
        for name in set(re.findall(r'"(?:\./|data/)?(\w+\.mcap)"', code)):
            for folder in (tmp_path, tmp_path / "data"):
                folder.mkdir(exist_ok=True)
                source = home / "long.mcap" if name in ("session_002.mcap", "long_run.mcap") else demo
                if not (folder / name).exists():
                    (folder / name).symlink_to(source)
        tree = ast.parse(code)
        tree.body = [n for n in tree.body if LEFT_OUT not in ast.get_source_segment(code, n)]
        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)
            awaited = eval(compile(tree, where, "exec", ast.PyCF_ALLOW_TOP_LEVEL_AWAIT), namespace)
            if inspect.iscoroutine(awaited):
                asyncio.run(awaited)
        return namespace

    yield run
    from resurrector.ingest import custom_decoders
    custom_decoders._reset_for_tests()


@pytest.mark.parametrize("line, code", readme_blocks(), ids=lambda v: f"line{v}" if isinstance(v, int) else "")
def test_readme_block_runs(run, line, code):
    # Would have caught: Path C stopping at an undefined process(), then at pl.
    namespace: dict = {}
    if code != path_c():
        run(path_c(), namespace, "README Path C")
    run(code, namespace, f"README.md line {line}")
    # A line such as `len(x)  # 400` shows its value: it must be that value.
    for expression, value in re.findall(r"^(\S.*?)\s+# (True|False|\d+)$", code, re.M):
        assert eval(expression, namespace) == ast.literal_eval(value), expression


def test_readme_health_score_is_the_demo_bags(run):
    # Would have caught: the example that continues from the demo bag printing another bag's 95/100.
    [(line, code)] = [(line, code) for line, code in readme_blocks() if "# Health score: " in code]
    first = next(row for row in code.splitlines() if row.startswith("# Health score: "))
    report = run(code, run(path_c(), {}, "README Path C"), f"README.md line {line}")["report"]
    assert first == f"# Health score: {report.score}/100"


def test_readme_topic_groups_are_the_demo_bags(run):
    # Would have caught: the README listing topics the demo bag doesn't have.
    line, code = next((n, c) for n, c in readme_blocks() if "# [TopicGroup(" in c)
    namespace = run(path_c(), {}, "README Path C")
    run(code, namespace, f"README.md line {line}")
    shown = re.sub(r"^# ?", "", code[code.index("# [TopicGroup("):], flags=re.M)
    assert namespace["groups"] == eval(shown, vars(sys.modules["resurrector.core.topic_groups"]))


@pytest.mark.parametrize("name, code", docstring_examples(), ids=lambda v: v if v.startswith("resurrector.") else "")
def test_docstring_example_runs(run, name, code):
    # Would have caught: iter_chunks' own example failing on a string column.
    # An example may use the names of the module it documents.
    module = name
    while module not in sys.modules:
        module = module.rpartition(".")[0]
    bf = resurrector.BagFrame("~/.resurrector/demo_sample.mcap")
    given = next((g for end, g in GIVEN.items() if name.endswith(f".{end}")), "")
    run(given + code, {**vars(sys.modules[module]), "bf": bf, "pl": pl, "np": np}, name)
