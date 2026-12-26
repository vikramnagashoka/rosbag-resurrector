"""Something left empty is refused, not read as everything.

``Path("")`` is the working folder, so ``scan "$BAGS"`` with no BAGS set indexed
whatever folder it ran in, and ``export -o "$OUT"`` wrote there. An empty list
of topics was every topic in a dataset version, a trim and the dashboard's export.
"""

from __future__ import annotations

import inspect
import json

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import resurrector
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.cli.writing import files_named
from resurrector.core.bag_frame import BagFrame
from resurrector.core.dataset import BagRef, DatasetManager
from resurrector.core.paths import user_path
from resurrector.core.trim import trim_to_format, trim_to_mcap
from resurrector.dashboard.api import app as dashboard
from resurrector.demo.sample_bag import BagConfig, generate_bag


def _commands(group=app, before=()):
    for c in group.registered_commands:
        yield [*before, c.name or c.callback.__name__.replace("_", "-")], c.callback
    for g in group.registered_groups:
        yield from _commands(g.typer_instance, [*before, g.name or g.typer_instance.info.name])


WITH_PATHS = [(words, inspect.unwrap(fn)) for words, fn in _commands() if files_named(inspect.unwrap(fn))]


@pytest.fixture
def here(tmp_path, monkeypatch):
    """A working folder with a bag in it."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / ".home"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / ".home" / "index.db"))
    return generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=0.5))


@pytest.mark.parametrize("words, fn", WITH_PATHS, ids=lambda v: " ".join(v) if isinstance(v, list) else "")
def test_every_command_refuses_an_empty_path(here, words, fn):
    named = files_named(fn)
    before = sorted(here.parent.iterdir())
    for name, (label, _) in named.items():
        given = [[""]] if not label.startswith("--") else [[label, ""], [f"{label}="]]
        for args in given:
            result = CliRunner().invoke(app, [*words, *args], env={"COLUMNS": "200", "TERM": "dumb"})
            assert result.exit_code == 2 and "it's empty" in result.output, (words, args, result.output)
    assert sorted(here.parent.iterdir()) == before


def test_there_are_commands_to_try():
    assert len(WITH_PATHS) >= 25


def test_an_empty_text_that_is_no_path_is_for_the_command(here):
    assert CliRunner().invoke(app, ["dataset", "create", "d", "--desc", ""]).exit_code == 0


@pytest.mark.parametrize("call", [user_path, resurrector.scan, BagFrame])
def test_python_refuses_an_empty_path(here, call):
    with pytest.raises(ValueError, match="The path is empty"):
        call("")


@pytest.mark.parametrize("tool, argument", [("find_bags", "path"), ("run_qc", "path"), ("bag_summary", "bag"),
                                            ("load_definitions", "path")])
def test_the_agent_tools_do(here, tool, argument):
    error = tools.call(tool, {argument: ""})["error"]
    assert error["message"] == "The path is empty.", error


@pytest.mark.parametrize("path", ["", " "])
def test_the_dashboard_does(here, path):
    client = TestClient(dashboard, base_url="http://localhost")
    for r in (client.post("/api/scan", params={"path": path}), client.post("/api/jobs/scan", json={"path": path}),
              client.post("/api/decoders", json={"path": path}),
              client.post("/api/bridge/start", json={"mode": "playback", "bag_path": path})):
        assert r.status_code == 400, r.text


def test_an_empty_list_of_topics_is_not_every_topic(here, tmp_path):
    manager = DatasetManager(tmp_path / "d.db")
    manager.create("d")
    for ask in (lambda: BagFrame(here).export(topics=[], output=str(tmp_path / "e")),
                lambda: trim_to_mcap(here, tmp_path / "t.mcap", 0, 0.2, topics=[]),
                lambda: trim_to_format(here, tmp_path / "t.mcap", 0, 0.2, [], "mcap"),
                lambda: trim_to_format(here, tmp_path / "t", 0, 0.2, [], "csv"),
                lambda: manager.create_version("d", "1", [BagRef(str(here))], topics=[]),
                lambda: manager.create_version("d", "1", [BagRef(str(here), topics=[])])):
        with pytest.raises(ValueError, match="No topics selected"):
            ask()
    assert not list(tmp_path.glob("t*")) and not (tmp_path / "e").exists()
    assert manager.create_version("d", "1", [BagRef(str(here))], topics=["/imu/data"], action_topics=[])
    assert "No topics selected" in tools.call("export", {"bag": str(here), "topics": []})["error"]["message"]


def test_nor_is_it_in_the_dashboards_address(here):
    client = TestClient(dashboard, base_url="http://localhost")
    assert client.post("/api/scan", params={"path": str(here)}).status_code == 200
    for topics in ("", " , "):
        r = client.post("/api/bags/1/export", params={"topics": topics, "output_dir": str(here.parent / "out"), "format": "csv"})
        assert r.status_code == 400 and "Name at least one topic" in r.text
    assert not (here.parent / "out").exists()
    assert client.get("/api/bags/1/density", params={"topic": ""}).status_code == 404
    assert len(client.get("/api/bags/1/density").json()["density"]) > 1


@pytest.mark.parametrize("tool", sorted(tools.REGISTRY))
def test_a_null_argument_of_a_tool_is_its_default(here, tool):
    """Hosts send one for each argument left out. ``limit: null`` was refused, ``query: null`` in some tools too."""
    base = {"find_bags": {"path": str(here.parent)}, "run_qc": {"path": str(here)}, "compare_bags": {"a": str(here), "b": str(here)},
            "load_definitions": {"path": str(here.parent)}}.get(tool, {"bag": str(here)})
    more = {"topic_stats": {"topic": "/imu/data"}, "read_series": {"topic": "/imu/data", "fields": ["linear_acceleration.x"]},
            "find_events": {"topic": "/imu/data", "where": 'pl.col("linear_acceleration.x") > 0'},
            "explain_window": {"start": 0, "end": 0.4}, "get_frame": {"topic": "/camera/rgb", "time_sec": 0},
            "sync_topics": {"topics": ["/imu/data", "/joint_states"]}, "export": {"format": "csv"}}.get(tool, {})
    params = inspect.signature(tools.REGISTRY[tool].fn).parameters
    nulls = {name: None for name, p in params.items() if p.default is not p.empty and name not in more}

    def outcome(args):
        result = tools.call(tool, {**base, **more, **args})
        return json.dumps(result.get("error")), sorted(result)
    assert outcome(nulls) == outcome({})
    for name in {**base, **more}.keys() & {n for n, p in params.items() if p.default is p.empty}:
        assert tools.call(tool, {**base, **more, name: None})["error"]["code"] == "invalid_arguments"
