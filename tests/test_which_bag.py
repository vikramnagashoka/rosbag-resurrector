"""Which bag is meant, and whether it is still there. Robots reuse file names
(``run_a/run.mcap``, ``run_b/run.mcap``), and files move after a scan: every
list that names a bag tells such ones apart and marks a file that is gone or
another one now."""

from __future__ import annotations

import json
import shutil
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

import resurrector.core.vision as vision
from resurrector.cli.main import app
from tests.test_frame_search import ColourClip, camera
from tests.test_images import write_images

A, B = "run_a/run.mcap", "run_b/run.mcap"


@pytest.fixture
def bags(tmp_path, monkeypatch):
    """Two bags of one name in the index, their frames searchable, and a dataset version of both."""
    from resurrector.dashboard import api
    from fastapi.testclient import TestClient

    root = tmp_path / "bags"
    for name in (A, B):
        (root / name).parent.mkdir(parents=True)
    write_images(root / A, {"/cam": camera(2, 10, [("red", 0, 2)])})
    shutil.copy2(root / A, root / B)
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setattr(vision, "CLIPEmbedder", ColourClip)
    monkeypatch.setattr(vision, "_shared", None)

    def run(*args, code=0) -> str:
        r = CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "300", "NO_COLOR": "1"})
        assert r.exit_code == code, r.output
        return r.output

    run("scan", root)
    run("dataset", "create", "ds")
    run("dataset", "add-version", "ds", "1", "--bag", root / A, "--bag", root / B)
    return SimpleNamespace(root=root, run=run, get=TestClient(api.app, base_url="http://localhost").get)


def test_frame_search_names_them_as_the_library_does(bags):
    names = lambda rows: {r["name"] for r in rows}  # noqa: E731
    assert {b["label"] for b in bags.get("/api/bags").json()} == {A, B}
    assert names(bags.get("/api/search/index-status").json()["unindexed_bags"]) == {A, B}
    bags.run("index-frames", bags.root)
    status = bags.get("/api/search/index-status").json()
    assert names(status["indexed_bags"]) == {A, B} and not status["unindexed_bags"]
    found = bags.get("/api/search/frames", params={"q": "red"}).json()["results"]
    assert {r["bag_name"] for r in found} == {A, B}
    said = bags.run("search-frames", "red", "-k", 50)
    assert A in said and B in said


@pytest.mark.parametrize("fmt", ["md", "html"])
def test_a_report_tells_the_bag_from_its_baseline(bags, tmp_path, fmt):
    bags.run("report", bags.root / A, "--baseline", bags.root / B, "-o", tmp_path / f"r.{fmt}")
    text = (tmp_path / f"r.{fmt}").read_text()
    assert f"Incident Report — {A}" in text and f"Diff vs baseline {B}" in text


def test_a_dataset_export_says_which_bag_it_is_at(bags, tmp_path):
    from resurrector.core.dataset import DatasetManager

    at = []
    mgr = DatasetManager()
    mgr.export_version("ds", "1", tmp_path / "out", on_bag=lambda i, n, name: at.append((i, n, name)))
    mgr.close()
    assert at == [(1, 2, A), (2, 2, B)]


def test_the_agents_check_names_the_bags_that_failed(bags, monkeypatch):
    from resurrector.agent import tools

    (bags.root / "c.yaml").write_text("version: 1\ntopics:\n  /not_there:\n    type: std_msgs/msg/Bool\n")
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(bags.root))
    out = tools.call("run_qc", {"path": str(bags.root), "contract": str(bags.root / "c.yaml")})
    assert "reasons" in out, out
    assert A in str(out["reasons"]) and B in str(out["reasons"]), out


def _gone(path):
    path.unlink()


def _replaced(path):
    write_images(path, {"/cam": camera(3, 10, [("blue", 0, 2)])})


@pytest.mark.parametrize("then, state", [(_gone, "missing"), (_replaced, "changed")])
def test_a_file_that_is_gone_or_another_one_is_marked_everywhere(bags, tmp_path, then, state):
    bags.run("index-frames", bags.root)
    then(bags.root / B)

    listed = {b["label"]: b for b in bags.get("/api/bags").json()}
    assert (listed[A][state], listed[B][state]) == (False, True)
    assert state in next(line for line in bags.run("list").splitlines() if B in line)

    found = {r["bag_name"]: r for r in bags.get("/api/search/frames", params={"q": "red", "top_k": 40}).json()["results"]}
    assert (found[A][state], found[B][state]) == (False, True)
    clips = {r["bag_name"]: r for r in bags.get("/api/search/frames", params={"q": "red", "clips": True}).json()["results"]}
    assert (clips[A][state], clips[B][state]) == (False, True)
    said = bags.run("search-frames", "red", "-k", 40)
    rows = [line for line in said.splitlines() if "run.mcap" in line]
    assert rows and all((f"({state})" in line) == (B in line) for line in rows), said

    [version] = bags.get("/api/datasets").json()["datasets"][0]["versions"]
    assert version[state] == [str(bags.root / B)]
    [version] = json.loads(bags.run("dataset", "list", "--json", "-"))["datasets"][0]["versions"]
    assert version[state] == [str(bags.root / B)]
    assert f"1 (1 of 2 bags {state})" in bags.run("dataset", "list")


def test_a_bag_that_is_gone_is_not_one_to_index(bags):
    """Would catch: "2 bags to index", and the command for it failing on one."""
    (bags.root / B).unlink()
    [entry] = bags.get("/api/search/index-status").json()["unindexed_bags"]
    assert entry["path"] == str(bags.root / A)
