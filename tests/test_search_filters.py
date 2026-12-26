"""A search filter nothing can match (``topic: /imu``, ``tag:``, ``health:>=101``)
is an error that says how to write it. Answered with no bags, it reads as
"there are none"."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path

BAD = ["topic: /imu/data", "topic:", "has_topic:", "tag:", "tag::pick", "after:", "before:", "health:", "health:>=101",
       "health:999", "health:-1", "health:80.5", "after:soon", "heath:>80"]
GOOD = {"topic:/imu/data": 1, "has_topic:/imu/data": 1, "topic:/no": 0, "tag:task": 1, "tag:task:pick": 1,
        "tag:task:place": 0, "health:>=0": 1, "health:100": 0, "health:<=100": 1, "after:2020-01-01": 1,
        "before:2020-01-01": 0, "run": 1, "nothing_like_it": 0}


@pytest.fixture
def index(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    bag = generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=1.0))
    index = BagIndex()
    bag_id = index.upsert_bag(scan_path(bag)[0], parse_bag(bag).get_metadata())
    index.update_health_score(bag_id, 90)
    index.add_tag(bag_id, "task", "pick")
    yield index
    index.close()


def test_the_lowest_score_as_a_float(index):
    """Would catch: "Can't read 'health:>=50.0'" from list_bags(min_health=50.0)."""
    assert [len(index.list_bags(min_health=score)) for score in (50.0, 89.5, 90, 90.0, 90.5)] == [1, 1, 1, 1, 0]
    for score in (-1, float("nan"), float("inf"), "50", 101):
        with pytest.raises(ValueError):
            index.list_bags(min_health=score)


def the_index(index, query):
    try:
        return len(index.search(query))
    except ValueError as e:
        return str(e)


def _page(path, name):
    def ask(index, query):
        from fastapi.testclient import TestClient

        from resurrector.dashboard.api import app

        r = TestClient(app, base_url="http://localhost").get(path, params={name: query})
        body = r.json()
        assert r.status_code in (200, 400), r.text
        return body["detail"] if r.status_code == 400 else len(body["results"] if isinstance(body, dict) else body)
    return ask


def the_agent(index, query):
    from resurrector.agent import tools

    index.close()  # an agent has a process of its own
    out = tools.call("find_bags", {"path": str(index.db_path.parent), "query": query})
    if "error" in out:
        assert out["error"]["code"] == "invalid_arguments"
        return out["error"]["message"]
    return out["total"] if "total" in out else len(out["bags"])


SEARCHES = [the_index, _page("/api/bags", "search"), _page("/api/search", "q"), the_agent]
NAMES = ["search()", "/api/bags", "/api/search", "find_bags"]


@pytest.mark.parametrize("search", SEARCHES, ids=NAMES)
@pytest.mark.parametrize("query", BAD)
def test_a_filter_without_a_usable_value_is_an_error(index, search, query):
    said = search(index, query)
    assert isinstance(said, str), f"{query!r} gave {said} bags"
    assert "Write" in said or "Use " in said


@pytest.mark.parametrize("search", SEARCHES, ids=NAMES)
@pytest.mark.parametrize("query", GOOD)
def test_every_search_reads_a_filter_the_same_way(index, search, query):
    assert search(index, query) == GOOD[query]


@pytest.mark.parametrize("option", ["--has-topic", "--tag", "--after", "--before"])
@pytest.mark.parametrize("value", ["", " "])
def test_list_refuses_an_empty_option_by_its_name(index, option, value):
    from resurrector.cli.main import app

    index.close()
    r = CliRunner().invoke(app, ["list", option, value], env={"COLUMNS": "200"})
    assert r.exit_code == 2 and option in r.output and "empty" in r.output


@pytest.mark.parametrize("score, status", [(-1, 422), (0, 200), (100, 200), (101, 422)])
def test_the_librarys_lowest_score(index, score, status):
    from fastapi.testclient import TestClient

    from resurrector.dashboard.api import app

    r = TestClient(app, base_url="http://localhost").get("/api/bags", params={"min_health": score})
    assert r.status_code == status
