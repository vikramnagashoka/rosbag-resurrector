"""Tests for semantic bag diff — v0.7 Feature F.

Covers:
- Identical bags → no changes
- Topic added / removed (via include_tf toggle on the synth bag)
- Rate shift detection (imu_hz change beyond the 10% threshold)
- Message-count + duration deltas
- Rainy day: missing operand raises FileNotFoundError; a damaged one is an error everywhere
- Both rates of every topic, however small the change
- JSON round-trip + API endpoint
"""

from __future__ import annotations

import json
import struct
import tempfile
from pathlib import Path

import pytest

from resurrector.core.bag_diff import BagDiff, diff_bags
from resurrector.core.qc import run_qc
from resurrector.demo.sample_bag import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


class TestDiffBags:
    def test_identical_bags_no_changes(self, tmp_dir):
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=1.0, imu_hz=100.0))
        d = diff_bags(a, b)
        assert isinstance(d, BagDiff)
        assert not d.has_changes
        assert d.n_changes == 0
        assert d.topics_added == []
        assert d.topics_removed == []

    def test_topic_added(self, tmp_dir):
        # A without /tf, B with /tf → /tf is "added" in B.
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, include_tf=False))
        generate_bag(b, BagConfig(duration_sec=1.0, include_tf=True))
        d = diff_bags(a, b)
        assert "/tf" in d.topics_added
        assert d.has_changes

    def test_topic_removed(self, tmp_dir):
        # A with /tf, B without → /tf is "removed".
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, include_tf=True))
        generate_bag(b, BagConfig(duration_sec=1.0, include_tf=False))
        d = diff_bags(a, b)
        assert "/tf" in d.topics_removed

    def test_rate_shift_detected(self, tmp_dir):
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=2.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=2.0, imu_hz=200.0))
        d = diff_bags(a, b)
        rate_changes = [c for c in d.topic_changes if c.kind == "rate" and c.topic == "/imu/data"]
        assert rate_changes, "expected a rate change on /imu/data"
        assert rate_changes[0].a_value < rate_changes[0].b_value

    def test_small_rate_wobble_not_flagged(self, tmp_dir):
        # A ~5% rate difference is below the 10% threshold — should be ignored.
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=2.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=2.0, imu_hz=104.0))
        d = diff_bags(a, b)
        rate_changes = [c for c in d.topic_changes if c.kind == "rate" and c.topic == "/imu/data"]
        assert not rate_changes

    def test_duration_and_count_deltas(self, tmp_dir):
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=2.0, imu_hz=100.0))
        d = diff_bags(a, b)
        # B is ~1s longer and has more messages.
        assert d.duration_delta_sec > 0.5
        assert d.message_count_delta > 0

    def test_missing_baseline_raises(self, tmp_dir):
        b = tmp_dir / "b.mcap"
        generate_bag(b, BagConfig(duration_sec=1.0))
        with pytest.raises(FileNotFoundError):
            diff_bags(tmp_dir / "nope.mcap", b)

    def test_missing_candidate_raises(self, tmp_dir):
        a = tmp_dir / "a.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0))
        with pytest.raises(FileNotFoundError):
            diff_bags(a, tmp_dir / "nope.mcap")

    def test_to_dict_and_json_round_trip(self, tmp_dir):
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=2.0, imu_hz=200.0))
        d = diff_bags(a, b)
        parsed = json.loads(d.to_json())
        assert parsed["bag_a"].endswith("a.mcap")
        assert "summary" in parsed
        assert isinstance(parsed["topic_changes"], list)


class TestDiffAPI:
    def test_diff_endpoint(self, tmp_dir, monkeypatch):
        # Index two bags then hit /api/diff.
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.scanner import scan_path
        from resurrector.ingest.parser import parse_bag

        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, imu_hz=100.0))
        generate_bag(b, BagConfig(duration_sec=2.0, imu_hz=200.0))

        db = tmp_dir / "index.db"
        index = BagIndex(db)
        ids = {}
        for p in (a, b):
            for sf in scan_path(p):
                meta = parse_bag(sf.path).get_metadata()
                ids[p.name] = index.upsert_bag(sf, meta)
        index.close()

        # Point the API at our temp index.
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        import importlib
        from resurrector.dashboard import api as api_mod
        importlib.reload(api_mod)
        from fastapi.testclient import TestClient
        client = TestClient(api_mod.app)

        r = client.get("/api/diff", params={"bag_a_id": ids["a.mcap"], "bag_b_id": ids["b.mcap"]})
        assert r.status_code == 200, r.text
        data = r.json()
        assert data["bag_a"].endswith("a.mcap")
        assert "summary" in data

    def test_diff_endpoint_404_for_missing_bag(self, tmp_dir, monkeypatch):
        from resurrector.ingest.indexer import BagIndex
        db = tmp_dir / "index.db"
        BagIndex(db).close()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        import importlib
        from resurrector.dashboard import api as api_mod
        importlib.reload(api_mod)
        from fastapi.testclient import TestClient
        client = TestClient(api_mod.app)
        r = client.get("/api/diff", params={"bag_a_id": 999, "bag_b_id": 998})
        assert r.status_code == 404


def test_fail_on_change_fails_two_healthy_runs_of_different_length(tmp_dir):
    # Pins the 0.10.0 call (R9): any message-count change is a change, so
    # --fail-on-change fits fixed-length or replayed runs only, and the
    # help text and the ci-gate skill say so. Would catch the skill or the
    # help promising "topic set, types or rates" while counts fail it too.
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    a = generate_bag(tmp_dir / "short.mcap", BagConfig(duration_sec=2.0))
    b = generate_bag(tmp_dir / "long.mcap", BagConfig(duration_sec=3.0))
    r = CliRunner().invoke(app, ["diff", str(a), str(b), "--fail-on-change", "--json", "-"])
    assert r.exit_code == 1
    kinds = {c["kind"] for c in json.loads(r.stdout)["topic_changes"]}
    assert kinds == {"count"}
    help_text = " ".join(CliRunner().invoke(app, ["diff", "--help"], env={"COLUMNS": "200"}).stdout.split())
    assert "message count" in help_text and "different length fail" in help_text


# --- a bag with a damaged part (the fixtures of test_damaged_bags) ---

def _tool(a, b):
    from resurrector.agent import tools

    said = tools.call("compare_bags", {"a": str(a), "b": str(b)})
    return json.dumps(said["error"]) if "error" in said else None


def _python(a, b):
    from resurrector.core.exceptions import UnreadableBagError

    try:
        diff_bags(a, b)
    except UnreadableBagError as e:
        return str(e)


def _cli(*options):
    def run(a, b):
        from typer.testing import CliRunner

        from resurrector.cli.main import app

        said = CliRunner().invoke(app, ["diff", str(a), str(b), *options])
        assert said.exit_code == (1 if said.stderr else 0) and not (said.stderr and said.stdout)
        return said.stderr or None
    return run


def _dashboard(a, b):
    from fastapi.testclient import TestClient

    from resurrector.dashboard.api import app

    client = TestClient(app)
    ids = {p: client.post("/api/bags/upload", params={"filename": p.name}, content=p.read_bytes()).json()["id"] for p in {a, b}}
    said = client.get("/api/diff", params={"bag_a_id": ids[a], "bag_b_id": ids[b]})
    assert said.status_code in (200, 422)
    return None if said.status_code == 200 else json.dumps(said.json())


@pytest.mark.parametrize("ask", [_python, _cli(), _cli("--fail-on-change"), _cli("--json", "-"), _tool, _dashboard],
                         ids=["python", "cli", "cli gate", "cli json", "tool", "dashboard"])
def test_a_damaged_bag_is_an_error_not_no_changes(tmp_path, monkeypatch, ask):
    """Would catch: "No changes" for a bag that doesn't read to its end, as its summary is a good bag's."""
    from tests.test_damaged_bags import damage, write_bag

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    good, bad, worse = (write_bag(tmp_path / f"{n}.mcap") for n in ("good", "bad", "worse"))
    start, _ = damage(bad)
    damage(worse, chunk=3)
    assert ask(good, good) is None
    for a, b in ((good, bad), (bad, good), (bad, bad)):
        said = ask(a, b)
        assert said.count("is damaged") == 1 and f"{start:.3f} s" in said and "bad.mcap" in said and "good.mcap" not in said
    said = ask(bad, worse)
    assert said.count("is damaged") == 2 and "bad.mcap" in said and "worse.mcap" in said


@pytest.mark.parametrize("a, b", [("cut", "cut2"), ("cut", "bad"), ("bad", "cut"), ("bad", "worse")])
@pytest.mark.parametrize("ask", [_python, _cli(), _tool], ids=["python", "cli", "tool"])
def test_two_broken_bags_are_both_named(tmp_path, ask, a, b):
    """Would catch: one bag repaired, and the next run naming the other."""
    from tests.test_damaged_bags import damage, write_bag

    bags = {n: write_bag(tmp_path / f"{n}.mcap") for n in ("cut", "cut2", "bad", "worse")}
    for n in ("cut", "cut2"):
        bags[n].write_bytes(bags[n].read_bytes()[:5000])
    damage(bags["bad"])
    damage(bags["worse"], chunk=3)
    said = ask(bags[a], bags[b])
    assert f"{a}.mcap" in said and f"{b}.mcap" in said


def test_the_agents_comparison_says_how_far_it_is_and_wont_start_what_cant_finish(tmp_path):
    from resurrector.agent import tools
    from tests.test_damaged_bags import write_bag

    ctx = tools.make_context(tmp_path / "out")
    a, b = (str(write_bag(tmp_path / f"{n}.mcap", seconds=600.0)) for n in "ab")
    told = []
    ctx.progress = lambda done, total, _: told.append((done, total))
    assert "error" not in tools.call("compare_bags", {"a": a, "b": b}, ctx)
    assert told and told[-1][1] == 2 * 66_000 and [d for d, _ in told] == sorted(d for d, _ in told)
    ctx.tool_timeout_sec = 0.01
    said = tools.call("compare_bags", {"a": a, "b": b}, ctx)
    assert said["error"]["code"] == "timeout_risk"


@pytest.mark.parametrize("bad, good", [("base", "run"), ("run", "base")])
@pytest.mark.parametrize("fmt", ["html", "md"])
def test_a_report_says_why_it_has_no_diff(tmp_path, bad, good, fmt):
    """Would catch: a report without its diff and exit 0, or no report as the damage is far from its window."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from tests.test_damaged_bags import damage, write_bag

    base, run = (write_bag(tmp_path / f"{n}.mcap") for n in ("base", "run"))
    out = tmp_path / f"r.{fmt}"

    def report():
        said = CliRunner().invoke(app, ["report", str(run), "-s", "0", "-e", "0.5", "--baseline", str(base), "-o", str(out),
                                        "--overwrite", "--json", "-"])
        return said.exit_code, said.stderr, json.loads(said.stdout[said.stdout.index("{\n"):]), out.read_text()

    code, said, found, text = report()
    assert code == 0 and "Not compared" not in said and found["diff"] and found["diff_note"] is None and "Not compared" not in text
    damage(tmp_path / f"{bad}.mcap", chunk=5)
    code, said, found, text = report()
    assert code == 1 and found["diff"] is None and found["topics"]
    for words in (said, found["diff_note"], text):
        assert "Not compared with the baseline" in words and f"{bad}.mcap: its data from" in words


# --- what only one of the two has ---

def _numbers(path, topics):
    """A bag of float64 messages: ``{topic: (its definition, its times in ns)}``."""
    from mcap.writer import Writer

    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        channels = {t: w.register_channel(t, "cdr", w.register_schema("std_msgs/msg/Float64", "ros2msg", text.encode()))
                    for t, (text, _) in topics.items()}
        for t, topic, i in sorted((t, topic, i) for topic, (_, times) in topics.items() for i, t in enumerate(times)):
            w.add_message(channels[topic], 10**18 + t, b"\0\1\0\0" + struct.pack("<d", i), 10**18 + t)
        w.finish()
    return path


@pytest.fixture()
def one_sided(tmp_path, monkeypatch):
    """The same 100 messages of /a and /b; in each of the others, one thing about /a is gone."""
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "out"))
    even, at_once = [i * 10**8 for i in range(100)], [5 * 10**9] * 100
    text = "float64 data"
    return {name: _numbers(tmp_path / f"{name}.mcap", {"/a": (a_text, a_times), "/b": (text, even)}) for name, a_text, a_times in (
        ("whole", text, even), ("again", text, even), ("third", text, even), ("one time", text, at_once), ("no definition", "", even), ("neither", "", at_once))}


GONE = {
    "one time": {("rate", "rate 10.0 Hz → none (100 messages at one time)")},
    "no definition": {("schema", "message definition is in bag A only (same type)")},
}
GONE["neither"] = GONE["one time"] | GONE["no definition"]


@pytest.mark.parametrize("lacks", GONE)
def test_a_rate_or_a_definition_that_only_one_bag_has_is_a_change(one_sided, tmp_path, lacks):
    """Would catch: "No changes: ... rates less than 10% apart", exit 0 with --fail-on-change, for
    100 messages at 10 Hz against 100 at one time, or for a topic no reader can decode any more."""
    from fastapi.testclient import TestClient
    from typer.testing import CliRunner

    from resurrector.agent import tools
    from resurrector.cli.main import app
    from resurrector.core.report import build_incident_report
    from resurrector.dashboard import api

    a, b = one_sided["whole"], one_sided[lacks]
    assert CliRunner().invoke(app, ["scan", str(tmp_path)]).exit_code == 0
    client = TestClient(api.app, base_url="http://localhost")
    ids = {row["path"]: row["id"] for row in client.get("/api/bags").json()}

    def doors(x, y):
        found = {
            "python": diff_bags(x, y).to_dict()["topic_changes"],
            "tool": tools.call("compare_bags", {"a": str(x), "b": str(y)})["topic_changes"],
            "dashboard": client.get(f"/api/diff?bag_a_id={ids[str(x)]}&bag_b_id={ids[str(y)]}").json()["topic_changes"],
            "report": build_incident_report(y, 0, 1, baseline_bag=x)["diff"]["topic_changes"],
        }
        return {door: {(c["kind"], c["detail"]) for c in changes if c["topic"] == "/a"} for door, changes in found.items()}

    assert doors(a, b) == dict.fromkeys(("python", "tool", "dashboard", "report"), GONE[lacks])
    back = doors(b, a)["python"]
    assert {kind for kind, _ in back} == {kind for kind, _ in GONE[lacks]}
    assert all("none (100 messages at one time) → 10.0 Hz" in d or "in bag B only" in d for _, d in back)
    said = CliRunner().invoke(app, ["diff", str(a), str(b), "--fail-on-change"], env={"COLUMNS": "200"})
    assert said.exit_code == 1 and "No changes" not in said.output and all(d in said.output for _, d in GONE[lacks])
    # A fleet with it, in any place, gets a warning: the same guard was in qc.
    others = [one_sided["whole"], one_sided["again"]]
    codes = {{"rate": "rate_anomaly", "schema": "schema_drift_data"}[kind] for kind, _ in GONE[lacks]}
    for fleet in ([*others, b], [b, *others]):
        said = [i for i in run_qc(fleet).fleet_issues if i.topic == "/a"]
        assert {i.code for i in said} == codes and {i.severity for i in said} == {"warning"}, said
        assert ("none (100 messages at one time)" in " ".join(i.message for i in said)) == ("rate_anomaly" in codes)
    if lacks != "no definition":
        ranked = run_qc([*others, one_sided["third"], b], detect_anomalies=True).anomaly_ranking
        assert Path(ranked[0]["bag_path"]).name == b.name and "/a rate 0" in str(ranked[0]), ranked
    assert not [i for i in run_qc(others).fleet_issues if i.topic == "/a"]
    # Neither of the two has it: nothing changed.
    assert not diff_bags(b, b).has_changes and not diff_bags(a, a).has_changes


# --- the rates ---

def test_both_rates_of_every_topic_are_shown(tmp_path):
    """Would catch: 100 against 91 Hz told only as "count 1,000 -> 910", and
    nothing at all where the run is longer by as much."""
    from typer.testing import CliRunner

    from resurrector.cli.main import app
    from tests.test_damaged_bags import write_bag

    a = generate_bag(tmp_path / "a.mcap", BagConfig(duration_sec=2.0, imu_hz=100.0))
    b = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=2.2, imu_hz=100.0 / 1.1))
    diff = diff_bags(a, b)
    imu = {t.topic: t for t in diff.shared_topics}["/imu/data"]
    assert (imu.count_a, imu.count_b) == (200, 200)
    assert imu.rate_a_hz == pytest.approx(100) and imu.rate_b_hz == pytest.approx(100 / 1.1, rel=1e-3)
    assert not [c for c in diff.topic_changes if c.topic == "/imu/data"]  # under 10%
    row = next(x for x in CliRunner().invoke(app, ["diff", str(a), str(b)], env={"COLUMNS": "200"}).stdout.splitlines()
               if "/imu/data" in x and "│" in x)
    assert "100.0" in row and "90.9" in row
    assert diff.to_dict()["shared_topics"] == [vars(t) for t in diff.shared_topics]
    # A topic only one bag has isn't shared; one with a single message has no rate.
    other = diff_bags(a, write_bag(tmp_path / "c.mcap"))
    assert not other.shared_topics
    one = write_bag(tmp_path / "one.mcap", seconds=0.01)
    assert {(t.topic, t.rate_a_hz, t.rate_b_hz) for t in diff_bags(one, one).shared_topics} == {
        ("/a", None, None), ("/b", None, None)}
