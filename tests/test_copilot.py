"""Tests for the 'Ask your bag' grounded copilot — v0.7 Feature B.

All offline. The LLM path is exercised with an injected fake client, and with
the real SDK against a local stand-in for Anthropic's API. Covers:
- Evidence gathering (window clamping, per-topic activity, totals)
- Rule-based summary content (grounded in evidence)
- LLM narrative via injected client
- Fallback when the LLM can't answer, and the note that says why
- What is sent to the API
- Grounding guarantee: the rule-based summary references only evidence facts
"""

from __future__ import annotations

import html
import json
import logging
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from resurrector.core.copilot import (
    ExplainResult,
    explain_time_range,
    gather_evidence,
    summarize_rule_based,
)
from resurrector.core.exceptions import InvalidTimeWindowError
from resurrector.core.report import generate_incident_report
from resurrector.demo.sample_bag import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def bag(tmp_dir):
    p = tmp_dir / "b.mcap"
    generate_bag(p, BagConfig(duration_sec=4.0, imu_hz=100.0))
    return p


class TestWindow:
    @pytest.mark.parametrize("start, end", [(3, 1), (2, 2), (9999, 10000), (-2, -1), (float("nan"), 1)])
    def test_no_time_in_the_window(self, bag, start, end):
        # Would catch: a backwards or empty window explained (and reported)
        # as if messages had arrived at 1,000,000,000 Hz.
        with pytest.raises(InvalidTimeWindowError, match="Pick a window between 0 and"):
            explain_time_range(bag, start, end, use_llm=False)

    def test_one_message_bag(self, tmp_path):
        # A bag of one message has no length, but it can still be reported on.
        path = generate_bag(tmp_path / "one.mcap", BagConfig(
            duration_sec=0.05, imu_hz=20.0, joint_hz=0.0, camera_hz=0.0, lidar_hz=0.0, include_tf=False))
        assert "1 message was" in explain_time_range(path, 0, 0, use_llm=False).narrative
        assert "Hz" not in generate_incident_report(path, 0, 0, fmt="md").content.split("| Topic |")[1].splitlines()[2]


class TestGatherEvidence:
    def test_basic_shape(self, bag):
        ev = gather_evidence(bag, 1.0, 2.0)
        assert ev["window"]["start_sec"] == 1.0
        assert ev["window"]["end_sec"] == 2.0
        assert ev["window"]["duration_sec"] == pytest.approx(1.0, abs=0.01)
        assert ev["totals"]["messages_in_window"] > 0
        assert ev["totals"]["active_topics"] > 0
        assert isinstance(ev["topics"], list)
        assert isinstance(ev["health_issues"], list)

    def test_window_clamped_to_bag(self, bag):
        # Ask for a window past the end; it clamps to the bag duration.
        ev = gather_evidence(bag, 100.0, 200.0)
        assert ev["window"]["end_sec"] <= ev["window"]["bag_duration_sec"] + 0.01
        assert ev["window"]["start_sec"] <= ev["window"]["end_sec"]

    def test_window_without_length_has_no_rates(self, bag):
        # Would catch: one message in a 0 s window reported as 1,000,000,000 Hz.
        # Only the bag's last instant belongs to a window that ends where it starts.
        ev = gather_evidence(bag, 99.0, 99.0)
        assert ev["totals"]["messages_in_window"] > 0
        assert all(t["rate_in_window_hz"] is None for t in ev["topics"])
        assert "Hz" not in summarize_rule_based(ev).splitlines()[1]

    def test_topics_sorted_by_activity(self, bag):
        ev = gather_evidence(bag, 0.0, 4.0)
        counts = [t["count_in_window"] for t in ev["topics"]]
        assert counts == sorted(counts, reverse=True)

    def test_imu_is_active(self, bag):
        ev = gather_evidence(bag, 0.0, 4.0)
        names = {t["topic"] for t in ev["topics"]}
        assert "/imu/data" in names
        imu = next(t for t in ev["topics"] if t["topic"] == "/imu/data")
        # ~100 Hz over 4s ≈ 400 messages.
        assert imu["count_in_window"] > 100

    def test_narrow_window_has_fewer_messages(self, bag):
        wide = gather_evidence(bag, 0.0, 4.0)["totals"]["messages_in_window"]
        narrow = gather_evidence(bag, 1.0, 1.5)["totals"]["messages_in_window"]
        assert narrow < wide


@pytest.fixture(scope="module")
def odd(tmp_path_factory):
    from tests.fixtures.typed_bag import FLOAT, write_typed_bag

    ms = 1_000_000
    times = {
        "/steady": range(0, 20_000 * ms, 10 * ms),
        "/late": range(8_000 * ms, 20_000 * ms, 10 * ms),
        "/dies": range(0, 7_000 * ms, 10 * ms),
        "/pauses": [t for t in range(0, 20_000 * ms, 10 * ms) if not 5_000 * ms < t < 6_500 * ms],
        "/slow": [*range(0, 5_000 * ms, 10 * ms), *range(5_000 * ms, 9_000 * ms, 50 * ms),
                  *range(9_000 * ms, 20_000 * ms, 10 * ms)],
    }
    return write_typed_bag(tmp_path_factory.mktemp("odd") / "odd.mcap", {t: FLOAT for t in times},
                           [(at, topic, {"data": 1.0}) for topic, ats in times.items() for at in ats])


class TestTopicsThatStartStopOrPause:
    """A topic that started inside the window was called "a slowdown", and a
    1.5 s outage was reported without saying when."""

    def test_each_is_named_for_what_it_did(self, odd):
        ev = gather_evidence(odd, 5.0, 9.0)
        by = {t["topic"]: t for t in ev["topics"]}
        assert by["/late"]["starts_sec"] == 8.0 and by["/late"]["rate_in_window_hz"] == pytest.approx(100, abs=1)
        assert by["/dies"]["ends_sec"] == 6.99 and by["/dies"]["rate_in_window_hz"] == pytest.approx(100, abs=1)
        assert (by["/pauses"]["silent_from_sec"], by["/pauses"]["silent_for_sec"]) == (5.0, 1.5)
        assert not {"starts_sec", "ends_sec", "silent_for_sec"} & by["/steady"].keys()
        lines = summarize_rule_based(ev).splitlines()
        assert "/late starts at 8.00s; it has no messages before that." in lines
        assert "⚠ /dies ends at 6.99s; it has no messages after that." in lines
        assert "⚠ /pauses was silent for 1.50s, from 5.00s." in lines
        assert [line for line in lines if "slowdown" in line] == [
            f"⚠ /slow ran at 20.0 Hz here vs {by['/slow']['overall_rate_hz']:.1f} Hz overall — a slowdown in this window."]

    def test_a_silence_that_runs_past_the_window_counts(self, odd):
        by = {t["topic"]: t for t in gather_evidence(odd, 4.0, 6.2)["topics"]}
        assert (by["/pauses"]["silent_from_sec"], by["/pauses"]["silent_for_sec"]) == (5.0, 1.2)
        by = {t["topic"]: t for t in gather_evidence(odd, 5.2, 8.0)["topics"]}
        assert (by["/pauses"]["silent_from_sec"], by["/pauses"]["silent_for_sec"]) == (5.2, 1.3)

    def test_a_finding_says_when(self, odd):
        text = explain_time_range(odd, 3.0, 9.0, use_llm=False).narrative
        assert "time_gaps [/pauses]: Gap of 1500.0ms detected (~149 missing messages), at 5.00s" in text
        md = generate_incident_report(odd, 3.0, 9.0, fmt="md").content
        head = md.split("## Summary")[0]
        assert "**Probable cause:** /dies: Topic ends 13.0s before bag end, and 1 more error" in head
        assert "- time_gaps: Gap of 1500.0ms detected (~149 missing messages), at 5.00s" in head
        assert "| 100.0 Hz (from 8.00s) |" in md and "| 100.0 Hz (until 6.99s) |" in md

    def test_the_agent_tool_says_the_same(self, odd):
        from resurrector.agent import tools

        by = {t["topic"]: t for t in tools.call("explain_window", {"bag": str(odd), "start": 5, "end": 9})["active_topics"]}
        assert by["/late"]["starts_sec"] == 8.0 and by["/late"]["rate_in_window_hz"] == 100
        assert by["/dies"]["ends_sec"] == 6.99 and by["/pauses"]["silent_for_sec"] == 1.5


@pytest.mark.parametrize("window", [(0, 1), (0, 0.5), (3, 4), (3.5, 4.5), (59, 60), (58, 60), (59.3, 60), (57.95, 59.95), (0, 60)])
def test_a_regular_topic_has_one_rate(tmp_path_factory, window):
    """Would catch: 2.0 Hz for a 1 Hz topic in the bag's last second, and 11.0
    for 10 Hz: the last message was counted, and not the time after it."""
    from tests.fixtures.typed_bag import FLOAT, write_typed_bag

    path = tmp_path_factory.getbasetemp() / "regular.mcap"
    hz = {"/one": 1.0, "/ten": 10.0, "/three": 3.0, "/late_phase": 10.0}
    if not path.exists():
        write_typed_bag(path, {t: FLOAT for t in hz}, [
            (round((i / rate + (0.05 if t == "/late_phase" else 0)) * 1e9), t, {"data": 1.0})
            for t, rate in hz.items() for i in range(int(60 * rate) + (t != "/late_phase"))])
    found = {t["topic"]: t["rate_in_window_hz"] for t in gather_evidence(path, *window)["topics"]}
    assert found == {t: pytest.approx(rate, rel=1e-3) for t, rate in hz.items() if t in found}
    assert {"/ten", "/three", "/late_phase"} <= found.keys()


class TestRuleBasedSummary:
    def test_mentions_window_and_counts(self, bag):
        ev = gather_evidence(bag, 1.0, 2.0)
        text = summarize_rule_based(ev)
        assert "1.00s" in text or "1.0" in text
        assert "messages were recorded" in text
        # The most-active topic should be named.
        assert ev["topics"][0]["topic"] in text

    def test_grounded_only_in_evidence(self, bag):
        # Every topic named in the summary must exist in the evidence — the
        # grounding guarantee. (Rule-based can't hallucinate by construction;
        # this pins it.)
        ev = gather_evidence(bag, 0.0, 4.0)
        text = summarize_rule_based(ev)
        evidence_topics = {t["topic"] for t in ev["topics"]}
        evidence_topics |= set(ev["totals"]["silent_topics"])
        import re
        mentioned = set(re.findall(r"/[\w/]+", text))
        # Any slash-prefixed token in the prose must be a real bag topic.
        assert mentioned <= evidence_topics

    def test_no_health_issues_line(self, bag):
        ev = gather_evidence(bag, 0.0, 4.0)
        ev["health_issues"] = []
        text = summarize_rule_based(ev)
        assert "No health findings" in text


class _FakeContentBlock:
    def __init__(self, text):
        self.text = text


class _FakeResponse:
    def __init__(self, text):
        self.content = [_FakeContentBlock(text)]


class _FakeAnthropic:
    """Minimal stand-in for anthropic.Anthropic that records the prompt."""
    def __init__(self):
        self.last_system = None
        self.last_user = None
        self.messages = self

    def create(self, model, max_tokens, system, messages):
        self.last_system = system
        self.last_user = messages[0]["content"]
        return _FakeResponse("The robot's IMU slowed in this window.")


class TestExplainTimeRange:
    def test_rule_based_when_no_llm(self, bag):
        result = explain_time_range(bag, 1.0, 2.0, use_llm=False)
        assert isinstance(result, ExplainResult)
        assert result.source == "rule_based"
        assert result.evidence["totals"]["messages_in_window"] > 0
        assert result.narrative

    def test_llm_path_with_injected_client(self, bag):
        fake = _FakeAnthropic()
        result = explain_time_range(bag, 1.0, 2.0, use_llm=True, client=fake)
        assert result.source == "llm"
        assert "IMU slowed" in result.narrative
        # The evidence JSON must have been handed to the model (grounding).
        assert "Evidence JSON" in fake.last_user
        assert "only state facts present" in fake.last_system

    def test_graceful_fallback_when_client_raises(self, bag):
        class Boom:
            def __init__(self):
                self.messages = self

            def create(self, **kwargs):
                raise RuntimeError("api down")

        result = explain_time_range(bag, 1.0, 2.0, use_llm=True, client=Boom())
        # Falls back to the deterministic summary; never raises, and says so.
        assert result.source == "rule_based"
        assert result.narrative == summarize_rule_based(result.evidence)
        assert result.note == "No AI summary: the request failed (RuntimeError)."

    def test_result_to_dict_round_trips(self, bag):
        result = explain_time_range(bag, 0.0, 4.0, use_llm=False)
        d = result.to_dict()
        assert set(d.keys()) >= {"narrative", "source", "start_sec", "end_sec", "evidence"}


class _Answer:
    """A client whose one answer has this text and stop reason."""
    def __init__(self, text, stop_reason):
        self.messages = self
        self.answer = type("R", (), {"content": [_FakeContentBlock(text)] if text else [], "stop_reason": stop_reason})

    def create(self, **kwargs):
        return self.answer


class TestWhatIsSent:
    def test_the_file_name_and_no_path(self, tmp_path):
        # Would catch: the home folder (a person's name) in every request.
        home = tmp_path / "jane.doe" / "acme robot"
        home.mkdir(parents=True)
        path = generate_bag(home / "run 7.mcap", BagConfig(duration_sec=1.0))
        fake = _FakeAnthropic()
        result = explain_time_range(path, 0, 1, client=fake)
        assert '"bag_path": "run 7.mcap"' in fake.last_user
        for part in ("jane.doe", "acme robot", str(tmp_path)):
            assert part not in fake.last_user
        assert result.evidence["bag_path"] == str(path)  # the caller's own copy keeps it

    def test_no_path_in_the_reason_health_is_missing(self, tmp_path, monkeypatch):
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.exceptions import UnreadableBagError
        home = tmp_path / "jane.doe"
        home.mkdir()
        path = generate_bag(home / "run.mcap", BagConfig(duration_sec=1.0))

        def broken(self, *a, **k):
            raise UnreadableBagError(str(path), ValueError("x"), why=f"run: mcap recover {path} -o fixed.mcap")
        monkeypatch.setattr(BagFrame, "health_report", broken)
        fake = _FakeAnthropic()
        explain_time_range(path, 0, 1, client=fake)
        assert "mcap recover run.mcap" in fake.last_user and "jane.doe" not in fake.last_user


class TestWhyThereIsNoAISummary:
    def test_health_that_could_not_be_checked_is_not_a_clean_bill(self, bag, monkeypatch):
        # Would catch: "No health findings overlap this window" for a bag
        # whose health check stopped at damage elsewhere.
        from resurrector.core.bag_frame import BagFrame
        from resurrector.core.exceptions import UnreadableBagError

        def broken(self, *a, **k):
            raise UnreadableBagError(str(bag), ValueError("x"), why="it is damaged from 3.0 to 3.5 s")
        monkeypatch.setattr(BagFrame, "health_report", broken)
        said = "Health wasn't checked: that takes the whole bag, and it is damaged from 3.0 to 3.5 s"
        assert explain_time_range(bag, 1, 2, use_llm=False).narrative.splitlines()[-1] == said
        for fmt in ("md", "html"):
            text = html.unescape(generate_incident_report(bag, 1, 2, fmt=fmt, include_thumbnail=False).content)
            assert text.count(said) == 2 and "No health findings" not in text and "no health finding overlaps" not in text

    @pytest.mark.parametrize("text, stop, note", [
        ("I can't help.", "refusal", "No AI summary: {m} declined to write one for this window."),
        ("", "end_turn", "No AI summary: {m} sent an empty answer."),
        ("", "max_tokens", "No AI summary: {m} sent an empty answer."),
    ])
    def test_an_answer_without_a_summary(self, bag, text, stop, note):
        # Would catch: an empty card, or a refusal shown as the explanation.
        result = explain_time_range(bag, 1, 2, client=_Answer(text, stop), model="a-model")
        assert (result.source, result.note) == ("rule_based", note.format(m="a-model"))
        assert result.narrative == summarize_rule_based(result.evidence)

    def test_a_summary_cut_short_says_so(self, bag):
        result = explain_time_range(bag, 1, 2, client=_Answer("The IMU ran at", "max_tokens"))
        assert (result.source, result.narrative) == ("llm", "The IMU ran at")
        assert result.note == "The AI summary is cut off: it reached its length limit."

    def test_the_extra_is_missing(self, bag, monkeypatch):
        monkeypatch.setitem(sys.modules, "anthropic", None)
        monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-secret")
        asked = explain_time_range(bag, 1, 2, use_llm=True)
        assert asked.source == "rule_based" and "copilot" in asked.note and "install" in asked.note
        # Nobody asked: a key kept for other tools is no reason for a complaint.
        monkeypatch.setattr("resurrector.core.copilot._sdk_installed", lambda: False)
        assert explain_time_range(bag, 1, 2).note is None

    def test_no_key(self, bag, monkeypatch, tmp_path):
        pytest.importorskip("anthropic")
        for name in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_PROFILE"):
            monkeypatch.delenv(name, raising=False)
        for name in ("HOME", "USERPROFILE", "XDG_CONFIG_HOME", "ANTHROPIC_CONFIG_DIR"):
            monkeypatch.setenv(name, str(tmp_path))
        asked = explain_time_range(bag, 1, 2, use_llm=True)
        assert (asked.source, asked.note) == (
            "rule_based", "No AI summary: set ANTHROPIC_API_KEY to your Anthropic API key.")
        assert explain_time_range(bag, 1, 2).note is None


@pytest.fixture
def api_stub(monkeypatch):
    """Anthropic's API on this machine: ``stub.reply = (status, body)``."""
    pytest.importorskip("anthropic")

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            server.requests.append(self.rfile.read(int(self.headers["Content-Length"])).decode())
            time.sleep(server.wait)
            status, body = server.reply
            data = json.dumps(body).encode()
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except OSError:
                pass  # the client stopped waiting

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.requests, server.wait = [], 0
    server.reply = 200, {
        "id": "msg_1", "type": "message", "role": "assistant", "model": "m", "stop_reason": "end_turn",
        "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 1},
        "content": [{"type": "text", "text": "The IMU slowed."}]}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("ANTHROPIC_BASE_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-secret")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    yield server
    server.shutdown()
    server.server_close()


class TestWithTheRealSDK:
    def test_a_key_is_enough(self, bag, api_stub):
        result = explain_time_range(bag, 1, 2)
        assert (result.source, result.narrative, result.note) == ("llm", "The IMU slowed.", None)
        assert len(api_stub.requests) == 1 and str(bag.parent) not in api_stub.requests[0]

    @pytest.mark.parametrize("status, words", [
        (401, "Anthropic didn't accept the API key. Check ANTHROPIC_API_KEY."),
        (403, "this API key isn't allowed to use claude-"),
        (404, "isn't available to this API key."),
        (429, "your Anthropic rate limit is used up for now."),
        (400, "Anthropic refused the request (HTTP 400): Your credit balance is too low."),
        (529, "Anthropic's API has a problem (HTTP 529)."),
    ])
    def test_each_refused_request_says_why(self, bag, api_stub, caplog, status, words):
        # Would catch: a rejected key that looks like "no AI set up" (DM-22).
        api_stub.reply = status, {"type": "error", "error": {"type": "x", "message": "Your credit balance is too low."}}
        with caplog.at_level(logging.WARNING, logger="resurrector.core.copilot"):
            result = explain_time_range(bag, 1, 2)
        assert result.source == "rule_based" and result.narrative == summarize_rule_based(result.evidence)
        assert result.note.startswith("No AI summary: ") and words in result.note
        assert result.note in caplog.text and "sk-ant" not in caplog.text + result.note

    def test_no_connection_and_no_answer(self, bag, api_stub, monkeypatch):
        monkeypatch.setattr("resurrector.core.copilot._LLM_TIMEOUT_SEC", 0.2)
        api_stub.wait = 1
        assert "didn't answer within" in explain_time_range(bag, 1, 2).note
        monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
        assert explain_time_range(bag, 1, 2).note == (
            "No AI summary: Anthropic's API couldn't be reached. Check the internet connection.")

    def test_report_and_command_line_say_why(self, bag, api_stub, tmp_path):
        from typer.testing import CliRunner
        from resurrector.cli.main import app
        api_stub.reply = 401, {"type": "error", "error": {"type": "authentication_error", "message": "invalid x-api-key"}}
        note = "No AI summary: Anthropic didn't accept the API key. Check ANTHROPIC_API_KEY."
        for name, mark in (("r.md", f"## Summary (rule-based)\n\n*{note}*"), ("r.html", note)):
            out = tmp_path / name
            r = CliRunner().invoke(app, ["report", str(bag), "-s", "1", "-e", "2", "--llm", "-o", str(out)])
            assert r.exit_code == 0 and note in r.stderr
            assert mark in html.unescape(out.read_text(encoding="utf-8"))
        asked = len(api_stub.requests)
        r = CliRunner().invoke(app, ["report", str(bag), "-s", "1", "-e", "2", "-o", str(tmp_path / "r.md"), "--overwrite"])
        assert r.exit_code == 0 and len(api_stub.requests) == asked, "without --llm nothing is sent"
        assert "No AI summary" not in r.stderr + (tmp_path / "r.md").read_text(encoding="utf-8")


class TestExplainAPI:
    def test_other_pages_answer_while_the_model_writes(self, tmp_path, monkeypatch, api_stub):
        # Would catch: every page of the dashboard waiting for Anthropic's API (DM-22).
        from fastapi.testclient import TestClient
        from resurrector.dashboard import api as api_mod
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.parser import parse_bag
        from resurrector.ingest.scanner import scan_path
        db = tmp_path / "index.db"
        index = BagIndex(db)
        [sf] = scan_path(generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=1.0)))
        bag_id = index.upsert_bag(sf, parse_bag(sf.path).get_metadata())
        index.close()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        api_stub.wait = 3
        for what in ("explain", "report"):
            api_stub.requests.clear()
            got = {}
            with TestClient(api_mod.app) as client:
                asked = threading.Thread(target=lambda: got.update(
                    r=client.get(f"/api/bags/{bag_id}/{what}", params={"start_sec": 0, "end_sec": 1})))
                asked.start()
                while not api_stub.requests:
                    time.sleep(0.01)
                    assert asked.is_alive()
                assert client.get("/api/bags").status_code == 200
                assert asked.is_alive(), f"/api/bags waited for {what}"
                asked.join()
            assert got["r"].status_code == 200 and "The IMU slowed." in got["r"].text

    def test_explain_endpoint(self, tmp_dir, monkeypatch):
        from resurrector.ingest.indexer import BagIndex
        from resurrector.ingest.scanner import scan_path
        from resurrector.ingest.parser import parse_bag

        p = tmp_dir / "b.mcap"
        generate_bag(p, BagConfig(duration_sec=3.0, imu_hz=100.0))
        db = tmp_dir / "index.db"
        index = BagIndex(db)
        bag_id = None
        for sf in scan_path(p):
            bag_id = index.upsert_bag(sf, parse_bag(sf.path).get_metadata())
        index.close()

        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        # Ensure no real API key is picked up — force rule-based.
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        import importlib
        from resurrector.dashboard import api as api_mod
        importlib.reload(api_mod)
        from fastapi.testclient import TestClient
        client = TestClient(api_mod.app)

        r = client.get(
            f"/api/bags/{bag_id}/explain",
            params={"start_sec": 0.5, "end_sec": 1.5},
        )
        assert r.status_code == 200, r.text
        data = r.json()
        assert data["source"] == "rule_based"
        assert data["evidence"]["totals"]["messages_in_window"] > 0
