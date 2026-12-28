"""What a health check has to know of the file and of the recording around it: a
clock that was set back, the files before and after this one, two channels of one
topic, topics that are left out, a file without an index.
"""

from __future__ import annotations

import json

import numpy as np
import pytest
from fastapi.testclient import TestClient
from mcap.reader import make_reader
from mcap.writer import Writer
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.dashboard import api
from resurrector.ingest import fast_mcap, parser
from resurrector.ingest.health_check import HealthChecker, HealthConfig, Severity
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path
from tests.test_health_detection import FILES, SEC, T0, every, silent, write_bag
from tests.test_health_loss import jitter

TOPICS = {"/imu": every(100, 60), "/lidar": every(10, 60), "/cam": every(30, 60)}


def bag_of(path, topics: dict[str, np.ndarray], log_time=lambda t: t, **writer):
    """A bag of these topics, written in the order of ``topics``' times, each with the log time ``log_time`` gives."""
    rows = sorted((int(t), topic) for topic, times in topics.items() for t in times)
    return write_bag(path, [(topic, log_time(t), None) for t, topic in rows], **writer)


def warned(issues) -> list:
    return [i for i in issues if i.severity is not Severity.INFO]


class TestAClockSetBack:
    """By a second to a day, halfway. Would catch: "Gap", "rose to 212Hz" and thousands of missing messages on every
    topic, and after it a lidar that really stops without a word of its own."""

    @staticmethod
    def set_back(by_sec):
        return lambda t: t if t < T0 + 30 * SEC else t - by_sec * SEC

    @pytest.mark.parametrize("kind", FILES)
    @pytest.mark.parametrize("by_sec", [5, 45, 3600])
    def test_costs_no_topic_anything(self, tmp_path, kind, by_sec):
        r = BagFrame(bag_of(tmp_path / "b.mcap", TOPICS, self.set_back(by_sec), **FILES[kind])).health_report()
        (step,) = warned(r.issues)
        assert (step.topic, step.check_name, step.severity) == (None, "timestamp_ordering", Severity.ERROR)
        assert {t: th.score for t, th in r.topic_scores.items()} == dict.fromkeys(TOPICS, 100) and r.score == 95

    @pytest.mark.parametrize("kind", FILES)
    def test_hides_no_loss_after_it(self, tmp_path, kind):
        topics = {**TOPICS, "/lidar": silent(TOPICS["/lidar"], 40, 50)}
        r = BagFrame(bag_of(tmp_path / "b.mcap", topics, self.set_back(20), **FILES[kind])).health_report()
        (gap,) = warned(r.topic_scores["/lidar"].issues)
        assert gap.severity is Severity.ERROR and gap.details["estimated_missing"] == 100
        assert gap.start_time_sec == pytest.approx(T0 / SEC + 20, abs=0.2)  # the log time in the file
        assert r.topic_scores["/imu"].score == r.topic_scores["/cam"].score == 100

    def test_whole_topics_at_once(self):
        """``run_all_checks`` gets each topic's times and not their order in the file."""
        back = self.set_back(20)
        times = {t: np.array([back(int(x)) for x in v]) for t, v in TOPICS.items()}
        times["/lidar"] = np.array([back(int(x)) for x in silent(TOPICS["/lidar"], 40, 50)])
        r = HealthChecker().run_all_checks(times, None, T0, T0 + 40 * SEC)
        assert [i.topic for i in warned(r.issues)] == ["/lidar", None] or [i.topic for i in warned(r.issues)] == [None, "/lidar"]
        assert (r.topic_scores["/imu"].score, r.topic_scores["/cam"].score) == (100, 100)


@pytest.fixture()
def split(tmp_path):
    """Three files of 20 s. The lidar is silent from 25 to 45 s, the camera dies at 15 s and the gps starts at 50 s."""
    folder = tmp_path / "trip"
    folder.mkdir()
    topics = {"/imu": every(100, 60), "/lidar": silent(every(10, 60), 25, 45), "/cam": every(30, 15), "/gps": every(5, 10, 50)}
    for k in range(3):
        lo, hi = T0 + 20 * k * SEC, T0 + 20 * (k + 1) * SEC
        bag_of(folder / f"trip_{k}.mcap", {t: v[(v >= lo) & (v < hi)] for t, v in topics.items()}, chunk_size=4096)
    (folder / "metadata.yaml").write_text(
        "rosbag2_bagfile_information:\n  version: 5\n  storage_identifier: mcap\n  relative_file_paths:\n"
        + "".join(f"    - trip_{k}.mcap\n" for k in range(3)))
    return folder


def test_a_file_of_a_split_recording_knows_the_others(split):
    """Would catch: a lidar silent for 15 of a file's 20 s called "Topic ends early", and in the next file
    "starts 5.0s after bag start", a warning, with "Start all nodes before recording begins"."""
    first, middle, last = (BagFrame(split / f"trip_{k}.mcap").health_report() for k in range(3))
    for r, missing in ((middle, 150), (last, 50)):
        (gap,) = warned(r.topic_scores["/lidar"].issues)
        assert gap.severity is Severity.ERROR and gap.check_name == "time_gaps"
        assert gap.details["estimated_missing"] == pytest.approx(missing, abs=1)
        assert not any("Start all nodes" in a for a in r.recommendations) or r is last
    assert first.topic_scores["/lidar"].issues == []
    assert "ends 5.0s before bag end" in first.topic_scores["/cam"].issues[0].message  # in no later file
    assert "starts 10.0s after bag start" in last.topic_scores["/gps"].issues[0].message  # nor in an earlier one


class TestRecorderPauses:
    @pytest.mark.parametrize("kind", FILES)
    def test_a_sensor_outage_spanning_two_pauses_counts_only_the_time_recorded(self, tmp_path, kind):
        topics = {t: silent(silent(times, 10, 15), 20, 25) for t, times in TOPICS.items()}
        topics["/lidar"] = silent(TOPICS["/lidar"], 10, 25)
        topics["/accel"] = silent(every(100, 60), 10, 25)
        path = bag_of(tmp_path / "pauses.mcap", topics, **FILES[kind])
        for r in (BagFrame(path).health_report(), BagFrame(path).time_slice(5, 35).health_report(),
                  HealthChecker().run_all_checks(topics, None, T0, T0 + 60 * SEC)):
            [gap] = r.topic_scores["/lidar"].issues
            assert gap.details["estimated_missing"] == 50
            [accel] = r.topic_scores["/accel"].issues
            assert accel.details["estimated_missing"] == 500
            assert (gap.start_time_ns, gap.end_time_ns) == (T0 + 9_900_000_000, T0 + 25 * SEC)
            assert len([i for i in r.issues if "jump_sec" in i.details]) == 2

    def test_shared_pauses_do_not_become_sensor_faults_past_the_display_limit(self):
        count = 110
        topics = {}
        for topic, hz in [("/a", 100), ("/b", 50)]:
            times = every(hz, 10 * count)
            at = (times - T0) % (10 * SEC)
            topics[topic] = times[(at < 3 * SEC) | (at >= 5 * SEC)]
        report = HealthChecker().run_all_checks(topics, None, T0, T0 + 10 * count * SEC)
        assert len(report.errors) == count
        assert {th.score for th in report.topic_scores.values()} == {100}
        assert all(i.topic is None and "came late" not in i.message for i in report.issues)


class TestIgnoredTopics:
    def test_ignoring_every_topic_after_a_clock_reset(self, tmp_path):
        bag = bag_of(tmp_path / "clock.mcap", TOPICS, TestAClockSetBack.set_back(5))
        report = BagFrame(bag).health_report(HealthConfig(ignore_topics=list(TOPICS)))
        assert report.score == 0 and not report.topic_scores
        assert any("no messages" in i.message for i in report.errors)

    def test_show_that_the_recorder_ran(self, tmp_path):
        """Would catch: two dead sensors told as one pause of the recorder, as /contact, which had
        messages all the while, is on the list of topics to ignore."""
        contact = np.sort(np.concatenate([every(0.6, 60), every(20, 10, 20)]))
        bag = bag_of(tmp_path / "b.mcap", {
            "/imu": silent(every(100, 60), 20, 30), "/lidar": silent(every(10, 60), 20, 30), "/contact": contact})
        for config in (None, HealthConfig(ignore_topics=["/contact"])):
            r = BagFrame(bag).health_report(config)
            assert {i.topic for i in warned(r.issues) if i.severity is Severity.ERROR} == {"/imu", "/lidar"}, config


def two_channels(path, **writer):
    """A 20 Hz topic of each of two nodes, half an interval apart: 40 messages a second."""
    times = every(40, 120)
    return write_bag(path, [("/tf", int(t), None) for t in times],
                     channels={"/tf": [k % 2 for k in range(len(times))]}, **writer)


@pytest.mark.parametrize("kind", ["chunked", "uncompressed"])
def test_two_channels_of_a_topic_are_one_in_the_sample(tmp_path, monkeypatch, kind):
    """Would catch: a chunk's messages of the second channel after all of the first one's, and
    a topic of 40 messages a second judged by the 20 of one node."""
    bag = two_channels(tmp_path / "b.mcap", **FILES[kind])
    by_index, sizes = parse_bag(bag).sampled_timing()["/tf"]
    monkeypatch.setattr(parser.fast_mcap, "has_message_index", lambda summary: False)
    by_reading, same_sizes = parse_bag(bag).sampled_timing()["/tf"]
    assert {int(x) for run in by_index for x in run} == {SEC // 40}
    assert [r.tolist() for r in by_index] == [r.tolist() for r in by_reading] and {*sizes} == {*same_sizes} == {12}


@pytest.mark.parametrize("per_chunk", [1, 2, 10])
def test_a_channel_between_two_messages_is_no_part_of_a_size(tmp_path, per_chunk):
    """Some writers repeat the channels and schemas in every chunk. Would catch: "Message size drifts, never by
    much at once (12 to 12 bytes, median: 3104 bytes)", as /b's definition follows each message of /a."""
    with open(tmp_path / "b.mcap", "wb") as f:
        w = Writer(f, chunk_size=1 << 30)
        w.start(profile="ros2", library="test")
        chunk, ids = w._Writer__chunk_builder, {}
        for topic, comment in (("/a", b""), ("/b", b"# comment\n" * 300)):
            schema = w.register_schema(f"std_msgs/msg/Float64{topic[1]}", "ros2msg", comment + b"float64 data\n")
            ids[topic] = schema, w.register_channel(topic, "cdr", schema)
        for i, t in enumerate(every(50, 60).tolist()):
            for topic, (schema, channel) in ids.items():
                if i % per_chunk == 0:
                    chunk.add_schema(w._Writer__schemas[schema])
                    chunk.add_channel(w._Writer__channels[channel])
                w.add_message(channel, t, b"\0\1\0\0" + bytes(8 if topic == "/a" else 4000), t)
            if i % per_chunk == per_chunk - 1:
                w._Writer__finalize_chunk()
        w.finish()
    r = BagFrame(tmp_path / "b.mcap").health_report()
    assert r.issues == [] and r.score == 100


def test_each_channel_has_the_messages_its_summary_counts(tmp_path):
    """Would catch: a damaged channel id that turns some of a topic's messages into another one's, while the total is right."""
    bag = bag_of(tmp_path / "b.mcap", {"/a": every(10, 20), "/b": every(10, 20, 0.05)}, use_chunking=False)
    raw = bytearray(bag.read_bytes())
    # A message record: opcode 5, its length, the channel id.
    at = raw.index(b"\x05" + (22 + 12).to_bytes(8, "little") + (2).to_bytes(2, "little"))
    raw[at + 9] = 1
    bag.write_bytes(raw)
    result = CliRunner().invoke(app, ["health", str(bag)])
    assert result.exit_code == 1 and "it holds 201 messages of /a where its index counts 200" in " ".join(result.output.split())


@pytest.mark.parametrize("kind", ["chunked", "no index"])
@pytest.mark.parametrize("crcs", [True, False])
def test_the_checksum_note_fits_the_file(tmp_path, kind, crcs):
    """Would catch: "This file stores no chunk checksums" of a file that has them, but no index to its chunks."""
    r = BagFrame(bag_of(tmp_path / "b.mcap", {"/a": every(10, 20)}, enable_crcs=crcs, **FILES[kind])).health_report()
    assert [i.check_name for i in r.issues] == ([] if crcs else ["checksums"])


def test_quiet_topics_are_sampled_in_one_read(tmp_path, monkeypatch):
    """Would catch: 3 s instead of 0.7 s for a robot with 31 topics that are silent most of the time,
    as each of them read the index of every chunk again."""
    burst = every(100, 15)
    topics = {f"/quiet{k}": np.concatenate([burst, T0 + np.array([500, 1000]) * SEC]) for k in range(12)}
    bag = parse_bag(bag_of(tmp_path / "b.mcap", {**topics, "/imu": every(10, 1000)}, chunk_size=4096))
    reads = []
    real = fast_mcap._chunk_index
    monkeypatch.setattr(fast_mcap, "_chunk_index", lambda *a: reads.append(a[2].chunk_start_offset) or real(*a))
    sampled = bag.sampled_timing()
    assert len(sampled) == 13 and all(int(np.median(np.concatenate(sampled[t][0]))) == SEC // 100 for t in topics)
    assert max(map(reads.count, set(reads))) <= 2


class TestAPartOfARecording:
    @pytest.mark.parametrize("kind", ["chunked", "no index"])
    def test_a_short_slice_is_judged_by_the_pace_of_the_whole(self, tmp_path, kind):
        """Would catch: no word of a 10 Hz lidar that has three messages in the second one looks at."""
        lidar = np.concatenate([every(10, 40), every(3, 1, 40), every(10, 19, 41)])
        bf = BagFrame(bag_of(tmp_path / "b.mcap", {"/imu": every(100, 60), "/lidar": lidar}, **FILES[kind]))
        r = bf.time_slice(40, 41).health_report()
        assert warned(r.topic_scores["/lidar"].issues) and r.topic_scores["/lidar"].score < 100
        for a in (5, 20.03, 50):
            assert warned(bf.time_slice(a, a + 1).health_report().issues) == [], a

    def test_a_slice_with_ten_messages_or_more_is_too(self, tmp_path):
        """Would catch: 100 and no word for 3 s in which every second message of a 10 Hz lidar is lost."""
        lidar = np.concatenate([every(10, 30), every(5, 3, 30), every(10, 27, 33)])
        bf = BagFrame(bag_of(tmp_path / "b.mcap", {"/imu": every(100, 60), "/lidar": lidar}))
        (drop,) = warned(bf.time_slice(30, 33).health_report().topic_scores["/lidar"].issues)
        assert "dropped to 5.0Hz (expected ~10.0Hz)" in drop.message

    def test_a_slice_with_its_own_rate_is_not_judged_by_the_whole(self, tmp_path):
        """A camera at 10 Hz for 20 s of its 60, else at 30: within those it is a steady 10 Hz topic. Would catch: not
        a word of that it has 23 Hz on average."""
        cam = np.concatenate([every(30, 20), every(10, 20, 20), every(30, 20, 40)])
        bf = BagFrame(bag_of(tmp_path / "b.mcap", {"/imu": every(100, 60), "/cam": jitter(cam)}, chunk_size=4096))
        part = bf.time_slice(22, 38).health_report().topic_scores["/cam"]
        assert part.score == 100
        assert [i.message for i in part.issues] == [
            "~10.0Hz in this part of the recording, and ~23.3Hz on average over all of it"]
        (drop,) = warned(bf.time_slice(10, 40).health_report().topic_scores["/cam"].issues)
        assert "dropped to 10.0Hz" in drop.message or "rose to 30" in drop.message


@pytest.mark.parametrize("change, check", [
    (lambda topics: ({t: silent(v, 20, 30) for t, v in topics.items()}, lambda t: t), "timestamp_ordering"),
    (lambda topics: (topics, TestAClockSetBack.set_back(20)), "timestamp_ordering"),
], ids=["all silent", "clock set back"])
def test_a_fault_of_the_whole_bag_shows_in_every_view(tmp_path, monkeypatch, change, check):
    """Would catch: the dashboard's list of checks all at 100 and passed, over a report that scores 80
    for ten seconds in which nothing was recorded."""
    topics, log_time = change(TOPICS)
    bag = bag_of(tmp_path / "b.mcap", topics, log_time, chunk_size=4096)
    monkeypatch.setattr(api, "_db_path", str(tmp_path / "index.db"), raising=False)
    index = BagIndex(tmp_path / "index.db")
    bag_id = index.upsert_bag(scan_path(bag)[0], parse_bag(bag).get_metadata())
    index.close()
    monkeypatch.setattr(api, "_get_index", lambda: BagIndex(tmp_path / "index.db"))
    shown = TestClient(api.app, base_url="http://localhost").get(f"/api/bags/{bag_id}/health").json()
    (row,) = [c for c in shown["checks"] if c["check"] == check]
    report = BagFrame(bag).health_report()
    assert row["score"] == shown["score"] == report.score < 100 and row["passed"] is False and row["issue_count"] >= 1

    said = report.issues[0].message
    assert said in [i["message"] for i in shown["issues"]]
    assert tools.call("health_check", {"bag": str(bag)})["issues"][0]["message"] == said
    (in_cli,) = json.loads(CliRunner().invoke(app, ["health", str(bag), "--format", "json"]).stdout).values()
    assert in_cli["issues"][0]["message"] == said and in_cli["score"] == report.score


class TestWhatIsNoClockSetBack:
    """Messages older than those before them have other reasons, too."""

    @staticmethod
    def steps(bag) -> list:
        return [i for i in BagFrame(bag).health_report().issues if "clock" in i.message and "back" in i.message]

    @pytest.mark.parametrize("kind", FILES)
    def test_a_queue_of_one_topic(self, tmp_path, kind):
        """Ten lidar messages were written 5 s late, one after the other."""
        rows = sorted((int(t), topic) for topic, v in TOPICS.items() for t in v)
        late = [r for r in rows if r[1] == "/lidar" and T0 + 20 * SEC <= r[0] < T0 + 21 * SEC]
        rest = [r for r in rows if r not in late]
        at = next(k for k, r in enumerate(rest) if r[0] >= T0 + 26 * SEC)
        rows = [*rest[:at], *late, *rest[at:]]
        assert len(late) == 10
        assert not self.steps(write_bag(tmp_path / "b.mcap", [(topic, t, None) for t, topic in rows], **FILES[kind]))

    def test_the_times_of_one_topic_of_three(self):
        """``run_all_checks``: a driver whose own times step back, while the others go on."""
        times = {t: v.copy() for t, v in TOPICS.items()}
        times["/lidar"][300:] -= 20 * SEC
        r = HealthChecker().run_all_checks(times, None, T0, T0 + 60 * SEC)
        assert {t for t, th in r.topic_scores.items() if th.score < 100} == {"/lidar"}
        assert not any(i.topic is None and i.severity is Severity.ERROR for i in r.issues)


class TestAClockSetBackLate:
    @pytest.mark.parametrize("n", [5, 12, 19])
    def test_just_before_the_end(self, tmp_path, n):
        """The last few messages are from after it. Would catch: a step that is seen from 20 messages on only."""
        rows = sorted((int(t), topic) for topic, v in TOPICS.items() for t in v)
        rows = [(topic, t - 45 * SEC if k >= len(rows) - n else t, None) for k, (t, topic) in enumerate(rows)]
        (step,) = [i for i in warned(BagFrame(write_bag(tmp_path / "b.mcap", rows)).health_report().issues)]
        assert (step.topic, step.severity) == (None, Severity.ERROR)

    def test_before_a_topic_begins(self):
        """``run_all_checks``: the clock went back an hour. A topic with messages from after that only
        began 35 s after the others, and not an hour before them."""
        back = TestAClockSetBack.set_back(3600)
        times = {t: np.array([back(int(x)) for x in v]) for t, v in {**TOPICS, "/gps": every(5, 25, 35)}.items()}
        first, last = (f(int(f(v)) for v in times.values()) for f in (min, max))
        (late,) = warned(HealthChecker().run_all_checks(times, None, first, last).topic_scores["/gps"].issues)
        assert "starts 35.0s after bag start" in late.message

    def test_takes_the_stamps_with_it(self, tmp_path):
        """header.stamp comes from the same clock: the messages aren't 20 s older than their log times say."""
        back = TestAClockSetBack.set_back(20)
        rows = sorted((int(t), topic) for topic, v in TOPICS.items() for t in v)
        bag = write_bag(tmp_path / "b.mcap", [(topic, back(t), back(t) - SEC // 1000) for t, topic in rows],
                        stamped=tuple(TOPICS))
        (step,) = warned(BagFrame(bag).health_report().issues)
        assert (step.topic, step.check_name) == (None, "timestamp_ordering")


class TestTheSample:
    """What a topic's pace is read from."""

    def test_ends_where_the_times_step_back(self):
        """Two pieces of a topic, the later one stored first. Would catch: both as one run, and the 9 s
        between them as an interval."""
        t = np.concatenate([every(100, 1, 10), every(100, 1)])
        runs, _ = parser._runs_of([(t, np.ones(len(t), dtype=np.int64))])
        assert [len(r) for r in runs] == [99, 99] and {int(x) for r in runs for x in r} == {SEC // 100}

    def test_of_a_window_with_many_messages_reads_no_more_than_it_needs(self, tmp_path, monkeypatch):
        """20,000 messages in 300 chunks, of which the first 200 are asked for."""
        bag = write_bag(tmp_path / "b.mcap", [("/a", int(t), None) for t in every(2000, 10)], chunk_size=4096)
        read = []
        one_chunk = fast_mcap._chunk_index
        monkeypatch.setattr(fast_mcap, "_chunk_index", lambda fd, summary, ci, topics: read.append(1) or one_chunk(fd, summary, ci, topics))
        with open(bag, "rb") as f:
            summary = parser._summary(f, parser._reader(f))
            assert len(summary.chunk_indexes) > 100
            ((times, _),) = fast_mcap.timing_in_windows(f, summary, {"/a": [(T0, T0 + 10 * SEC)]}, 200)["/a"]
        assert len(times) >= 200 and len(read) <= 5

    @pytest.mark.parametrize("kind", FILES)
    def test_a_time_window_without_slice_metadata_only_uses_its_own_messages(self, tmp_path, kind):
        times = np.concatenate([every(100, 10), every(50, 10, 10), every(200, 2, 20)])
        bag = parse_bag(bag_of(tmp_path / "rates.mcap", {"/a": times}, **FILES[kind]))
        for start, end, hz in [(0, 10, 100), (10, 20, 50), (20, 22, 200)]:
            [intervals], sizes = bag.sampled_timing(T0 + start * SEC, T0 + end * SEC)["/a"]
            assert len(sizes) == (end - start) * hz == len(intervals) + 1
            assert np.all(intervals == SEC // hz)
        runs, sizes = bag.sampled_timing(T0 + SEC, T0 + SEC)["/a"]
        assert not runs and not len(sizes)

    def test_a_stopped_clock_does_not_allocate_a_sample_as_large_as_the_topic(self, tmp_path, monkeypatch):
        bag = bag_of(tmp_path / "stopped.mcap", {"/a": np.full(20_000, T0)}, use_chunking=False)
        requested = []
        timing = fast_mcap.Timing
        monkeypatch.setattr(fast_mcap, "Timing", lambda room: requested.append(room) or timing(room))
        [intervals], _ = parse_bag(bag).sampled_timing()["/a"]
        assert max(requested) <= parser._MOST
        assert len(intervals) == parser._MOST - 1 and not intervals.any()

    @pytest.mark.parametrize("start", [0, 30, 58.5])
    def test_of_a_quiet_topic_in_a_slice_is_of_that_slice(self, tmp_path, monkeypatch, start):
        """Sampled by message number, as it is silent most of the time. By the index and by reading, alike."""
        quiet = np.concatenate([every(1000, 2, 0), every(1000, 2, 58)])
        bag = bag_of(tmp_path / "b.mcap", {"/quiet": quiet, "/imu": every(100, 60)}, chunk_size=4096)
        lo = T0 + int(start * SEC)
        by_index = parse_bag(bag).sampled_timing(start_time_ns=lo)["/quiet"]
        monkeypatch.setattr(parser.fast_mcap, "has_message_index", lambda summary: False)
        by_reading = parse_bag(bag).sampled_timing(start_time_ns=lo)["/quiet"]
        assert [r.tolist() for r in by_index[0]] == [r.tolist() for r in by_reading[0]]
        assert sum(len(r) for r in by_index[0]) <= (quiet >= lo).sum()

    def test_begins_with_the_slice_and_not_with_its_chunk(self, tmp_path):
        bag = bag_of(tmp_path / "b.mcap", {"/quiet": np.concatenate([every(1000, 3, 10), every(1000, 2, 58)])})
        with open(bag, "rb") as f:
            summary = make_reader(f).get_summary()
            assert len(summary.chunk_indexes) == 1
            lo, hi = T0 + int(11.5 * SEC), T0 + 70 * SEC
            ((times, sizes),) = fast_mcap.timing_by_count(f, summary, {"/quiet": [(0, 5)]}, lo, hi)["/quiet"]
        assert times.tolist() == [lo + i * 10**6 for i in range(5)] and len(sizes) == 5


@pytest.mark.parametrize("channels, score", [(2, 100), (1, 99)])
def test_a_topic_with_two_publishers_isnt_told_that_it_may_have_two(tmp_path, channels, score):
    """At 20 and 10 Hz, and in step: it looks as if every 4th message were missing. The file says that there are two."""
    rows = sorted([(int(t), 0) for t in every(20, 60)] + [(int(t), 1 % channels) for t in every(10, 60, 0.025)])
    bag = write_bag(tmp_path / "b.mcap", [("/tf", t, None) for t, _ in rows], channels={"/tf": [c for _, c in rows]})
    th = BagFrame(bag).health_report().topic_scores["/tf"]
    assert (th.score, any("It looks as if" in i.message for i in th.issues)) == (score, channels == 1), th.issues
