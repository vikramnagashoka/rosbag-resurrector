"""Tests for Bag Contracts — v0.7.1 Feature.

Covers:
- infer_contract: required topics (intersection), rate ranges, types
- check_contract: pass on good bag, violations on missing topic / wrong
  rate; collects all violations
- load/save round-trip in both JSON and YAML
- Rainy day: empty input raises, unreadable bag is a violation not a crash
"""

from __future__ import annotations

import math
import re
import tempfile
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from resurrector.core.contract import (
    Contract,
    TopicContract,
    check_contract,
    infer_contract,
    load_contract,
    most_have_a_typical_rate,
    save_contract,
)
from resurrector.core.exceptions import ContractError
from resurrector.core.invocation import command_line
from resurrector.demo.sample_bag import generate_bag, BagConfig
from resurrector.ingest.parser import TopicInfo


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def good_bags(tmp_dir):
    paths = []
    for i in range(3):
        p = tmp_dir / f"good{i}.mcap"
        generate_bag(p, BagConfig(duration_sec=2.0, imu_hz=100.0))
        paths.append(p)
    return paths


class TestInfer:
    def test_requires_no_bags_raises(self):
        with pytest.raises(ValueError):
            infer_contract([])

    def test_infers_topics_and_rate(self, good_bags):
        c = infer_contract(good_bags)
        assert "/imu/data" in c.topics
        imu = c.topics["/imu/data"]
        assert imu.message_type == "sensor_msgs/msg/Imu"
        # Rate range brackets the true 100 Hz.
        assert imu.min_rate_hz is not None and imu.max_rate_hz is not None
        assert imu.min_rate_hz < 100.0 < imu.max_rate_hz

    def test_required_topics_are_intersection(self, tmp_dir):
        # One bag missing the compressed-camera topic -> not required.
        a = tmp_dir / "a.mcap"
        b = tmp_dir / "b.mcap"
        generate_bag(a, BagConfig(duration_sec=1.0, include_compressed=True))
        generate_bag(b, BagConfig(duration_sec=1.0, include_compressed=False))
        c = infer_contract([a, b])
        assert "/camera/compressed" not in c.topics
        # But a topic in both is required.
        assert "/imu/data" in c.topics

    def test_rate_tolerance_widens_range(self, good_bags):
        tight = infer_contract(good_bags, rate_tolerance=0.0)
        wide = infer_contract(good_bags, rate_tolerance=0.5)
        assert wide.topics["/imu/data"].max_rate_hz >= tight.topics["/imu/data"].max_rate_hz


class TestCheck:
    def test_good_bag_passes(self, good_bags):
        c = infer_contract(good_bags)
        res = check_contract(good_bags[0], c)
        assert res.passed, [v.to_dict() for v in res.violations]

    def test_missing_topic_violation(self, tmp_dir, good_bags):
        c = infer_contract(good_bags)
        # Add a required topic the candidate won't have.
        c.topics["/totally_missing"] = TopicContract(message_type="std_msgs/msg/Bool")
        res = check_contract(good_bags[0], c)
        assert not res.passed
        assert any(v.code == "missing_topic" and v.topic == "/totally_missing"
                   for v in res.violations)

    def test_rate_violation(self, tmp_dir, good_bags):
        c = infer_contract(good_bags)
        slow = tmp_dir / "slow.mcap"
        generate_bag(slow, BagConfig(duration_sec=2.0, imu_hz=30.0))
        res = check_contract(slow, c)
        assert not res.passed
        assert any(v.code == "rate_low" and v.topic == "/imu/data"
                   for v in res.violations)

    def test_wrong_type_violation(self, good_bags):
        c = infer_contract(good_bags)
        c.topics["/imu/data"].message_type = "nonsense_msgs/msg/Wrong"
        res = check_contract(good_bags[0], c)
        assert any(v.code == "wrong_type" for v in res.violations)

    def test_unreadable_bag_is_violation_not_crash(self, tmp_dir, good_bags):
        c = infer_contract(good_bags)
        res = check_contract(tmp_dir / "does_not_exist.mcap", c)
        assert not res.passed
        assert res.violations  # bag_unreadable rather than an exception

    def test_collects_all_violations(self, tmp_dir, good_bags):
        c = infer_contract(good_bags)
        c.topics["/missing_a"] = TopicContract(message_type="std_msgs/msg/Bool")
        c.topics["/missing_b"] = TopicContract(message_type="std_msgs/msg/Bool")
        res = check_contract(good_bags[0], c)
        codes = [v.topic for v in res.violations]
        assert "/missing_a" in codes and "/missing_b" in codes


class TestRoundTrip:
    def test_json_round_trip(self, tmp_dir, good_bags):
        c = infer_contract(good_bags)
        p = tmp_dir / "contract.json"
        save_contract(c, p)
        c2 = load_contract(p)
        assert set(c.topics) == set(c2.topics)
        assert sorted(c.tf_frames) == sorted(c2.tf_frames)

    def test_yaml_round_trip(self, tmp_dir, good_bags):
        pytest.importorskip("yaml")
        c = infer_contract(good_bags)
        p = tmp_dir / "contract.yaml"
        save_contract(c, p)
        c2 = load_contract(p)
        assert set(c.topics) == set(c2.topics)
        imu = c2.topics["/imu/data"]
        assert imu.message_type == "sensor_msgs/msg/Imu"

    def test_to_from_dict_stable(self, good_bags):
        c = infer_contract(good_bags)
        c2 = Contract.from_dict(c.to_dict())
        assert set(c.topics) == set(c2.topics)
        assert c.version == c2.version


# ---------------------------------------------------------------------------
# 0.10.0: dead topics fail, broken contracts are refused
# ---------------------------------------------------------------------------

def _imu_and_joints(path: Path, n_joint: int) -> Path:
    """/imu/data at 100 Hz for 10 s; /joint_states declared with ``n_joint`` messages."""
    from tests.fixtures.sync_fixtures import write_sync_fixture

    t0 = 1_700_000_000_000_000_000
    imu = [t0 + i * 10_000_000 for i in range(1000)]
    return write_sync_fixture(path, imu, [t0 + 5_000_000_000 + i for i in range(n_joint)])


def _gate(*args):
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    return CliRunner().invoke(app, ["contract", "check", *[str(a) for a in args],
                                    "--fail-on-violation", "--json", "-"])


class TestDeadTopics:
    """Would catch: a camera that died after 0 or 1 frames passing a 25 Hz
    minimum (frequency_hz is None under 2 messages and the rate check
    was skipped), and a declared channel with no messages passing as present."""

    def test_one_message_fails_a_rate_minimum(self, tmp_dir):
        bag = _imu_and_joints(tmp_dir / "deadcam.mcap", 1)
        c = Contract(topics={"/joint_states": TopicContract(min_rate_hz=25.0)})
        res = check_contract(bag, c)
        assert [(v.code, v.topic) for v in res.violations] == [("rate_low", "/joint_states")]
        assert "1 message(s), no measurable rate" in res.violations[0].message
        # Only a minimum needs a rate: a max-only rule passes one message.
        assert check_contract(bag, Contract(topics={"/joint_states": TopicContract(max_rate_hz=50.0)})).passed

    def test_zero_messages_fails_even_a_type_only_rule(self, tmp_dir):
        bag = _imu_and_joints(tmp_dir / "empty_joint.mcap", 0)
        for tc in (TopicContract(message_type="sensor_msgs/msg/JointState"), TopicContract(min_rate_hz=25.0)):
            res = check_contract(bag, Contract(topics={"/joint_states": tc}))
            assert [(v.code, v.topic) for v in res.violations] == [("no_messages", "/joint_states")]

    def test_cli_gate_exits_1_on_a_dead_topic(self, tmp_dir):
        bag = _imu_and_joints(tmp_dir / "deadcam.mcap", 1)
        contract = tmp_dir / "c.json"
        contract.write_text('{"topics": {"/joint_states": {"rate_hz": {"min": 25.0}}}}')
        r = _gate(bag, "-c", contract)
        assert r.exit_code == 1
        import json as _json
        out = _json.loads(r.stdout)
        assert out["passed"] is False and out["violations"][0]["code"] == "rate_low"

    def test_init_skips_channels_with_no_messages(self, tmp_dir):
        # Would catch: init requiring a channel that never published, so the
        # next good run that doesn't declare it fails missing_topic.
        bag = _imu_and_joints(tmp_dir / "empty_joint.mcap", 0)
        c = infer_contract([bag])
        assert set(c.topics) == {"/imu/data"}
        assert check_contract(bag, c).passed
        other = _imu_and_joints(tmp_dir / "two.mcap", 2)
        assert check_contract(other, c).passed


class TestBadContracts:
    """Would catch: a misspelled rule silently dropped (the gate then passes
    every bag), and a wrong value type or malformed file crashing with a
    traceback and exit 1, the same code as a real violation."""

    GOOD = '{"topics": {"/imu/data": {"type": "sensor_msgs/msg/Imu", "rate_hz": {"min": 50.0, "max": null}}}}'

    @pytest.mark.parametrize("text,expect", [
        ('{"topics": {"/imu/data": {"min_rate_hz": 250}}}', "topic /imu/data: unknown key 'min_rate_hz'; allowed: type, rate_hz"),
        ('{"topics": {"/imu/data": {"rate_hz": {"minimum": 25}}}}', "topic /imu/data, rate_hz: unknown key 'minimum'; allowed: min, max"),
        ('{"topcs": {"/imu/data": {}}}', "unknown key 'topcs'; allowed: version, topics, tf_frames"),
        ('{"topics": {"/imu/data": {"rate_hz": {"min": "25 Hz"}}}}', "topic /imu/data, rate_hz.min: '25 Hz' is not a number of Hz"),
        ('{"topics": {"/imu/data": {"rate_hz": {"min": true}}}}', "rate_hz.min: True is not a number of Hz"),
        ('{"topics": {"/imu/data": {"rate_hz": {"min": 30, "max": 20}}}}', "min 30.0 is above max 20.0"),
        ('{"topics": {"/imu/data": {"type": 5}}}', "type must be a message type string"),
        ('{"topics": ["/imu/data"]}', "topics: expected a mapping of topic names, got a list"),
        ('{"version": 2, "topics": {"/imu/data": {}}}', "version 2 isn't one this resurrector reads"),
        ('{"version": true, "topics": {"/imu/data": {}}}', "version True isn't one this resurrector reads"),
        ('{"version": 1.9, "topics": {"/imu/data": {}}}', "version 1.9 isn't one this resurrector reads"),
        ('{"version": Infinity, "topics": {"/imu/data": {}}}', "version inf isn't one this resurrector reads"),
        ('{"version": null, "topics": {"/imu/data": {}}}', "version None isn't one this resurrector reads"),
        ('{"topics": {"/imu/data": {"rate_hz": {"max": -1}}}}', "topic /imu/data, rate_hz.max: -1 is under 0"),
        ('{"topics": {"/imu/data": {"rate_hz": {"min": -5}}}}', "topic /imu/data, rate_hz.min: -5 is under 0"),
        # The reason's wording and column differ by Python version.
        ('{"topics": {"/imu/data": {}},}', "not valid JSON: "),
        ('{"version": 1, "topics": {}, "tf_frames": []}', "requires no topics and no TF frames"),
        ('', "not valid JSON"),
    ])
    def test_refused_with_one_line_naming_the_key(self, tmp_dir, text, expect):

        p = tmp_dir / "c.json"
        p.write_text(text)
        with pytest.raises(ContractError) as exc:
            load_contract(p)
        assert expect in str(exc.value) and str(exc.value).startswith(str(p))
        assert "\n" not in str(exc.value)
        if text.endswith(",}"):
            assert "at line 1 column " in str(exc.value)

    def test_cli_exit_2_one_line_on_stderr(self, tmp_dir):
        bag = _imu_and_joints(tmp_dir / "ok.mcap", 50)
        p = tmp_dir / "c.json"
        p.write_text('{"topics": {"/imu/data": {"min_rate_hz": 250}}}')
        r = _gate(bag, "-c", p)
        assert r.exit_code == 2 and r.stdout == ""
        assert "unknown key 'min_rate_hz'" in r.stderr and "Traceback" not in r.stderr
        missing = _gate(bag, "-c", tmp_dir / "nope.json")
        assert missing.exit_code == 2 and "Contract not found" in missing.stderr and missing.stdout == ""
        assert command_line("contract", "init", "GOOD.mcap", "-o", str(tmp_dir / "nope.json")) in missing.stderr

    @pytest.mark.parametrize("text, expect", [
        ("topics:\n  5: {}\n", "a topic's name is text, got 5 (put it in quotes)"),
        ("topics:\n  true: {}\n", "a topic's name is text, got True (put it in quotes)"),
        ("version: .inf\ntopics:\n  /imu/data: {}\n", "version inf isn't one"),
    ])
    def test_what_only_yaml_can_say(self, tmp_dir, text, expect):
        """Would catch: "Something went wrong inside resurrector" for a file with a typo."""
        bag = _imu_and_joints(tmp_dir / "ok.mcap", 50)
        p = tmp_dir / "c.yaml"
        p.write_text(text)
        r = _gate(bag, "-c", p)
        assert r.exit_code == 2 and expect in " ".join(r.stderr.split()) and "Traceback" not in r.stderr, r.output

    @pytest.mark.parametrize("wrong", [None, "0.2", [], True, 1, -0.1, float("nan"), float("inf")])
    def test_a_rate_tolerance_that_is_none(self, tmp_dir, wrong):
        with pytest.raises(ValueError, match="rate_tolerance must be from 0 up to 1"):
            infer_contract([tmp_dir / "x.mcap"], rate_tolerance=wrong)

    def test_a_folder_is_no_contract(self, tmp_dir):
        """Would catch: exit 1, which a CI gate reads as a bag that broke the contract."""
        from resurrector.agent import tools

        bag = _imu_and_joints(tmp_dir / "ok.mcap", 50)
        r = _gate(bag, "-c", tmp_dir)
        assert r.exit_code == 2 and r.stderr.strip() == f"Can't read {tmp_dir}: it's a folder" and r.stdout == ""
        error = tools.call("run_qc", {"path": str(bag), "contract": str(tmp_dir)}, tools.make_context(tmp_dir / "o"))["error"]
        assert error["message"].endswith("is a folder, not a contract.") and "contract init" not in error["hint"]

    def test_bom_and_notes_are_fine(self, tmp_dir):
        # PowerShell 5's Out-File writes a UTF-8 BOM; "_"-keys are notes.
        p = tmp_dir / "c.json"
        p.write_bytes(b"\xef\xbb\xbf" + b'{"_why": "camera must stay up", "topics": {"/imu/data": '
                      b'{"_owner": "perception", "rate_hz": {"min": 50.0, "_note": "100 Hz nominal"}}}}')
        c = load_contract(p)
        assert c.topics["/imu/data"].min_rate_hz == 50.0
        bag = _imu_and_joints(tmp_dir / "ok.mcap", 50)
        assert _gate(bag, "-c", p).exit_code == 0

    def test_invalid_yaml_is_one_line(self, tmp_dir):
        pytest.importorskip("yaml")

        p = tmp_dir / "c.yaml"
        p.write_text("topics:\n  /imu/data: {rate_hz: {min: 25\n")
        with pytest.raises(ContractError, match="not valid YAML") as exc:
            load_contract(p)
        assert "\n" not in str(exc.value)

    def test_run_qc_tool_names_the_bad_key(self, tmp_dir, monkeypatch):
        from resurrector.agent import tools

        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_dir / "home"))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_dir))
        bag = _imu_and_joints(tmp_dir / "ok.mcap", 50)
        p = tmp_dir / "c.json"
        p.write_text('{"topics": {"/imu/data": {"rate_hz": {"minimum": 25}}}}')
        err = tools.call("run_qc", {"path": str(bag), "contract": str(p)})["error"]
        assert err["code"] == "invalid_arguments" and "unknown key 'minimum'" in err["message"]


def _cli(*args):
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    return CliRunner().invoke(app, ["contract", *[str(a) for a in args]])


def _latched(path: Path, seconds: int, qos: str = "", tf_static: list[int] | None = None) -> Path:
    """/imu/data at 50 Hz for ``seconds``; /tf_static 4 times at the start and
    once at the end, or at ``tf_static``; /plan 12 times at the start and once at the end, with
    ``qos`` as rosbag2 writes it; /mode 3 times."""
    from mcap.writer import Writer

    t0, end = 1_700_000_000_000_000_000, seconds * 1_000_000_000 - 20_000_000
    times = {"/imu/data": range(0, end + 1, 20_000_000),
             "/tf_static": tf_static or [0, 10**9, 2 * 10**9, 3 * 10**9, end],
             "/plan": [*range(0, 12 * 10**8, 10**8), end],
             "/mode": [0, end // 2, end]}
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        schema = w.register_schema(name="std_msgs/msg/Float64", encoding="ros2msg", data=b"float64 data\n")
        ids = {t: w.register_channel(topic=t, message_encoding="cdr", schema_id=schema,
                                     metadata={"offered_qos_profiles": qos} if t == "/plan" else {}) for t in times}
        for t, topic in sorted((t0 + o, topic) for topic, offsets in times.items() for o in offsets):
            w.add_message(channel_id=ids[topic], log_time=t, publish_time=t, data=b"\x00\x01\x00\x00" + bytes(8))
        w.finish()
    return path


class TestRatesInAContract:
    @pytest.mark.parametrize("qos", ["- history: 1\n  depth: 1\n  durability: 1\n", "- durability: transient_local\n"],
                             ids=["humble", "jazzy"])
    def test_latched_topics_get_no_rate(self, tmp_dir, qos):
        # Would catch: a healthy 60 s bag failing a contract from a healthy
        # 30 s one on /tf_static, "0.1 Hz below contract min 0.1 Hz".
        contract = tmp_dir / "c.json"
        r = _cli("init", _latched(tmp_dir / "good30.mcap", 30, qos), "-o", contract)
        assert r.exit_code == 0 and "No rate limit for /mode, /plan, /tf_static" in r.stdout
        c = load_contract(contract)
        assert set(c.topics) == {"/imu/data", "/mode", "/plan", "/tf_static"}  # still required
        assert [t for t, tc in c.topics.items() if tc.min_rate_hz or tc.max_rate_hz] == ["/imu/data"]
        r = _cli("check", _latched(tmp_dir / "good60.mcap", 60, qos), "-c", contract, "--fail-on-violation")
        assert r.exit_code == 0, r.output

    def test_tf_static_is_latched_whatever_the_bag_says(self, tmp_dir):
        # Would catch: /tf_static getting a rate limit when 10 or more static
        # broadcasters wrote to it and the channel carries no QoS.
        times = [*range(0, 12 * 10**8, 10**8)]
        c = infer_contract([_latched(tmp_dir / "a.mcap", 30, tf_static=times)])
        assert "/tf_static" in c.topics and c.topics["/tf_static"].min_rate_hz is None

    def test_a_volatile_topic_with_enough_messages_has_a_rate(self, tmp_dir):
        # Control: durability 2 is volatile, the default for sensors.
        c = infer_contract([_latched(tmp_dir / "a.mcap", 30, "- history: 1\n  durability: 2\n")])
        assert c.topics["/plan"].min_rate_hz

    def test_close_rates_print_with_digits_that_differ(self, tmp_dir):
        # Would catch: "50.0 Hz below contract min 50.0 Hz".
        bag = _latched(tmp_dir / "a.mcap", 30)
        low = check_contract(bag, Contract(topics={"/imu/data": TopicContract(min_rate_hz=50.02)}))
        assert low.violations[0].message == "/imu/data: 50.00 Hz below contract min 50.02 Hz"
        high = check_contract(bag, Contract(topics={"/imu/data": TopicContract(max_rate_hz=49.999)}))
        assert high.violations[0].message == "/imu/data: 50.000 Hz above contract max 49.999 Hz"

    def test_no_tolerance_still_passes_the_bag_it_came_from(self, tmp_dir):
        # Would catch: rates rounded to the nearest in the file, so a 33.337
        # Hz bag failed the "min 33.34" written from it.
        from tests.fixtures.sync_fixtures import write_sync_fixture

        t0 = 1_700_000_000_000_000_000
        for i, period in enumerate((29_996_700, 30_003_300, 7_770_007)):
            bag = write_sync_fixture(tmp_dir / f"{i}.mcap", [t0 + k * period for k in range(100)], [])
            contract = tmp_dir / f"{i}.yaml"
            assert _cli("init", bag, "-o", contract, "--rate-tolerance", 0).exit_code == 0
            r = _cli("check", bag, "-c", contract, "--fail-on-violation")
            assert r.exit_code == 0, r.output

    def test_the_file_rounds_outwards_and_by_a_hundredth_at_most(self):
        assert TopicContract(min_rate_hz=33.337).to_dict()["rate_hz"] == {"min": 33.33, "max": None}
        assert TopicContract(max_rate_hz=33.333).to_dict()["rate_hz"] == {"min": None, "max": 33.34}

    def test_an_infinite_limit_is_no_limit(self, good_bags, tmp_dir):
        """Would catch: save_contract stopping with OverflowError."""
        c = Contract(topics={"/imu/data": TopicContract(min_rate_hz=1.0, max_rate_hz=math.inf)})
        assert check_contract(good_bags[0], c).passed
        for name in ("c.json", "c.yaml"):
            assert load_contract(save_contract(c, tmp_dir / name)).topics["/imu/data"].rate_limits() == (1.0, None)
        assert TopicContract(min_rate_hz=-math.inf, max_rate_hz=math.inf).to_dict() == {}

    @pytest.mark.parametrize("make", [int, float, np.int64, np.float32, np.float64, Fraction, Decimal], ids=lambda t: t.__name__)
    def test_any_real_number_is_a_limit(self, good_bags, tmp_dir, make):
        """Would catch: "np.int64(25) is not a number of Hz" for one out of an array."""
        c = Contract(topics={"/imu/data": TopicContract(min_rate_hz=make(25), max_rate_hz=make(400))})
        assert check_contract(good_bags[0], c).passed
        assert not check_contract(good_bags[0], Contract(topics={"/imu/data": TopicContract(max_rate_hz=make(25))})).passed
        for name in ("c.json", "c.yaml"):
            assert load_contract(save_contract(c, tmp_dir / name)).topics["/imu/data"].rate_limits() == (25.0, 400.0)

    @pytest.mark.parametrize("limits, says", [
        ({"max_rate_hz": True}, "True is not a number of Hz"),
        ({"max_rate_hz": np.True_}, "is not a number of Hz"),
        ({"max_rate_hz": math.nan}, "nan is not a number of Hz"),
        ({"min_rate_hz": math.inf}, "inf is not a number of Hz"),
        ({"min_rate_hz": "25"}, "'25' is not a number of Hz"),
        ({"min_rate_hz": 90, "max_rate_hz": 10}, "min 90.0 is above max 10.0"),
    ])
    def test_a_limit_that_is_none_is_refused_in_a_file_and_in_python(self, good_bags, tmp_dir, limits, says):
        """Would catch: "200.0 Hz above contract max nan Hz", a TypeError, or a
        contract saved that load_contract then refuses."""
        c = Contract(topics={"/imu/data": TopicContract(**limits)})
        written = {"rate_hz": {"min": limits.get("min_rate_hz"), "max": limits.get("max_rate_hz")}}
        for do in (lambda: check_contract(good_bags[0], c), lambda: save_contract(c, tmp_dir / "c.json"),
                   lambda: Contract.from_dict({"topics": {"/imu/data": written}})):
            with pytest.raises(ContractError, match=re.escape(says)) as e:
                do()
            assert "topic /imu/data" in str(e.value)
        assert not (tmp_dir / "c.json").exists()

    def test_a_topic_with_a_rate_in_only_one_bag_gets_no_limit(self, tmp_dir):
        # Would catch: a crash, or a limit from one bag that the other good one fails.
        def bag(name, sec):  # 60 messages have a rate, 3 don't
            return generate_bag(tmp_dir / name, BagConfig(duration_sec=sec, imu_hz=30, joint_hz=0))
        contract = infer_contract([bag("long.mcap", 2.0), bag("short.mcap", 0.1)])
        assert (contract.topics["/imu/data"].min_rate_hz, contract.topics["/imu/data"].max_rate_hz) == (None, None)

    def test_more_than_half_of_the_bags_decide_whether_rates_are_compared(self):
        def topic(count):
            return TopicInfo("/imu", "sensor_msgs/msg/Imu", count, 30.0)
        assert most_have_a_typical_rate([topic(60), topic(60), topic(3)])
        assert not most_have_a_typical_rate([topic(60), topic(3)])

    @pytest.mark.parametrize("tolerance", ["-0.1", "1", "20", "nan"])
    def test_a_tolerance_that_allows_anything_is_refused(self, tmp_dir, good_bags, tolerance):
        # Would catch: --rate-tolerance 20 (meant as 20%) writing min 0.
        r = _cli("init", good_bags[0], "-o", tmp_dir / "c.json", "--rate-tolerance", tolerance)
        assert r.exit_code == 2 and not (tmp_dir / "c.json").exists()
        with pytest.raises(ValueError, match="from 0 up to 1"):
            infer_contract(good_bags, rate_tolerance=float(tolerance))


class TestBagsAContractCantRead:
    def test_init_leaves_out_a_broken_bag_in_a_folder_and_exits_1(self, tmp_dir):
        # Would catch: one broken bag in the folder ending init in a
        # traceback, or being left out with exit 0.
        folder = tmp_dir / "good_bags"
        folder.mkdir()
        generate_bag(folder / "good.mcap", BagConfig(duration_sec=0.5))
        (folder / "broken.mcap").write_text("junk")
        r = _cli("init", folder, "-o", tmp_dir / "c.yaml")
        assert r.exit_code == 1 and "broken.mcap" in r.stderr and "Traceback" not in r.output
        assert "1 of 2 bags couldn't be read" in r.stderr
        assert "/imu/data" in load_contract(tmp_dir / "c.yaml").topics

    def test_init_keeps_a_contract_that_is_there(self, tmp_dir, good_bags):
        # Would catch: a second `contract init` replacing the contract edited by hand since the first.
        contract = tmp_dir / "contract.yaml"
        assert _cli("init", good_bags[0], "-o", contract).exit_code == 0
        contract.write_text("edited: by hand")
        r = _cli("init", good_bags[0], "-o", contract)
        assert r.exit_code == 1 and f"{contract} already exists. Pass --overwrite" in r.stderr
        assert contract.read_text() == "edited: by hand"
        assert _cli("init", good_bags[0], "-o", contract, "--overwrite").exit_code == 0
        assert "topics:" in contract.read_text()

    def test_init_with_no_bag_writes_nothing(self, tmp_dir):
        (tmp_dir / "empty").mkdir()
        r = _cli("init", tmp_dir / "empty", "-o", tmp_dir / "c.yaml")
        assert r.exit_code == 1 and "No bags found" in r.stderr and not (tmp_dir / "c.yaml").exists()

    @pytest.mark.parametrize("flags", [[], ["--fail-on-violation"], ["--json", "{out}"]])
    def test_check_exits_1_with_or_without_the_flag(self, tmp_dir, flags):
        # Would catch: exit 0 for a bag that can't be opened.
        (tmp_dir / "broken.mcap").write_text("junk")
        (tmp_dir / "c.json").write_text('{"topics": {"/imu/data": {}}}')
        r = _cli("check", tmp_dir / "broken.mcap", "-c", tmp_dir / "c.json",
                 *[f.format(out=tmp_dir / "o.json") for f in flags])
        assert r.exit_code == 1 and "broken.mcap" in r.stderr and "it isn't an MCAP file" in r.stderr

    def test_a_failed_check_with_a_json_file_says_why(self, tmp_dir):
        # Would catch: "Result saved to v.json" as all a CI log said.
        bag = generate_bag(tmp_dir / "run.mcap", BagConfig(duration_sec=0.5))
        (tmp_dir / "c.json").write_text('{"topics": {"/lidar": {}, "/imu/data": {"rate_hz": {"min": 900}}}}')
        r = _cli("check", bag, "-c", tmp_dir / "c.json", "--fail-on-violation", "--json", tmp_dir / "v.json")
        assert r.exit_code == 1
        assert r.stderr.splitlines() == [
            "FAIL run.mcap: missing_topic: Required topic '/lidar' is absent",
            "FAIL run.mcap: rate_low: /imu/data: 200.0 Hz below contract min 900.0 Hz"]


class TestFrames:
    """The TF frames a contract requires: every one a bag has."""

    @staticmethod
    def _tf(path: Path, topic: str = "/tf", **frames: tuple[int, int]) -> Path:
        """``topic`` at 100 Hz for 1000 messages; each frame, under ``odom``, in messages ``first <= i < stop``."""
        from tests.fixtures.ros2_definitions import DEFINITIONS
        from tests.fixtures.typed_bag import write_typed_bag

        def transform(name: str, i: int) -> dict:
            return {"header": {"stamp": {"sec": 1, "nanosec": i}, "frame_id": "odom"}, "child_frame_id": name,
                    "transform": {"translation": {"x": 1.0, "y": 0.0, "z": 0.0},
                                  "rotation": {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}}}

        kind = ("tf2_msgs/msg/TFMessage", DEFINITIONS["tf2_msgs/msg/TFMessage"])
        return write_typed_bag(path, {topic: kind}, [
            (i * 10_000_000, topic, {"transforms": [transform(n, i) for n, (a, b) in frames.items() if a <= i < b]})
            for i in range(1000)])

    @pytest.mark.parametrize("window", [(0, 1), (499, 500), (500, 501), (520, 1000), (999, 1000)])
    def test_a_frame_counts_wherever_it_starts(self, tmp_dir, window):
        """Would catch: "Required TF frame 'map' not found" for a bag whose
        localisation started after 500 messages, and a contract without it."""
        good = self._tf(tmp_dir / "good.mcap", base=(0, 1000), map=(0, 1000))
        late = self._tf(tmp_dir / "late.mcap", base=(0, 1000), map=window)
        assert infer_contract([good, late]).tf_frames == ["base", "map", "odom"]
        assert check_contract(late, infer_contract([good])).passed
        assert check_contract(good, infer_contract([late])).passed

    def test_every_missing_frame_is_named(self, tmp_dir):
        """Control: reading stops early only when all of them were seen."""
        good = self._tf(tmp_dir / "good.mcap", base=(0, 1000), map=(0, 1000), arm=(0, 1000))
        bad = self._tf(tmp_dir / "bad.mcap", base=(0, 1000))
        said = [v.message for v in check_contract(bad, infer_contract([good])).violations]
        assert said == ["Required TF frame 'arm' not found", "Required TF frame 'map' not found"]

    def test_transforms_in_a_namespace_are_named(self, tmp_path):
        """Would catch: a robot's /robot1/tf left out of a contract, or a frame "not found" that is on it, without
        a word that only /tf and /tf_static are read."""
        both, alone = (self._tf(tmp_path / f"{topic[1:].replace('/', '_')}.mcap", topic, map=(0, 9))
                       for topic in ("/tf", "/robot1/tf"))
        good = infer_contract([both])
        assert (good.tf_frames, good.notes) == (["map", "odom"], [])
        other = infer_contract([alone])
        assert (other.tf_frames, other.notes) == ([], [
            "The frames on /robot1/tf aren't in the contract: only /tf and /tf_static are read for them."])
        said = [v.message for v in check_contract(alone, good).violations if v.code == "missing_tf_frame"]
        assert said == [f"Required TF frame {frame!r} not found on /tf or /tf_static, and /robot1/tf isn't read for frames"
                        for frame in ("map", "odom")]

    def test_a_bag_meets_the_contract_made_of_it(self, tmp_dir):
        """Would catch: frames required that one of the good bags doesn't have,
        when that bag has no /tf at all."""
        bags = [self._tf(tmp_dir / "tf.mcap", base=(0, 1000)), self._tf(tmp_dir / "none.mcap")]
        contract = infer_contract(bags)
        assert contract.tf_frames == [] and all(check_contract(b, contract).passed for b in bags)


@pytest.mark.parametrize("hz", [250.0, 33.3333333, 1.0, 0.0133333333, 0.0002])
@pytest.mark.parametrize("off, passes", [(1.0, True), (1.19, True), (0.81, True), (1.3, False), (0.7, False)])
def test_a_written_contract_keeps_the_range_of_a_slow_topic(tmp_dir, hz, off, passes):
    """Would catch: 0.0133 Hz ±20% written as 0.01 to 0.02, which lets a topic
    at 1.5 times its rate pass, and 0.0002 Hz as 0.0 to 0.01."""
    def topic(rate):
        meta = SimpleNamespace(topics=[TopicInfo("/x", "a/msg/B", 100, rate)], end_time_ns=0)
        return SimpleNamespace(
            get_metadata=lambda: meta, read_through=lambda: None, read_messages=lambda topics: [],
            usual_interval_ns=lambda topic: 1e9 / rate, intervals_ns=lambda topic: np.full(99, 1e9 / rate),
            interval_runs=lambda topic: [np.full(99, 1e9 / rate)])

    with pytest.MonkeyPatch.context() as m:
        m.setattr("resurrector.core.contract.parse_bag", lambda p: topic(hz))
        m.setattr("resurrector.core.contract._by_health", lambda p: ({}, {}, {}))
        path = save_contract(infer_contract(["good.mcap"]), tmp_dir / "c.json")
        m.setattr("resurrector.core.contract.parse_bag", lambda p: topic(hz * off))
        assert check_contract("other.mcap", load_contract(path)).passed == passes
