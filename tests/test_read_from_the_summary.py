"""What ``contract``, ``diff``, ``qc`` and ``info`` say of a bag from its summary.

The summary of a bag with a damaged part, a log time that isn't one, or a
topic with two types looks like a good bag's, unless someone looks.
"""

from __future__ import annotations

import json
import re
import struct

import pytest
from mcap.writer import CompressionType, Writer
from typer.testing import CliRunner

from resurrector import BagFrame, diff_bags
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core.contract import check_contract, infer_contract
from resurrector.core.exceptions import DamagedBagError, ImpossibleTimeError
from resurrector.core.qc import run_qc
from resurrector.core.report import generate_incident_report
from tests.test_damaged_bags import START, damage, write_bag

FLOAT = ("std_msgs/msg/Float64", "float64 data\n", "<d")
INT = ("std_msgs/msg/Int64", "int64 data\n", "<q")
FLOAT_V2 = ("std_msgs/msg/Float64", "float64 data\nfloat64 extra\n", "<dd")


def one_topic(path, *kinds, empty=()):
    """/x at 100 Hz for a second, on a channel for each of ``kinds`` in turn;
    ``empty`` are declared first and get no messages."""
    with open(path, "wb") as f:
        w = Writer(f, compression=CompressionType.NONE)
        w.start("ros2", "test")
        ids = [w.register_channel("/x", "cdr", w.register_schema(name, "ros2msg", text.encode()))
               for name, text, _ in (*empty, *kinds)][len(empty):]
        for i in range(100):
            form = kinds[i % len(kinds)][2]
            w.add_message(ids[i % len(ids)], START + i * 10**7, b"\0\1\0\0" + struct.pack(form, *[i] * (len(form) - 1)),
                          START + i * 10**7)
        w.finish()
    return path


def cli(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


@pytest.fixture
def bags(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return {"float": one_topic(tmp_path / "float.mcap", FLOAT),
            "both": one_topic(tmp_path / "both.mcap", FLOAT, INT),
            "turned": one_topic(tmp_path / "turned.mcap", INT, FLOAT),
            "versions": one_topic(tmp_path / "versions.mcap", FLOAT, FLOAT_V2),
            "declared": one_topic(tmp_path / "declared.mcap", FLOAT, empty=[INT])}


BOTH = "std_msgs/msg/Float64, std_msgs/msg/Int64"


def _diffs(a, b):
    said = json.loads(cli("diff", a, b, "--json", "-").stdout)["topic_changes"]
    tool = tools.call("compare_bags", {"a": str(a), "b": str(b)})["topic_changes"]
    python = [c.to_dict() for c in diff_bags(a, b).topic_changes]
    assert [c["kind"] for c in said] == [c["kind"] for c in tool] == [c["kind"] for c in python]
    return [(c["kind"], c["detail"]) for c in python]


@pytest.mark.parametrize("other, found", [
    ("both", [("message_type", f"type changed std_msgs/msg/Float64 → {BOTH}")]),
    ("versions", [("schema", "schema_data differs (same type, different .msg definition)")]),
    ("declared", []),
])
def test_a_second_type_on_a_topic_is_a_change(bags, other, found):
    """Would catch: "No changes" against a bag where half of /x has another type
    or definition, as only the first channel of a topic was looked at."""
    assert _diffs(bags["float"], bags[other]) == found
    drift = [i.code for i in run_qc([bags["float"], bags[other]]).fleet_issues if i.code.startswith("schema")]
    assert drift == [{"message_type": "schema_drift_type", "schema": "schema_drift_data"}[k] for k, _ in found]


def test_the_order_of_the_channels_is_no_change(bags):
    """Would catch: "Float64, Int64" and "Int64, Float64" told apart."""
    assert _diffs(bags["both"], bags["turned"]) == []


@pytest.mark.parametrize("bag, passes", [("float", True), ("both", False), ("turned", False), ("declared", True)])
def test_a_contract_names_every_type(bags, tmp_path, bag, passes):
    """Would catch: PASS for a topic whose other half isn't of the contract's type."""
    contract = infer_contract([bags["float"]])
    result = check_contract(bags[bag], contract)
    assert result.passed == passes
    if not passes:
        assert result.violations[0].code == "wrong_type" and BOTH in result.violations[0].message
    assert check_contract(bags[bag], infer_contract([bags[bag]])).passed


def _timeline(path):
    from fastapi.testclient import TestClient
    from resurrector.dashboard.api import app

    client = TestClient(app)
    bag = client.post("/api/bags/upload", params={"filename": path.name}, content=path.read_bytes()).json()
    return client.get(f"/api/bags/{bag['id']}/timeline").json()


@pytest.mark.parametrize("bag, types", [("both", BOTH), ("float", "std_msgs/msg/Float64"),
                                        ("declared", "std_msgs/msg/Float64")])
def test_every_type_of_a_topic_is_shown(bags, bag, types):
    """Would catch: a topic of floats and ints listed as floats, or under the
    type of a channel that recorded nothing."""
    path = bags[bag]
    assert f" {types} " in cli("info", path).stdout
    assert tools.call("bag_summary", {"bag": str(path)})["topics"][0]["type"] == types
    assert types in re.sub("<[^>]*>", "", BagFrame(path)._repr_html_())
    assert f"type={types}, " in repr(BagFrame(path)["/x"])
    assert _timeline(path)["topics"][0]["type"] == types
    assert BagFrame(path)["/x"].message_type in types


# ------------------------------------------------ damage, and times that aren't


@pytest.fixture
def pair(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return write_bag(tmp_path / "good.mcap"), tmp_path


@pytest.mark.parametrize("compression", [CompressionType.ZSTD, CompressionType.NONE])
def test_a_damaged_bag_meets_no_contract(pair, compression):
    """Would catch: PASS, rc 0, for a bag with a part that doesn't read."""
    good, folder = pair
    contract = infer_contract([good])
    bad = write_bag(folder / "bad.mcap", compression=compression)
    damage(bad)
    assert [v.code for v in check_contract(bad, contract).violations] == ["bag_unreadable"]
    with pytest.raises(DamagedBagError):
        infer_contract([good, bad])
    assert cli("contract", "init", good, "-o", folder / "c.json").exit_code == 0
    said = cli("contract", "check", bad, "-c", folder / "c.json")
    assert said.exit_code == 1 and "is damaged" in said.stderr and "PASS" not in said.output
    assert cli("contract", "check", good, "-c", folder / "c.json", "--fail-on-violation").exit_code == 0


@pytest.mark.parametrize("gate", [
    ["benchmark", "--metrics", "m.json", "--baseline", "base.json", "--fail-on-regression"],
    ["contract", "check", "-c", "c.json", "--fail-on-violation"],
    ["diff", "good.mcap", "--fail-on-change"],
    ["qc", "--fail-on-error"],
])
@pytest.mark.parametrize("bad, why", [("cut.mcap", "is damaged"), ("late.mcap", "past the year 2262"), ("good.mcap", None)])
def test_no_gate_passes_a_bag_it_cant_read(pair, monkeypatch, gate, bad, why):
    """Would catch: exit 0 of a CI step for a bag with a part that doesn't read,
    as its rates and counts are the good bag's."""
    good, folder = pair
    monkeypatch.chdir(folder)
    damage(write_bag(folder / "cut.mcap"))
    write_bag(folder / "late.mcap", last_time=2**63)
    (folder / "m.json").write_text(json.dumps([{"name": "rate:/a"}, {"name": "count:/b"}]))
    assert cli("benchmark", good, "--metrics", "m.json", "--baseline", "base.json").exit_code == 0
    assert cli("contract", "init", good, "-o", "c.json").exit_code == 0
    said = cli(*gate, bad)
    assert (said.exit_code == 0) == (why is None), said.output
    assert why is None or why in said.output


def test_a_contract_is_made_of_the_bags_that_read(pair):
    """Would catch: a damaged bag of a folder used as a good one."""
    good, folder = pair
    damage(write_bag(folder / "bad.mcap"))
    said = cli("contract", "init", folder, "-o", folder / "c.json")
    assert said.exit_code == 1 and "bad.mcap" in said.stderr and "Skipped it" in said.stderr
    assert "inferred from 1 bag(s)" in said.stdout


@pytest.mark.parametrize("last_time", [2**63, 2**64 - 1])
@pytest.mark.parametrize("turned", [False, True])
def test_a_time_past_2262_is_no_change_of_rate(pair, last_time, turned):
    """Would catch: "Duration 9223372036.9s" and a rate change of +307692307592%."""
    good, folder = pair
    bad = write_bag(folder / "late.mcap", last_time=last_time)
    a, b = (bad, good) if turned else (good, bad)
    with pytest.raises(ImpossibleTimeError, match="past the year 2262"):
        diff_bags(a, b)
    said = cli("diff", a, b)
    assert said.exit_code == 1 and "past the year 2262" in said.stderr and "Duration" not in said.stdout
    assert "past the year 2262" in str(tools.call("compare_bags", {"a": str(a), "b": str(b)})["error"])
    assert [v.code for v in check_contract(bad, infer_contract([good])).violations] == ["bag_unreadable"]
    with pytest.raises(ImpossibleTimeError):
        infer_contract([bad])
    if not turned:
        report = generate_incident_report(good, 1.0, 2.0, output_path=folder / "r.md", fmt="md", baseline_bag=bad)
        assert report.sections["diff"] is None and "past the year 2262" in report.sections["diff_note"]


@pytest.mark.parametrize("hz, said", [(110.0, True), (90.0, True), (109.0, False), (91.0, False)])
def test_diff_names_the_rate_change_it_leaves_out(pair, hz, said):
    """Would catch: "No changes: the same rates" for 100 against 91 Hz."""
    good, folder = pair

    def at(name, rate):
        with open(folder / name, "wb") as f:
            w = Writer(f)
            w.start("ros2", "test")
            c = w.register_channel("/x", "cdr", w.register_schema(FLOAT[0], "ros2msg", FLOAT[1].encode()))
            for i in range(200):
                w.add_message(c, START + round(i * 1e9 / rate), b"\0\1\0\0" + struct.pack("<d", i), 0)
            w.finish()
        return folder / name

    out = cli("diff", at("a.mcap", 100.0), at("b.mcap", hz), "--fail-on-change")
    assert (out.exit_code == 1) == said
    assert ("rates less than 10% apart" in out.stdout) != said
    assert "10%" in cli("diff", "--help").stdout
