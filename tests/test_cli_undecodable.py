"""CLI commands on a bag with a topic Resurrector can't decode.

With a terminal the user chooses: load decoders from a path, go on
without the topic, or stop. Without one the command exits 1 naming
--decoders and --skip-undecodable, so it never waits for input.
"""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

from resurrector.cli import undecodable
from resurrector.cli.main import app
from resurrector.ingest import custom_decoders
from tests.fixtures.undecodable_bag import write_msg_folder, write_undecodable_bag

runner = CliRunner()


@pytest.fixture(autouse=True)
def _clean_decoders(monkeypatch, tmp_path):
    monkeypatch.delenv(custom_decoders.ENV_VAR, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    custom_decoders._reset_for_tests()
    yield
    custom_decoders._reset_for_tests()


@pytest.fixture
def bag(tmp_path):
    return write_undecodable_bag(tmp_path / "gizmo.mcap", n=20)


@pytest.fixture
def msg_dir(tmp_path):
    return write_msg_folder(tmp_path / "ws")


@pytest.fixture
def json_bag(tmp_path):
    """/state holds JSON, which no .msg definition can decode, beside a readable /name."""
    from mcap.writer import Writer

    path = tmp_path / "json.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start()
        state = w.register_channel("/state", "json", w.register_schema("state", "jsonschema", b"{}"))
        name = w.register_channel("/name", "cdr", w.register_schema("std_msgs/msg/String", "ros2msg", b"string data"))
        w.add_message(state, log_time=1, publish_time=1, data=b"{}")
        w.add_message(name, log_time=2, publish_time=2, data=b"\0\1\0\0" + b"\3\0\0\0" + b"hi\0")
        w.finish()
    return path


def _files(path):
    return sorted(p.name for p in path.iterdir() if p.name[0] != ".") if path.exists() else []


class TestExportWithoutATerminal:
    def test_stops_and_names_the_flags(self, bag, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out)])
        assert r.exit_code == 1, r.output
        assert "/gizmo" in r.output and "acme_msgs/msg/Gizmo" in r.output
        assert "--decoders PATH" in r.output and "--skip-undecodable" in r.output
        assert _files(out) == []

    def test_skip_undecodable(self, bag, tmp_path, caplog):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out), "--skip-undecodable"])
        assert r.exit_code == 0, r.output
        assert "Left out /gizmo" in r.output
        assert "Left out" not in caplog.text  # said once, not again by the library
        assert _files(out) == ["widget.parquet"]

    def test_skip_with_nothing_left(self, bag, tmp_path):
        r = runner.invoke(app, ["export", str(bag), "-t", "/gizmo", "-o", str(tmp_path / "o"),
                                "--skip-undecodable"])
        assert r.exit_code == 1
        assert "nothing to export" in r.output

    def test_decoders_flag(self, bag, msg_dir, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out), "--decoders", str(msg_dir)])
        assert r.exit_code == 0, r.output
        assert "Loaded 1 message type" in r.output
        assert _files(out) == ["gizmo.parquet", "widget.parquet"]

    def test_bad_decoders_path(self, bag, tmp_path):
        r = runner.invoke(app, ["export", str(bag), "-o", str(tmp_path / "o"),
                                "--decoders", str(tmp_path / "nowhere")])
        assert r.exit_code == 1
        assert "--decoders" in r.output and "No such file or folder" in r.output


class TestExportPrompt:
    @pytest.fixture(autouse=True)
    def _terminal(self, monkeypatch):
        monkeypatch.setattr(undecodable, "_interactive", lambda: True)

    def test_go_on_without_it(self, bag, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out)], input="2\n")
        assert r.exit_code == 0, r.output
        assert "Go on without it" in r.output
        assert _files(out) == ["widget.parquet"]

    def test_load_from_a_path(self, bag, msg_dir, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out)], input=f"1\n{msg_dir}\n")
        assert r.exit_code == 0, r.output
        assert f"Next time pass --decoders {msg_dir}" in r.output
        assert _files(out) == ["gizmo.parquet", "widget.parquet"]

    def test_a_bad_path_asks_again(self, bag, msg_dir, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out)],
                          input=f"1\n{tmp_path / 'nowhere'}\n{msg_dir}\n")
        assert r.exit_code == 0, r.output
        assert "No such file or folder" in r.output
        assert _files(out) == ["gizmo.parquet", "widget.parquet"]

    def test_a_path_that_leaves_it_undecodable_asks_again(self, bag, tmp_path):
        incomplete = tmp_path / "ws2" / "acme_msgs" / "msg"
        incomplete.mkdir(parents=True)
        (incomplete / "Gizmo.msg").write_text("acme_msgs/Part part\n")
        r = runner.invoke(app, ["export", str(bag), "-o", str(tmp_path / "o")],
                          input=f"1\n{tmp_path / 'ws2'}\n3\n")
        assert r.exit_code == 1
        # Asked again, with why it still can't be decoded.
        assert "definition of acme_msgs/Part is missing" in " ".join(r.output.split())
        assert r.output.count("Choice [1/2/3]") == 2

    def test_an_anchor_cannot_be_left_out(self, bag, msg_dir, tmp_path):
        """Would catch: "Go on without it" about the topic that sets the rows."""
        asked = ["export", str(bag), "-t", "/widget", "-t", "/gizmo", "--sync", "nearest", "--sync-anchor", "/gizmo"]
        r = runner.invoke(app, [*asked, "-o", str(tmp_path / "a")], input="2\n")
        said = " ".join(r.output.split())
        assert r.exit_code == 1 and "Go on without it" not in said and "Choose another one with --sync-anchor" in said, said
        assert _files(tmp_path / "a") == []
        r = runner.invoke(app, [*asked, "-o", str(tmp_path / "b")], input=f"1\n{msg_dir}\n")
        assert r.exit_code == 0 and _files(tmp_path / "b") == ["synced.parquet"], r.output

    def test_stop(self, bag, tmp_path):
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(bag), "-o", str(out)], input="3\n")
        assert r.exit_code == 1
        assert _files(out) == []


    def test_loading_isnt_offered_where_it_cant_help(self, json_bag, tmp_path):
        """Would have caught (GAP-27): "1 Load decoders from a path" for a topic that holds JSON,
        which asks again whatever you load."""
        out = tmp_path / "out"
        r = runner.invoke(app, ["export", str(json_bag), "-o", str(out)], input="1\n")
        assert "Load decoders" not in r.output and "Choice [1/2]" in r.output, r.output
        assert r.exit_code == 0 and _files(out) == ["name.parquet"], r.output

    def test_nothing_is_asked_when_stopping_is_the_only_choice(self, json_bag, tmp_path):
        """Would have caught (GAP-27): benchmark offering to load decoders for a JSON topic, for ever."""
        spec = tmp_path / "m.json"
        spec.write_text('[{"name": "mean:/state:x"}]')
        r = runner.invoke(app, ["benchmark", str(json_bag), "--metrics", str(spec)])
        assert r.exit_code == 1 and "/state" in r.output and "Choose" not in r.output, r.output


def test_benchmark_loads_decoders_for_a_new_baseline(bag, msg_dir, tmp_path):
    """Would have caught (GAP-26): --update-baseline ignoring --decoders, so a baseline
    couldn't be written for the metric the gate then compared."""
    spec, base = tmp_path / "m.json", tmp_path / "base.json"
    spec.write_text('[{"name": "max:/gizmo:n"}]')
    args = ["benchmark", str(bag), "--metrics", str(spec), "--baseline", str(base)]
    without = runner.invoke(app, [*args, "--update-baseline"])
    assert without.exit_code == 1 and "--decoders PATH" in without.output and not base.exists()
    r = runner.invoke(app, [*args, "--update-baseline", "--decoders", str(msg_dir)])
    assert r.exit_code == 0 and json.loads(base.read_text()) == {"max:/gizmo:n": 19}, r.output


def test_env_var(bag, msg_dir, tmp_path, monkeypatch):
    monkeypatch.setenv(custom_decoders.ENV_VAR, str(msg_dir))
    out = tmp_path / "out"
    r = runner.invoke(app, ["export", str(bag), "-o", str(out)])
    assert r.exit_code == 0, r.output
    assert _files(out) == ["gizmo.parquet", "widget.parquet"]


@pytest.mark.parametrize("command", ["info", "quicklook"])
def test_info_and_quicklook_name_the_topic(bag, command):
    r = runner.invoke(app, [command, str(bag)])
    assert r.exit_code == 0, r.output
    text = " ".join(r.output.split())
    assert "1 topic can't be decoded" in text
    assert "/gizmo acme_msgs/msg/Gizmo: the bag has only a ros2idl definition of it" in text


def test_info_says_nothing_when_all_decode(bag, msg_dir):
    r = runner.invoke(app, ["info", str(bag)])
    assert "can't be decoded" in r.output
    custom_decoders.load_decoders(msg_dir)
    r = runner.invoke(app, ["info", str(bag)])
    assert "can't be decoded" not in r.output


@pytest.mark.parametrize("command", ["info", "quicklook"])
def test_info_and_quicklook_take_the_flag_they_name(bag, msg_dir, command):
    """Would have caught: "No such option: --decoders", right after the hint to pass it."""
    r = runner.invoke(app, [command, str(bag), "--decoders", str(msg_dir)])
    assert r.exit_code == 0, r.output
    assert "can't be decoded" not in r.output and "acme_msgs" not in r.output.split("/gizmo")[0]


def test_definitions_arent_suggested_where_they_cant_help(json_bag, tmp_path):
    """Would have caught: --decoders offered for a topic that isn't ROS data at all."""
    for args in (["info", str(json_bag)], ["export", str(json_bag), "-o", str(tmp_path / "out")]):
        r = runner.invoke(app, args)
        assert "/state" in r.output and "--decoders" not in r.output, r.output


def test_an_export_fails_when_no_message_decodes(bag, tmp_path):
    """Would have caught: "Exported to out", exit 0, for a table with only timestamp_ns in it."""
    wrong = tmp_path / "ws" / "acme_msgs" / "msg"
    wrong.mkdir(parents=True)
    (wrong / "Gizmo.msg").write_text("float64[500] values\n")
    out = tmp_path / "out"
    r = runner.invoke(app, ["export", str(bag), "-t", "/gizmo", "-o", str(out), "--decoders", str(tmp_path / "ws")])
    assert r.exit_code == 1 and _files(out) == []
    assert f"No message on /gizmo in {bag.name} could be decoded as acme_msgs/msg/Gizmo" in r.output.replace("\n", " ")
    assert "Traceback" not in r.output
