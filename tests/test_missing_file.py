"""A split rosbag2 recording with one of its files gone. Every command read what
was left as a complete recording: "100/100, No issues detected"."""

from __future__ import annotations

import html
import json
import logging
import shutil

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core import copilot
from resurrector.core.exceptions import ConversionError, NotABagError
from resurrector.core.qc import run_qc
from resurrector.core.report import generate_incident_report
from resurrector.ingest import convert, scanner
from tests.fixtures.generate_test_bags import BagConfig, generate_bag

SAYS = "the metadata.yaml in trip lists trip_1.mcap, which isn't in the folder."


def _folder(root, *files, listed, storage="mcap", layout="block"):
    folder = root / "trip"
    folder.mkdir()
    names = "".join(f"\n    - {n}" for n in listed) if layout == "block" else f" {json.dumps(listed)}"
    (folder / "metadata.yaml").write_text(
        f"rosbag2_bagfile_information:\n  version: 5\n  storage_identifier: {storage}\n"
        f"  relative_file_paths:{names}\n  files:\n    - path: {listed[0]}\n")
    for name in files:
        (folder / name).write_bytes(b"SQLite format 3\0" if name.endswith(".db3") else b"")
    return folder


@pytest.fixture(autouse=True)
def nothing_said_yet():
    token = scanner.SAID.set(set())
    yield
    scanner.SAID.reset(token)


@pytest.fixture()
def trip(tmp_path):
    """trip_0.mcap and trip_2.mcap of a recording in three files."""
    folder = _folder(tmp_path, listed=["trip_0.mcap", "trip_1.mcap", "trip_2.mcap"])
    generate_bag(folder / "trip_0.mcap", BagConfig(duration_sec=2.0))
    shutil.copy(folder / "trip_0.mcap", folder / "trip_2.mcap")
    return folder


@pytest.mark.parametrize("listed,there,gone", [
    (["a_0.mcap", "a_1.mcap"], ["a_0.mcap", "a_1.mcap"], []),
    (["a_0.mcap", "a_1.mcap"], ["a_0.mcap"], ["a_1.mcap"]),
    (["a/a_0.db3", "a/a_1.db3"], ["a_1.db3"], ["a_0.db3"]),  # Foxy's
    (["a_0.db3.zstd", "a_1.db3.zstd"], ["a_0.db3", "a_1.db3.zstd"], []),  # one decompressed since
    (["a_0.mcap"], ["renamed.mcap"], ["a_0.mcap"]),
])
@pytest.mark.parametrize("layout", ["block", "flow"])
def test_which_files_are_missing(tmp_path, listed, there, gone, layout):
    assert scanner.missing_files(_folder(tmp_path, *there, listed=listed, layout=layout)) == gone


@pytest.mark.parametrize("text", ["", "relative_file_paths:\n", "relative_file_paths: 3\n", "relative_file_paths: [a\n",
                                  "rosbag2_bagfile_information:\n  relative_file_paths:\n    - 'a\n"])
def test_a_metadata_file_that_lists_nothing_readable(tmp_path, text):
    (tmp_path / "metadata.yaml").write_text(text)
    assert scanner.missing_files(tmp_path) == []


def test_a_bag_that_isnt_of_the_recording_has_nothing_missing(trip):
    shutil.copy(trip / "trip_0.mcap", trip / "clip.mcap")
    assert scanner.missing_files(trip / "clip.mcap") == []
    assert scanner.missing_files(trip / "trip_0.mcap") == ["trip_1.mcap"]


@pytest.mark.parametrize("command", [
    "info {bag}", "info {bag} --json -", "health {bag}", "health {bag} --json -", "qc {folder}", "quicklook {bag}",
    "scan {folder} --db {out}/i.db", "report {bag} -o {out}/r.html",
    "export {bag} --output {out}/e", "export-frames {bag} --topic /camera/rgb --output {out}/f",
    "contract init {bag} -o {out}/c.yaml", "contract check {bag} --contract {contract}", "diff {bag} {other}",
    "tool bag_summary --bag {bag}", "tool compare_bags --a {bag} --b {other}",
])
def test_every_command_names_it(trip, tmp_path, caplog, command):
    contract = tmp_path / "contract.yaml"
    contract.write_text("version: 1\ntopics:\n  /imu/data: {type: sensor_msgs/msg/Imu}\ntf_frames: []\n")
    fill = {"bag": trip / "trip_0.mcap", "other": trip / "trip_2.mcap", "folder": trip, "out": tmp_path, "contract": contract}
    result = CliRunner().invoke(app, [a.format(**fill) for a in command.split()])
    assert result.exit_code == 0, result.output
    shown = [r.getMessage() for r in caplog.records if SAYS in r.getMessage()]
    assert len(shown) == 1 or SAYS in result.stdout, (shown, result.output)


def test_commands_that_read_only_the_index_name_it_too(trip, tmp_path, caplog):
    """The second scan reads no bag, and list and tag never do."""
    db = str(tmp_path / "i.db")
    assert CliRunner().invoke(app, ["scan", str(trip), "--db", db]).exit_code == 0
    for command in (["scan", str(trip)], ["list"], ["tag", str(trip / "trip_0.mcap")]):
        caplog.clear()
        scanner.SAID.get().clear()  # a new process
        assert CliRunner().invoke(app, [*command, "--db", db]).exit_code == 0
        assert caplog.text.count(SAYS) == 1, command


def test_it_is_not_the_cause_of_what_happened_in_a_window(trip, tmp_path):
    from resurrector.core.copilot import gather_evidence
    from resurrector.core.report import build_incident_report

    evidence = gather_evidence(trip / "trip_0.mcap", 0.1, 0.4)
    assert SAYS in evidence["bag_note"] and evidence["health_issues"] == []
    data = build_incident_report(trip / "trip_0.mcap", 0.1, 0.4)
    assert (data["probable_cause"], data["probable_cause_text"]) == ("unknown", None)
    assert data["narrative"].count(SAYS) == 1 and "No health findings overlap" in data["narrative"]


def test_opening_the_folder_names_it(trip):
    with pytest.raises(NotABagError, match="split into 2 MCAP files.*trip_1.mcap, which isn't in the folder"):
        BagFrame(trip)


def test_quality_checks_fail_until_it_is_back(trip):
    """Would catch: "passed" for half a recording. The tool caches a bag's health; the missing file isn't in it."""
    part = str(trip / "trip_0.mcap")

    def passes():
        cli = CliRunner().invoke(app, ["qc", part, "--fail-on-error", "--json", "-"])
        errors = json.loads(cli.stdout)["summary"]["n_errors"]
        tool = tools.call("run_qc", {"path": part})
        python = run_qc([part])
        if not tool["passed"]:
            assert SAYS in json.dumps(tool["bags"]) and SAYS in cli.stdout
        assert (errors == 0) == (python.n_errors == 0) == tool["passed"] == (cli.exit_code == 0)
        return tool["passed"]

    assert [passes(), passes()] == [False, False]
    shutil.copy(trip / "trip_0.mcap", trip / "trip_1.mcap")
    assert passes()


@pytest.mark.parametrize("topics", [None, ["/imu/data"]])
def test_the_health_tool_calls_it_an_error(trip, topics):
    said = tools.call("health_check", {"bag": str(trip / "trip_0.mcap"), "topics": topics})
    assert [i["severity"] for i in said["issues"] if i["check"] == "missing_file"] == ["error"]
    assert "Copy the missing part" in said["recommendations"][0]


def test_in_python_the_health_report_lists_it_and_keeps_the_score(trip, caplog):
    with caplog.at_level(logging.WARNING, "resurrector"):
        bf = BagFrame(trip / "trip_0.mcap")
    assert SAYS in caplog.text
    (issue,) = [i for i in bf.health_report().issues if i.check_name == "missing_file"]
    assert SAYS in issue.message and issue.severity.value == "error"
    shutil.copy(trip / "trip_0.mcap", trip / "trip_1.mcap")
    whole = BagFrame(trip / "trip_0.mcap").health_report()
    assert whole.score == bf.health_report().score
    assert not [i for i in whole.issues if i.check_name == "missing_file"]


@pytest.mark.parametrize("name,extra", [("bag_summary", {}), ("health_check", {}), ("topic_stats", {"topic": "/imu/data"}),
                                        ("run_qc", {}), ("explain_window", {"start": 0.0, "end": 1.0})])
def test_every_tool_call_names_it_until_it_is_back(trip, name, extra):
    """The second call too: results are cached by the bag's own file, which doesn't change."""
    args = {"path" if name == "run_qc" else "bag": str(trip / "trip_0.mcap"), **extra}
    for _ in range(2):
        assert any(SAYS in n for n in tools.call(name, args).get("notes", []))
    shutil.copy(trip / "trip_0.mcap", trip / "trip_1.mcap")
    assert SAYS not in json.dumps(tools.call(name, args))


def test_the_dashboards_health_lists_it(trip, tmp_path, monkeypatch):
    from resurrector.dashboard import api

    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    assert CliRunner().invoke(app, ["scan", str(trip), "--db", str(tmp_path / "index.db")]).exit_code == 0
    client = TestClient(api.app, base_url="http://localhost")
    rows = [client.get("/api/bags").json()[0]]
    bag = rows[0]["id"]
    rows.append(client.get(f"/api/bags/{bag}").json())
    listed = CliRunner().invoke(app, ["list", "--db", str(tmp_path / "index.db"), "--json", "-"])
    rows += [*json.loads(listed.stdout)["bags"], *tools.call("find_bags", {"path": str(trip)})["bags"]]
    assert len(rows) == 6 and all(SAYS in r["missing_part"] for r in rows)
    assert "incomplete" in CliRunner().invoke(app, ["list", "--db", str(tmp_path / "index.db")]).stdout
    issues = client.get(f"/api/bags/{bag}/health").json()["issues"]
    assert [i["message"] for i in issues if i["check"] == "missing_file" and SAYS in i["message"]]


def test_the_log_says_it_once_a_recording(trip, caplog):
    """The dashboard opens a bag for every request."""
    for name in ("trip_0.mcap", "trip_0.mcap", "trip_2.mcap"):
        BagFrame(trip / name)["/imu/data"].to_polars()
    assert caplog.text.count(SAYS) == 1


@pytest.mark.parametrize("ros2", [None, "/opt/ros/humble/bin/ros2"])
def test_a_db3_folder_names_it_before_anything_runs(tmp_path, monkeypatch, ros2):
    """ros2 bag convert says "No storage could be initialized. Abort" (Humble), rosbags-convert that files are missing."""
    folder = _folder(tmp_path, "trip_0.db3", listed=["trip_0.db3", "trip_1.db3"], storage="sqlite3")
    monkeypatch.setattr(convert.shutil, "which", lambda name: ros2)
    with pytest.raises(ConversionError) as e:
        BagFrame(folder)
    assert "lists trip_1.db3, which isn't in the folder" in str(e.value)
    assert f"ros2 bag reindex -s sqlite3 {folder}" in str(e.value) and not e.value.missing


@pytest.mark.parametrize("cut", [None, "The summary was cut short."])
def test_an_ai_summary_comes_with_it_too(trip, tmp_path, monkeypatch, cut):
    # Would catch: a note only the rule-based summary had, so a report with an
    # AI summary read half a recording as a whole one.
    bag = trip / "trip_0.mcap"
    monkeypatch.setattr(copilot, "_llm_narrative", lambda *a, **kw: ("The robot stood still.", cut))
    result = copilot.explain_time_range(bag, 0, 1, use_llm=True)
    assert result.narrative == "The robot stood still." and SAYS in result.note
    assert result.note.startswith(cut or "")
    for name in ("r.md", "r.html"):
        generate_incident_report(bag, 0, 1, output_path=tmp_path / name, fmt=name[2:], use_llm=True)
        assert SAYS in html.unescape((tmp_path / name).read_text(encoding="utf-8")), name
    said = " ".join(CliRunner().invoke(app, ["report", str(bag), "--start", "0", "--end", "1", "--llm",
                                             "-o", str(tmp_path / "cli.md")], env={"COLUMNS": "400"}).output.split())
    assert SAYS in said and "rule-based" not in said, said
