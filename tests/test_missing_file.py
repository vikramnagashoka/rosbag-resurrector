"""A split rosbag2 recording with one of its files gone. Every command read what
was left as a complete recording: "100/100, No issues detected"."""

from __future__ import annotations

import html
import json
import logging
import os
import shutil
import subprocess
import sys

import pytest
import yaml
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from resurrector import BagFrame
from resurrector.agent import tools
from resurrector.cli.main import app
from resurrector.core import copilot
from resurrector.core.bag_diff import diff_bags
from resurrector.core.benchmark import MetricSpec, capture_baseline
from resurrector.core.contract import check_contract, load_contract
from resurrector.core.exceptions import ConversionError, IncompleteBagError, NotABagError, UnreadableBagError
from resurrector.core.export_listing import LISTING
from resurrector.core.publish import build_dataset_card
from resurrector.core.qc import run_qc
from resurrector.core.report import build_incident_report, generate_incident_report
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
                                  "relative_file_paths: trip_0.mcap\n",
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
    "contract init {bag} -o {out}/c.yaml", "contract check {bag} --contract {contract}",
    "tool bag_summary --bag {bag}",
])
def test_every_command_names_it(trip, tmp_path, caplog, command):
    contract = tmp_path / "contract.yaml"
    contract.write_text("version: 1\ntopics:\n  /imu/data: {type: sensor_msgs/msg/Imu}\ntf_frames: []\n")
    fill = {"bag": trip / "trip_0.mcap", "other": trip / "trip_2.mcap", "folder": trip, "out": tmp_path, "contract": contract}
    result = CliRunner().invoke(app, [a.format(**fill) for a in command.split()])
    assert result.exit_code == 0, result.output
    shown = [r.getMessage() for r in caplog.records if SAYS in r.getMessage()]
    assert len(shown) == 1 or SAYS in result.stdout, (shown, result.output)


@pytest.fixture()
def setup(trip, tmp_path, monkeypatch):
    """The recording, a whole bag, and what the gates need; ``run`` is a command in a new process."""
    whole = tmp_path / "whole.mcap"
    shutil.copy(trip / "trip_0.mcap", whole)
    files = {"bag": trip / "trip_0.mcap", "other": trip / "trip_2.mcap", "whole": whole, "out": tmp_path}
    (tmp_path / "contract.yaml").write_text(
        "version: 1\ntopics:\n  /imu/data: {type: sensor_msgs/msg/Imu}\ntf_frames: []\n")
    (tmp_path / "metrics.json").write_text('[{"name": "message_count"}]')
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_OUT", str(tmp_path / "agent"))

    def run(command):
        scanner.SAID.get().clear()
        return CliRunner().invoke(app, [a.format(**files) for a in command.split()], env={"COLUMNS": "2000"})

    assert run("benchmark {whole} --metrics {out}/metrics.json --baseline {out}/base.json --update-baseline").exit_code == 0
    return run, files


def _client(run):
    from resurrector.dashboard import api

    assert run("scan {out}").exit_code == 0
    client = TestClient(api.app, base_url="http://localhost")
    return client, {b["path"].rsplit("/", 1)[-1]: b["id"] for b in client.get("/api/bags").json()}


COMPARES = {
    "diff": lambda run, a, b: run(f"diff {a} {b}"),
    "diff --fail-on-change": lambda run, a, b: run(f"diff {a} {b} --fail-on-change --json -"),
    "report --baseline": lambda run, a, b: run(f"report {b} --baseline {a} -o {{out}}/r.html --overwrite"),
    "contract check --fail-on-violation": lambda run, a, b: run(
        "contract check {bag} --contract {out}/contract.yaml --fail-on-violation"),
    "benchmark --fail-on-regression": lambda run, a, b: run(
        "benchmark {bag} --metrics {out}/metrics.json --baseline {out}/base.json --fail-on-regression"),
    "benchmark --fail-on-regression --json": lambda run, a, b: run(
        "benchmark {bag} --metrics {out}/metrics.json --baseline {out}/base.json --fail-on-regression --json {out}/b.json"),
    "qc --fail-on-error": lambda run, a, b: run("qc {bag} --fail-on-error"),
}


@pytest.mark.parametrize("a,b", [("{whole}", "{bag}"), ("{bag}", "{whole}"), ("{bag}", "{other}")])
@pytest.mark.parametrize("door", COMPARES)
def test_nothing_that_compares_or_checks_it_passes(setup, door, a, b, caplog):
    """Would catch: "No changes" and exit 0 for one file of three, though qc fails it."""
    run, files = setup
    result = COMPARES[door](run, a, b)
    shown = " ".join(result.output.split())
    assert result.exit_code == 1 and SAYS in shown, shown
    if door.startswith("diff"):  # once, and what to do
        assert result.stdout == "" and shown.count(SAYS) == 1 and "Copy it into the folder." in shown, shown
        assert SAYS not in caplog.text
    shutil.copy(files["bag"], files["bag"].with_name("trip_1.mcap"))
    whole = COMPARES[door](run, a, b)
    assert whole.exit_code == 0 and SAYS not in whole.output, whole.output


@pytest.mark.parametrize("a,b", [("whole", "bag"), ("bag", "whole"), ("bag", "other")])
def test_comparisons_outside_the_command_line_refuse_it_too(setup, a, b):
    run, files = setup
    a, b = files[a], files[b]
    with pytest.raises(UnreadableBagError, match="Can.t compare") as e:
        diff_bags(a, b)
    assert str(e.value).count(SAYS) == 1
    data = build_incident_report(b, 0, 1, baseline_bag=a)
    assert data["diff"] is None and SAYS in data["diff_note"]
    said = tools.call("compare_bags", {"a": str(a), "b": str(b)})["error"]
    assert said["code"] == "tool_failed" and SAYS in said["message"] and "one bag still work" in said["hint"]
    client, ids = _client(run)
    got = client.get("/api/diff", params={"bag_a_id": ids[a.name], "bag_b_id": ids[b.name]})
    assert got.status_code == 422 and SAYS in got.json()["detail"]
    shutil.copy(files["bag"], files["bag"].with_name("trip_1.mcap"))
    assert not diff_bags(a, b).has_changes
    assert "error" not in tools.call("compare_bags", {"a": str(a), "b": str(b)})


def test_a_comparison_names_the_damage_and_the_missing_file(setup, trip):
    data = bytearray((trip / "trip_0.mcap").read_bytes())
    data[len(data) // 2] ^= 0xFF
    (trip / "trip_0.mcap").write_bytes(data)
    run, files = setup
    for a, b in (("{bag}", "{whole}"), ("{whole}", "{bag}")):
        shown = " ".join(run(f"diff {a} {b}").output.split())
        assert SAYS in shown and "is damaged" in shown, shown
    files["whole"].write_bytes(b"")  # one that doesn't open at all, and the other
    shown = " ".join(run("diff {whole} {bag}").output.split())
    assert SAYS in shown and "is damaged" in shown and "is empty" in shown, shown


def test_every_result_names_it(setup, trip, tmp_path):
    """The file, table or answer that is kept, not only the log of the run that made it."""
    run, files = setup
    kept = {}
    for name, command in {
        "export": "export {bag} -t /imu/data -o {out}/e --json -",
        "export, split": "export {bag} -t /imu/data -o {out}/split --split a=0.5 --split b=0.5 --json -",
        "benchmark": "benchmark {bag} --metrics {out}/metrics.json --baseline {out}/base.json --json -",
        "contract check": "contract check {bag} --contract {out}/contract.yaml --json -",
        "contract init": "contract init {bag} -o {out}/c.yaml",
        "contract init, JSON": "contract init {bag} {whole} -o {out}/c.json",
        "contract check with that contract": "contract check {whole} --contract {out}/c.json --json -",
        "dataset create": "dataset create d",
        "dataset add-version": "dataset add-version d 1 --bag {bag} --bag {whole} -t /imu/data",
        "dataset list": "dataset list --json -",
        "dataset table": "dataset list",
        "dataset export": "dataset export d 1 -o {out}/ds",
    }.items():
        result = run(command)
        assert result.exit_code == 0, (name, result.output)
        kept[name] = result.stdout
    assert [SAYS in n for n in json.loads(kept["export"])["notes"]] == [True]
    assert "1 of 2 bags incomplete" in kept.pop("dataset table")
    for name in ("contract init", "contract init, JSON"):  # said once in the terminal, and kept
        written = tmp_path / ("c.json" if "JSON" in name else "c.yaml")
        kept[name] = " ".join(yaml.safe_load(written.read_text())["_missing_parts"])
        assert load_contract(written).topics
    kept["export's listing"] = (tmp_path / "e" / LISTING).read_text()
    kept["card"] = build_dataset_card(tmp_path / "e", "me/e")
    made = tmp_path / "ds" / "d" / "1"
    for name in (LISTING, "dataset_config.json", "README.md"):
        kept[f"dataset's {name}"] = (made / name).read_text()
    kept["dataset's card"] = build_dataset_card(made, "me/d")
    client, ids = _client(run)
    kept["/api/datasets/d"] = client.get("/api/datasets/d").text
    kept["/api/compare/topics"] = client.post("/api/compare/topics", json={
        "topic": "/imu/data", "bag_ids": [ids["trip_0.mcap"], ids["whole.mcap"]]}).text
    for name in ("dataset create", "dataset add-version", "dataset export"):
        del kept[name]
    assert [name for name, text in kept.items() if SAYS not in text] == []

    # Back again: nothing says so, though the version was made without it.
    shutil.copy(files["bag"], trip / "trip_1.mcap")
    assert run("dataset export d 1 -o {out}/ds").exit_code == 0
    again = [made / name for name in (LISTING, "dataset_config.json", "README.md")]
    assert not [p.name for p in again if SAYS in p.read_text()]


@pytest.mark.parametrize("command", [
    "--baseline {out}/base.json --update-baseline", "--baseline {out}/base.json --update-baseline --json -",
    "--baseline {out}/new.json --update-baseline", "--baseline {out}/new.json", "--baseline {out}/new.json --json -"])
def test_no_baseline_is_made_from_it(setup, command):
    """Would catch: {"message_count": 1200} written for a third of a recording, with only a line on
    stderr to say so, and the next whole one compared with it."""
    run, files = setup
    new, base = (files["out"] / n for n in ("new.json", "base.json"))
    before = base.read_text()
    result = run("benchmark {bag} --metrics {out}/metrics.json " + command)
    shown = " ".join(result.output.split())
    assert result.exit_code == 1 and shown.count(SAYS) == 1 and "Can't make a baseline from" in shown, shown
    assert result.stdout == "" and not new.exists() and base.read_text() == before
    with pytest.raises(IncompleteBagError, match="Can't make a baseline from .* use the copy"):
        capture_baseline(files["bag"], [MetricSpec("message_count")])
    # What the error says to do, either way.
    shutil.copy(files["bag"], files["out"] / "copy.mcap")
    assert run("benchmark {out}/copy.mcap --metrics {out}/metrics.json " + command).exit_code == 0
    new.unlink(missing_ok=True)
    shutil.copy(files["bag"], files["bag"].with_name("trip_1.mcap"))
    assert run("benchmark {bag} --metrics {out}/metrics.json " + command).exit_code == 0


@pytest.mark.parametrize("files_yaml", [
    "relative_file_paths:\n    - trip_0.mcap\n    # after the camera restarted\n    - trip_1.mcap\n    - trip_2.mcap\n",
    "relative_file_paths: [trip_0.mcap, trip_1.mcap, trip_2.mcap]",
    "relative_file_paths: [trip_0.mcap,\n    trip_1.mcap, trip_2.mcap]\n",
    '"relative_file_paths": ["trip_0.mcap", "trip_1.mcap", "trip_2.mcap"]\n',
], ids=["comment", "no final newline", "wrapped list", "quoted key"])
def test_split_checks_read_the_whole_yaml_list(trip, setup, files_yaml):
    """A different layout of valid metadata must not turn one shard into a baseline."""
    run, files = setup
    (trip / "metadata.yaml").write_text(
        'rosbag2_bagfile_information:\n  "storage_identifier": mcap\n  ' + files_yaml)
    assert scanner.bags_at(trip) == [files["bag"], files["other"]]
    assert scanner.missing_files(trip) == ["trip_1.mcap"]
    result = run("benchmark {bag} --metrics {out}/metrics.json --baseline {out}/new.json --update-baseline")
    assert result.exit_code == 1 and not (files["out"] / "new.json").exists()
    with pytest.raises(IncompleteBagError):
        capture_baseline(files["bag"], [MetricSpec("message_count")])
    assert SAYS in json.dumps(tools.call("bag_summary", {"bag": str(files["bag"])}))
    shutil.copy(files["bag"], trip / "trip_1.mcap")
    assert scanner.missing_files(trip) == []
    assert SAYS not in json.dumps(tools.call("bag_summary", {"bag": str(files["bag"])}))


@pytest.mark.parametrize("build", ["2026-02-30", "!time 2026-12-26"])
def test_unrelated_metadata_cannot_hide_a_missing_file(trip, build):
    with (trip / "metadata.yaml").open("a") as metadata:
        metadata.write(f"  custom_data:\n    build: {build}\n")
    assert scanner.bags_at(trip) == [trip / "trip_0.mcap", trip / "trip_2.mcap"]
    assert scanner.missing_files(trip) == ["trip_1.mcap"]


@pytest.mark.parametrize("kind", ["directory", "broken symlink"])
def test_matching_a_filename_does_not_supply_the_data(trip, kind):
    absent = trip / "trip_1.mcap"
    if kind == "directory":
        absent.mkdir()
    else:
        try:
            absent.symlink_to(trip / "not-here")
        except OSError:
            pytest.skip("Creating symlinks is unavailable")
    with pytest.raises(IncompleteBagError):
        capture_baseline(trip / "trip_0.mcap", [MetricSpec("message_count")])
    assert scanner.missing_files(trip) == [absent.name]


def test_a_contract_made_without_a_file_says_so_when_it_is_used(setup):
    """Would catch: a note that only someone who opens the contract file sees."""
    run, files = setup
    assert run("contract init {bag} -o {out}/c.yaml").exit_code == 0
    shutil.copy(files["bag"], files["bag"].with_name("trip_1.mcap"))
    contract = load_contract(files["out"] / "c.yaml")
    assert SAYS in contract.missing_parts[0]
    checked = check_contract(files["whole"], contract)
    assert checked.passed and "may lack what a missing file held" in checked.notes[0]
    result = run("contract check {whole} --contract {out}/c.yaml")
    assert result.exit_code == 0 and "PASS" in result.output
    said = tools.call("run_qc", {"path": str(files["whole"]), "contract": str(files["out"] / "c.yaml")})
    assert said["passed"] and [SAYS in n for n in said["notes"]] == [True]


@pytest.mark.parametrize("json_to", [[], ["--json", "-"], ["--json", "{out}/r.json"]], ids=["table", "json", "json file"])
def test_an_export_prints_its_warnings_once(trip, tmp_path, json_to):
    """In a process of its own: pytest listens to the log too. Would catch: no
    warning on stderr, because the command collects them for ``--json``."""
    done = subprocess.run(
        [sys.executable, "-m", "resurrector.cli.main", "export", str(trip / "trip_0.mcap"), "-t", "/imu/data",
         "--start", "0.5", "-o", str(tmp_path / "e"), "--split", "a=0.5", "--split", "b=0.5",
         *(a.format(out=tmp_path) for a in json_to)],
        capture_output=True, text=True, timeout=120, env={**os.environ, "COLUMNS": "400"})
    assert done.returncode == 0, done.stderr
    assert done.stderr.count(SAYS) == 1, done.stderr


def test_commands_that_read_only_the_index_name_it_too(trip, tmp_path, caplog):
    """The second scan reads no bag, and list and tag never do."""
    db = str(tmp_path / "i.db")
    assert CliRunner().invoke(app, ["scan", str(trip), "--db", db]).exit_code == 0
    for command in (["scan", str(trip)], ["list"], ["list", "--json", "-"], ["tag", str(trip / "trip_0.mcap")]):
        caplog.clear()
        scanner.SAID.get().clear()  # a new process
        result = CliRunner().invoke(app, [*command, "--db", db], env={"COLUMNS": "60"})
        assert result.exit_code == 0
        assert caplog.text.count(SAYS) == (command != ["list"]), command
        if command == ["list"]:  # under the table, which says "incomplete", as for a damaged bag
            table, _, below = result.stdout.partition("2 bags.")
            assert "incomplete" in table and SAYS not in table
            assert [x for x in below.splitlines() if SAYS in x] == [
                f"Incomplete: trip_0.mcap, trip_2.mcap: Part of this recording is missing: {SAYS}"], result.stdout


def test_list_names_what_each_recording_lacks(tmp_path):
    """Two robots, one folder name: the same sentence for each, by the bags' names."""
    for robot in "abcdefg":
        (tmp_path / robot).mkdir()
        folder = _folder(tmp_path / robot, listed=["trip_0.mcap", "trip_1.mcap"])
        generate_bag(folder / "trip_0.mcap", BagConfig(duration_sec=0.2))
    db = str(tmp_path / "i.db")
    assert CliRunner().invoke(app, ["scan", str(tmp_path), "--db", db]).exit_code == 0
    said = [x for x in CliRunner().invoke(app, ["list", "--db", db]).stdout.splitlines() if x.startswith("Incomplete: ")]
    assert len(said) == 5 and len(set(said)) == 5, said
    assert "2 more" in CliRunner().invoke(app, ["list", "--db", db]).stdout


def test_it_is_not_the_cause_of_what_happened_in_a_window(trip, tmp_path):
    from resurrector.core.copilot import gather_evidence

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


def test_one_db3_file_of_a_recording_names_what_is_missing(tmp_path, caplog):
    """Would catch: the MCAP copy that is read isn't in the metadata.yaml, so
    half a recording is 100/100 and passes ``qc``."""
    folder = _folder(tmp_path, "trip_0.db3", listed=["trip_0.db3", "trip_1.db3"], storage="sqlite3")
    copy = generate_bag(folder / "trip_0.db3.mcap", BagConfig(duration_sec=1.0))
    os.utime(copy, ns=(copy.stat().st_atime_ns, (folder / "trip_0.db3").stat().st_mtime_ns))
    says = "lists trip_1.db3, which isn't in the folder"
    for path in (folder / "trip_0.db3", copy):
        caplog.clear()
        scanner.SAID.get().clear()
        assert says in "".join(i.message for i in BagFrame(path).health_report().issues)
        assert says in caplog.text
        assert CliRunner().invoke(app, ["qc", str(path), "--fail-on-error"]).exit_code == 1
        assert not tools.call("run_qc", {"path": str(path)})["passed"]
        with pytest.raises(IncompleteBagError):
            diff_bags(path, path)
    # Both converted, and their .db3 files deleted: nothing is missing.
    copy.with_name("trip_1.db3.mcap").write_bytes(b"")
    (folder / "trip_0.db3").unlink()
    assert scanner.missing_files(copy) == []


@pytest.mark.parametrize("files, gone", [
    ("trip_0.mcap trip_2.mcap", "trip_0.mcap to trip_2.mcap, and trip_1.mcap isn't there"),
    ("trip_0.db3 trip_1.db3 trip_4.db3", "trip_0.db3 to trip_4.db3, and trip_2.db3, trip_3.db3 aren't there"),
    ("trip_0.mcap trip_9.mcap", "trip_1.mcap, trip_2.mcap, trip_3.mcap and 5 more aren't there"),  # named as the folder
    ("trip_0.mcap.zstd trip_2.mcap notes_7.txt", "trip_1.mcap isn't there"),
    ("rosbag2_2026_12_25-10_00_00_0.mcap rosbag2_2026_12_25-10_00_00_2.mcap", "10_00_00_1.mcap isn't there"),
    # Whole, or numbered by hand.
    ("trip_0.mcap", None), ("trip_0.mcap trip_1.mcap", None), ("trip_2.mcap", None),
    ("trip_1.mcap trip_3.mcap", None), ("trip_00.mcap trip_02.mcap", None), ("trip0.mcap trip2.mcap", None),
    ("run_2026_12_24.mcap run_2026_12_26.mcap", None), ("trip_0.mcap trip_20261226.mcap", None),
    ("speed_0.mcap speed_5.mcap speed_10.mcap", None), ("trip_0.mcap trip_2.mcap home.mcap", None),
    ("trip_0.mcap trip_2.mcap back_0.mcap", None), ("trip_0.mcap trip_1.db3 trip_2.mcap", None),
    ("trip_0.mcap trip_2.mcap metadata.yaml", None),
    ("trip_0.db3 trip_0.db3.mcap trip_1.db3", None),  # converted
])
def test_a_number_that_a_folder_skips(tmp_path, files, gone):
    folder = tmp_path / "trip"
    folder.mkdir()
    for name in files.split():
        (folder / name).write_bytes(b"")
    note = scanner.numbering_note(folder / files.split()[0])
    assert (gone in note and "may be missing" in note and "no metadata.yaml" in note) if gone else note is None, note
    assert scanner.missing_note(folder / files.split()[0]) is None  # it's a guess: no gate fails on it


@pytest.mark.parametrize("command", ["info {bag}", "health {bag}", "export {bag} -o {out}/e", "diff {bag} {bag}",
                                     "contract init {bag} -o {out}/c.yaml", "tool bag_summary --bag {bag}"])
def test_every_command_says_that_a_number_is_skipped(trip, tmp_path, caplog, command):
    (trip / "metadata.yaml").unlink()
    result = CliRunner().invoke(app, [a.format(bag=trip / "trip_0.mcap", out=tmp_path) for a in command.split()])
    assert result.exit_code == 0, result.output
    assert len([r for r in caplog.records if "trip_1.mcap isn't there" in r.getMessage()]) == 1 or (
        "trip_1.mcap isn't there" in result.stdout), result.output
    shutil.copy(trip / "trip_0.mcap", trip / "trip_1.mcap")
    assert scanner.numbering_note(trip / "trip_0.mcap") is None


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


def test_a_skipped_number_is_a_warning_in_health(trip, tmp_path):
    (trip / "metadata.yaml").unlink()
    part = trip / "trip_0.mcap"
    (issue,) = [i for i in BagFrame(part).health_report().issues if i.check_name == "missing_file"]
    assert issue.severity.value == "warning" and "trip_1.mcap isn't there" in issue.message
    tool = tools.call("health_check", {"bag": str(part)})
    assert [i["severity"] for i in tool["issues"] if i["check"] == "missing_file"] == ["warning"]
    for command in ("health", "qc", "info"):
        shown = json.loads(CliRunner().invoke(app, [command, str(part), "--json", "-"]).stdout)
        assert "trip_1.mcap isn't there" in json.dumps(shown), command
    assert CliRunner().invoke(app, ["qc", str(trip), "--fail-on-error"]).exit_code == 0
