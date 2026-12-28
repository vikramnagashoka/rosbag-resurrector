"""``--json`` on the read commands: one writer (``jsonout.emit_json``), two destinations.

``--json -`` puts the JSON alone on stdout and everything else the command
prints on stderr, so an agent can parse stdout. ``--json PATH`` writes the
file and prints the "saved to" line, byte for byte as qc, diff, benchmark,
contract check and ``health --format json -o`` did before 0.10.0. Where an
agent tool exists (info, quicklook), the payload is the tool's dict.

Before: ``--json -`` created a file named ``-``; info, health, list,
quicklook, export, report and dataset list had no --json at all.
"""

from __future__ import annotations

import json
import shutil
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from resurrector.agent import tools
from resurrector.cli import jsonout
from resurrector.cli import main as cli
from resurrector.cli.main import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders
from resurrector.ingest.parser import unregister_decoder
from tests.fixtures.undecodable_bag import GIZMO_TYPE, write_msg_folder, write_undecodable_bag


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    for var in ("RESURRECTOR_DB_PATH", "RESURRECTOR_ALLOWED_ROOTS", "RESURRECTOR_AGENT_LOG",
                "RESURRECTOR_AGENT_MAX_BYTES", "RESURRECTOR_OUT", custom_decoders.ENV_VAR):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)
    custom_decoders._reset_for_tests()
    yield
    custom_decoders._reset_for_tests()
    unregister_decoder(GIZMO_TYPE)


@pytest.fixture(scope="module")
def bags(tmp_path_factory):
    root = tmp_path_factory.mktemp("json_bags")
    a = generate_bag(root / "a.mcap", BagConfig(duration_sec=2.0))
    b = generate_bag(root / "b.mcap", BagConfig(  # a camera gap at 0.8-1.4 s, lidar drops at 0.5-1.5 s
        duration_sec=2.0, time_gap=True, gap_topic="/camera/rgb", gap_start_sec=0.8, gap_duration_sec=0.6,
        drop_messages=True, drop_topic="/lidar/scan", drop_start_sec=0.5, drop_duration_sec=1.0))
    metrics = root / "metrics.json"
    metrics.write_text(json.dumps([
        {"name": "rate:/imu/data", "direction": "higher_is_better", "tolerance": 0.1},
        {"name": "health_score", "direction": "higher_is_better", "tolerance": 0.1},
    ]))
    return {"a": a, "b": b, "metrics": metrics, "root": root}


def run(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


def indexed(bags, tmp_path) -> Path:
    db = tmp_path / "idx.db"
    assert run("scan", bags["root"], "--db", db).exit_code == 0
    return db


def command(name: str, bags, tmp_path) -> list:
    """The args of one command with --json, before ``--json DEST``."""
    if name in ("list", "dataset-list"):
        db = indexed(bags, tmp_path)
        return ["list", "--db", db] if name == "list" else ["dataset", "list", "--db", db]
    if name == "benchmark":
        baseline = tmp_path / "baseline.json"
        assert run("benchmark", bags["b"], "--metrics", bags["metrics"], "--baseline", baseline,
                   "--update-baseline").exit_code == 0
        return ["benchmark", bags["a"], "--metrics", bags["metrics"], "--baseline", baseline]
    if name == "contract-check":
        contract = tmp_path / "contract.json"
        assert run("contract", "init", bags["a"], "-o", contract).exit_code == 0
        return ["contract", "check", bags["b"], "-c", contract]
    return {
        "info": ["info", bags["a"]],
        "health": ["health", bags["a"]],
        "quicklook": ["quicklook", bags["a"]],
        "export": ["export", bags["a"], "-t", "/imu/data", "-o", tmp_path / "export"],
        "export-presets": ["export", "--list-presets"],
        "report": ["report", bags["a"], "-s", "0.5", "-e", "1.5", "-o", tmp_path / "incident.html"],
        "qc": ["qc", bags["a"], bags["b"]],
        "diff": ["diff", bags["a"], bags["b"]],
    }[name]


NAMES = ["info", "health", "list", "quicklook", "export", "export-presets", "report",
         "dataset-list", "qc", "diff", "benchmark", "contract-check"]


# ---------------------------------------------------------------- --json -


@pytest.mark.parametrize("name", NAMES)
def test_dash_prints_only_json_on_stdout(name, bags, tmp_path):
    # Would catch: `--json -` creating a file named "-", or a table, note or
    # "saved to" line landing on stdout next to the JSON.
    args = command(name, bags, tmp_path)
    r = run(*args, "--json", "-")
    assert r.exit_code == 0, r.output
    json.loads(r.stdout)  # the whole of stdout, so nothing else is there
    assert r.stdout.endswith("}\n")
    assert not (tmp_path / "-").exists()


@pytest.mark.parametrize("name", [n for n in NAMES if n not in ("export", "report")])
def test_dash_and_file_write_the_same_bytes(name, bags, tmp_path):
    # Would catch: stdout and file going through different serializers.
    args = command(name, bags, tmp_path)
    out = tmp_path / "out.json"
    to_file = run(*args, "--json", out)
    assert to_file.exit_code == 0, to_file.output
    to_stdout = run(*args, "--json", "-")
    assert to_stdout.stdout == out.read_text() + "\n"


def test_dash_sends_the_commands_other_output_to_stderr(bags, tmp_path):
    # Would catch: the redirect only covering one console. The report line
    # comes from main's console, the "Loaded" line from undecodable's.
    r = run("report", bags["a"], "-s", "0.5", "-e", "1.5", "-o", tmp_path / "r.html", "--json", "-")
    assert "Report written to" in r.stderr and "Report written to" not in r.stdout
    bag = write_undecodable_bag(tmp_path / "u.mcap")
    src = write_msg_folder(tmp_path / "ws" / "src")
    r = run("export", bag, "-o", tmp_path / "ex", "--decoders", src, "--json", "-")
    assert r.exit_code == 0, r.output
    assert "Loaded" in r.stderr
    assert json.loads(r.stdout)["files_total"] >= 1


def test_dash_catches_stray_prints(bags, tmp_path, monkeypatch):
    # Would catch: relying on commands printing nothing, instead of routing
    # stdout. A print() from library code during the command goes to stderr.
    import resurrector.core.qc as qc_module

    real = qc_module.run_qc

    def noisy(*a, **k):
        print("progress: 50%")
        return real(*a, **k)

    monkeypatch.setattr(qc_module, "run_qc", noisy)
    r = run("qc", bags["a"], "--json", "-")
    assert r.exit_code == 0, r.output
    assert json.loads(r.stdout)["bags"]
    assert "progress: 50%" in r.stderr


def test_stdout_is_restored_after_the_command(bags, tmp_path):
    # Would catch: the redirect outliving its command (the next command's
    # table vanishing into stderr), also when the command exits non-zero.
    assert run("info", tmp_path / "missing.mcap", "--json", "-").exit_code == 1
    assert run("qc", bags["a"], "--json", "-").exit_code == 0
    assert jsonout._SAVED_STDOUT == []
    plain = run("qc", bags["a"])
    assert "Bag-side QC" in plain.stdout


def test_usage_error_after_dash_leaves_stdout_alone(bags):
    # Would catch: the redirect entered while parsing --json - and never
    # exited when a later argument fails to parse (diff's BAG2 is missing).
    # A generator-based redirect then ran its finally at garbage collection
    # and pointed sys.stdout at a dead CliRunner stream.
    import gc

    before = sys.stdout
    for _ in range(3):
        r = CliRunner().invoke(app, ["diff", "--json", "-", str(bags["a"])])
        assert r.exit_code == 2
    gc.collect()
    assert sys.stdout is before
    assert jsonout._SAVED_STDOUT == []


def test_dash_on_a_bag_that_cant_be_read_is_an_error_on_stderr_only(tmp_path):
    # Would catch: an error turning into half a JSON document on stdout.
    r = run("info", tmp_path / "nope.mcap", "--json", "-")
    assert r.exit_code == 1
    assert r.stdout == ""
    assert "nope.mcap" in r.stderr


def test_dash_in_a_real_process(bags, tmp_path):
    # Would catch: anything CliRunner hides (logging set up on import,
    # sys.stdout replaced, buffering) leaking into the real stdout.
    env = {**os.environ, "RESURRECTOR_HOME": str(tmp_path / "home")}
    p = subprocess.run([sys.executable, "-m", "resurrector.cli.main", "quicklook", str(bags["b"]),
                        "--json", "-"], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr
    assert json.loads(p.stdout)["bag"] == str(bags["b"])


# ---------------------------------------------------------------- --json PATH


GOLDEN = Path(__file__).parent / "fixtures" / "golden_0_9_0"
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?")


def _same_shape(a, b) -> bool:
    """Whether ``a`` has ``b``'s keys, in order, and types. Items of a list
    must each look like some item of the other's; null fits anything."""
    if a is None or b is None:
        return True
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return list(a) == list(b) and all(_same_shape(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return all(any(_same_shape(x, y) for y in b) for x in a)
    return True


def assert_matches_golden(text: str, name: str, bags, tmp_path) -> None:
    """``text`` is what 0.9.0 wrote for ``name`` (tests/fixtures/golden_0_9_0/,
    captured by running the v0.9.0 CLI on the same demo bags; paths shown
    as <BAGS> and <TMP>). Byte for byte, except that the last digits of a
    float may differ by platform: then every non-number byte must still
    match, and every number must match in type and to 1e-9.

    What 0.9.0 got wrong is corrected in the saved files. In 0.10.0: rates
    counted one interval too many (21.1 Hz for 20.85) and were rounded twice
    in a message (20.9), and health measured
    gaps against the average rate, which the gaps themselves bring down, so
    it found 12 of 18 missing camera frames, reported a gap twice (as a rate
    drop too), didn't say that a lidar lost 8 of 20 messages, an error, and
    said nothing of a topic without messages; health's issues had no
    start_sec and end_sec; and diff didn't give both rates of every topic
    (``shared_topics``). After such a fix, run with
    RR_UPDATE_GOLDEN=1: it saves the new values, and fails if a key, the
    order of keys or a type changed."""
    got = text.replace(str(bags["root"]), "<BAGS>").replace(str(tmp_path), "<TMP>")
    want = (GOLDEN / f"{name}.json").read_text()
    if got == want:
        return
    if os.environ.get("RR_UPDATE_GOLDEN"):
        assert _same_shape(json.loads(got), json.loads(want)), f"{name}: the JSON's shape changed since 0.9.0"
        (GOLDEN / f"{name}.json").write_text(got)
        return
    assert _NUMBER.sub("#", got) == _NUMBER.sub("#", want), f"{name}: the JSON's shape or text changed since 0.9.0"

    def same(a, b, where):
        assert type(a) is type(b), f"{name} {where}: {a!r} vs 0.9.0's {b!r}"
        if isinstance(a, dict):
            assert list(a) == list(b), f"{name} {where}: keys {list(a)} vs {list(b)}"
            for k in a:
                same(a[k], b[k], f"{where}.{k}")
        elif isinstance(a, list):
            assert len(a) == len(b), f"{name} {where}: length"
            for i, (x, y) in enumerate(zip(a, b)):
                same(x, y, f"{where}[{i}]")
        elif isinstance(a, float):
            assert a == pytest.approx(b, rel=1e-9, abs=1e-12), f"{name} {where}"
        else:
            assert a == b, f"{name} {where}: {a!r} vs 0.9.0's {b!r}"

    same(json.loads(got), json.loads(want), "$")


@pytest.mark.parametrize("name,saved", [
    ("qc", "QC report"), ("diff", "Diff"), ("benchmark", "Benchmark report"), ("contract-check", "Result"),
])
def test_file_mode_is_byte_for_byte_what_it_was(name, saved, bags, tmp_path):
    # Would catch: emit_json changing the format of files CI jobs already
    # parse, and any change to the reports themselves since 0.9.0 (a key
    # renamed in core, a reordered field): R9 RG2 asks for a pre-change golden.
    args = command(name, bags, tmp_path)
    out = tmp_path / "out.json"
    r = run(*args, "--json", out)
    assert r.exit_code == 0, r.output
    assert r.stdout == f"{saved} saved to {out}\n"
    assert_matches_golden(out.read_text(), name, bags, tmp_path)


def test_health_json_is_format_json_on_one_code_path(bags, tmp_path):
    # Would catch: --json and --format json drifting apart, or the pre-0.10
    # file format changing (the dict below is the 0.9 writer's).
    from resurrector.core.bag_frame import BagFrame

    via_format = tmp_path / "f.json"
    via_json = tmp_path / "j.json"
    r = run("health", bags["b"], "--format", "json", "-o", via_format)
    assert r.exit_code == 0 and r.stdout == f"Report saved to {via_format}\n"
    assert run("health", bags["b"], "--json", via_json).exit_code == 0
    assert via_format.read_bytes() == via_json.read_bytes()
    assert run("health", bags["b"], "--format", "json").stdout == run("health", bags["b"], "--json", "-").stdout
    bf = BagFrame(bags["b"])
    rep, t0 = bf.health_report(), bf.metadata.start_time_ns
    assert any(i.start_time_ns for i in rep.issues)
    expected = {str(bags["b"]): {
        "score": rep.score,
        "issues": [{"check": i.check_name, "severity": i.severity.value, "message": i.message,
                    "topic": i.topic, "start_time": i.start_time_sec,
                    # Would catch: only epoch seconds, which no command's --start takes.
                    "start_sec": None if i.start_time_ns is None else round((i.start_time_ns - t0) / 1e9, 9),
                    "end_sec": None if i.end_time_ns is None else round((i.end_time_ns - t0) / 1e9, 9)}
                   for i in rep.issues],
        "recommendations": rep.recommendations,
        "topic_scores": {k: v.score for k, v in rep.topic_scores.items()},
    }}
    assert via_json.read_text() == json.dumps(expected, indent=2)
    # RG3: and what 0.9.0 wrote for `health --format json -o`.
    assert_matches_golden(via_format.read_text(), "health", bags, tmp_path)


def test_export_without_a_bag_is_a_usage_error(tmp_path):
    # Would catch: raising the click package's UsageError, which Typer 0.29
    # (its own Click copy) doesn't catch: a traceback, and on a plain install
    # no click package at all.
    r = run("export")
    assert r.exit_code == 2
    assert "Missing argument 'PATH'" in r.stderr and "Traceback" not in r.output


def _typer_needs_click() -> bool:
    from importlib.metadata import requires

    return any(r.split(";")[0].strip().lower().startswith("click") for r in requires("typer") or [])


@pytest.mark.skipif(_typer_needs_click(), reason="this Typer imports click itself")
def test_cli_imports_without_the_click_package():
    # Typer 0.29 dropped its click dependency, so a plain install may not
    # have it; resurrector.cli.main must not import it.
    code = ("import sys; sys.modules['click'] = None; import resurrector.cli.main as m; "
            "from typer.testing import CliRunner; r = CliRunner().invoke(m.app, ['export', '--list-presets', '--json', '-']); "
            "assert r.exit_code == 0, r.output; import json; json.loads(r.stdout)")
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]


def test_health_json_and_output_together_is_a_usage_error(bags, tmp_path):
    r = run("health", bags["a"], "--json", tmp_path / "a.json", "-o", tmp_path / "b.json")
    assert r.exit_code == 2
    assert "not both" in r.stderr


def test_file_that_cant_be_written_is_one_line(bags, tmp_path, monkeypatch):
    # Would catch: a traceback for a disk that is full by the time the JSON is written.
    def full(*a, **kw):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("resurrector.cli.jsonout.write_whole", full)
    r = run("info", bags["a"], "--json", tmp_path / "x.json")
    assert r.exit_code == 1
    assert "Traceback" not in r.output
    assert len(r.stderr.strip().splitlines()) == 1 and "Can't write" in r.stderr


# ---------------------------------------------------------------- payloads


def test_info_json_is_the_bag_summary_tool_dict_with_health(bags, tmp_path):
    # Would catch: info --json inventing its own schema instead of the tool's.
    r = run("info", bags["a"], "--json", "-")
    payload = json.loads(r.stdout)
    tool = tools.call("bag_summary", {"bag": str(bags["a"])}, tools.make_context(tmp_path / "out"))
    assert set(tool) - {"health_hint"} <= set(payload)
    assert [t["topic"] for t in payload["topics"]] == [t["topic"] for t in tool["topics"]]
    health = tools.call("health_check", {"bag": str(bags["a"])}, tools.make_context(tmp_path / "out"))
    assert payload["health_score"] == health["score"]
    assert all(t["health_score"] == health["topic_scores"].get(t["topic"]) for t in payload["topics"])


def test_quicklook_json_adds_groups_issues_and_recommendations(bags):
    payload = json.loads(run("quicklook", bags["b"], "--json", "-").stdout)
    assert all("group" in t and "health_score" in t for t in payload["topics"])
    assert payload["issues_total"] >= 1 and payload["issues"]
    assert len(payload["recommendations"]) <= 3


def test_info_json_reads_a_bag_outside_the_agent_roots(bags, tmp_path, monkeypatch):
    # Would catch: --json refusing a path `info` reads (an external drive,
    # /data on Linux, a ../ path) because it goes through the agent tools.
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(allowed))
    r = run("info", bags["a"], "--json", "-")
    assert r.exit_code == 0, r.output
    assert json.loads(r.stdout)["bag"] == str(bags["a"].resolve())
    refused = tools.call("bag_summary", {"bag": str(bags["a"])}, tools.make_context(allowed / "out"))
    assert refused["error"]["code"] == "path_not_allowed"  # the agent surfaces still check


def test_info_json_ignores_definitions_only_agents_loaded(tmp_path, monkeypatch):
    # Would catch: info --json calling a topic decodable that info, export
    # and every other command can't decode (decoders.json is agent state).
    bag = write_undecodable_bag(tmp_path / "u.mcap")
    src = write_msg_folder(tmp_path / "ws" / "src")
    home = Path(os.environ["RESURRECTOR_HOME"])
    home.mkdir(parents=True, exist_ok=True)
    (home / tools.DECODERS_FILE).write_text(json.dumps({"paths": [str(src)]}))
    payload = json.loads(run("info", bag, "--json", "-").stdout)
    assert [u["topic"] for u in payload["undecodable"]] == ["/gizmo"]
    # RESURRECTOR_DECODERS, which every command honours, does decode it.
    monkeypatch.setenv(custom_decoders.ENV_VAR, str(src))
    custom_decoders._reset_for_tests()
    payload = json.loads(run("info", bag, "--json", "-").stdout)
    assert payload["undecodable"] == []


def test_list_json_says_when_there_are_more(bags, tmp_path, monkeypatch):
    # Would catch: the 100-row cap cutting the list without saying so.
    db = indexed(bags, tmp_path)
    full = json.loads(run("list", "--db", db, "--json", "-").stdout)
    assert full["count"] == 2 and "truncated" not in full
    assert {Path(b["path"]).name for b in full["bags"]} == {"a.mcap", "b.mcap"}
    assert set(full["bags"][0]) >= {"path", "size_bytes", "start_utc", "duration_sec", "topic_count",
                                    "message_count", "health_score", "tags"}
    monkeypatch.setattr(cli, "LIST_LIMIT", 1)
    cut = json.loads(run("list", "--db", db, "--json", "-").stdout)
    assert cut["count"] == 1 and cut["truncated"] is True and "--has-topic" in cut["hint"]


def test_export_json_names_the_skipped_topics(tmp_path):
    bag = write_undecodable_bag(tmp_path / "u.mcap")
    generate_bag(tmp_path / "plain.mcap", BagConfig(duration_sec=1.0))
    r = run("export", bag, "-o", tmp_path / "ex", "--skip-undecodable", "--json", "-")
    payload = json.loads(r.stdout)
    assert [t["topic"] for t in payload["skipped_topics"]] == ["/gizmo"]
    assert "Left out" in r.stderr


def test_export_json_with_a_preset_reports_the_format_written(bags, tmp_path):
    payload = json.loads(run("export", bags["a"], "--preset", "training-tabular", "-o", tmp_path / "tt",
                             "--json", "-").stdout)
    assert payload["format"] == "parquet" and payload["preset"] == "training-tabular"
    assert payload["files_total"] >= 1 and payload["bytes"] > 0


def test_dataset_list_json_empty_and_full(bags, tmp_path):
    db = indexed(bags, tmp_path)
    assert json.loads(run("dataset", "list", "--db", db, "--json", "-").stdout) == {"datasets": [], "count": 0}
    assert run("dataset", "create", "pick", "--db", db, "--desc", "demo").exit_code == 0
    payload = json.loads(run("dataset", "list", "--db", db, "--json", "-").stdout)
    assert payload["count"] == 1 and payload["datasets"][0]["name"] == "pick"
    # Would catch: str(datetime) ("2026-12-09 01:47:32", no zone) next to
    # list --json's ISO UTC start_utc. DuckDB stores the default as local time.
    from datetime import datetime, timezone

    created = datetime.fromisoformat(payload["datasets"][0]["created_at"])
    assert created.utcoffset().total_seconds() == 0
    assert abs((datetime.now(timezone.utc) - created).total_seconds()) < 600


def test_emit_json_refuses_types_it_would_stringify(tmp_path):
    # Would catch: default=str turning a numpy int64 into the string "42",
    # or a naive datetime into a zone-less string, with no test noticing.
    import numpy as np
    from datetime import datetime

    for bad in (np.int64(42), datetime(2026, 1, 1)):
        with pytest.raises(TypeError):
            jsonout.emit_json({"x": bad}, tmp_path / "x.json", "X")
    jsonout.emit_json({"p": tmp_path}, tmp_path / "ok.json", "X")
    assert json.loads((tmp_path / "ok.json").read_text()) == {"p": str(tmp_path)}


def test_every_json_option_routes_stdout():
    # Would catch: a new --json option declared without the shared callback,
    # whose `-` would then print tables next to the JSON.
    import typer.main

    group = typer.main.get_command(app)
    found = []

    def walk(cmd, path):
        for p in getattr(cmd, "params", []):
            if "--json" in getattr(p, "opts", []):
                found.append(" ".join(path))
                assert p.callback is not None, f"{' '.join(path)} --json has no callback"
        for name, sub in getattr(cmd, "commands", {}).items():
            walk(sub, path + [name])

    walk(group, [])
    expected = [
        "info", "health", "list", "quicklook", "export", "report", "dataset list",
        "qc", "diff", "benchmark", "contract check",
    ]
    if "agent" in getattr(group, "commands", {}):
        # #46's `resurrector agent status --json`, listed here so #46 doesn't
        # edit this file (a squash merge after this one would conflict).
        expected.append("agent status")
    assert sorted(found) == sorted(expected)


# ---------------------------------------------------------------- resurrector tool list flags


def test_tool_flag_given_once_is_a_list_of_one(bags):
    # Would catch: `--fields x` failing with "Input should be a valid list"
    # (the `resurrector tool --help` example did, before).
    r = run("tool", "read_series", "--bag", bags["a"], "--topic", "/imu/data",
            "--fields", "linear_acceleration.x", "--start", "0.5", "--end", "0.52")
    assert r.exit_code == 0, r.stdout
    assert "linear_acceleration.x" in json.loads(r.stdout)["columns"]
    r = run("tool", "sync_topics", "--bag", bags["a"], "--topics", "/imu/data", "--topics", "/joint_states",
            "--end", "0.5")
    assert r.exit_code == 0, r.stdout


def test_tool_null_list_flag_stays_null(bags):
    # `--topics null` is "no topics given", not a list holding null.
    r = run("tool", "health_check", "--bag", bags["a"], "--topics", "null")
    assert r.exit_code == 0, r.stdout


def test_tool_flags_with_an_equals_sign_keep_the_value(bags, tmp_path):
    # Would catch: `--bag=my-run.mcap` looking for my_run.mcap, and
    # `--start=-1` refused as "not a number", because the dashes of the
    # whole token turned into underscores.
    bag = tmp_path / "my-run.mcap"
    shutil.copy(bags["a"], bag)
    r = run("tool", "bag_summary", f"--bag={bag}")
    assert r.exit_code == 0, r.stdout
    from resurrector.cli.main import _parse_tool_args
    assert _parse_tool_args(["--max-points=5", "--start=-1", "--topic=/a-b"]) == {
        "max_points": 5, "start": -1, "topic": "/a-b"}


def test_tool_text_that_looks_like_a_number_stays_text(bags, tmp_path):
    # Would catch: a folder named 2026 refused with "Input should be a valid string".
    folder = tmp_path / "2026"
    folder.mkdir()
    shutil.copy(bags["a"], folder / "a.mcap")
    from resurrector.agent.tools import REGISTRY
    from resurrector.cli.main import _parse_tool_args
    fn = REGISTRY["find_bags"].fn
    assert _parse_tool_args(["--path", "2026", "--query", "true", "--limit", "3"], fn) == {
        "path": "2026", "query": "true", "limit": 3}
    assert _parse_tool_args(["--path", "null"], fn) == {"path": None}
    r = run("tool", "read_series", "--bag", bags["a"], "--topic", "/imu/data", "--fields", "1")
    assert "valid string" not in r.stdout


def test_tool_name_value_without_dashes_names_the_fix(bags):
    # Would catch: `tool bag_summary bag=run.mcap` answered with
    # `--bag bag=run.mcap`, which fails when pasted.
    r = run("tool", "read_series", f"bag={bags['a']}", "topic=/imu/data")
    hint = json.loads(r.stdout)["error"]["hint"]
    assert f"--bag={bags['a']} --topic=/imu/data" in hint


def test_benchmark_update_baseline_still_prints_json(bags, tmp_path):
    # Would catch: `--update-baseline --json -` printing nothing on stdout
    # (there is no report in that mode), so an agent parsing it gets "".
    baseline = tmp_path / "base.json"
    r = run("benchmark", bags["a"], "--metrics", bags["metrics"], "--baseline", baseline,
            "--update-baseline", "--json", "-")
    assert r.exit_code == 0, r.output
    payload = json.loads(r.stdout)
    assert payload["metrics"] == json.loads(baseline.read_text())
    assert "written to" in r.stderr


def test_tool_args_json_keeps_mcp_types(bags):
    # --args is the MCP payload verbatim: a string where a list goes is still an error.
    r = run("tool", "read_series", "--args", json.dumps({"bag": str(bags["a"]), "topic": "/imu/data",
                                                         "fields": "linear_acceleration.x"}))
    assert r.exit_code == 1
    assert json.loads(r.stdout)["error"]["code"] == "invalid_arguments"


# ---------------------------------------------------------------- outputs an agent reads


def _many_topic_bag(path: Path, n_topics: int = 240) -> Path:
    """``n_topics`` std_msgs/Float64 topics with 85-char names, 30 messages
    each at 10 Hz with a 1 s hole in the middle: a time-gap error and a rate
    warning on every topic (480 issues at 240 topics). At this name length
    100 topics fit the budget compact but not as printed (indent 2)."""
    import struct

    from mcap.writer import Writer

    t0 = 1_700_000_000_000_000_000
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        sid = w.register_schema(name="std_msgs/msg/Float64", encoding="ros2msg", data=b"float64 data")
        for k in range(n_topics):
            cid = w.register_channel(topic=f"/robot/sensors/array_{k:03d}/" + "x" * 60,
                                     message_encoding="cdr", schema_id=sid)
            for i in range(30):
                t = t0 + i * 100_000_000 + (1_000_000_000 if i >= 15 else 0) + k
                w.add_message(channel_id=cid, log_time=t, publish_time=t,
                              data=b"\x00\x01\x00\x00" + struct.pack("<d", float(i)))
        w.finish()
    return path


@pytest.fixture(scope="module")
def many(tmp_path_factory):
    return _many_topic_bag(tmp_path_factory.mktemp("many") / "many.mcap")


@pytest.mark.parametrize("name", ["info", "quicklook"])
def test_full_reports_do_not_depend_on_disk_cache(name, many, tmp_path, monkeypatch):
    """A writable report destination does not imply a writable cache or a reliable file change time."""
    monkeypatch.setattr("resurrector.ingest.scanner.recording_ctime_ns", lambda path: None)
    monkeypatch.setattr(tools.AgentCache, "put", lambda *args: None)
    report = tmp_path / "report.json"
    r = run(name, many, "--json", report)
    assert r.exit_code == 0, r.exception
    data = json.loads(report.read_text())
    assert len(data["topics"]) == data["topics_total"] == 240
    assert all(t["health_score"] is not None for t in data["topics"])
    if name == "quicklook":
        assert len(data["issues"]) == data["issues_total"] == 240


@pytest.mark.parametrize("name", ["info", "quicklook"])
def test_tool_payloads_fit_the_budget_as_printed(name, many):
    # Would catch: the budget measured compact while --json - prints indent 2
    # (24-32% more), so a 240-topic quicklook printed past 24,576 bytes.
    from resurrector.agent import budget

    r = run(name, many, "--json", "-")
    assert r.exit_code == 0, r.output
    assert len(r.stdout.encode()) <= budget.DEFAULT_MAX_BYTES
    payload = json.loads(r.stdout)
    assert payload["topics_total"] == 240 and payload["budget"]["trimmed"]["topics"]["total"] == 240


@pytest.mark.parametrize("name", ["info", "quicklook"])
def test_small_budget_holds_and_keeps_the_real_totals(name, many, monkeypatch):
    # Would catch: the budget record added after the size check (3,061 B at a
    # 3,000 B budget), quicklook's second finalize missing, and the record
    # reporting an already-trimmed count as the total (100 for 240 topics).
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "3000")
    r = run(name, many, "--json", "-")
    assert r.exit_code == 0, r.output
    assert len(r.stdout.encode()) <= 3000
    payload = json.loads(r.stdout)
    trimmed = payload["budget"]["trimmed"]
    assert payload["truncated"] is True and trimmed["topics"]["total"] == 240
    assert trimmed["topics"]["kept"] == len(payload["topics"])
    if name == "quicklook":
        assert trimmed["issues"] == {"total": payload["issues_total"], "kept": len(payload["issues"])}


@pytest.mark.parametrize("name", ["info", "quicklook"])
@pytest.mark.parametrize("length", [170, 230, 260, 290])
def test_small_budget_holds_whatever_the_path_is_called(name, length, tmp_path_factory, monkeypatch):
    # Would catch: a result that can't be cut further printed with indent 2
    # past its budget (3,004 B of 3,000), which came and went with the length
    # of the bag's path. (Past 300 characters, the path in the four commands
    # the result names is most of an eighth of the default budget.)
    base = tmp_path_factory.mktemp("d")
    bag = base / ("p" * (length - len(str(base / "x" / "many.mcap")) + 1)) / "many.mcap"
    assert len(str(bag)) == length
    bag.parent.mkdir()
    _many_topic_bag(bag)
    # The commands in the hints: the same length on every machine.
    monkeypatch.setattr("resurrector.core.invocation.self_command", lambda: ["/home/me/.venv/bin/resurrector"])
    monkeypatch.setenv("RESURRECTOR_AGENT_MAX_BYTES", "3000")
    r = run(name, bag, "--json", "-")
    assert r.exit_code == 0, r.output
    assert json.loads(r.stdout)["topics_total"] == 240
    assert len(r.stdout.encode()) <= 3000


def test_quicklook_issues_hint_names_bounded_follow_ups(many):
    # Would catch: the hint sending agents to `health --json -`, which prints
    # every issue (186 KB on this bag), and the hint itself cut at 200 chars.
    payload = json.loads(run("quicklook", many, "--json", "-").stdout)
    assert payload["issues_truncated"] is True
    hint = payload["issues_hint"]
    assert "tool health_check --bag" in hint and "--topics TOPIC" in hint
    assert "--json health.json" in hint and "--json -" not in hint and not hint.endswith("...")


def test_hints_name_a_file_that_starts_with_a_dash_in_full(many, bags, tmp_path, monkeypatch):
    # Would catch: "No such option '-m'" from the command that a hint gave; and a hint that
    # sends you to the report file for the baseline's topics, of which it lists 30 too.
    from resurrector.core.invocation import command_line

    monkeypatch.chdir(tmp_path)
    here = tmp_path / "-many.mcap"
    here.write_bytes(many.read_bytes())
    quicklook = json.loads(run("quicklook", "./-many.mcap", "--json", "-").stdout)
    report = json.loads(run("report", "./-many.mcap", "--baseline", bags["a"], "-o", "r.html", "--json", "-").stdout)
    one_topic = command_line("tool", "health_check", "--bag", str(here), "--topics", "TOPIC")
    assert one_topic in quicklook["issues_hint"] and one_topic in report["health_issues_hint"]
    assert command_line("health", str(here), "--json", "health.json") in quicklook["issues_hint"]
    assert report["diff"]["topics_added_total"] == 240
    assert command_line("diff", str(bags["a"]), str(here), "--json", "diff.json") in report["diff"]["topics_added_hint"]
    said = run("diff", bags["a"], here, "--json", "diff.json")
    assert said.exit_code == 0 and len(json.loads((tmp_path / "diff.json").read_text())["topics_added"]) == 240


def test_report_json_is_capped_with_totals(many, tmp_path):
    # Would catch: report --json printing every active topic, issue and
    # probable-cause reason (40 KB here, 72 KB on a 295-issue robot bag).
    from resurrector.agent import budget
    from resurrector.cli.main import REPORT_JSON_CAP

    r = run("report", many, "-o", tmp_path / "r.html", "--json", "-")
    assert r.exit_code == 0, r.output
    assert len(r.stdout.encode()) <= budget.DEFAULT_MAX_BYTES
    p = json.loads(r.stdout)
    assert p["topics_total"] == 240 and len(p["topics"]) == REPORT_JSON_CAP and "topics_hint" in p
    assert p["health_issues_total"] == 240 and len(p["health_issues"]) == REPORT_JSON_CAP  # one gap per topic
    assert p["health_issues"][0]["severity"] == "error" and "tool health_check" in p["health_issues_hint"]
    assert p["probable_cause_reasons_total"] == 240 and len(p["probable_cause_reasons"]) == REPORT_JSON_CAP
    # The report file keeps everything.
    assert (tmp_path / "r.html").read_text().count("time_gaps") >= 240
    # Would catch: "probable_cause": "known", which names no cause (AGT-26).
    assert "ap of " in p["probable_cause"] and p["probable_cause_certainty"] == "known"
    said = " ".join(r.stderr.split()) if "probable cause" in r.stderr else " ".join(
        run("report", many, "-o", tmp_path / "r.html").stdout.split())
    assert "probable cause: /" in said and "(certainty: known)" in said


@pytest.mark.parametrize("flags,says", [
    (["-s", 500, "-e", 600], "start (500.0 s) is after the bag ends"),
    (["-s", 1.5, "-e", 0.5], "end (0.5) is before start (1.5)."),
    (["-s", "nan", "-e", 1], "start and end must be finite numbers of seconds."),
    (["-s", "-1"], "can't be negative"),
])
def test_report_refuses_windows_explain_window_refuses(flags, says, bags, tmp_path):
    # Would catch: report clamping a window past the end, a reversed or a NaN
    # window into something else and reporting on it with exit 0 (a 0 s
    # window gave "1 msgs, 1000000000.0 Hz").
    out = tmp_path / "r.html"
    r = run("report", bags["a"], *flags, "-o", out, "--json", "-")
    assert r.exit_code == 1 and r.stdout == "" and not out.exists()
    assert says in r.stderr and "\n" not in r.stderr.strip()


def test_report_and_explain_window_refuse_an_empty_window(bags, tmp_path):
    from resurrector.core.bag_frame import BagFrame

    dur = BagFrame(bags["a"]).metadata.duration_sec
    r = run("report", bags["a"], "-s", dur, "-e", dur + 5, "-o", tmp_path / "r.html")
    assert r.exit_code == 1 and "holds no time inside the bag" in r.stderr
    ctx = tools.make_context(tmp_path / "out")
    for start, end, says in ((dur, dur + 5, "holds no time"), (float("nan"), 1.0, "finite")):
        err = tools.call("explain_window", {"bag": str(bags["a"]), "start": start, "end": end}, ctx)["error"]
        assert err["code"] == "invalid_arguments" and says in err["message"]


@pytest.mark.parametrize("filename", [
    "train/imu_data.parquet", "split_manifest.json", ".resurrector-export.json",
])
def test_export_refuses_a_summary_over_its_own_files(filename, bags, tmp_path):
    out = tmp_path / "tables"
    result = run("export", bags["a"], "-t", "/imu/data", "-o", out, "--split", "train=1",
                 "--json", out / filename, "--overwrite")
    assert result.exit_code != 0 and "conflicts with the export" in result.output
    assert not out.exists() or not list(out.iterdir())


@pytest.mark.parametrize("target", ["table", "hardlink", "source"])
def test_export_refuses_a_summary_over_an_earlier_table(bags, tmp_path, target):
    out = tmp_path / "tables"
    assert run("export", bags["a"], "-t", "/imu/data", "-o", out).exit_code == 0
    imu = out / "imu_data.parquet"
    before = imu.read_bytes()
    source = Path(bags["a"])
    original = source.read_bytes()
    dest = imu
    if target == "hardlink":
        dest = tmp_path / "alias.json"
        dest.hardlink_to(imu)
    elif target == "source":
        dest = source
    result = run("export", bags["a"], "-t", "/joint_states", "-o", out, "--json", dest)
    reason = {"source": "is a recording", "table": "is a file of an export", "hardlink": "holds data, not text"}[target]
    assert result.exit_code != 0 and reason in result.output
    assert source.read_bytes() == original
    assert imu.read_bytes() == before and not (out / "joint_states.parquet").exists()


def test_export_json_lists_only_this_runs_files(bags, tmp_path):
    # Would catch: the summary listing (and summing) everything already in
    # the output folder: other files, and earlier runs into ./export.
    out = tmp_path / "exdir"
    (out / "old").mkdir(parents=True)
    (out / "notes.txt").write_text("keep me")
    (out / "old" / "unrelated.bin").write_bytes(b"\0" * 100_000)
    first = json.loads(run("export", bags["a"], "-t", "/imu/data", "-o", out, "--json", "-").stdout)
    assert [f["file"] for f in first["files"]] == ["imu_data.parquet"] and first["files_total"] == 1
    assert first["bytes"] == (out / "imu_data.parquet").stat().st_size
    second = json.loads(run("export", bags["a"], "-t", "/joint_states", "-o", out, "--overwrite",
                            "--json", "-").stdout)
    assert [f["file"] for f in second["files"]] == ["joint_states.parquet"]
    assert sorted(p.name for p in out.iterdir() if p.name[0] != ".") == [
        "imu_data.parquet", "joint_states.parquet", "notes.txt", "old"]
