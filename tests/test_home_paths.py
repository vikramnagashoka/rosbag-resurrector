"""``~`` works in every public function and CLI option that takes a path.

Would catch: the README's first Python line, ``BagFrame("~/.resurrector/...")``,
failing with FileNotFoundError; and ``output="~/out"`` creating a folder named
``~`` in the working folder.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from typer.testing import CliRunner

import resurrector
from resurrector.cli.agent import agent_app
from resurrector.cli.app import App
from resurrector.cli.main import app
from resurrector.core.export import Exporter
from resurrector.core.paths import user_path
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest import custom_decoders


@pytest.fixture(scope="module")
def made(tmp_path_factory):
    """One small bag, a decoder folder and a metrics file, under a home folder."""
    home = tmp_path_factory.mktemp("home")
    generate_bag(home / "a.mcap", BagConfig(duration_sec=1.0))
    msgs = home / "ws" / "my_pkg" / "msg"
    msgs.mkdir(parents=True)
    (msgs / "Gizmo.msg").write_text("float64 x\n")
    (home / "metrics.json").write_text('[{"name": "duration"}]')
    return home


@pytest.fixture
def home(made, tmp_path, monkeypatch):
    """``made`` as HOME, with an empty working folder that must stay empty."""
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    monkeypatch.setenv("HOME", str(made))
    monkeypatch.setenv("USERPROFILE", str(made))  # Windows
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.delenv("RESURRECTOR_DB_PATH", raising=False)
    yield made
    custom_decoders._reset_for_tests()
    assert os.listdir(cwd) == [], "something was written into the working folder"


def _density(p):
    from resurrector.ingest.density import compute_density
    return compute_density(p)["/imu/data"]["total"]


def _contract(p):
    from resurrector.core.contract import check_contract, infer_contract
    return check_contract(p, infer_contract([p])).passed


def _benchmark(p):
    from resurrector.core.benchmark import load_specs, run_benchmark
    return run_benchmark(p, load_specs("~/metrics.json")).checks[0].current


def _overlay(p):
    from resurrector.core.cross_bag import align_bags_by_offset
    return align_bags_by_offset([p], "/imu/data").height


def _qc(p):
    from resurrector.core.qc import run_qc
    return run_qc([p]).bags[0].message_count and run_qc(["~"]).bags[0].message_count


def _playback(p):
    from resurrector.bridge.playback import PlaybackEngine
    return PlaybackEngine(p)._metadata.message_count


def _frame_index(p):
    from resurrector.ingest.frame_index import image_topics, read_single_frame
    start = resurrector.BagFrame(p).metadata.start_time_ns
    return image_topics(p) and read_single_frame(p, "/camera/rgb", start)[0] is not None


def _parser(p):
    from resurrector.ingest.parser import MCAPParser, parse_bag
    return MCAPParser(p).path == parse_bag(p).path


def _incident(p):
    from resurrector.core.report import build_incident_report
    return build_incident_report(p, 0, 1, baseline_bag=p)["diff"] is not None


READS = {
    "BagFrame": lambda p: resurrector.BagFrame(p).message_count,
    "BagFrame(Path)": lambda p: resurrector.BagFrame(Path(p)).message_count,
    "parse_bag": _parser,
    "concatenate_bags": lambda p: resurrector.concatenate_bags([p, p])["/imu/data"].message_count,
    "diff_bags": lambda p: resurrector.diff_bags(p, p).message_count_a,
    "scan": lambda p: len(resurrector.scan(p)),
    "load_decoders": lambda p: resurrector.load_decoders("~/ws") == ["my_pkg/msg/Gizmo"],
    "explain_time_range": lambda p: resurrector.explain_time_range(p, 0, 1, use_llm=False).narrative,
    "build_incident_report": _incident,
    "infer_contract, check_contract": _contract,
    "run_benchmark, load_specs": _benchmark,
    "align_bags_by_offset": _overlay,
    "run_qc": _qc,
    "compute_density": _density,
    "frame_index": _frame_index,
    "PlaybackEngine": _playback,
}


@pytest.mark.parametrize("name", READS)
def test_input_paths_expand_home(home, name):
    assert READS[name]("~/a.mcap")


def _bf():
    return resurrector.BagFrame("~/a.mcap")


def _trim(out):
    from resurrector.core.trim import trim_to_mcap
    return trim_to_mcap("~/a.mcap", out + "/t.mcap", 0, 0.5)


def _trim_format(out):
    from resurrector.core.trim import trim_to_format
    return trim_to_format("~/a.mcap", out, 0, 0.5, ["/imu/data"], "parquet")


def _dataset(out):
    mgr = resurrector.DatasetManager(out + "/index.db")
    try:
        mgr.create("d")
        mgr.create_version("d", "1", [resurrector.BagRef(path="~/a.mcap", topics=["/imu/data"])])
        return mgr.export_version("d", "1", out)
    finally:
        mgr.close()


def _dataset_card(out):
    made = _dataset(out)
    typed = out + "/d/1"
    assert resurrector.publish_dataset(typed, "me/d", dry_run=True)
    return made if "/imu/data" in resurrector.build_dataset_card(typed, "me/d") else None


def _index(out):
    from resurrector.ingest.indexer import BagIndex
    index = BagIndex(out + "/index.db")
    index.upsert_bag(resurrector.scan("~/a.mcap")[0], _bf().metadata)
    found = index.get_bag_by_path("~/a.mcap")
    index.close()
    return found and len(resurrector.search("", db_path=out + "/index.db")) == 1


def _contract_file(out):
    from resurrector.core.contract import infer_contract, load_contract, save_contract
    user_path(out).mkdir()
    save_contract(infer_contract(["~/a.mcap"]), out + "/c.json")
    return load_contract(out + "/c.json").topics


def _report(out):
    user_path(out).mkdir()
    return resurrector.generate_incident_report("~/a.mcap", 0, 1, output_path=out + "/r.html").output_path


def _log(out):
    import logging

    from resurrector.logging_config import setup_logging
    logger = logging.getLogger("resurrector")
    before, level = list(logger.handlers), logger.level
    logger.handlers = []
    try:
        setup_logging(log_file=out + "/run.log")
        for h in logger.handlers:
            h.close()
    finally:
        logger.handlers = before
        logger.setLevel(level)
    return True


def _search_results(out):
    from resurrector.core.vision import save_search_results
    return save_search_results([], "nothing", out)


def _recorder(out):
    from resurrector.bridge.recorder import BridgeRecorder
    bf = _bf()
    rec = BridgeRecorder(out + "/rec.mcap", bf.topics)
    msg = next(bf["/imu/data"].iter_messages())
    rec.record(msg.topic, msg.timestamp_ns, msg.raw_data)
    rec.close()
    return rec.output_path


def _video(out):
    pytest.importorskip("cv2", reason="needs [vision-lite]")
    return Exporter().export_video(_bf()["/camera/rgb"], out + "/v.mp4")


def _lerobot(out):
    pytest.importorskip("lerobot", reason="needs [lerobot]")
    return _bf().export(topics=["/imu/data"], format="lerobot", output=out)


def _demo_scene(out):
    from resurrector.demo.scene_bag import generate_scene_bag
    return generate_scene_bag(out + "/scene.mcap")


WRITES = {
    "BagFrame.export": lambda out: _bf().export(topics=["/imu/data"], output=out),
    "BagFrame.export(split)": lambda out: _bf().export(
        topics=["/imu/data"], output=out, split={"train": 0.5, "val": 0.5}),
    "BagFrame.export(lerobot)": _lerobot,
    "Exporter.export": lambda out: Exporter().export(_bf(), ["/imu/data"], output_dir=out),
    "Exporter.export_frames": lambda out: Exporter().export_frames(_bf()["/camera/rgb"], out, max_frames=1),
    "Exporter.export_video": _video,
    "trim_to_mcap": _trim,
    "trim_to_format": _trim_format,
    "DatasetManager": _dataset,
    "publish_dataset, build_dataset_card": _dataset_card,
    "BagIndex, search": _index,
    "save_contract, load_contract": _contract_file,
    "generate_incident_report": _report,
    "setup_logging": _log,
    "save_search_results": _search_results,
    "BridgeRecorder": _recorder,
    "generate_bag": lambda out: generate_bag(out + "/new.mcap", BagConfig(duration_sec=0.1)),
    "generate_scene_bag": _demo_scene,
}


@pytest.mark.parametrize("name", WRITES)
def test_output_paths_expand_home(home, name):
    target = f"out_{list(WRITES).index(name)}"
    assert WRITES[name](f"~/{target}")
    assert any(p.is_file() for p in (home / target).rglob("*"))


def test_a_name_that_only_starts_with_a_tilde_is_left_alone(home):
    # Path.expanduser() raises RuntimeError on this one.
    assert user_path("~$draft.mcap") == Path("~$draft.mcap")
    assert user_path("runs/~/x.mcap") == Path("runs/~/x.mcap")


# ------------------------------------------------------------------ the CLI


def test_cli_expands_home_in_arguments_and_options(home):
    # A shell leaves the ~ of --output=~/x alone.
    out = home / "cli"
    result = CliRunner().invoke(app, [
        "export", "~/a.mcap", "--topics", "/imu/data", "--output=~/cli/data", "--json=~/cli/summary.json"])
    assert result.exit_code == 0, result.output
    assert (out / "data" / "imu_data.parquet").is_file()
    assert json.loads((out / "summary.json").read_text())


def test_cli_expands_home_in_the_index_log_and_repeated_paths(home):
    result = CliRunner().invoke(app, ["scan", "~/a.mcap", "--db=~/cli2/index.db", "--log-file=~/cli2/scan.log"])
    assert result.exit_code == 0, result.output
    assert (home / "cli2" / "index.db").is_file() and (home / "cli2" / "scan.log").is_file()
    result = CliRunner().invoke(app, ["qc", "~/a.mcap", "~/a.mcap", "--json=~/cli2/qc.json"])
    assert len(json.loads((home / "cli2" / "qc.json").read_text())["bags"]) == 2, result.output


def test_every_command_is_registered_where_home_is_expanded():
    # Would catch: a new command group made with typer.Typer().
    def apps(a):
        yield a
        for group in a.registered_groups:
            yield from apps(group.typer_instance)

    found = list(apps(app))
    assert agent_app in found and len(found) >= 5
    assert [a.info.name for a in found if not isinstance(a, App)] == []
