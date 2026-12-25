"""No command writes its JSON, report, log or baseline over a recording.

``resurrector qc --json *.mcap`` reads as "the JSON, please", but the shell
hands ``--json`` the first bag of the folder, which qc replaced with a
694-byte report. Sixteen other options did the same.
"""

from __future__ import annotations

import inspect
import os
from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

from resurrector.cli.main import app
from resurrector.demo.sample_bag import BagConfig, generate_bag

# Path options that don't name a report to write: what they read, folders, and
# the two that write a bag (each has its own guard).
NOT_A_REPORT = {
    "--db", "--decoders", "--metrics", "--contract", "--bag", "--args",
    "--out", "--save", "--record", "--allow", "--workspace", "--bags", "report --baseline",
    "export --output", "dataset export --output", "export-frames --output", "demo --output",
}


def _commands(group=None, prefix=()):
    for name, cmd in (group or typer.main.get_command(app)).commands.items():
        if hasattr(cmd, "commands"):
            yield from _commands(cmd, (*prefix, name))
        else:
            yield (*prefix, name), cmd


def _is_path(cmd, param):
    # From the function: typer 0.29 dropped the option's own `type`.
    return "Path" in str(inspect.signature(cmd.callback).parameters[param.name].annotation)


def _path_options():
    """(command, option) for every option in the CLI that takes a path to write."""
    for name, cmd in _commands():
        for param in cmd.params:
            option = param.opts[0]
            if (option.startswith("--") and _is_path(cmd, param)
                    and not {option, f"{' '.join(name)} {option}"} & NOT_A_REPORT):
                yield name, cmd, option


WRITES = [pytest.param(*w, id=f"{' '.join(w[0])} {w[2]}") for w in _path_options()]


@pytest.fixture
def bag(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    return generate_bag(tmp_path / "run.mcap", BagConfig(duration_sec=0.5))


def _run(*args):
    return CliRunner().invoke(app, [str(a) for a in args], env={"COLUMNS": "2000"})


def _required(cmd, option, bag):
    """The arguments ``cmd`` can't do without: the bag for each path."""
    args = []
    for param in cmd.params:
        if param.required and param.opts[0] != option:
            value = bag if _is_path(cmd, param) else "x"
            args += [param.opts[0], value] if param.opts[0].startswith("--") else [value]
    return args


def test_every_command_that_writes_a_report_is_here():
    found = {w.id for w in WRITES}
    assert len([w for w in found if w.endswith("--json")]) >= 12
    assert found >= {"health --output", "contract init --output", "report --output", "scan --log-file",
                     "benchmark --baseline", "list --json", "dataset list --json"}


@pytest.mark.parametrize("name, cmd, option", WRITES)
def test_a_report_never_replaces_the_bag(name, cmd, option, bag):
    # Would catch: a command (a new one too) that writes to the recording it was given.
    before = bag.read_bytes()
    result = _run(*name, option, bag, *_required(cmd, option, bag))
    assert result.exit_code == 2, result.output
    assert f"{bag} is a recording, and writing there would destroy it. {option} takes the file to write" in result.output
    assert bag.read_bytes() == before


def _symlink(bag):
    os.symlink(bag, bag.parent / "out.json")
    return "out.json"


def _hard_link(bag):
    os.link(bag, bag.parent / "out.json")
    return "out.json"


def _through_a_folder_not_there_yet(bag):
    return Path("new", "..", bag.name)


def _bag_folder(bag):
    folder = bag.parent / "trip"
    folder.mkdir()
    (folder / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n")
    return folder


def _bag_folder_metadata(bag):
    return _bag_folder(bag) / "metadata.yaml"  # what `--json trip/*` picks


def _another_bag_not_there_yet(bag):
    return "other.db3"


@pytest.mark.parametrize("spelling", [
    _symlink, _hard_link, _through_a_folder_not_there_yet, _bag_folder, _bag_folder_metadata,
    _another_bag_not_there_yet])
def test_by_any_name(spelling, bag):
    dest = spelling(bag)
    before = {p: p.read_bytes() for p in bag.parent.rglob("*") if p.is_file()}
    result = _run("info", bag, "--json", dest)
    assert result.exit_code == 2, result.output
    assert "--json takes the file to write, or - for the terminal." in result.output
    assert {p: p.read_bytes() for p in bag.parent.rglob("*") if p.is_file()} == before


def test_the_shells_list_of_bags(bag):
    # `resurrector qc --json *.mcap`
    second = bag.with_name("second.mcap")
    second.write_bytes(bag.read_bytes())
    result = _run("qc", "--json", bag, second)
    assert result.exit_code == 2 and "or - for the terminal" in result.output


@pytest.mark.parametrize("dest", ["-", "report.json", "with[a]bracket.json"])
def test_a_file_that_isnt_a_bag_is_written(dest, bag):
    # Control. Again over its own report too.
    for _ in range(2):
        result = _run("info", bag, "--json", dest)
        assert result.exit_code == 0, result.output
    assert dest == "-" or Path(dest).read_text().startswith("{")
