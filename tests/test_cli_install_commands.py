"""Install commands the CLI prints name this install and paste as one line.

Before: `export --list-presets` hard-coded `pip install 'rosbag-resurrector[...]'`
(wrong for uv tool, pipx, a uv venv without pip and the desktop app), and
Rich hard-wrapped the full-path commands at the terminal width, so a copied
command broke across lines. `export-frames --video` without OpenCV ended in
a traceback.
"""

from __future__ import annotations

import sys

import pytest
from typer.testing import CliRunner

from resurrector.cli import main
from resurrector.cli.main import app
from resurrector.core.exceptions import MissingExtraError
from resurrector.core.invocation import extra_install_command
from resurrector.demo.sample_bag import BagConfig, generate_bag

WIDTH = 40  # shorter than any form of install command, even a bare pip install


@pytest.fixture(autouse=True)
def _narrow(monkeypatch, tmp_path):
    """40-column consoles. The widths are set on the module's consoles: a
    COLUMNS already in the environment when main was imported would win
    over a CliRunner env."""
    monkeypatch.setattr(main.console, "_width", WIDTH)
    monkeypatch.setattr(main.err_console, "_width", WIDTH)
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "home"))


@pytest.fixture(scope="module")
def image_bag(tmp_path_factory):
    return generate_bag(tmp_path_factory.mktemp("bag") / "cam.mcap", BagConfig(duration_sec=0.5))


def _lines(text: str) -> list[str]:
    return [line.strip() for line in text.splitlines()]


def _has_whole(text: str, command: str) -> bool:
    assert len(command) > WIDTH  # or the test proves nothing
    return any(line.endswith(command) for line in _lines(text))


def test_list_presets_names_this_installs_commands_unbroken():
    # Would catch: the hard-coded pip commands, and a hard wrap inside the
    # full-path command.
    from resurrector.core.lerobot_export import missing_lerobot_error

    result = CliRunner().invoke(app, ["export", "--list-presets"])
    assert result.exit_code == 0, result.output
    assert _has_whole(result.stdout, missing_lerobot_error().install_command), result.stdout
    assert _has_whole(result.stdout, extra_install_command("all-exports")), result.stdout


def test_publish_missing_extra_prints_the_command_unbroken(tmp_path, monkeypatch):
    import resurrector.core.publish as publish

    def missing(*args, **kwargs):
        raise MissingExtraError("publish", "Publishing", "the huggingface_hub package")

    monkeypatch.setattr(publish, "publish_dataset", missing)
    (tmp_path / "ds").mkdir()
    (tmp_path / "ds" / "x.csv").write_text("a\n1\n")  # an empty folder is refused first
    result = CliRunner().invoke(app, ["publish", str(tmp_path / "ds"), "--repo-id", "me/x", "--no-qc"])
    assert result.exit_code == 1, result.output
    assert _has_whole(result.stdout, extra_install_command("publish")), result.stdout


def test_export_frames_video_without_opencv(image_bag, tmp_path, monkeypatch):
    # Would catch: MissingExtraError from export_video ending in a traceback.
    monkeypatch.setitem(sys.modules, "cv2", None)
    result = CliRunner().invoke(app, ["export-frames", str(image_bag), "-t", "/camera/rgb",
                                      "--video", "-o", str(tmp_path / "v.mp4")])
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output
    assert result.stderr.startswith("Video export needs OpenCV")
    assert len(result.stderr.strip().splitlines()) == 1, result.stderr
    assert _has_whole(result.stderr, extra_install_command("vision-lite")), result.stderr


@pytest.fixture(params=["OSError('libGL.so.1: cannot open shared object file')",
                        "ImportError('libGL.so.1: cannot open shared object file')"])
def broken(request, tmp_path, monkeypatch):
    """Every optional package installed, and failing to load."""
    names = ("cv2", "sentence_transformers", "rclpy", "zarr", "huggingface_hub", "anthropic")
    for name in names:
        (tmp_path / "site" / name).mkdir(parents=True)
        (tmp_path / "site" / name / "__init__.py").write_text(f"raise {request.param}\n")
    for loaded in [m for m in sys.modules if m.split(".")[0] in names]:
        monkeypatch.delitem(sys.modules, loaded)
    monkeypatch.syspath_prepend(str(tmp_path / "site"))


def test_a_package_that_fails_to_load_isnt_called_missing(broken, image_bag, tmp_path, monkeypatch):
    """Would catch: "cv2 not installed", and the command that installs it again, where libGL is
    missing; and one such package ending `doctor` and the dashboard's page of capabilities."""
    from resurrector.bridge.live import rclpy_problem
    from resurrector.cli.doctor import run_all_checks
    from resurrector.core.capabilities import get_capabilities
    from resurrector.core.copilot import explain_time_range
    from resurrector.core.publish import publish_dataset
    from resurrector.core.vision import CLIPEmbedder

    rows = {r.name: r for r in run_all_checks()}
    for feature in ("Video export", "CLIP semantic search", "Live ROS 2 bridge", "Zarr export"):
        assert rows[feature].status == "fail" and not rows[feature].fix_hint, rows[feature]
        assert rows[feature].detail.endswith("is installed, but fails to load: "
                                             "libGL.so.1: cannot open shared object file")
    assert CliRunner().invoke(app, ["doctor"]).exit_code == 0  # none of them is a core check
    assert not get_capabilities()["bridge_live"].available and rclpy_problem().startswith("Live mode")

    (tmp_path / "ds").mkdir()
    (tmp_path / "ds" / "x.csv").write_text("a\n1\n")
    said = [CliRunner().invoke(app, ["export-frames", str(image_bag), "-t", "/camera/rgb", "--video",
                                     "-o", str(tmp_path / "v.mp4")]).stderr,
            CliRunner().invoke(app, ["export", str(image_bag), "-t", "/imu/data", "-f", "zarr",
                                     "-o", str(tmp_path / "out")]).stderr,
            explain_time_range(image_bag, 0, 0.2, use_llm=True).note]
    for run in (CLIPEmbedder()._ensure_loaded, lambda: publish_dataset(tmp_path / "ds", "me/x")):
        with pytest.raises(ImportError) as e:
            run()
        said.append(str(e.value))
    for text in said:
        assert "is installed, but fails to load: libGL.so.1" in text and "pip install" not in text, text
    assert not (tmp_path / "out").exists()


def test_export_missing_extra_on_stderr_unbroken(image_bag, tmp_path, monkeypatch):
    # Control for err_console's soft_wrap default, which every
    # `except ImportError` on stderr relies on.
    monkeypatch.setitem(sys.modules, "zarr", None)
    result = CliRunner().invoke(app, ["export", str(image_bag), "-f", "zarr", "-o", str(tmp_path / "out")])
    assert result.exit_code == 1, result.output
    assert _has_whole(result.stderr, extra_install_command("all-exports")), result.stderr
