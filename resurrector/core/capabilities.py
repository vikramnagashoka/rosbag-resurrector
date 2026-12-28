"""Runtime detection of optional capabilities.

Each capability corresponds to a feature in the dashboard that requires
something the base ``pip install rosbag-resurrector`` does not pull in —
either an extra (``[vision]``, ``[all-exports]``) or a system binary
(``mcap`` CLI, a ROS 2 install on PATH). An extra's install command is
the one that adds it to this copy, however it was installed.

The dashboard's Search / Bridge / Library / Export surfaces import
``get_capabilities()`` to render the same install banner everywhere
instead of each page rolling its own ImportError handler.

Keep this list narrow: a capability earns inclusion only when a
real UI surface gates on it. Adding speculative entries here just
clutters the response shape.
"""
from __future__ import annotations

import importlib
import os
import platform
import shutil
from dataclasses import dataclass
from importlib.util import find_spec
from types import ModuleType
from typing import Any

from resurrector.core.exceptions import MissingExtraError
from resurrector.core.paths import ROS_INSTALL_ROOT

ROS2_INSTALL_DOCS = "https://docs.ros.org/en/jazzy/Installation.html"
ROS2_INSTALL = f"Install ROS 2 (which provides rclpy). See {ROS2_INSTALL_DOCS}"
MCAP_RELEASES = "https://github.com/foxglove/mcap/releases"


def import_problem(name: str) -> str | None:
    """Why the package ``name`` can't be imported, or None if it can. One that
    is there may still fail, with any exception: a system library it needs is
    missing, or it was built for another Python. Installing it again won't help."""
    try:
        importlib.import_module(name)
    except ModuleNotFoundError as e:
        if e.name == name:
            return f"{name} not installed"
        why = e
    except Exception as e:
        why = e
    else:
        return None
    return f"{name} is installed, but fails to load: {(str(why).splitlines() or [type(why).__name__])[0]}"


def load_extra(name: str, extra: str, feature: str, needs: str = "") -> ModuleType:
    """The package ``name`` of the extra ``extra``.

    Raises:
        MissingExtraError: It isn't installed.
        ImportError: It is, and fails to load.
    """
    if problem := import_problem(name):
        if problem.endswith("not installed"):
            raise MissingExtraError(extra, feature, needs)
        raise ImportError(f"{feature} can't run: {problem}")
    return importlib.import_module(name)


def sourced_ros_distro() -> str | None:
    """The ROS 2 this shell has sourced, e.g. "humble", or None. ROS_DISTRO
    alone doesn't tell: the ros:* Docker images set it without sourcing."""
    return os.environ.get("ROS_DISTRO") if os.environ.get("AMENT_PREFIX_PATH") else None


def ros2_setup_script() -> str | None:
    """The ``setup.bash`` to source for live mode: of the newest ROS 2 under
    /opt/ros, or None when there is none or this shell has ROS sourced."""
    if sourced_ros_distro():
        return None
    found = sorted(ROS_INSTALL_ROOT.glob("*/share/rclpy"))
    return str(found[-1].parent.parent / "setup.bash") if found else None


# A frozen copy holds its own Python, which a sourced ROS 2 doesn't reach.
FROZEN_ROS2_FIX = (
    "{name} can't load ROS 2's Python packages. In a shell with ROS 2 sourced, run "
    "`python3 -m venv ~/resurrector-venv && ~/resurrector-venv/bin/pip install rosbag-resurrector`, "
    "then use ~/resurrector-venv/bin/resurrector for live mode."
)


def ros2_fix() -> dict[str, Any]:
    """How to get rclpy here: source an installed ROS 2, else install it.
    Not the [bridge-live] extra: pip can't install rclpy."""
    from resurrector.core import invocation
    if invocation.install_kind() == "frozen":
        return {"install_command": FROZEN_ROS2_FIX.format(name=invocation.frozen_name()), "restart_applies": False}
    setup = ros2_setup_script()
    if setup is None:
        return {"install_command": ROS2_INSTALL}
    return {"install_command": f"source {setup}",
            "install_note": "ROS 2 is installed but not sourced. Run this, then start Resurrector again "
                            "from the same shell."}


@dataclass(frozen=True)
class Capability:
    """One optional feature.

    ``install_command`` for an extra is the command that adds it to this
    copy of Resurrector (see :func:`resurrector.core.invocation.extra_install`),
    one line the dashboard pastes into a copy block. ``install_note`` is
    text to show beside it ("" when none), e.g. that uvx runs a temporary
    copy. ``restart_applies`` is False where the command puts the extra in
    another copy (the desktop app, uvx, ``uv run --with``, ``pipx run``),
    so restarting this dashboard won't turn the feature on and the
    dashboard drops its "restart" line; the note says what will.
    """

    name: str
    available: bool
    install_command: str
    description: str
    install_note: str = ""
    restart_applies: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "available": self.available,
            "install_command": self.install_command,
            "install_note": self.install_note,
            "restart_applies": self.restart_applies,
            "description": self.description,
        }


def _vision_available() -> bool:
    """CLIP search needs sentence-transformers.

    Presence-only: importing it pulls in torch, several seconds in which the
    dashboard would answer nothing, and every page load asks.
    """
    return find_spec("sentence_transformers") is not None


def _bridge_live_available() -> bool:
    return import_problem("rclpy") is None


def _all_exports_available() -> bool:
    """Both formats the extra unlocks can run: zarr, and tensorflow for RLDS.

    Presence-only (``find_spec``): importing tensorflow costs seconds and
    this runs on every capabilities request.
    """
    from resurrector.core.export import export_dependency_problem
    return all(export_dependency_problem(f) is None for f in ("zarr", "rlds"))


def _all_exports_description() -> str:
    """What the extra unlocks, plus why RLDS stays off where pip can't
    deliver tensorflow (Python 3.14, Intel macOS on 3.13, ...).

    The explanation lives here because the dashboard pastes
    ``install_command`` into a copy block: it must stay a runnable command,
    and the extra's pip command still installs Zarr on these platforms.
    """
    from resurrector.core import export
    base = "Zarr and RLDS (TFRecord) export formats"
    if export.tensorflow_wheels_available() or export.export_dependency_problem("rlds") is None:
        return base
    return (
        f"{base}. On this interpreter the extra installs Zarr only: "
        f"{export.tensorflow_missing_detail()}. For RLDS, use {export.TENSORFLOW_WHERE}."
    )


def _ros1_convert_available() -> bool:
    """Converting ROS 1 ``.bag`` to MCAP needs the ``mcap`` CLI binary, or
    ``rosbags`` from the ``[ros1]`` extra."""
    return shutil.which("mcap") is not None or find_spec("rosbags") is not None


def ros1_convert_install() -> dict[str, Any]:
    """How to get a ``.bag`` converter: the ``[ros1]`` extra, except in the
    desktop app, which can't load extras.

    There it's the ``mcap`` CLI: Homebrew on macOS (or wherever brew is);
    elsewhere the release download, which has no one-line command.

    No ``# macOS`` after the command: interactive zsh passes ``#`` and what
    follows to brew as formula names.
    """
    from resurrector.core import invocation
    if invocation.install_kind() != "frozen":
        return _extra("ros1")
    if platform.system() == "Darwin" or shutil.which("brew"):
        return {"install_command": "brew install mcap",
                "install_note": f"Or download the mcap CLI from {MCAP_RELEASES}"}
    return {"install_command": f"Download the mcap CLI for your platform from {MCAP_RELEASES} and put it on PATH"}


def _publish_available() -> bool:
    """Publishing to the HuggingFace Hub needs huggingface_hub."""
    return find_spec("huggingface_hub") is not None


def _copilot_available() -> bool:
    """The 'Ask your bag' copilot needs the anthropic SDK."""
    return find_spec("anthropic") is not None


def _lerobot_available() -> bool:
    """LeRobot export drives LeRobot's own dataset writer (Python 3.12+).

    Presence-only, like ``_all_exports_available``: importing the writer
    pulls in torch, and this runs on every capabilities request.
    """
    from resurrector.core.export import export_dependency_problem
    return export_dependency_problem("lerobot") is None


def _restart_applies() -> bool:
    """False where an extra's install command makes another copy rather than
    adding to this one: the desktop app can't load extras, and uvx, ``uv run
    --with`` and ``pipx run`` copies are temporary."""
    from resurrector.core import invocation
    kind = invocation.install_kind()
    return kind != "frozen" and kind not in invocation.TEMPORARY_KINDS


def _extra(extra: str) -> dict[str, Any]:
    from resurrector.core.invocation import extra_install
    install = extra_install(extra)
    return {"install_command": install.command, "install_note": install.note,
            "restart_applies": _restart_applies()}


def _lerobot_install() -> dict[str, Any]:
    """Below Python 3.12 the extra installs nothing here: the command is for
    a 3.12+ install (uv tool / uvx / pipx switch Python themselves)."""
    from resurrector.core.lerobot_export import missing_lerobot_error
    error = missing_lerobot_error()
    return {"install_command": error.install_command, "install_note": error.install_note,
            "restart_applies": _restart_applies()}


def get_capabilities() -> dict[str, Capability]:
    """Return the runtime-detected capability map keyed by name."""
    caps = [
        Capability(
            name="vision",
            available=_vision_available(),
            description="Semantic frame search via CLIP embeddings",
            **_extra("vision"),
        ),
        Capability(
            name="bridge_live",
            available=_bridge_live_available(),
            description="Record / relay topics from a running ROS 2 system in real time",
            **ros2_fix(),
        ),
        Capability(
            name="ros1_convert",
            available=_ros1_convert_available(),
            description="Open ROS 1 .bag files (converted to MCAP on first use)",
            **ros1_convert_install(),
        ),
        Capability(
            name="all_exports",
            available=_all_exports_available(),
            # This install's command even where tensorflow has no wheel: it
            # still delivers Zarr, and the description says where RLDS works.
            description=_all_exports_description(),
            **_extra("all-exports"),
        ),
        Capability(
            name="lerobot",
            available=_lerobot_available(),
            description="LeRobot v3 dataset export (state, actions, camera video). Needs Python 3.12+",
            **_lerobot_install(),
        ),
        Capability(
            name="publish",
            available=_publish_available(),
            description="Publish datasets to the HuggingFace Hub with an auto card",
            **_extra("publish"),
        ),
        Capability(
            name="copilot",
            available=_copilot_available(),
            description="'Ask your bag' — grounded natural-language analysis",
            **_extra("copilot"),
        ),
    ]
    return {c.name: c for c in caps}
