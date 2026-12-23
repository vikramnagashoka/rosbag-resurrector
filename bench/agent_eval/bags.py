"""The eval's bags: generated ones with known faults, test fixtures, real recordings.

Generated bags come from ``resurrector.demo.sample_bag`` (the generator
``resurrector demo`` uses) and the test fixtures; they're written once
under ``<runs_home>/bags/`` and rewritten when their spec changes. Real
bags are the three in ``bench/run.py``'s baseline suite under $ROSDATA;
they're read in place, never copied.

Every answer comes from ``truth.py`` reading these files, so the fault
parameters below are only there to make the faults exist. None of them
is typed into a checker.

A run sees its bag under a neutral name (``robot_run.mcap``): a file
called ``drops.mcap`` would hand the agent the answer.
"""

from __future__ import annotations

import json
import shutil
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path

from bench.agent_eval import REPO, runs_home
from bench.agent_eval.robotics.recordings import write_arm_bag, write_contact_bag, write_drive_bag

# Generated with sample_bag.generate_bag(BagConfig(**spec)). Times are
# deliberately off the round seconds so an agent can't guess them.
SYNTHETIC: dict[str, dict] = {
    # What `resurrector demo` writes (cli/main.py: BagConfig(duration_sec=5.0)).
    "demo": {"duration_sec": 5.0},
    # One topic loses 70% of its messages for 2.6 s; nothing else is irregular.
    "drops": {"duration_sec": 20.0, "drop_messages": True, "drop_topic": "/lidar/scan",
              "drop_start_sec": 7.3, "drop_duration_sec": 2.6, "drop_rate": 0.7},
    # One topic goes silent for 3 s: the robot "stops".
    "stall": {"duration_sec": 20.0, "time_gap": True, "gap_topic": "/joint_states",
              "gap_start_sec": 13.4, "gap_duration_sec": 3.0},
    # The raw camera goes silent for 1.7 s.
    "camgap": {"duration_sec": 20.0, "time_gap": True, "gap_topic": "/camera/rgb",
               "gap_start_sec": 11.2, "gap_duration_sec": 1.7},
}

# Small fixtures shared by the eval and its tests.
ROBOTICS = {"drive": (write_drive_bag, 2), "arm_imu": (write_arm_bag, 1), "contact": (write_contact_bag, 2)}
FIXTURES = ("sync_fast_vs_slow", "undecodable", *ROBOTICS)

# Keys for the baseline suite of bench/run.py (relative to $ROSDATA).
REAL: dict[str, str] = {
    "construction_17gb": "construction/site1/site1_session02",
    "garmi_010": "vla/grasp_cup/garmi_demo_010",
    "lidar_tactile": "lidar-tactile/mcap/bucket/teleop/2026-05-09-17-08-12/001",
}

WORKSPACE_NAME = "robot_run.mcap"
# Recorded in each generated bag's spec, so a change to complete_schemas rewrites the bags.
SCHEMAS = "complete: rosbags ROS2_HUMBLE msgdefs"
MSG_FOLDER = "ros_ws/src"  # where task workspaces get a bag's .msg definitions


@dataclass
class Bag:
    key: str
    path: Path
    kind: str  # synthetic | fixture | real
    size: int = 0
    msg_dir: Path | None = None  # .msg folder for the undecodable fixture
    problem: str = ""
    spec: dict = field(default_factory=dict)

    @property
    def copy_into_workspace(self) -> bool:
        return self.kind != "real"

    def to_dict(self) -> dict:
        d = asdict(self)
        d["path"] = str(self.path)
        d["msg_dir"] = str(self.msg_dir) if self.msg_dir else None
        return d


def bags_dir() -> Path:
    return runs_home() / "bags"


def _spec_matches(path: Path, spec: dict) -> bool:
    meta = path.with_suffix(".spec.json")
    try:
        return path.is_file() and json.loads(meta.read_text()) == spec
    except (OSError, ValueError):
        return False


def _write_spec(path: Path, spec: dict) -> None:
    path.with_suffix(".spec.json").write_text(json.dumps(spec, indent=2, sort_keys=True))


def complete_schemas(path: Path) -> None:
    """Rewrite ``path`` with every ros2msg schema taken from rosbags' ROS 2 Humble types.

    A schema without its dependency blocks (sample_bag wrote those before
    0.10.0) decodes only with Resurrector's built-in decoders, so the shell
    arm would fail on a defect real bags don't have. Taking the text from
    rosbags keeps the eval's bags right whatever the generators write.
    Messages, times, channels and sequence numbers are copied unchanged.
    """
    from mcap.reader import make_reader
    from mcap.writer import Writer
    from rosbags.typesys import Stores, get_typestore

    store = get_typestore(Stores.ROS2_HUMBLE)
    tmp = path.with_name(f".{path.name}.tmp")
    with open(path, "rb") as src, open(tmp, "wb") as dst:
        reader = make_reader(src)
        summary = reader.get_summary()
        w = Writer(dst)
        w.start(profile="ros2", library="agent-eval")
        schema_ids, channel_ids = {}, {}
        for sid, s in summary.schemas.items():
            data = s.data
            if s.encoding == "ros2msg":
                data = store.generate_msgdef(s.name, ros_version=2)[0].encode()
            schema_ids[sid] = w.register_schema(s.name, s.encoding, data)
        for cid, ch in summary.channels.items():
            channel_ids[cid] = w.register_channel(ch.topic, ch.message_encoding, schema_ids[ch.schema_id],
                                                  dict(ch.metadata))
        for _schema, ch, m in reader.iter_messages(log_time_order=True):
            w.add_message(channel_ids[ch.id], log_time=m.log_time, data=m.data,
                          publish_time=m.publish_time, sequence=m.sequence)
        w.finish()
    tmp.replace(path)


def _fixture_modules():
    """The test fixtures' writers. bench/ runs from a checkout, where tests/ exists."""
    if str(REPO) not in sys.path:
        sys.path.insert(0, str(REPO))
    from tests.fixtures import sync_fixtures, undecodable_bag

    return sync_fixtures, undecodable_bag


def build_robotics(out: Path | None = None) -> dict[str, Bag]:
    """Generate the standalone robotics set without the pilot bags or rosbags."""
    out = out or bags_dir()
    out.mkdir(parents=True, exist_ok=True)
    generated = {}
    for key, (writer, version) in ROBOTICS.items():
        path = out / f"{key}.mcap"
        spec = {"generator": writer.__name__, "version": version}
        if not _spec_matches(path, spec):
            writer(path)
            _write_spec(path, spec)
        generated[key] = Bag(key, path, "fixture", path.stat().st_size, spec=spec)
    return generated


def build_generated(out: Path | None = None) -> dict[str, Bag]:
    """Write the synthetic and fixture bags that are missing or out of date."""
    from resurrector.demo.sample_bag import BagConfig, generate_bag

    out = out or bags_dir()
    out.mkdir(parents=True, exist_ok=True)
    bags: dict[str, Bag] = {}
    for key, cfg in SYNTHETIC.items():
        path = out / f"{key}.mcap"
        spec = {"generator": "sample_bag.generate_bag", "config": cfg, "schemas": SCHEMAS}
        if not _spec_matches(path, spec):
            generate_bag(path, BagConfig(**cfg))
            complete_schemas(path)
            _write_spec(path, spec)
        bags[key] = Bag(key, path, "synthetic", path.stat().st_size, spec=spec)

    sync_fixtures, undecodable_bag = _fixture_modules()
    path = out / "sync_fast_vs_slow.mcap"
    spec = {"generator": "tests/fixtures/sync_fixtures.fast_vs_slow", "schemas": SCHEMAS}
    if not _spec_matches(path, spec):
        built = sync_fixtures.fast_vs_slow(out / "_sync")
        shutil.move(str(built.path), path)
        shutil.rmtree(out / "_sync", ignore_errors=True)
        complete_schemas(path)
        _write_spec(path, spec)
    bags["sync_fast_vs_slow"] = Bag("sync_fast_vs_slow", path, "fixture", path.stat().st_size, spec=spec)

    path = out / "undecodable.mcap"
    msg_dir = out / "undecodable_msgs"
    spec = {"generator": "tests/fixtures/undecodable_bag.write_undecodable_bag", "msg_dir": "undecodable_msgs"}
    if not _spec_matches(path, spec) or not (msg_dir / "acme_msgs" / "msg" / "Gizmo.msg").is_file():
        undecodable_bag.write_undecodable_bag(path)
        shutil.rmtree(msg_dir, ignore_errors=True)
        undecodable_bag.write_msg_folder(msg_dir)
        _write_spec(path, spec)
    bags["undecodable"] = Bag("undecodable", path, "fixture", path.stat().st_size, msg_dir=msg_dir, spec=spec)
    bags.update(build_robotics(out))
    return bags


def real_bags() -> dict[str, Bag]:
    """The baseline suite's bags, or a ``problem`` saying why one is missing."""
    from bench.run import ROSDATA, SUITES, resolve_bag

    bags = {}
    for key, rel in REAL.items():
        assert rel in SUITES["baseline"], f"{rel} left bench/run.py's baseline suite"
        b = resolve_bag(ROSDATA / rel)
        if b.mcap is None:
            bags[key] = Bag(key, ROSDATA / rel, "real", problem=b.problem or "not downloaded")
        else:
            bags[key] = Bag(key, b.mcap, "real", b.size, spec={"rosdata": rel})
    return bags


def all_bags(generate: bool = True) -> dict[str, Bag]:
    gen = build_generated() if generate else {}
    return {**gen, **real_bags()}


def place_in_workspace(bag: Bag, ws: Path) -> tuple[Path, Path | None]:
    """Copy a small bag (and its .msg folder) into ``ws``; real bags stay put.

    Returns the bag path and the .msg folder as the agent sees them.
    """
    msg = None
    if bag.msg_dir is not None:
        msg = ws / MSG_FOLDER
        shutil.copytree(bag.msg_dir, msg, dirs_exist_ok=True)
    if not bag.copy_into_workspace:
        return bag.path, msg
    dest = ws / "bags" / WORKSPACE_NAME
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(bag.path, dest)
    return dest, msg
