"""A bag with two topics that would share a file, one of them damaged."""

from __future__ import annotations

from pathlib import Path


def write_clash_bag(path: Path) -> Path:
    """/a/b and /a_b have a file each called a_b; 7 of the 60 messages of /a_b are cut short."""
    from mcap.writer import Writer

    from resurrector.demo.sample_bag import SCHEMAS, _encode_joint_state

    name = "sensor_msgs/msg/JointState"
    with open(path, "wb") as f:
        w = Writer(f)
        w.start(profile="ros2")
        sid = w.register_schema(name=name, encoding="ros2msg", data=SCHEMAS[name]["data"].encode())
        ids = {t: w.register_channel(topic=t, message_encoding="cdr", schema_id=sid) for t in ("/a/b", "/a_b")}
        for i in range(60):
            t = 1_700_000_000 * 10**9 + i * 10_000_000
            for topic, cid in ids.items():
                data = _encode_joint_state(t // 10**9, t % 10**9, ["j"], [float(i)], [], [])
                w.add_message(cid, log_time=t, publish_time=t,
                              data=data[:16] if topic == "/a_b" and i % 9 == 2 else data)
        w.finish()
    return path
