"""Robot log truth independent of the MCAP summary and the Resurrector reader."""

import random
import struct

import pytest
from mcap.writer import CompressionType, IndexType, Writer

from resurrector import BagFrame
from resurrector.core.exceptions import UnreadableBagError


@pytest.mark.parametrize("index", [IndexType.ALL, IndexType.CHUNK, IndexType.MESSAGE, IndexType.NONE])
@pytest.mark.parametrize("codec", [CompressionType.NONE, CompressionType.LZ4, CompressionType.ZSTD])
@pytest.mark.parametrize("layout", ["full", "channel only", "no channels"])
def test_recorded_time_and_payload(tmp_path, index, codec, layout):
    """Crossing chunk boundaries, tied times, delayed delivery and exact window ends."""
    path = tmp_path / "arm.mcap"
    t0 = 1_750_000_000_000_000_123
    rng = random.Random(5612)
    samples = []
    summary = layout == "full"
    with path.open("wb") as stream:
        w = Writer(stream, chunk_size=620, compression=codec, index_types=index, use_statistics=summary,
                   repeat_channels=layout != "no channels", repeat_schemas=summary, use_summary_offsets=summary)
        w.start(profile="ros2")
        schema = w.register_schema("lab_msgs/msg/Encoder", "ros2msg", b"uint64 ticks\n")
        channels = {topic: w.register_channel(topic, "cdr", schema) for topic in ("/elbow", "/wrist", "/grip")}
        for i in range(480):
            topic = rng.choice(list(channels))
            t = t0 + max(0, i + rng.randrange(-22, 8)) * 1_000_000
            ticks = 2**60 + i
            w.add_message(channels[topic], log_time=t, publish_time=t, data=struct.pack("<4sQ", b"\0\1\0\0", ticks))
            samples.append((t, topic, ticks))
        w.finish()
    bf = BagFrame(path)
    if layout == "no channels":
        # This layout explicitly requires recovery. A clean empty result
        # would incorrectly imply that the sensor never recorded data.
        with pytest.raises(UnreadableBagError, match="mcap recover"):
            list(bf._parser.read_messages(["/grip"]))
        return
    for start, stop in [(0, 180), (177, 310), (0, 600), (249, 250)]:
        lo, hi = t0 + start * 10**6, t0 + stop * 10**6
        for topics in (["/grip"], ["/wrist", "/elbow"], None):
            expected = sorted((row for row in samples if lo <= row[0] < hi and
                               (topics is None or row[1] in topics)), key=lambda row: row[0])
            got = [(m.timestamp_ns, m.topic, m.data["ticks"]) for m in bf._parser.read_messages(topics, lo, hi)]
            assert got == expected
    assert bf.metadata.message_count == len(samples)
