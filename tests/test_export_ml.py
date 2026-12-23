"""What asking for an ML format this install or the exporter doesn't have says.

The formats themselves: test_rlds_export.py and test_lerobot_export.py.
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import pytest

from resurrector.core.bag_frame import BagFrame
from tests.fixtures.generate_test_bags import generate_bag, BagConfig


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield Path(d)


@pytest.fixture
def sample_bag(tmp_dir):
    return generate_bag(tmp_dir / "sample.mcap", BagConfig(duration_sec=2.0))


def test_rlds_raises_helpful_error_when_tf_missing(tmp_dir, sample_bag, monkeypatch):
    """If tensorflow isn't available, the user gets a clear install hint.

    Hides tensorflow via sys.modules so this runs (rather than skips) in
    CI's all-exports job too, where a skip would trip the RLDS guard step.
    """
    import sys
    monkeypatch.setitem(sys.modules, "tensorflow", None)
    bf = BagFrame(sample_bag)
    with pytest.raises(ImportError, match="tensorflow"):
        bf.export(
            topics=["/imu/data", "/joint_states"],
            format="rlds",
            output=str(tmp_dir / "rlds_out"),
            sync=True,
        )


def test_unknown_format_lists_lerobot_and_rlds(tmp_dir, sample_bag):
    """The error message should mention the new formats so users know they exist."""
    bf = BagFrame(sample_bag)
    with pytest.raises(ValueError, match="lerobot.*rlds|rlds.*lerobot"):
        bf.export(topics=["/imu/data"], format="bogus")
