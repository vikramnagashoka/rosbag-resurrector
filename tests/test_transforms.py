"""Quaternion, laser scan and downsampling helpers.

The quaternions below come from scipy (``Rotation.from_euler("ZYX", ...)``),
which isn't a dependency, so the values are pinned here. Every result is also
checked by rebuilding the rotation matrix from the angles.
"""

from __future__ import annotations

import warnings

import numpy as np
import polars as pl
import pytest

from resurrector.core.export import Exporter
from resurrector.core.transforms import (
    add_euler_columns,
    downsample_temporal,
    iter_downsample_temporal,
    laser_scan_to_cartesian,
    quaternion_to_euler,
)

# (yaw, pitch, roll) in degrees -> (x, y, z, w)
SCIPY = {
    (30, 20, 10): (0.03813457647485014, 0.189307857412, 0.2392983377447303, 0.9515485246437885),
    (-170, -85, 100): (-0.3833840719012293, -0.6004863623456426, -0.4270034592665654, 0.5568669749803066),
}
LOCKED = {  # pitch +/-90: only yaw - roll (or yaw + roll) is defined
    (30, 90, 40): (0.06162841671621938, 0.7044160264027587, -0.061628416716219325, 0.7044160264027588),
    (30, -90, 40): (0.40557978767263886, -0.5792279653395692, 0.40557978767263886, 0.5792279653395693),
    (30, 90, 0): (-0.18301270189221927, 0.6830127018922193, 0.18301270189221935, 0.6830127018922194),
    (0, 90, 0): (0.0, 0.7071067811865475, 0.0, 0.7071067811865476),
}


@pytest.fixture(autouse=True)
def no_warnings():
    # Would have caught: "RuntimeWarning: invalid value encountered in arcsin".
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        yield


def matrix_of_quaternion(x, y, z, w):
    n = np.sqrt(x * x + y * y + z * z + w * w)
    x, y, z, w = x / n, y / n, z / n, w / n
    return np.array([
        [1 - 2 * (y * y + z * z), 2 * (x * y - w * z), 2 * (x * z + w * y)],
        [2 * (x * y + w * z), 1 - 2 * (x * x + z * z), 2 * (y * z - w * x)],
        [2 * (x * z - w * y), 2 * (y * z + w * x), 1 - 2 * (x * x + y * y)],
    ])


def matrix_of_angles(roll, pitch, yaw):
    (cr, sr), (cp, sp), (cy, sy) = ((np.cos(a), np.sin(a)) for a in (roll, pitch, yaw))
    return (np.array([[cy, -sy, 0], [sy, cy, 0], [0, 0, 1]])
            @ np.array([[cp, 0, sp], [0, 1, 0], [-sp, 0, cp]])
            @ np.array([[1, 0, 0], [0, cr, -sr], [0, sr, cr]]))


@pytest.mark.parametrize("scale", [1.0, 0.99, 1.001, 2.0, -1.0])
@pytest.mark.parametrize("angles", SCIPY)
def test_quaternion_to_euler_matches_scipy_at_any_length(angles, scale):
    # Would have caught: a quaternion of length 2 read as (42.9, 90, 82.3) for (10, 20, 30).
    roll, pitch, yaw = quaternion_to_euler(*(np.array(SCIPY[angles]) * scale))
    assert np.degrees([yaw, pitch, roll]) == pytest.approx(angles, abs=1e-9)


@pytest.mark.parametrize("scale", [1.0, 0.5, 3.0])
@pytest.mark.parametrize("angles", LOCKED)
def test_pitch_of_90_degrees_rebuilds_the_same_rotation(angles, scale):
    # Would have caught: yaw 30, pitch 90, roll 40 read as (90, 90, 90), 10 degrees off.
    q = np.array(LOCKED[angles]) * scale
    roll, pitch, yaw = quaternion_to_euler(*q)
    assert np.degrees(pitch) == pytest.approx(angles[1], abs=1e-6)
    assert roll == 0.0
    assert matrix_of_angles(roll, pitch, yaw) == pytest.approx(matrix_of_quaternion(*q), abs=1e-9)


def test_every_rotation_is_rebuilt_from_its_angles():
    rng = np.random.default_rng(0)
    q = rng.normal(size=(4, 500))
    # Close to the poles too, where arcsin lost half its digits.
    for eps, column in zip((1e-3, 1e-5, 1e-6, 1e-8, 1e-10), range(5)):
        q[:, column] = (eps, np.sqrt(0.5), 0.0, np.sqrt(0.5))
    roll, pitch, yaw = quaternion_to_euler(*q)
    for i in range(q.shape[1]):
        assert matrix_of_angles(roll[i], pitch[i], yaw[i]) == pytest.approx(
            matrix_of_quaternion(*q[:, i]), abs=2e-7)


def test_an_all_zero_quaternion_is_nan():
    # An IMU with no orientation estimate publishes zeros; (0, 0, 0) would look like a reading.
    assert np.isnan(quaternion_to_euler(0, 0, 0, 0)).all()
    roll, _, _ = quaternion_to_euler([0, 0], [0, 0], [0, 0], [0, 1])
    assert np.isnan(roll[0]) and roll[1] == 0.0


def test_euler_columns_from_a_table():
    q = SCIPY[(30, 20, 10)]
    df = add_euler_columns(pl.DataFrame({f"orientation.{a}": [v, 0.0] for a, v in zip("xyzw", q)}))
    assert np.degrees(df.row(0)[-3:]) == pytest.approx((10, 20, 30))
    assert np.isnan(df.row(1)[-3:]).all()


def degrees_of(points):
    return np.degrees(np.arctan2(points[:, 1], points[:, 0]))


def test_the_last_ray_is_at_angle_max():
    # Would have caught: 5 rays from -90 to 90 landing at -90, -54, -18, 18, 54.
    points = laser_scan_to_cartesian(np.ones(5), -np.pi / 2, np.pi / 2)
    assert degrees_of(points) == pytest.approx([-90, -45, 0, 45, 90])


def test_angle_increment_wins_over_angle_max():
    # A full-circle scanner reports angle_max = 180, one increment past its last ray.
    points = laser_scan_to_cartesian(np.full(4, 2.0), -np.pi, np.pi, np.pi / 2)
    assert np.abs(degrees_of(points)) == pytest.approx([180, 90, 0, 90])
    assert np.hypot(*points.T) == pytest.approx(2.0)


@pytest.mark.parametrize("ranges", [[], [3.0], [1.0, 2.0]])
def test_short_scans_and_plain_lists(ranges):
    points = laser_scan_to_cartesian(ranges, 0.0, np.pi / 2)
    assert points.shape == (len(ranges), 2)
    assert np.hypot(*points.T) == pytest.approx(ranges)


@pytest.mark.parametrize("hz", [0, -1, float("nan"), float("inf")])
def test_a_rate_of_zero_or_less_is_an_error(hz, tmp_path):
    # Would have caught: ZeroDivisionError for 0, and no rows at all for -1.
    df = pl.DataFrame({"timestamp_ns": [0, 10**9, 2 * 10**9]})
    with pytest.raises(ValueError, match="must be above 0|must be a number"):
        downsample_temporal(df, hz)
    with pytest.raises(ValueError, match="must be above 0|must be a number"):
        list(iter_downsample_temporal([df], hz))

    from resurrector import BagFrame
    from resurrector.demo.sample_bag import BagConfig, generate_bag
    bf = BagFrame(generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.2)))
    for kwargs in ({}, {"split": {"a": 0.5, "b": 0.5}}):
        with pytest.raises(ValueError, match="downsample rate.* must be (above 0|a number)"):
            bf.export(["/imu/data"], output=str(tmp_path / "out"), downsample_hz=hz, **kwargs)
    with pytest.raises(ValueError, match="downsample rate.* must be (above 0|a number)"):
        Exporter().export(bf, ["/imu/data"], output_dir=str(tmp_path / "out"), downsample_hz=hz, sync=True)
    assert not (tmp_path / "out").exists()
