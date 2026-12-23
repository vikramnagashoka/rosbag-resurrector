"""Small ROS 2 recordings made independently of Resurrector and its demo generator."""

from __future__ import annotations

from pathlib import Path

from mcap_ros2.writer import Writer

SEP = "=" * 80
HEADER = (
    f"{SEP}\nMSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id\n"
    f"{SEP}\nMSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n"
)
VECTOR = f"{SEP}\nMSG: geometry_msgs/Vector3\nfloat64 x\nfloat64 y\nfloat64 z\n"
TWIST = "geometry_msgs/Vector3 linear\ngeometry_msgs/Vector3 angular\n" + VECTOR
JOINT_STATE = (
    "std_msgs/Header header\nstring[] name\nfloat64[] position\nfloat64[] velocity\nfloat64[] effort\n"
    + HEADER
)
IMU = (
    "std_msgs/Header header\ngeometry_msgs/Quaternion orientation\nfloat64[9] orientation_covariance\n"
    "geometry_msgs/Vector3 angular_velocity\nfloat64[9] angular_velocity_covariance\n"
    "geometry_msgs/Vector3 linear_acceleration\nfloat64[9] linear_acceleration_covariance\n"
    f"{HEADER}{SEP}\nMSG: geometry_msgs/Quaternion\nfloat64 x\nfloat64 y\nfloat64 z\nfloat64 w\n"
    + VECTOR
)


def write_drive_bag(path: Path) -> None:
    """A differential drive reversing, losing feedback and then reporting zero speed.

    Use an independent ROS 2 encoder and full message definitions, so this
    exercises both Resurrector's dynamic Twist and built-in JointState readers.
    The different publication and header delays make mixing clocks observable.
    """
    t0 = 1_700_000_000_923_456_789
    with path.open("wb") as stream, Writer(stream) as writer:
        twist = writer.register_msgdef("geometry_msgs/msg/Twist", TWIST)
        joints = writer.register_msgdef("sensor_msgs/msg/JointState", JOINT_STATE)
        # Log offset in milliseconds, followed by left and right rad/s.
        # Reverse motion predates the new command. The first negative spike
        # after it is isolated. The two largest wheel differences tie.
        feedback = [
            (21, -1.75, -1.5), (71, -1.5, -1.5), (121, -0.5, -0.5), (171, 0, 0),
            (221, -1.5, -1.25), (271, -0.5, -0.5), (321, -1, -1.25), (371, -1.5, -1.25),
            (421, -2, -1.75), (471, -3.5, -1.5), (521, -0.5, -2.5), (571, 0, 0),
            (900, 0, 0), (950, 0, 0), (1000, 0, 0), (1050, 0, 0), (1100, 0, 0), (1150, 0, 0),
            (1200, 2, 2),
        ]
        # A stop at 700 ms distinguishes forward requests from all commands.
        speed = [0, 0, -0.2, -0.2, -0.2, 0, 0.2, 0, 0.2, 0.2, 0.2, 0.2, 0.2]
        commands = [(i * 100, x) for i, x in enumerate(speed)]
        for ms, *values in sorted(commands + feedback):
            t = t0 + ms * 1_000_000
            if len(values) == 1:
                msg = {"linear": {"x": values[0], "y": 0, "z": 0}, "angular": {"x": 0, "y": 0, "z": 0}}
                writer.write_message("/cmd_vel", twist, msg, log_time=t, publish_time=t - 2_000_000)
            else:
                sec, ns = divmod(t - 28_000_000, 10**9)
                msg = {"header": {"stamp": {"sec": sec, "nanosec": ns}, "frame_id": "base_link"},
                       "name": ["left_wheel", "right_wheel"], "position": [], "velocity": values, "effort": []}
                writer.write_message("/joint_states", joints, msg, log_time=t, publish_time=t - 14_000_000)


def write_arm_bag(path: Path, *, include_imu: bool = True) -> None:
    """Arm feedback with a wrist IMU, or a run where its sensor never started."""
    t0 = 1_735_609_600_987_654_321
    # The 100 ms anchor is a tie at the tolerance limit. At 300 ms
    # the closest sample lies just 1 ns outside that limit.
    imu = {50_000_000: 2.75, 150_000_000: -1.25, 248_000_000: 0.125,
           350_000_001: -3.75, 600_000_000: 1.5} if include_imu else {}
    anchors = range(0, 601_000_000, 100_000_000)
    with path.open("wb") as stream, Writer(stream) as writer:
        joints = writer.register_msgdef("sensor_msgs/msg/JointState", JOINT_STATE)
        sensor = writer.register_msgdef("sensor_msgs/msg/Imu", IMU)
        for ns in sorted(set(anchors) | imu.keys()):
            t = t0 + ns
            sec, nsec = divmod(t, 10**9)
            stamp = {"sec": sec, "nanosec": nsec}
            if ns in anchors:
                state = {"header": {"stamp": stamp, "frame_id": "base_link"}, "name": ["wrist"],
                         "position": [ns / 1e9], "velocity": [1.0], "effort": []}
                writer.write_message("/joint_states", joints, state, log_time=t, publish_time=t)
            if ns in imu:
                reading = {"header": {"stamp": stamp, "frame_id": "imu_link"},
                           "orientation": {"x": 0, "y": 0, "z": 0, "w": 1},
                           "angular_velocity": {"x": 0, "y": 0, "z": 1},
                           "linear_acceleration": {"x": imu[ns], "y": 0, "z": 9.81},
                           "orientation_covariance": [0.0] * 9,
                           "angular_velocity_covariance": [0.0] * 9,
                           "linear_acceleration_covariance": [0.0] * 9}
                writer.write_message("/imu/data", sensor, reading, log_time=t, publish_time=t)


def write_contact_bag(path: Path) -> None:
    """A minute at 200 Hz with a short contact transient between bucket edges."""
    import math

    schema = (
        "std_msgs/Header header\ngeometry_msgs/Wrench wrench\n"
        f"{HEADER}{SEP}\nMSG: geometry_msgs/Wrench\ngeometry_msgs/Vector3 force\ngeometry_msgs/Vector3 torque\n"
        + VECTOR
    )
    t0 = 1_780_000_000_234_567_890
    with path.open("wb") as stream, Writer(stream) as writer:
        wrist = writer.register_msgdef("geometry_msgs/msg/WrenchStamped", schema)
        for i in range(12_000):
            t = t0 + i * 5_000_000
            sec, ns = divmod(t, 10**9)
            # A short compression pulse. The torque peak is deliberately
            # offset, so two independent extrema do not make a sample.
            fz = 2 * math.sin(i / 31) - 43 * math.exp(-((i - 7330) / 3) ** 2)
            ty = 0.2 * math.cos(i / 53) + 1.5 * math.exp(-((i - 7334) / 6) ** 2)
            msg = {"header": {"stamp": {"sec": sec, "nanosec": ns}, "frame_id": "tool0"},
                   "wrench": {"force": {"x": 0, "y": 0, "z": fz}, "torque": {"x": 0, "y": ty, "z": 0}}}
            writer.write_message("/wrist/force", wrist, msg, log_time=t, publish_time=t)
