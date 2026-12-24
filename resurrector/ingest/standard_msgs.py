"""Definitions of the ROS 2 types that other messages are most often built from.

A workspace's own ``.msg`` files use ``std_msgs/Header`` and the plain
``geometry_msgs`` types, which come with ROS, not with the workspace. On a
machine without ROS nothing would supply them when the bag doesn't embed them
either (:mod:`resurrector.ingest.custom_decoders` asks here last).

Only types whose fields are the same in every ROS 2 release belong here:
nothing in a bag without definitions says which release recorded it, so a
type that changed would be misread without a word.
"""

from __future__ import annotations

_XYZ = "float64 x\nfloat64 y\nfloat64 z\n"

STANDARD_TYPES = {
    "std_msgs/Header": "builtin_interfaces/Time stamp\nstring frame_id\n",
    "geometry_msgs/Vector3": _XYZ,
    "geometry_msgs/Point": _XYZ,
    "geometry_msgs/Point32": "float32 x\nfloat32 y\nfloat32 z\n",
    "geometry_msgs/Quaternion": _XYZ + "float64 w\n",
    "geometry_msgs/Pose": "Point position\nQuaternion orientation\n",
    "geometry_msgs/Transform": "Vector3 translation\nQuaternion rotation\n",
    "geometry_msgs/Twist": "Vector3 linear\nVector3 angular\n",
    "geometry_msgs/Accel": "Vector3 linear\nVector3 angular\n",
    "geometry_msgs/Wrench": "Vector3 force\nVector3 torque\n",
    "geometry_msgs/Inertia": ("float64 m\nVector3 com\nfloat64 ixx\nfloat64 ixy\nfloat64 ixz\n"
                              "float64 iyy\nfloat64 iyz\nfloat64 izz\n"),
    "geometry_msgs/Polygon": "Point32[] points\n",
    "geometry_msgs/PoseArray": "std_msgs/Header header\nPose[] poses\n",
    "geometry_msgs/Vector3Stamped": "std_msgs/Header header\nVector3 vector\n",
    "geometry_msgs/TransformStamped": "std_msgs/Header header\nstring child_frame_id\nTransform transform\n",
}
for _name in ("Pose", "Twist", "Accel"):
    STANDARD_TYPES[f"geometry_msgs/{_name}WithCovariance"] = f"{_name} {_name.lower()}\nfloat64[36] covariance\n"
for _name in ("Point", "Quaternion", "Pose", "Twist", "Accel", "Wrench", "Inertia", "Polygon", "PoseWithCovariance",
              "TwistWithCovariance", "AccelWithCovariance"):
    _field = _name.removesuffix("WithCovariance").lower()
    STANDARD_TYPES[f"geometry_msgs/{_name}Stamped"] = f"std_msgs/Header header\n{_name} {_field}\n"
