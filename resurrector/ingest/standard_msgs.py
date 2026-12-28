"""Definitions of the ROS 2 types that other messages are most often built from,
and of the ones the parser has decoders of its own for (their fields are what
those decoders read).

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
    "std_msgs/ColorRGBA": "float32 r\nfloat32 g\nfloat32 b\nfloat32 a\n",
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
STANDARD_TYPES |= {
    "sensor_msgs/Imu": ("std_msgs/Header header\ngeometry_msgs/Quaternion orientation\nfloat64[9] orientation_covariance\n"
                        "geometry_msgs/Vector3 angular_velocity\nfloat64[9] angular_velocity_covariance\n"
                        "geometry_msgs/Vector3 linear_acceleration\nfloat64[9] linear_acceleration_covariance\n"),
    "sensor_msgs/JointState": ("std_msgs/Header header\nstring[] name\n"
                               "float64[] position\nfloat64[] velocity\nfloat64[] effort\n"),
    "sensor_msgs/LaserScan": ("std_msgs/Header header\nfloat32 angle_min\nfloat32 angle_max\nfloat32 angle_increment\n"
                              "float32 time_increment\nfloat32 scan_time\nfloat32 range_min\nfloat32 range_max\n"
                              "float32[] ranges\nfloat32[] intensities\n"),
    "sensor_msgs/Image": ("std_msgs/Header header\nuint32 height\nuint32 width\nstring encoding\n"
                          "uint8 is_bigendian\nuint32 step\nuint8[] data\n"),
    "sensor_msgs/CompressedImage": "std_msgs/Header header\nstring format\nuint8[] data\n",
    "sensor_msgs/PointField": "string name\nuint32 offset\nuint8 datatype\nuint32 count\n",
    "sensor_msgs/PointCloud2": ("std_msgs/Header header\nuint32 height\nuint32 width\nPointField[] fields\n"
                                "bool is_bigendian\nuint32 point_step\nuint32 row_step\nuint8[] data\nbool is_dense\n"),
    "tf2_msgs/TFMessage": "geometry_msgs/TransformStamped[] transforms\n",
}
for _name in ("Pose", "Twist", "Accel"):
    STANDARD_TYPES[f"geometry_msgs/{_name}WithCovariance"] = f"{_name} {_name.lower()}\nfloat64[36] covariance\n"
for _name in ("Point", "Quaternion", "Pose", "Twist", "Accel", "Wrench", "Inertia", "Polygon", "PoseWithCovariance",
              "TwistWithCovariance", "AccelWithCovariance"):
    _field = _name.removesuffix("WithCovariance").lower()
    STANDARD_TYPES[f"geometry_msgs/{_name}Stamped"] = f"std_msgs/Header header\n{_name} {_field}\n"
