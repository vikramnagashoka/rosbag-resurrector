"""Live mode against a stand-in for rclpy.

The stand-in delivers messages by ROS 2's own rules: only to a subscription,
only when its QoS asks for no more than the publisher offers, and a latched
topic's last message only to a transient-local one. Checked against the real
rclpy of ROS 2 Humble by hand; CI has no ROS.
"""

from __future__ import annotations

import enum
import sys
import threading
import time
from types import ModuleType, SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from resurrector.bridge import live
from resurrector.bridge.server import create_bridge_app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.parser import parse_bag

if live.is_rclpy_available():
    pytest.skip("a real rclpy is installed", allow_module_level=True)


class Reliability(enum.IntEnum):
    RELIABLE = 1
    BEST_EFFORT = 2


class Durability(enum.IntEnum):
    TRANSIENT_LOCAL = 1
    VOLATILE = 2


class History(enum.IntEnum):
    KEEP_LAST = 1


FOREVER = SimpleNamespace(nanoseconds=9223372036854775807)


class QoS(SimpleNamespace):
    def __init__(self, reliability=Reliability.RELIABLE, durability=Durability.VOLATILE,
                 history=History.KEEP_LAST, depth=10):
        super().__init__(reliability=reliability, durability=durability, history=history, depth=depth,
                         deadline=FOREVER, lifespan=FOREVER, liveliness=SimpleNamespace(value=1),
                         liveliness_lease_duration=FOREVER, avoid_ros_namespace_conventions=False)


def _message(**fields):
    return type("Message", (), {"get_fields_and_field_types": classmethod(lambda cls: dict(fields))})


VECTOR = {"x": "double", "y": "double", "z": "double"}
MESSAGES = {
    "builtin_interfaces": {"Time": _message(sec="int32", nanosec="uint32")},
    "std_msgs": {"Header": _message(stamp="builtin_interfaces/Time", frame_id="string")},
    "geometry_msgs": {"Vector3": _message(**VECTOR),
                      "Quaternion": _message(**VECTOR, w="double")},
    "sensor_msgs": {
        "JointState": _message(header="std_msgs/Header", name="sequence<string>", position="sequence<double>",
                               velocity="sequence<double>", effort="sequence<double>"),
        "Imu": _message(header="std_msgs/Header",
                        orientation="geometry_msgs/Quaternion", orientation_covariance="double[9]",
                        angular_velocity="geometry_msgs/Vector3", angular_velocity_covariance="double[9]",
                        linear_acceleration="geometry_msgs/Vector3", linear_acceleration_covariance="double[9]"),
    },
}


class Ros:
    """The ROS graph: who publishes what, and who gets it."""

    def __init__(self):
        self.lock = threading.RLock()
        self.publishers: dict[str, tuple[str, list[QoS]]] = {}
        self.latched: dict[str, bytes] = {}
        self.subscriptions: dict[str, SimpleNamespace] = {}
        self.pending: list[tuple] = []

    def advertise(self, topic, msg_type, *qos):
        with self.lock:
            self.publishers[topic] = (msg_type, list(qos) or [QoS()])

    def publish(self, topic, raw, latched=False):
        with self.lock:
            if latched:
                self.latched[topic] = raw
            self._deliver(topic, raw)

    def _deliver(self, topic, raw):
        sub, offered = self.subscriptions.get(topic), self.publishers[topic][1][0]
        if sub and sub.qos.reliability >= offered.reliability and sub.qos.durability >= offered.durability:
            self.pending.append((sub.callback, raw))

    # rclpy's Node
    def get_topic_names_and_types(self):
        with self.lock:
            return [(t, [kind]) for t, (kind, _) in self.publishers.items()]

    def get_publishers_info_by_topic(self, topic):
        with self.lock:
            kind, profiles = self.publishers.get(topic, ("", []))
            return [SimpleNamespace(topic_type=kind, qos_profile=q) for q in profiles]

    def create_subscription(self, msg_class, topic, callback, qos, raw=False):
        assert raw
        with self.lock:
            sub = self.subscriptions[topic] = SimpleNamespace(topic=topic, callback=callback, qos=qos)
            if topic in self.latched and qos.durability == Durability.TRANSIENT_LOCAL:
                self._deliver(topic, self.latched[topic])
            return sub

    def destroy_subscription(self, sub):
        self.subscriptions.pop(sub.topic)

    def destroy_node(self):
        self.subscriptions.clear()

    # rclpy's executor
    def spin_once(self, timeout_sec):
        with self.lock:
            pending, self.pending = self.pending, []
        for callback, raw in pending:
            callback(raw)
        time.sleep(0.002)


@pytest.fixture
def ros(monkeypatch):
    graph = Ros()
    modules = {
        "rclpy": dict(ok=lambda: True, create_node=lambda name: graph),
        "rclpy.executors": dict(SingleThreadedExecutor=lambda: SimpleNamespace(
            add_node=lambda node: None, spin_once=graph.spin_once, shutdown=lambda: None)),
        "rclpy.qos": dict(DurabilityPolicy=Durability, ReliabilityPolicy=Reliability,
                          HistoryPolicy=History, QoSProfile=QoS),
    }
    for package, classes in MESSAGES.items():
        modules[package], modules[f"{package}.msg"] = {}, classes
    for name, content in modules.items():
        module = ModuleType(name)
        module.__path__ = []
        vars(module).update(content)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(live, "_DISCOVER_EVERY_SEC", 0.02)
    return graph


@pytest.fixture(scope="module")
def recorded(tmp_path_factory):
    """Real CDR messages: {topic: [bytes]}."""
    bag = generate_bag(tmp_path_factory.mktemp("bag") / "b.mcap", BagConfig(duration_sec=0.2, num_joints=29))
    found: dict[str, list[bytes]] = {}
    for m in parse_bag(bag).read_messages(topics=["/joint_states", "/imu/data"]):
        found.setdefault(m.topic, []).append(m.raw_data)
    return found


def _wait(condition, sec=5.0):
    end = time.monotonic() + sec
    while not condition():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.01)


def _receive(ws, key):
    while True:
        message = ws.receive_json()
        if key in message:
            return message


def test_live_mode_subscribes_and_relays(ros, recorded):
    # Would catch: a bridge that said "running" and never subscribed to
    # anything (BRG-01, CLI-01); arrays lost on the way.
    ros.advertise("/joint_states", "sensor_msgs/msg/JointState")
    with TestClient(create_bridge_app(mode="live")) as client:
        assert set(ros.subscriptions) == {"/joint_states"}
        [topic] = client.get("/api/topics").json()["available"]
        assert (topic["name"], topic["type"]) == ("/joint_states", "sensor_msgs/msg/JointState")
        with client.websocket_connect("/ws") as ws:
            ros.publish("/joint_states", recorded["/joint_states"][0])
            message = _receive(ws, "/joint_states/position/28")
        assert abs(message["timestamp"] - time.time()) < 10
        assert client.get("/api/status").json()["mode"] == "live"
        assert client.post("/api/playback/play").status_code == 400
        with client.websocket_connect("/ws") as ws:
            # Would catch: a client cut off by a message that isn't JSON, by
            # a playback button, which does nothing here, or by a wrong type.
            ws.send_text("not JSON")
            ws.send_json({"type": "playback_control", "action": "play"})
            ros.publish("/joint_states", recorded["/joint_states"][1])
            _receive(ws, "/joint_states/position/28")
            for odd in ({"topics": 5}, {"topics": "/joint_states"}, {"filters": ["x > 1"]}):
                ws.send_json({"type": "subscribe", **odd})
                assert _receive(ws, "kind")["kind"] == "invalid_command"
    assert not ros.subscriptions, "gone when the bridge stops"


def test_all_topics_but_the_internal_ones_also_later(ros):
    # Would catch: no --topic subscribing to nothing, as "all topics" did.
    ros.advertise("/imu", "sensor_msgs/msg/Imu")
    ros.advertise("/rosout", "sensor_msgs/msg/Imu")
    ros.advertise("/camera/_hidden/imu", "sensor_msgs/msg/Imu")
    with TestClient(create_bridge_app(mode="live")):
        assert set(ros.subscriptions) == {"/imu"}
        ros.advertise("/late", "sensor_msgs/msg/Imu")
        _wait(lambda: "/late" in ros.subscriptions)
    with TestClient(create_bridge_app(mode="live", topics=["/late"])):
        assert set(ros.subscriptions) == {"/late"}


def test_a_topic_nobody_publishes_is_said_and_picked_up_later(ros):
    with TestClient(create_bridge_app(mode="live", topics=["imu"])) as client:
        assert client.get("/api/status").json()["waiting"] == ["/imu"]
        assert client.get("/api/topics").json()["available"][0]["note"] == "Waiting for a publisher."
        ros.advertise("/imu", "sensor_msgs/msg/Imu")
        _wait(lambda: "/imu" in ros.subscriptions)
        assert client.get("/api/status").json()["waiting"] == []


def test_latched_and_best_effort_topics_arrive(ros, recorded):
    # Would catch: one fixed QoS for all. BEST_EFFORT/VOLATILE misses what
    # was latched before the bridge started; RELIABLE gets nothing from a
    # sensor topic.
    ros.advertise("/static", "sensor_msgs/msg/Imu", QoS(durability=Durability.TRANSIENT_LOCAL))
    ros.publish("/static", recorded["/imu/data"][0], latched=True)
    ros.advertise("/sensor", "sensor_msgs/msg/Imu", QoS(reliability=Reliability.BEST_EFFORT))
    got = []
    subscriber = live.LiveSubscriber(message_callback=got.append)
    subscriber.start()
    try:
        ros.publish("/sensor", recorded["/imu/data"][1])
        _wait(lambda: len(got) == 2)
        assert {m.topic for m in got} == {"/static", "/sensor"}
        assert got[0].data["orientation"]["w"] == pytest.approx(1.0, abs=0.01)

        ros.advertise("/static", "sensor_msgs/msg/Imu", QoS())  # its node restarted, latching no more
        _wait(lambda: ros.subscriptions["/static"].qos.durability == Durability.VOLATILE)
    finally:
        subscriber.stop()


def test_live_recording_keeps_schema_and_qos(ros, recorded, tmp_path):
    # Would catch: a recording whose /tf_static `ros2 bag play` publishes as
    # volatile, so nobody who joins later gets it (BRG-11).
    out = tmp_path / "live.mcap"
    ros.advertise("/imu", "sensor_msgs/msg/Imu", QoS(durability=Durability.TRANSIENT_LOCAL, depth=1))
    ros.publish("/imu", recorded["/imu/data"][0], latched=True)
    with TestClient(create_bridge_app(mode="live", record_path=out)):
        for raw in recorded["/imu/data"][1:4]:
            ros.publish("/imu", raw)
        _wait(lambda: not ros.pending)
    parser = parse_bag(out)
    [topic] = parser.get_metadata().topics
    assert topic.message_count == 4
    assert "  durability: 1\n" in topic.channel_metadata["offered_qos_profiles"]
    assert "    sec: 9223372036\n    nsec: 854775807\n" in topic.channel_metadata["offered_qos_profiles"]
    assert next(iter(parser.read_messages())).data["linear_acceleration"]["z"] == pytest.approx(9.81, abs=0.5)


def test_a_type_that_is_not_built_here_does_not_stop_the_others(ros):
    ros.advertise("/custom", "my_msgs/msg/Thing")
    ros.advertise("/imu", "sensor_msgs/msg/Imu")
    with TestClient(create_bridge_app(mode="live")) as client:
        assert set(ros.subscriptions) == {"/imu"}
        notes = {t["name"]: t.get("note") for t in client.get("/api/topics").json()["available"]}
    assert "source" in notes["/custom"].lower() and "my_msgs/msg/Thing" in notes["/custom"]


def test_definition_has_every_nested_type(ros):
    # rclpy's names (double, sequence<...>) in .msg spelling, nested types
    # after "MSG:" lines, as rosbag2 embeds them.
    text = live.message_definition("sensor_msgs/msg/JointState", MESSAGES["sensor_msgs"]["JointState"])
    assert text.splitlines()[:3] == ["std_msgs/Header header", "string[] name", "float64[] position"]
    assert "MSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id\n" in text
    assert "MSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n" in text


@pytest.mark.parametrize("rosidl, msg", [
    ("double", "float64"), ("float", "float32"), ("boolean", "bool"), ("octet", "byte"),
    ("double[9]", "float64[9]"), ("sequence<double>", "float64[]"), ("sequence<double, 3>", "float64[<=3]"),
    ("string<16>", "string<=16"), ("sequence<string<16>, 4>", "string<=16[<=4]"),
    ("sequence<geometry_msgs/Point>", "geometry_msgs/Point[]"),
])
def test_field_types_in_msg_spelling(rosidl, msg):
    assert live._msg_field_type(rosidl) == msg


class TestWithoutRclpy:
    """What a user without a usable rclpy reads (BRG-13)."""

    @pytest.fixture(autouse=True)
    def _clean(self, monkeypatch, tmp_path):
        from resurrector.core import capabilities
        for name in ("ROS_DISTRO", "AMENT_PREFIX_PATH", "PYTHONPATH"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setattr(capabilities, "ROS_INSTALL_ROOT", tmp_path)
        self.root = tmp_path

    def test_no_ros(self):
        text = live.rclpy_problem()
        assert "comes with ROS 2" in text and "bridge playback" in text

    def test_installed_but_not_sourced(self, monkeypatch):
        (self.root / "humble/share/rclpy").mkdir(parents=True)
        # The ros:humble image sets this without sourcing anything.
        monkeypatch.setenv("ROS_DISTRO", "humble")
        assert f"source {self.root}/humble/setup.bash" in live.rclpy_problem()

    def test_sourced_for_another_python(self, monkeypatch):
        monkeypatch.setenv("ROS_DISTRO", "foxy")
        monkeypatch.setenv("AMENT_PREFIX_PATH", "/opt/ros/foxy")
        monkeypatch.setenv("PYTHONPATH", "/opt/ros/foxy/lib/python3.8/site-packages")
        text = live.rclpy_problem()
        assert "Python 3.8" in text and "venv" in text

    @pytest.mark.parametrize("platform, name", [("darwin", "The desktop app"), ("linux", "The .deb package")])
    def test_the_desktop_app_cannot_use_a_sourced_ros(self, monkeypatch, platform, name):
        """Would catch: app users told to source ROS 2 and try again. The app's own
        Python never sees it, so the second try fails too."""
        from resurrector.core.capabilities import get_capabilities
        (self.root / "jazzy/share/rclpy").mkdir(parents=True)
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(sys, "platform", platform)
        for sourced in (False, True):
            if sourced:
                monkeypatch.setenv("ROS_DISTRO", "jazzy")
                monkeypatch.setenv("AMENT_PREFIX_PATH", "/opt/ros/jazzy")
            for text in (live.rclpy_problem(), get_capabilities()["bridge_live"].install_command):
                assert f"{name} can't load" in text and "pip install rosbag-resurrector" in text

    def test_the_server_refuses_to_start(self):
        with pytest.raises(ImportError, match="Live mode requires rclpy"):
            with TestClient(create_bridge_app(mode="live")):
                pass
