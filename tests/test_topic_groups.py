"""Tests for smart topic grouping."""

import pytest

from resurrector.core.topic_groups import DEFAULT_GROUP_PATTERNS, classify_topics, get_topic_group, TopicGroup


class TestClassifyTopics:
    def test_perception_group(self):
        topics = ["/camera/rgb", "/lidar/scan", "/camera/depth"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "Perception" in names
        perception = next(g for g in groups if g.name == "Perception")
        assert len(perception.topics) == 3

    def test_state_group(self):
        topics = ["/imu/data", "/joint_states", "/odom"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "State" in names

    def test_navigation_group(self):
        topics = ["/cmd_vel", "/nav/path", "/costmap"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "Navigation" in names

    def test_other_group(self):
        topics = ["/my_custom_topic", "/another_unknown"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "Other" in names
        other = next(g for g in groups if g.name == "Other")
        assert len(other.topics) == 2

    def test_mixed_topics(self):
        topics = ["/camera/rgb", "/imu/data", "/cmd_vel", "/custom"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "Perception" in names
        assert "State" in names
        assert "Navigation" in names
        assert "Other" in names

    def test_empty_list(self):
        groups = classify_topics([])
        assert groups == []

    def test_custom_patterns(self):
        topics = ["/my_sensor/data"]
        groups = classify_topics(topics, custom_patterns={"MySensors": ["/my_sensor"]})
        names = {g.name for g in groups}
        assert "MySensors" in names

    def test_custom_patterns_win_over_the_built_in_groups(self):
        # Would have caught: the README's own override example having no effect.
        groups = classify_topics(
            ["/my_sensor/imu", "/custom_lidar/points", "/scan", "/zzz"],
            custom_patterns={"MyRobot Sensors": ["/my_sensor", "/custom_lidar"]},
        )
        assert groups == [
            TopicGroup("MyRobot Sensors", ["/custom_lidar/points", "/my_sensor/imu"]),
            TopicGroup("Perception", ["/scan"]),
            TopicGroup("Other", ["/zzz"]),
        ]

    def test_a_custom_group_named_like_a_built_in_replaces_it(self):
        custom = {"State": ["/arm"], "Other": ["/scratch"]}
        assert get_topic_group("/arm/joint", custom) == "State"
        assert get_topic_group("/imu/data", custom) == "Other"
        assert classify_topics(["/scratch", "/imu/data"], custom) == [
            TopicGroup("Other", ["/imu/data", "/scratch"])]

    def test_a_single_pattern_needs_no_list(self):
        # Would have caught: a string read as letters, so that "/" matched every topic.
        assert get_topic_group("/arm/x", {"Arm": "/arm"}) == "Arm"
        assert get_topic_group("/leg/x", {"Arm": "/arm"}) == "Other"

    def test_tf_group(self):
        topics = ["/tf", "/tf_static"]
        groups = classify_topics(topics)
        names = {g.name for g in groups}
        assert "Transforms" in names


class TestGetTopicGroup:
    def test_imu(self):
        assert get_topic_group("/imu/data") == "State"

    def test_camera(self):
        assert get_topic_group("/camera/rgb") == "Perception"

    def test_cmd_vel(self):
        assert get_topic_group("/cmd_vel") == "Navigation"

    def test_unknown(self):
        assert get_topic_group("/random_thing") == "Other"

    @pytest.mark.parametrize("topic, group", [
        # Would have caught: /hand found inside /handheld_cam, /tf inside /tflite.
        ("/handheld_cam", "Other"), ("/tflite/out", "Other"), ("/clockwise", "Other"),
        ("/hand", "Control"), ("/hands", "Control"), ("/left/hand_state", "Control"), ("/hand2", "Control"),
        ("/scan", "Perception"), ("/robot/scan_filtered", "Perception"), ("/scanner/status", "Other"),
        ("/camera0/image_raw", "Perception"), ("/cameraFront/x", "Perception"), ("/IMU/Data", "State"),
        ("/rgbd/points2", "Perception"), ("/navigation/status", "Navigation"),
        ("/navsat/fix", "Navigation"), ("/planner/plan", "Navigation"), ("/goal_pose", "Navigation"),
        ("/controller_manager/x", "Control"), ("/odometry/filtered", "State"), ("/tf_static", "Transforms"),
        ("/diagnostics_agg", "Diagnostics"),
    ])
    def test_patterns_match_whole_words(self, topic, group):
        assert get_topic_group(topic) == group

    @pytest.mark.parametrize("topic, group", [
        # Would have caught: an all-uppercase longer word read as a whole-word
        # match, because only a lowercase continuation was refused (#62).
        ("/HANDHELD_CAM", "Other"), ("/TFSTATIC", "Other"), ("/CLOCKWISE", "Other"),
        ("/IMUDATA", "Other"), ("/HANDS", "Control"), ("/IMUData", "State"),
        ("/cameraFront/x", "Perception"), ("/cameraRGB", "Perception"), ("/ScanFRONT", "Perception"),
        ("/HANDX", "Other"), ("/IMUX_1", "Other"), ("/HANDStatus", "Control"), ("/handss", "Other"),
    ])
    def test_an_all_uppercase_word_is_one_word(self, topic, group):
        assert get_topic_group(topic) == group

    @pytest.mark.parametrize("pattern", [p for patterns in DEFAULT_GROUP_PATTERNS.values() for p in patterns])
    def test_a_name_in_capitals_has_the_group_of_the_same_name_in_small_letters(self, pattern):
        for end in ("", "s", "x", "ss", "held", "sup", "2", "2x", "x2", "_x", "s_x", "x_1", "/x"):
            assert get_topic_group((pattern + end).upper()) == get_topic_group(pattern + end), pattern + end
        for end in ("Front", "FRONT", "F"):
            assert get_topic_group(pattern + end) == get_topic_group(pattern), pattern + end
        assert get_topic_group(pattern.upper() + "Front") == get_topic_group(pattern)

    def test_a_pattern_without_a_slash_matches_a_word_anywhere(self):
        assert get_topic_group("/front_wrist/x", {"Arm": ["wrist"]}) == "Arm"
        assert get_topic_group("/wristwatch", {"Arm": ["wrist"]}) == "Other"

    @pytest.mark.parametrize("pattern, yes, no", [
        ("wrist", ["/wrist", "/front_wrist/x", "/FRONT_WRIST", "/frontWrist", "/FrontWrist", "/IMUWrist", "/wristFront",
                   "/cam2wrist", "/wrists"],
         ["/wristwatch", "/WRISTWATCH", "/mywrist", "/MYWRIST", "/MYWRISTs"]),
        ("imu", ["/leftIMU", "/left_imu", "/px4imu"], ["/LEFTIMU", "/leftimu", "/simulator", "/SIMULATOR"]),
        # Would have caught: every topic of drone 10 in the group of drone 1.
        ("/uav1", ["/uav1", "/uav1/imu", "/UAV1/IMU", "/uav1_imu", "/uav1a", "/uav1s"], ["/uav10/imu", "/uav12", "/UAV10"]),
        ("2d", ["/2d", "/scan_2d", "/scan2d", "/SCAN2D", "/scan2D/x"], ["/12d", "/2dx"]),
        ("/arm_", ["/arm_left", "/ARM_LEFT"], ["/arm", "/armLeft"]),
        ("/a.b", ["/a.b"], ["/a/b", "/axb"]),
    ])
    def test_a_pattern_of_your_own_matches_whole_words(self, pattern, yes, no):
        assert {t: get_topic_group(t, {"Mine": [pattern]}) == "Mine" for t in yes + no} == {
            **dict.fromkeys(yes, True), **dict.fromkeys(no, False)}
