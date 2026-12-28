"""What waits for a slow client: bounded, thinned evenly, and counted."""

from __future__ import annotations

import threading

import pytest

from resurrector.bridge.buffer import ClientQueue, Outgoing, RateCap


def _put(queue: ClientQueue, topic: str, count: int, start: int = 0, payload: str = "x") -> None:
    for i in range(start, start + count):
        queue.put(Outgoing(topic, i, payload))


def _drain(queue: ClientQueue) -> list[Outgoing]:
    out = []
    while batch := queue.take(100):
        out += batch
    return out


def _gaps(items: list[Outgoing], topic: str) -> list[int]:
    times = [i.timestamp_ns for i in items if i.topic == topic]
    return [b - a for a, b in zip(times, times[1:])]


class TestClientQueue:
    def test_a_client_that_keeps_up_gets_everything_in_order(self):
        queue = ClientQueue(capacity=100)
        got = []
        for i in range(500):
            queue.put(Outgoing("/imu", i, "x"))
            got += queue.take(100)
        assert [m.timestamp_ns for m in got] == list(range(500))
        assert queue.dropped_total == 0
        assert queue.take_dropped() == {}

    def test_a_full_queue_is_thinned_evenly_and_counted(self):
        # Would catch: dropping the oldest messages in one block (BRG-04), or
        # thinning the old ones again and again, which left holes of 4 s in
        # a 16 s bag.
        queue = ClientQueue(capacity=1000)
        _put(queue, "/imu", 50_000)
        assert len(queue) <= 1000
        got = _drain(queue)
        assert got[0].timestamp_ns == 0
        assert got[-1].timestamp_ns >= 50_000 - 128
        assert len(set(_gaps(got, "/imu"))) == 1, "every message kept is as far from the next"
        assert queue.dropped_total == 50_000 - len(got)
        assert queue.take_dropped() == {"/imu": 50_000 - len(got)}
        assert queue.take_dropped() == {}, "told once"

    def test_slow_topics_stay_whole_beside_a_busy_one(self):
        # Would catch: every topic halved alike, which left one message of a
        # 1 Hz topic for each 16 of a 2 kHz one.
        queue = ClientQueue(capacity=1000)
        for i in range(40_000):
            queue.put(Outgoing("/imu", i, "x"))
            if i % 2000 == 0:
                queue.put(Outgoing("/battery", i, "x"))
        got = _drain(queue)
        assert sum(m.topic == "/battery" for m in got) == 20
        assert set(queue.take_dropped()) == {"/imu"}

    def test_a_latched_topics_only_message_is_never_dropped(self):
        queue = ClientQueue(capacity=50)
        queue.put(Outgoing("/tf_static", 0, "x"))
        _put(queue, "/imu", 5000)
        assert [m.topic for m in _drain(queue)].count("/tf_static") == 1

    def test_bounded_by_bytes_too(self):
        # Would catch: 10,000 waiting camera frames of 1 MB each.
        queue = ClientQueue(capacity=10_000, max_bytes=1_000_000)
        for i in range(2000):
            queue.put(Outgoing("/camera", i, b"x" * 10_000))
            assert sum(len(m.payload) for _, m in queue._items) <= 1_000_000

    def test_one_message_bigger_than_the_bound_still_gets_through(self):
        queue = ClientQueue(capacity=10, max_bytes=100)
        queue.put(Outgoing("/map", 0, b"x" * 1000))
        assert len(queue.take(10)) == 1

    def test_catching_up_ends_the_thinning(self):
        queue = ClientQueue(capacity=100)
        _put(queue, "/imu", 5000)
        for _ in range(20):  # the client is fast again
            queue.take(1000)
        queue.take_dropped()
        _put(queue, "/imu", 50, start=5000)
        assert len(queue.take(1000)) == 50
        assert queue.take_dropped() == {}

    def test_clear_is_not_a_drop(self):
        queue = ClientQueue()
        _put(queue, "/imu", 10)
        queue.clear()
        assert len(queue) == 0
        assert queue.take(10) == []
        assert queue.dropped_total == 0

    def test_a_producer_thread_loses_nothing(self):
        # Live mode puts from the ROS thread while the server takes.
        queue = ClientQueue(capacity=100_000)
        producer = threading.Thread(target=_put, args=(queue, "/imu", 20_000))
        producer.start()
        got = []
        while producer.is_alive() or len(queue):
            got += queue.take(200)
        assert [m.timestamp_ns for m in got] == list(range(20_000))


def _most_in_a_second(times: list[float]) -> int:
    return max(sum(t <= u < t + 0.999 for u in times) for t in times)


class TestRateCap:
    def _passed(self, hz: float, cap: float | None, sec: float = 5.0, known: bool = True) -> list[float]:
        rate_cap = RateCap(cap, lambda topic: hz if known else 0.0)
        passed = [t for i in range(int(hz * sec)) if rate_cap.allows("/imu", t := i / hz)]
        assert rate_cap.skipped.get("/imu", 0) == int(hz * sec) - len(passed)
        return passed

    def test_caps_each_topic_at_the_rate_evenly(self):
        # Would catch: --max-rate only slowing the send loop, so a 200 Hz
        # topic stayed at 200 Hz (BRG-05, CLI-13).
        passed = self._passed(200, 10)
        assert 49 <= len(passed) <= 51
        gaps = [b - a for a, b in zip(passed, passed[1:])]
        assert max(gaps) < 0.12 and min(gaps) > 0.08

    def test_a_topic_whose_rate_nobody_knew_is_even_after_a_second(self):
        passed = self._passed(200, 10, known=False)
        assert 49 <= len(passed) <= 51 and _most_in_a_second(passed) <= 11
        gaps = [b - a for a, b in zip(passed, passed[1:]) if a >= 1.0]
        assert max(gaps) < 0.12 and min(gaps) > 0.08

    @pytest.mark.parametrize("hz, cap", [(10, 10), (3, 10), (200, 201), (200, 200), (1000, 1500), (0.2, 0.5), (1, 1)])
    def test_a_topic_at_or_below_the_cap_is_whole(self, hz, cap):
        assert len(self._passed(hz, cap, sec=20)) == hz * 20

    def test_messages_that_come_together_are_whole_below_the_cap(self):
        # Would catch: spacing by a slot per message, which passed one of 5
        # publishers that send at the same time, and 584 of 1000 at 5x.
        rate_cap = RateCap(60)
        assert all(rate_cap.allows("/tf", i / 5 + k * 1e-4) for i in range(50) for k in range(10))
        assert rate_cap.skipped == {}
        with_jitter = [i / 500 + 0.0009 * (-1) ** i for i in range(5000)]
        rate_cap = RateCap(510)
        assert all(rate_cap.allows("/joint_states", t) for t in with_jitter)

    def test_twice_the_cap_loses_half_and_says_so(self):
        rate_cap = RateCap(100, lambda topic: 200.0)
        passed = [t for i in range(1000) if rate_cap.allows("/imu", t := i / 200)]
        assert 499 <= len(passed) <= 502 and _most_in_a_second(passed) <= 101
        assert rate_cap.skipped == {"/imu": 1000 - len(passed)}

    def test_remembers_a_second_at_most(self):
        # Would catch: a list that grows with the session under a high cap.
        rate_cap = RateCap(1e6)
        assert all(rate_cap.allows("/imu", i / 100) for i in range(5000))
        assert len(rate_cap._topics["/imu"].seen) <= 101

    def test_no_cap(self):
        assert len(self._passed(200, None)) == 1000

    def test_topics_are_capped_apart(self):
        rate_cap = RateCap(1)
        assert rate_cap.allows("/a", 0.0) and rate_cap.allows("/b", 0.0)
        assert not rate_cap.allows("/a", 0.5)

    def test_after_a_silence_it_sends_no_more_than_a_seconds_worth(self):
        rate_cap = RateCap(10)
        assert rate_cap.allows("/a", 0.0)
        assert [rate_cap.allows("/a", 60 + i / 1000) for i in range(500)].count(True) == 10
