"""Ctrl-C (and kill) while h5py works.

Python drops an exception raised in a ``__del__`` or a weakref callback, and
h5py frees an object of its own on almost every call: about one Ctrl-C in
five was printed as "Exception ignored in ..." and the export ran to its end.
"""

import signal
import threading

import pytest

from resurrector.core import export
from resurrector.core.bag_frame import BagFrame
from resurrector.core.stopping import HeldSignals
from resurrector.demo.sample_bag import BagConfig, generate_bag


@pytest.fixture(autouse=True)
def ctrl_c():
    """Python's own handler, which it leaves out when Ctrl-C is ignored: a
    shell starts a script's `&` jobs that way."""
    before = signal.signal(signal.SIGINT, signal.default_int_handler)
    yield
    signal.signal(signal.SIGINT, before)


class _StopsWhenFreed:
    """Ctrl-C at a moment when it can't be raised."""

    def __del__(self):
        signal.raise_signal(signal.SIGINT)
        sum(range(10))  # Python handlers run between two instructions


def test_an_hdf5_export_stops(tmp_path, monkeypatch):
    bag = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=1.0))
    real, calls = export._hdf5_room, []

    def in_append(*args):
        calls.append(1)
        if len(calls) == 3:
            _StopsWhenFreed()
        return real(*args)

    monkeypatch.setattr(export, "_hdf5_room", in_append)
    with pytest.raises(KeyboardInterrupt):
        BagFrame(bag).export(topics=["/imu/data"], format="hdf5", output=tmp_path / "o")
    assert len(calls) == 3 and not (tmp_path / "o").exists()
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


def test_a_stop_waits_for_the_next_check():
    done = []
    with pytest.raises(KeyboardInterrupt):
        with HeldSignals() as signals:
            signals.check()
            _StopsWhenFreed()
            done.append("held")
            signals.check()
            done.append("not reached")
    assert done == ["held"]


def test_a_stop_after_the_last_check_is_kept():
    with pytest.raises(KeyboardInterrupt):
        with HeldSignals():
            signal.raise_signal(signal.SIGINT)


def test_reading_the_next_item_stops_at_once():
    """Decoding a chunk can take seconds; nothing there loses the exception."""
    steps = []

    def items():
        yield 1
        signal.raise_signal(signal.SIGINT)
        steps.append("not reached")

    with pytest.raises(KeyboardInterrupt):
        with HeldSignals() as signals:
            for item in signals.between(items()):
                steps.append(item)
    assert steps == [1]


def test_the_callers_own_handlers_run_and_come_back():
    """The CLI turns SIGTERM into an exception, an app may only set a flag.
    One the system handles (ends the process) or ignores isn't touched."""
    got = []
    before = signal.signal(signal.SIGTERM, lambda *a: got.append(a[0]))
    ours = signal.getsignal(signal.SIGTERM)
    try:
        with HeldSignals() as signals:
            signal.raise_signal(signal.SIGTERM)
            assert got == []
            signals.check()
            assert got == [signal.SIGTERM]
            signal.raise_signal(signal.SIGTERM)
        assert got == [signal.SIGTERM] * 2 and signal.getsignal(signal.SIGTERM) is ours
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        with HeldSignals():
            assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN
    finally:
        signal.signal(signal.SIGTERM, before)


def test_outside_the_main_thread_it_does_nothing():
    """The dashboard exports in worker threads, where signal.signal() raises."""
    seen = []

    def run():
        with HeldSignals() as signals:
            seen.extend(signals.between([1, 2]))

    t = threading.Thread(target=run)
    t.start()
    t.join()
    assert seen == [1, 2]
