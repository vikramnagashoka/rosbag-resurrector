"""Ctrl-C (and kill) while h5py works.

Python drops an exception raised in a ``__del__`` or a weakref callback, and
h5py frees an object of its own on almost every call: about one Ctrl-C in
five was printed as "Exception ignored in ..." and the export ran to its end.
"""

import os
import signal
import subprocess
import sys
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
    One that is ignored isn't touched."""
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


def test_a_script_that_kill_ends_is_ended_by_it_later():
    """`kill` with no handler for it: a plain Python script. It ended in the
    middle of the moves, with half of the files under their names."""
    code = (
        "import signal\n"
        "from resurrector.core.stopping import HeldSignals\n"
        "with HeldSignals():\n"
        "    signal.raise_signal(signal.SIGTERM)\n"
        "    print('held', flush=True)\n"
        "print('not reached', flush=True)\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.stdout == "held\n", r.stderr
    if os.name != "nt":
        assert r.returncode == -signal.SIGTERM


def test_a_second_ctrl_c_does_not_stop_the_first():
    """The first one's cleaning up is as much worth waiting for."""
    done = []
    with pytest.raises(KeyboardInterrupt) as e:
        with HeldSignals() as signals:
            try:
                with signals.passing():
                    signal.raise_signal(signal.SIGINT)
            except KeyboardInterrupt as first:
                first.finished = "the first one"
                signal.raise_signal(signal.SIGINT)
                done.append("cleaned up")
                raise
    assert done == ["cleaned up"] and e.value.finished == "the first one"
    assert signal.getsignal(signal.SIGINT) is signal.default_int_handler


def test_a_ctrl_c_after_another_error_is_kept():
    with pytest.raises(KeyboardInterrupt):
        with HeldSignals():
            signal.raise_signal(signal.SIGINT)
            raise ValueError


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


def test_a_zarr_store_is_not_written_to_after_a_stop(tmp_path, monkeypatch):
    """Zarr 3 writes from a thread of its own, which went on after a Ctrl-C:
    its files came back in the hidden folder that was being removed."""
    zarr = pytest.importorskip("zarr")
    bag = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=1.0))
    real, calls = zarr.Array.append, []

    def append(self, *args, **kw):
        signal.raise_signal(signal.SIGINT)
        calls.append(real(self, *args, **kw))

    monkeypatch.setattr(zarr.Array, "append", append)
    with pytest.raises(KeyboardInterrupt):
        BagFrame(bag).export(topics=["/imu/data"], format="zarr", output=tmp_path / "o")
    assert len(calls) == 1 and not (tmp_path / "o").exists()
