"""One export at a time looks at a folder and moves its files in.

`for t in ...; do resurrector export ... & done` lost all but the last one's
files from the folder's record, and two recordings started together were
both reported as exported, one of them over the other.
"""

import errno
import os
import subprocess
import sys
import threading
import time

import pytest

from resurrector.core import folder_lock
from resurrector.core.folder_lock import locked

posix = pytest.mark.skipif(os.name == "nt", reason="POSIX only")


@pytest.fixture
def held(tmp_path):
    """The folder ``tmp_path``, locked by another thread until ``held.set()``."""
    ready, done = threading.Event(), threading.Event()

    def hold():
        with locked(tmp_path):
            ready.set()
            done.wait(30)

    t = threading.Thread(target=hold)
    t.start()
    assert ready.wait(30)
    yield done
    done.set()
    t.join()


def test_the_second_waits_for_the_first(tmp_path, held):
    order = []

    def second():
        with locked(tmp_path) as got:
            order.append(("second", got))

    t = threading.Thread(target=second)
    t.start()
    time.sleep(0.2)
    order.append("first")
    held.set()
    t.join(30)
    assert order == ["first", ("second", True)]
    assert list(tmp_path.iterdir()) == []  # nothing to see, or to sweep


def test_one_that_waits_says_so_and_can_be_stopped(tmp_path, held, monkeypatch, caplog):
    monkeypatch.setattr(folder_lock, "_SAY_SO_AFTER_SEC", 0.1)

    def stop():
        if caplog.messages:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt), locked(tmp_path, stop):
        pytest.fail("got the lock")
    assert caplog.messages == [f"Another export is moving its files into {tmp_path}. This one waits for it to finish."]
    held.set()
    with locked(tmp_path) as got:  # the one that gave up doesn't hold it
        assert got


def test_other_folders_are_free(tmp_path, held):
    (tmp_path / "other").mkdir()
    with locked(tmp_path / "other") as got:
        assert got


def test_it_ends_with_the_process(tmp_path):
    """However that ends: a `kill -9` must not lock the folder for good."""
    code = ("import sys, time\nfrom pathlib import Path\nfrom resurrector.core.folder_lock import locked\n"
            "with locked(Path(sys.argv[1])):\n    print('held', flush=True)\n    time.sleep(60)\n")
    p = subprocess.Popen([sys.executable, "-c", code, str(tmp_path)], stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline() == "held\n"
        asked = []

        def check():
            if not asked:
                p.kill()
            asked.append(1)

        with locked(tmp_path, check) as got:
            assert got and asked
    finally:
        p.kill()
        p.communicate()


@posix
def test_a_process_started_in_the_meantime_does_not_keep_it(tmp_path):
    """A fork has the folder open too: LeRobot's image writers, a DataLoader."""
    code = ("import os, sys, time\nfrom pathlib import Path\nfrom resurrector.core.folder_lock import locked\n"
            "with locked(Path(sys.argv[1])):\n"
            "    if os.fork() == 0:\n        time.sleep(1.5)\n        os._exit(0)\n"
            "start = time.monotonic()\n"
            "with locked(Path(sys.argv[1])):\n    print(time.monotonic() - start < 1)\n")
    r = subprocess.run([sys.executable, "-W", "ignore", "-c", code, str(tmp_path)], stdout=subprocess.PIPE, text=True)
    assert r.stdout == "True\n"


@posix
def test_a_disk_without_locks(tmp_path, monkeypatch):
    """Many network shares. The export goes on."""
    def flock(*args):
        raise OSError(errno.ENOTSUP, "Operation not supported")

    monkeypatch.setattr(folder_lock.fcntl, "flock", flock)
    with locked(tmp_path) as got:
        assert got is False


def test_a_folder_that_is_not_there(tmp_path):
    with locked(tmp_path / "nowhere") as got:
        assert got is False
    assert list(tmp_path.iterdir()) == []


def test_an_error_inside_is_the_callers(tmp_path):
    with pytest.raises(PermissionError), locked(tmp_path):
        raise PermissionError
    with locked(tmp_path) as got:
        assert got


@posix
def test_as_windows_does_it(tmp_path, monkeypatch):
    """With a stand-in for ``msvcrt``: the lock is on a file in the temp
    folder, the same one however the export folder is spelled."""
    class Msvcrt:
        LK_NBLCK, LK_UNLCK, taken = 2, 0, set()

        def locking(self, fd, mode, n):
            file = os.fstat(fd).st_ino
            if mode == self.LK_UNLCK:
                self.taken.remove(file)
            elif file in self.taken:
                raise PermissionError(errno.EACCES, "Permission denied")
            else:
                self.taken.add(file)

    out, temp = tmp_path / "out", tmp_path / "temp"
    (out / "sub").mkdir(parents=True)
    temp.mkdir()
    monkeypatch.setattr(folder_lock, "fcntl", None)
    monkeypatch.setattr(folder_lock, "msvcrt", Msvcrt(), raising=False)
    monkeypatch.setattr(folder_lock.tempfile, "gettempdir", lambda: str(temp))

    def stop():
        raise InterruptedError

    for _ in range(2):
        with locked(out) as got:
            assert got
            with pytest.raises(InterruptedError), locked(out / "sub" / "..", stop):
                pytest.fail("got the lock")
            with locked(out / "sub") as got:
                assert got
    assert not Msvcrt.taken and os.listdir(out) == ["sub"]
    with locked(tmp_path / "nowhere") as got:
        assert got is False
