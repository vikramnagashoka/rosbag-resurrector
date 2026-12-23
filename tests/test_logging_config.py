"""setup_logging replaces the "resurrector" logger's handlers and closes the old ones."""

from __future__ import annotations

import logging
import sys

import pytest

from resurrector.logging_config import setup_logging


@pytest.fixture(autouse=True)
def _restore_logger():
    logger = logging.getLogger("resurrector")
    handlers, level = list(logger.handlers), logger.level
    yield logger
    for h in logger.handlers:
        if h not in handlers:
            h.close()
    logger.handlers[:] = handlers
    logger.setLevel(level)


def _file_handlers(logger):
    return [h for h in logger.handlers if isinstance(h, logging.FileHandler)]


def test_second_setup_closes_the_first_log_file(tmp_path, _restore_logger):
    # Would catch: handlers.clear() dropping the old FileHandler without
    # closing it, which leaks its file handle on every repeated setup.
    setup_logging(log_file=str(tmp_path / "a.log"))
    (first,) = _file_handlers(_restore_logger)
    assert first.stream is not None and not first.stream.closed
    stream = first.stream
    setup_logging(log_file=str(tmp_path / "b.log"))
    assert stream.closed
    (second,) = _file_handlers(_restore_logger)
    assert second.baseFilename == str(tmp_path / "b.log")
    assert len(_restore_logger.handlers) == 2  # stderr + b.log, no duplicates


def test_failed_setup_leaves_the_open_log_file_alone(tmp_path, _restore_logger):
    # Old handlers are closed only after the new file opened.
    setup_logging(log_file=str(tmp_path / "a.log"))
    (first,) = _file_handlers(_restore_logger)
    (tmp_path / "logs").mkdir()
    with pytest.raises(IsADirectoryError if sys.platform != "win32" else OSError):
        setup_logging(log_file=str(tmp_path / "logs"))
    assert _file_handlers(_restore_logger) == [first]
    assert not first.stream.closed
    logging.getLogger("resurrector.test").warning("still logging")
    first.flush()
    assert "still logging" in (tmp_path / "a.log").read_text()


def test_logs_follow_a_stderr_swapped_after_setup(monkeypatch):
    # Would catch: a handler that keeps the stream it was made with. Once that
    # stream closes (a test's, a notebook's), the next warning printed
    # "--- Logging error ---" and a traceback instead.
    import io

    first, second = io.StringIO(), io.StringIO()
    monkeypatch.setattr(sys, "stderr", first)
    setup_logging()
    first.close()
    monkeypatch.setattr(sys, "stderr", second)
    logging.getLogger("resurrector.x").warning("a gap in /imu")
    assert "a gap in /imu" in second.getvalue() and "Logging error" not in second.getvalue()
