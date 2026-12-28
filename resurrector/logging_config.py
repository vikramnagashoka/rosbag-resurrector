"""Structured logging configuration for RosBag Resurrector."""

import logging
import sys
from pathlib import Path

from resurrector.core.paths import user_path


class _StderrHandler(logging.StreamHandler):
    """Writes to whatever ``sys.stderr`` is when a line is logged.

    The handler outlives the command that set it up. One that kept the stream
    it was made with would print "--- Logging error ---" once a notebook or a
    test had swapped and closed it.
    """

    def __init__(self):
        logging.Handler.__init__(self)

    @property
    def stream(self):
        return sys.stderr


def setup_logging(
    level: str = "WARNING",
    log_file: str | Path | None = None,
    verbose: bool = False,
) -> None:
    """Configure logging for the resurrector package.

    Args:
        level: Log level (DEBUG, INFO, WARNING, ERROR).
        log_file: Optional path to a log file. Missing parent folders are
            created.
        verbose: If True, sets level to DEBUG.

    Raises:
        OSError: ``log_file`` can't be opened for appending (permission
            denied, a folder at that path, a file where a parent folder
            should be). Raised before the logger is changed.
    """
    if verbose:
        level = "DEBUG"

    # Opened before the logger is touched, so a log file that can't be
    # written leaves logging as it was.
    file_handler = None
    if log_file:
        log_file = user_path(log_file)
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file)

    root_logger = logging.getLogger("resurrector")
    root_logger.setLevel(getattr(logging, level.upper(), logging.WARNING))

    # Replace the old handlers, so lines aren't logged twice, and close them,
    # so a second call in one process doesn't leave the old log file open.
    for old in list(root_logger.handlers):
        root_logger.removeHandler(old)
        old.close()

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Always log to stderr (doesn't interfere with Rich CLI output)
    stderr_handler = _StderrHandler()
    stderr_handler.setFormatter(formatter)
    root_logger.addHandler(stderr_handler)

    if file_handler is not None:
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)
