"""Commands that take ``--log-file`` replace the "resurrector" logger's
handlers, which would outlive the test that ran them and write to its closed
output."""

from __future__ import annotations

import logging
from contextlib import contextmanager


@contextmanager
def restored_logging():
    logger = logging.getLogger("resurrector")
    handlers, level = list(logger.handlers), logger.level
    try:
        yield
    finally:
        for h in logger.handlers:
            if h not in handlers:
                h.close()
        logger.handlers[:] = handlers
        logger.setLevel(level)
