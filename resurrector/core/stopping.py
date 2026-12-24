"""Ctrl-C in the middle of code that would lose it.

Python raises KeyboardInterrupt wherever the main thread happens to be. In
a ``weakref`` callback or a ``__del__`` it can't go anywhere: Python prints
"Exception ignored in ..." and the program runs on. h5py frees an object of
its own on almost every call, so one Ctrl-C in five or so during an HDF5
export was lost that way, and the export ran to its end.
"""

from __future__ import annotations

import signal
import threading
from collections.abc import Iterable, Iterator
from types import FrameType
from typing import TypeVar

T = TypeVar("T")

_STOPS = [getattr(signal, name) for name in ("SIGINT", "SIGTERM", "SIGHUP") if hasattr(signal, name)]


class HeldSignals:
    """While active, the signals that stop a program wait: their handlers
    (Python's own for Ctrl-C, or whatever the caller set) run at the next
    :meth:`check`, or when it ends. Handlers that aren't Python code (the
    system's default, ignored) are left as they are, and so is everything
    outside the main thread, where Python never runs a handler."""

    def __init__(self) -> None:
        self._handlers: dict[int, object] = {}
        self._waiting: list[tuple[int, FrameType | None]] = []

    def __enter__(self) -> "HeldSignals":
        self._hold()
        return self

    def __exit__(self, *exc) -> None:
        self._release()

    def check(self) -> None:
        """Run the handlers of the signals that came in, as if they came now."""
        if self._waiting:
            self._release()
            self._hold()  # a handler that returned, like one that only sets a flag

    def between(self, items: Iterable[T]) -> Iterator[T]:
        """``items``, with nothing held while the next one is made."""
        it, done = iter(items), object()
        while True:
            self._release()
            item = next(it, done)
            self._hold()
            if item is done:
                return
            yield item

    def _hold(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        self._handlers = {s: h for s in _STOPS if callable(h := signal.getsignal(s))}
        try:
            for signum in self._handlers:
                signal.signal(signum, lambda *received: self._waiting.append(received))
        except BaseException:  # a stop that came in between
            self._restore()
            raise

    def _release(self) -> None:
        handlers = self._handlers
        self._restore()
        waiting, self._waiting = self._waiting, []
        for signum, frame in waiting:
            handlers[signum](signum, frame)

    def _restore(self) -> None:
        """Set the handlers back, all of them even when one runs and raises
        while the next is being set."""
        handlers, self._handlers = self._handlers, {}
        stopped = None
        for signum, handler in handlers.items():
            try:
                signal.signal(signum, handler)
            except BaseException as e:
                stopped = e
                signal.signal(signum, handler)
        if stopped is not None:
            raise stopped
