"""Ctrl-C in the middle of code that would lose it.

Python raises KeyboardInterrupt wherever the main thread happens to be. In
a ``weakref`` callback or a ``__del__`` it can't go anywhere: Python prints
"Exception ignored in ..." and the program runs on. h5py frees an object of
its own on almost every call, so one Ctrl-C in five or so during an HDF5
export was lost that way, and the export ran to its end.
"""

from __future__ import annotations

import contextlib
import signal
import threading
from collections.abc import Iterable, Iterator
from types import FrameType
from typing import TypeVar

T = TypeVar("T")

_STOPS = [getattr(signal, name) for name in ("SIGINT", "SIGTERM", "SIGHUP") if hasattr(signal, name)]


class HeldSignals:
    """While active, the signals that stop a program wait: what they do
    (Python's own KeyboardInterrupt, the caller's handler, or the system
    ending the process) happens at the next :meth:`check`, or when this
    ends. Ignored signals are left as they are, and so is everything outside
    the main thread, where Python never runs a handler.

    A stop that has begun isn't stopped by another one: once a handler
    raised, signals wait again, and one more KeyboardInterrupt at the end
    adds nothing to the one that is on its way.
    """

    def __init__(self) -> None:
        self._handlers: dict[int, object] = {}
        self._waiting: list[tuple[int, FrameType | None]] = []

    def __enter__(self) -> "HeldSignals":
        try:
            self._hold()
        except BaseException:  # a stop that came in between
            self._restore()
            raise
        return self

    def __exit__(self, kind, error, traceback) -> None:
        try:
            self._release()
        except KeyboardInterrupt:
            if not isinstance(error, KeyboardInterrupt):
                raise

    @contextlib.contextmanager
    def passing(self) -> Iterator[None]:
        """Nothing is held while the block runs."""
        try:
            self._release()
            yield
        finally:
            self._hold()

    def check(self) -> None:
        """Let the signals that came in do what they do, as if they came now."""
        if self._waiting:
            with self.passing():
                pass

    def between(self, items: Iterable[T]) -> Iterator[T]:
        """``items``, with nothing held while the next one is made."""
        it, done = iter(items), object()
        while True:
            with self.passing():
                item = next(it, done)
            if item is done:
                return
            yield item

    def _hold(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        for signum in _STOPS:
            handler = signal.getsignal(signum)
            if callable(handler) or handler is signal.SIG_DFL:
                self._handlers[signum] = handler
        self._set(dict.fromkeys(self._handlers, lambda *received: self._waiting.append(received)))

    def _release(self) -> None:
        handlers = self._handlers
        self._restore()
        waiting, self._waiting = self._waiting, []
        for signum, frame in waiting:
            if callable(handlers[signum]):
                handlers[signum](signum, frame)
            else:
                signal.raise_signal(signum)  # the system's default again: it ends the process

    def _restore(self) -> None:
        handlers, self._handlers = self._handlers, {}
        self._set(handlers)

    @staticmethod
    def _set(handlers: dict[int, object]) -> None:
        """Set all of them, even when one runs and raises while the next is being set."""
        stopped = None
        for signum, handler in handlers.items():
            try:
                signal.signal(signum, handler)
            except BaseException as e:
                stopped = e
                signal.signal(signum, handler)
        if stopped is not None:
            raise stopped
