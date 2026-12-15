from collections import deque
from collections.abc import Callable
from copy import copy
from dataclasses import dataclass, field
from math import isfinite
from threading import Lock
from time import monotonic
from types import TracebackType
from typing import Self

import tonio.colored as t

from ._runtime import Handle, go, offload
from ._select import _join_after_cancel


class BatchFull(Exception):
    """The batcher has no free slots for outstanding work."""


@dataclass(slots=True)
class _Batch[Input, Output]:
    deadline: float
    items: list[Input] = field(default_factory=list)
    done: t.Event = field(default_factory=t.Event)
    running: bool = False
    result: tuple[Output, ...] | Exception | None = None


def _caller_error(error: Exception) -> Exception:
    # Raising the same instance in every caller appends to its traceback.
    try:
        duplicate = copy(error)
    except Exception:
        return error  # Some custom exceptions cannot be reconstructed.
    duplicate.__cause__ = error.__cause__
    duplicate.__context__ = error.__context__
    duplicate.__suppress_context__ = error.__suppress_context__
    return duplicate.with_traceback(error.__traceback__)


class Batcher[Input, Output]:
    """Run one synchronous batch at a time on the blocking pool.

    Set inline=True to run on the collector's async worker instead. A slow
    inline callback blocks that worker. Capacity includes the running batch.
    Cancelling a submitter stops its wait, not its admitted work. Delay is
    measured in seconds from the oldest item.
    """

    def __init__(
        self,
        fn: Callable[[list[Input]], list[Output]],
        *,
        size: int,
        delay: float,
        capacity: int,
        inline: bool = False,
    ) -> None:
        if size < 1 or capacity < 1:
            raise ValueError("size and capacity must be positive")
        if not isfinite(delay) or delay < 0:
            raise ValueError("delay must be finite and nonnegative")
        self._run = offload(fn)
        self._inline = fn if inline else None
        self._size = size
        self._delay = delay
        self._capacity = capacity
        self._lock = Lock()
        self._pending: deque[_Batch[Input, Output]] = deque()
        self._count = 0
        self._wake = t.Event()
        self._collector: Handle[None] | None = None
        self._active = False

    async def __aenter__(self) -> Self:
        if t.worker_kind() != "async":
            raise RuntimeError("Batcher requires a TonIO coroutine worker")
        with self._lock:
            if self._collector is not None:
                raise RuntimeError("cannot enter a Batcher twice")
            self._collector = go(self._collect())
            self._active = True
        return self

    async def submit(self, item: Input) -> Output:
        with self._lock:
            if not self._active:
                raise RuntimeError("submit requires an active Batcher")
            if self._count >= self._capacity:
                raise BatchFull
            batch = self._pending[-1] if self._pending else None
            if batch is None or batch.running or len(batch.items) == self._size:
                batch = _Batch(monotonic() + self._delay)
                self._pending.append(batch)
            index = len(batch.items)
            batch.items.append(item)
            self._count += 1
            if self._count == 1 or self._count == self._size:
                self._wake.set()
        await batch.done.wait()
        result = batch.result
        if result is None:
            raise RuntimeError("Batcher stopped before completion")
        if isinstance(result, Exception):
            raise _caller_error(result)
        return result[index]

    async def _collect(self) -> None:
        try:
            while True:
                with self._lock:
                    batch = self._pending[0] if self._pending else None
                    delay = None
                    if batch is None:
                        if not self._active:
                            return
                    else:
                        delay = batch.deadline - monotonic()
                        batch.running = (
                            not self._active
                            or len(batch.items) == self._size
                            or delay <= 0
                        )
                    self._wake.clear()
                if batch is not None and batch.running:
                    await self._flush(batch)
                else:
                    await self._wake.wait(delay)
                del batch  # Release references outside the lock before going idle.
        finally:
            self._abort()

    async def _flush(self, batch: _Batch[Input, Output]) -> None:
        # The callback may mutate its inputs or reuse its output list.
        count = len(batch.items)
        result: tuple[Output, ...] | Exception
        try:
            if self._inline is None:
                values = await self._run(batch.items)
            else:
                values = self._inline(batch.items)
            result = tuple(values)
            if len(result) != count:
                raise ValueError("batch callback must return one output per input")
        except Exception as exc:
            result = exc
        with self._lock:
            if not self._pending:  # An abort already woke the callers.
                return
            self._pending.popleft()
            self._count -= count
            batch.result = result
        batch.done.set()

    def _abort(self) -> None:
        with self._lock:
            self._active = False
            pending, self._pending = self._pending, deque()
            self._count = 0
            self._wake.set()
        for batch in pending:
            batch.done.set()

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        collector = self._collector
        if collector is None:
            raise RuntimeError("cannot exit an inactive Batcher")
        if exc is not None:
            self._abort()
        else:
            with self._lock:
                self._active = False
                self._wake.set()
        # Awaiting a handle directly forwards cancellation. Join the signal
        # first so a running blocking call always finishes before we leave.
        try:
            await collector._done.wait()
        except t.exceptions.CancelledError:
            self._abort()
            await _join_after_cancel([collector._done])
            raise
        await collector
