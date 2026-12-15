from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from itertools import islice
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
class _Request[Input, Output]:
    item: Input
    deadline: float
    done: t.Event = field(default_factory=t.Event)
    error: BaseException | None = None
    value: Output = field(init=False, repr=False)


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
        self._pending: deque[_Request[Input, Output]] = deque()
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
            if len(self._pending) >= self._capacity:
                raise BatchFull
            request: _Request[Input, Output] = _Request(item, monotonic() + self._delay)
            self._pending.append(request)
            if len(self._pending) in (1, self._size):
                self._wake.set()
        await request.done.wait()
        if request.error is not None:
            raise request.error
        return request.value

    async def _collect(self) -> None:
        try:
            while True:
                with self._lock:
                    delay = None
                    if self._pending:
                        delay = self._pending[0].deadline - monotonic()
                        if not self._active or len(self._pending) >= self._size:
                            delay = 0
                    elif not self._active:
                        return
                    self._wake.clear()
                if delay is None or delay > 0:
                    # A timed wait returns normally. Recheck the queue and clock.
                    await self._wake.wait(delay)
                else:
                    await self._flush()
        finally:
            self._abort()

    async def _flush(self) -> None:
        # Keep running requests in the queue until publication so an abort
        # can resolve them immediately, even while the callback is blocked.
        with self._lock:
            batch = list(islice(self._pending, self._size))
        if not batch:
            return
        error = None
        try:
            items = [request.item for request in batch]
            if self._inline is None:
                values = await self._run(items)
            else:
                values = self._inline(items)
            if len(values) != len(batch):
                raise ValueError("batch callback must return one output per input")
            for request, value in zip(batch, values, strict=True):
                request.value = value
        except Exception as exc:
            error = exc
        with self._lock:
            if not self._pending:
                return
            for _ in batch:
                self._pending.popleft()
        for request in batch:
            request.error = error
            request.done.set()

    def _abort(self) -> None:
        with self._lock:
            self._active = False
            pending, self._pending = self._pending, deque()
            self._wake.set()
        for request in pending:
            request.error = RuntimeError("Batcher stopped before completion")
            request.done.set()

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
