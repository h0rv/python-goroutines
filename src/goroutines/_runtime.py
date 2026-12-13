import inspect
import os
import sys
from collections.abc import Awaitable, Callable, Coroutine, Generator
from functools import wraps
from threading import get_ident, main_thread
from types import CoroutineType
from typing import TypeGuard, overload

import tonio.colored as t

_running = t.Event()


def run[T](
    fn: Callable[[], Coroutine[object, None, T]],
    *,
    threads: int | None = None,
    blocking_threads: int | None = None,
    context: bool = False,
) -> T:
    """Start TonIO. Use context=True for per-task contextvars, e.g. request IDs."""
    if sys._is_gil_enabled() is not False:
        raise RuntimeError(
            "goroutines requires free-threaded Python with the GIL disabled"
        )
    if get_ident() != main_thread().ident:
        raise RuntimeError("call go.run on the main thread to reserve it for polling")
    cores = os.process_cpu_count() or 1
    # More workers hurt short I/O dispatches in the workload sweep.
    workers = min(4, cores) if threads is None else threads
    blocking = cores if blocking_threads is None else blocking_threads
    if workers < 1 or blocking < 1:
        raise ValueError("thread counts must be positive")

    async def entry() -> T:
        # Call the user's factory here, not on the thread entering the runtime.
        if t.worker_kind() != "async" or get_ident() == main_thread().ident:
            raise RuntimeError("TonIO did not dispatch the entry point to a worker")
        _running.set()
        try:
            return await fn()
        finally:
            _running.clear()

    runtime = t.runtime(
        threads=workers, blocking_threadpool_size=blocking, context=context
    )
    return runtime.run_until_complete(entry())


def _in_coroutine() -> bool:
    frame = sys._getframe(1)
    while frame is not None:
        if frame.f_code.co_flags & (inspect.CO_COROUTINE | inspect.CO_ASYNC_GENERATOR):
            return True
        frame = frame.f_back
    return False


def block_on[T](coro: Awaitable[T], /) -> T:
    """Only for an external Python thread while run() is serving it."""
    if (
        get_ident() == main_thread().ident
        or t.worker_kind() is not None
        or not _running.is_set()
        or _in_coroutine()
    ):
        if (
            inspect.iscoroutine(coro)
            and inspect.getcoroutinestate(coro) == inspect.CORO_CREATED
        ):
            coro.close()
        raise RuntimeError(
            "block_on requires an external thread during run(); "
            "never block a coroutine or worker, use await"
        )
    return t.block_on(coro)


def _async_callable(
    fn: Callable[..., object],
) -> TypeGuard[Callable[..., Awaitable[object]]]:
    if inspect.iscoroutinefunction(fn):
        return True
    # A plain function's __call__ is a method wrapper, not another async function.
    call = fn.__call__
    return not inspect.ismethodwrapper(call) and inspect.iscoroutinefunction(call)


def offload[**P, T](fn: Callable[P, T], /) -> Callable[P, Coroutine[object, None, T]]:
    """Expose a synchronous function as an async callback on TonIO's blocking pool."""
    if (
        _async_callable(fn)
        or inspect.isgeneratorfunction(fn)
        or inspect.isasyncgenfunction(fn)
        or inspect.isgeneratorfunction(fn.__call__)
        or inspect.isasyncgenfunction(fn.__call__)
    ):
        raise TypeError("offload expects a synchronous, non-generator function")

    @wraps(fn)
    async def invoke(*args: P.args, **kwargs: P.kwargs) -> T:
        return await t.spawn_blocking(fn, *args, **kwargs)

    return invoke


def _dispatch(
    fn: Awaitable[object] | Callable[..., object],
    args: tuple[object, ...],
    kwargs: dict[str, object],
) -> Awaitable[object]:
    # Reuse the launcher's arguments instead of unpacking and packing them again.
    if isinstance(fn, (CoroutineType, Awaitable)):
        if args or kwargs:
            raise TypeError("an awaitable takes no extra arguments")
        return fn
    if _async_callable(fn):
        return fn(*args, **kwargs)
    return t.spawn_blocking(fn, *args, **kwargs)


class Handle[T](Awaitable[T]):
    """A single join on work already scheduled by go()."""

    __slots__ = ("_checkpoint", "_done", "_outcome")

    def __init__(self, work: Awaitable[T]) -> None:
        self._checkpoint = t.Waiter.checkpoint()
        self._done = t.Event()
        # Both select and await use _done. No second join for a one-job batch.
        self._outcome: list[tuple[T] | BaseException] = []
        t.spawn.without_tracking(self._run(work))

    async def _run(self, work: Awaitable[T]) -> None:
        try:
            try:
                await self._checkpoint
            except t.exceptions.CancelledError:
                if inspect.iscoroutine(work):
                    # An unstarted select already owns its coroutine arguments.
                    from ._select import _close_unstarted

                    await _close_unstarted(work)
                raise
            # A job can return an exception as a normal value.
            self._outcome.append((await work,))
        except t.exceptions.CancelledError as exc:
            # Losing select cases need not retain a traceback back to the handle.
            self._outcome.append(exc.with_traceback(None))
        except BaseException as exc:
            self._outcome.append(exc)
            # Preserve the runtime's handling of process control exceptions too.
            if not isinstance(exc, Exception):
                raise
        finally:
            self._done.set()

    async def _wait(self) -> T:
        try:
            await self._done.wait()
        except t.exceptions.CancelledError:
            self._checkpoint.abort()
            raise
        # One pop claims the result even if two workers try to join.
        try:
            outcome = self._outcome.pop()
        except IndexError:
            raise RuntimeError("handle already joined") from None
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome[0]

    def __await__(self) -> Generator[object, None, T]:
        return self._wait().__await__()


async def _discard(work: Awaitable[object]) -> None:
    await work


class _Go:
    @overload
    def __call__[T](self, fn: Awaitable[T], /) -> Handle[T]: ...
    @overload
    def __call__[T, Y, S, **P](
        self,
        fn: Callable[P, Coroutine[Y, S, T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Handle[T]: ...
    @overload
    def __call__[T, **P](
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> Handle[T]: ...
    def __call__(
        self,
        fn: Awaitable[object] | Callable[..., object],
        /,
        *args: object,
        **kwargs: object,
    ) -> Handle[object]:
        return Handle(_dispatch(fn, args, kwargs))

    @overload
    def detach(self, fn: Awaitable[object], /) -> None: ...
    @overload
    def detach[**P](
        self, fn: Callable[P, object], /, *args: P.args, **kwargs: P.kwargs
    ) -> None: ...
    def detach(
        self,
        fn: Awaitable[object] | Callable[..., object],
        /,
        *args: object,
        **kwargs: object,
    ) -> None:
        work = _dispatch(fn, args, kwargs)
        if not isinstance(work, CoroutineType):
            work = _discard(work)
        t.spawn.without_tracking(work)


go = _Go()
