import inspect
from collections.abc import Awaitable, Callable
from threading import Lock
from types import CoroutineType, TracebackType
from typing import Self, overload

import tonio.colored as t

from ._runtime import _dispatch


class WaitGroup:
    """Join all children on exit and report their failures together."""

    __slots__ = ("__weakref__", "_active", "_errors", "_lock", "_scope")
    _fail_fast = False

    def __init__(self) -> None:
        self._scope = t.scope(cancel_on_exc=self._fail_fast, immediate=True)
        self._errors: list[BaseException] | None = None
        self._active = False
        self._lock = Lock()

    async def __aenter__(self) -> Self:
        # Without a runtime, Scope.spawn registers a child it cannot schedule.
        if t.worker_kind() != "async":
            raise RuntimeError("groups require a TonIO coroutine worker")
        await self._scope.__aenter__()
        with self._lock:
            self._active = True
        return self

    def _accepting(self) -> bool:
        if not self._active:
            raise RuntimeError("group.go requires an active async with block")
        # After a failure, discard later jobs without masking the first error.
        return not (self._fail_fast and self._errors)

    @overload
    def go(self, fn: Awaitable[object], /) -> None: ...
    @overload
    def go[**P](
        self, fn: Callable[P, object], /, *args: P.args, **kwargs: P.kwargs
    ) -> None: ...
    def go(
        self,
        fn: Awaitable[object] | Callable[..., object],
        /,
        *args: object,
        **kwargs: object,
    ) -> None:
        work = fn
        submitted = False
        try:
            if not isinstance(work, CoroutineType) or args or kwargs:
                # Preparing a callable can run user code. Don't hold the lock.
                with self._lock:
                    if not self._accepting():
                        return
                if not callable(fn) and not isinstance(fn, Awaitable):
                    raise TypeError("group.go requires a callable or awaitable")
                work = _dispatch(fn, args, kwargs)
            # TonIO silently discards spawns after exit. Make admission atomic
            # with closing the group, even for callers on different workers.
            with self._lock:
                if self._accepting():
                    self._scope.spawn(work, on_error=self._failed)
                    submitted = True
        finally:
            if (
                not submitted
                and inspect.iscoroutine(work)
                and inspect.getcoroutinestate(work) == inspect.CORO_CREATED
            ):
                work.close()

    def _failed(self, exc: BaseException) -> None:
        with self._lock:
            if self._fail_fast and self._errors:
                return
            if self._errors is None:
                self._errors = [exc]
            else:
                self._errors.append(exc)
        if self._fail_fast:
            self._scope.cancel()

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        with self._lock:
            if not self._active:
                raise RuntimeError("cannot exit an inactive group")
            self._active = False
        try:
            await self._scope.__aexit__(kind, exc, tb)
            if self._errors and exc is None:
                if self._fail_fast:
                    raise self._errors[0]
                raise BaseExceptionGroup("WaitGroup failures", self._errors)
        finally:
            # A retained group must not keep child tracebacks alive.
            self._errors = None


class ErrGroup(WaitGroup):
    """Cancel peers at their next suspension and propagate the first error."""

    __slots__ = ()
    _fail_fast = True
