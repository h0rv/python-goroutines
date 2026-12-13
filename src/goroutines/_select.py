import inspect
from collections.abc import Awaitable
from typing import Self

import tonio.colored as t
from tonio.colored.sync.channel import select_receive

from ._channel import _Receive
from ._runtime import Handle


class _Completion[T]:
    """A handle's completion signal never consumes a channel value."""

    __slots__ = ("handle",)

    def __init__(self, handle: Handle[T]) -> None:
        self.handle = handle

    def readable(self) -> t.Event | None:
        done = self.handle._done
        return None if done.is_set() else done

    def try_receive(self) -> Self:
        return self


def _discard(work: object, pending: list[t.Event]) -> None:
    if isinstance(work, Handle):
        done = work._done
        if not done.is_set():
            work._checkpoint.abort()
            pending.append(done)
    elif (
        inspect.iscoroutine(work)
        and inspect.getcoroutinestate(work) == inspect.CORO_CREATED
    ):
        if work.cr_code is select.__code__:
            # Only inspect a select we own and have never resumed.
            # Closing it directly would discard its arguments without running finally.
            cases: object = inspect.getcoroutinelocals(work)["cases"]
            if isinstance(cases, tuple):
                for case in cases:
                    _discard(case, pending)
        work.close()


async def _join_after_cancel(pending: list[t.Event]) -> None:
    # Like TonIO's immediate scope, temporarily replace the cancelled checkpoint
    # so nested jobs can finish before their owner exits.
    cleanup = t.Waiter.checkpoint()
    await cleanup
    try:
        await t.Waiter(*pending)
    finally:
        cleanup.abort()


async def _close_unstarted(work: Awaitable[object]) -> None:
    pending: list[t.Event] = []
    _discard(work, pending)
    if pending:
        await _join_after_cancel(pending)


async def select[T](
    *cases: Awaitable[T], timeout: float | None = None
) -> tuple[int, T]:
    """Take ownership of the cases. Return (index, value) or raise TimeoutError.

    Once a direct receive commits, deliver it even if cancellation arrives
    during cleanup. Cancellation still applies at the next suspension.
    """
    choices: list[_Receive[T] | _Completion[T]] = []
    tasks: list[Handle[T]] = []
    received = False
    try:
        for case in cases:
            if isinstance(case, _Receive):
                choices.append(case)
                continue
            task = case if isinstance(case, Handle) else Handle(case)
            tasks.append(task)
            choices.append(_Completion(task))
        index, winner = await select_receive(*choices, timeout=timeout)
        if isinstance(winner, _Completion):
            return index, await winner.handle
        received = True
        return index, winner
    finally:
        pending: list[t.Event] = []
        for task in tasks:
            _discard(task, pending)
        for case in cases[len(choices) :]:
            _discard(case, pending)
        if pending:
            try:
                await t.Waiter(*pending)
            except t.exceptions.CancelledError:
                await _join_after_cancel(pending)
                if not received:
                    raise
