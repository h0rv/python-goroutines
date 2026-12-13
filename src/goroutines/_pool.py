from collections.abc import AsyncIterable, Callable, Iterable

from ._channel import Chan
from ._groups import ErrGroup
from ._runtime import _dispatch


async def for_each[T](
    items: Iterable[T] | AsyncIterable[T], fn: Callable[[T], object], *, limit: int
) -> None:
    """Process a stream with at most limit calls in flight and limit queued items.

    Discard results. Stop on the first failure, including a failure reading the
    source. The caller owns the source. Iterating it must not block a worker.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    queue = Chan[T](limit)

    async def produce() -> None:
        async with queue:
            if isinstance(items, AsyncIterable):
                async for item in items:
                    await queue.send(item)
            else:
                for item in items:
                    await queue.send(item)

    async def consume() -> None:
        async for item in queue:
            await _dispatch(fn, (item,), {})

    # A failed consumer must also cancel a producer waiting for a free slot.
    async with ErrGroup() as group:
        for _ in range(limit):
            group.go(consume())
        group.go(produce())
