import inspect
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from contextvars import ContextVar
from typing import assert_type

import pytest
import tonio.colored as t

import goroutines as go


def test_offload_preserves_signature_and_rejects_async_or_generator() -> None:
    def sync(a: int, *, b: int) -> int:
        return a + b

    async def async_route() -> int:
        return 0

    def stream() -> Iterator[int]:
        yield 42

    class Stream:
        def __call__(self) -> Iterator[int]:
            yield 42

    class AsyncStream:
        async def __call__(self) -> AsyncIterator[int]:
            yield 42

    route = go.offload(sync)
    assert inspect.iscoroutinefunction(route)
    assert inspect.signature(route) == inspect.signature(sync)
    with pytest.raises(TypeError, match="synchronous"):
        go.offload(async_route)
    with pytest.raises(TypeError, match="generator"):
        go.offload(stream)
    with pytest.raises(TypeError, match="generator"):
        go.offload(Stream())
    with pytest.raises(TypeError, match="generator"):
        go.offload(AsyncStream())


@pytest.mark.tonio
async def test_offload_propagates_exceptions_and_keyword_arguments() -> None:
    @go.offload
    def parse(*, value: str) -> int:
        assert t.worker_kind() == "blocking"
        return int(value)

    assert assert_type(await parse(value="42"), int) == 42
    with pytest.raises(ValueError):
        await parse(value="bad")


def test_context_isolation_across_workers() -> None:
    subprocess.run([sys.executable, __file__], check=True, timeout=10)


async def exercise() -> None:
    request_id: ContextVar[int] = ContextVar("request_id", default=-1)

    @go.offload
    def read() -> int:
        value = request_id.get()
        request_id.set(-2)
        return value

    async def request(value: int) -> None:
        token = request_id.set(value)
        try:
            await t.yield_now()
            assert await read() == value
            assert request_id.get() == value
        finally:
            request_id.reset(token)

    async with go.ErrGroup() as group:
        for i in range(100):
            group.go(request, i)
    assert request_id.get() == -1


if __name__ == "__main__":
    go.run(exercise, context=True, threads=4, blocking_threads=2)
