import socket
from collections.abc import Iterator

import pytest
import tonio.colored as t
from tonio.colored.net.owned import OwnedStream

from goroutines._reader import Reader

pytestmark = pytest.mark.tonio


@pytest.fixture
def stream() -> Iterator[OwnedStream]:
    local, peer = socket.socketpair()
    local.setblocking(False)
    with peer, OwnedStream._from_socket(local) as stream:
        yield stream


def _chunks(monkeypatch: pytest.MonkeyPatch, *chunks: bytes) -> None:
    pending = iter(chunks)
    rest = b""

    async def recv(self: OwnedStream, size: int) -> bytes:
        nonlocal rest
        assert 0 < size <= 65536
        data = rest or next(pending, b"")
        rest = data[size:]
        return data[:size]

    monkeypatch.setattr(OwnedStream, "recv", recv)


async def test_mixed_reads(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"a", b"b::cdef::g", b"hi", b"j")
    reader = Reader(stream)
    assert await reader.read_until(b"::", limit=100) == b"ab"
    assert await reader.recv(1) == b"c"
    assert await reader.read_exactly(2) == b"de"
    assert await reader.read_until(b"::", limit=1) == b"f"
    assert await reader.read_exactly(3) == b"ghi"
    assert await reader.recv(8) == b"j"
    assert await reader.recv(8) == b""


async def test_fragmented_overlap(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"aa", b"a", b"a", b"a", b"b!", b"!")
    reader = Reader(stream)
    assert await reader.read_until(b"aaab", limit=2) == b"aa"
    assert await reader.read_until(b"!!", limit=0) == b""


async def test_limit_preserves_data(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"xy", b"z", b"abcd")
    reader = Reader(stream)
    with pytest.raises(ValueError):
        await reader.read_until(b"abcd", limit=2)
    assert await reader.recv(50) == b"xyz"
    assert await reader.read_until(b"abcd", limit=0) == b""


async def test_eof_preserves_data(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"x", b"ab")
    reader = Reader(stream)
    with pytest.raises(EOFError):
        await reader.read_until(b"abc", limit=1)
    with pytest.raises(EOFError):
        await reader.read_exactly(10**12)
    assert await reader.read_exactly(3) == b"xab"
    assert await reader.recv(1) == b""


async def test_invalid_arguments(stream: OwnedStream) -> None:
    reader = Reader(stream)
    with pytest.raises(ValueError):
        await reader.recv(0)
    with pytest.raises(ValueError):
        await reader.read_exactly(-1)
    with pytest.raises(ValueError):
        await reader.read_until(b"", limit=1)
    with pytest.raises(ValueError):
        await reader.read_until(b"x", limit=-1)


@pytest.mark.parametrize("exact", [True, False])
async def test_cancel_partial_read(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch, exact: bool
) -> None:
    waiting = t.Event()
    chunks = iter((b"a", b"b"))

    async def recv(self: OwnedStream, size: int) -> bytes:
        if chunk := next(chunks, b""):
            return chunk
        waiting.set()
        await t.Event().wait()
        raise AssertionError("read should have been cancelled")

    monkeypatch.setattr(OwnedStream, "recv", recv)
    reader = Reader(stream)
    async with t.scope(immediate=True) as scope:
        if exact:
            scope.spawn(reader.read_exactly(3))
        else:
            scope.spawn(reader.read_until(b"!", limit=3))
        await waiting.wait(2)
        assert waiting.is_set()
        with pytest.raises(RuntimeError):
            await reader.recv(1)
        with pytest.raises(RuntimeError):
            await reader.read_exactly(1)
        with pytest.raises(RuntimeError):
            await reader.read_until(b"b", limit=1)
        scope.cancel()
    assert await reader.recv(10) == b"ab"


async def test_cancel_at_yield(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"!ab")
    reader = Reader(stream, yield_every=1)
    assert await reader.read_until(b"!", limit=5) == b""
    waiting = t.Event()

    async def checkpoint(delay: float) -> None:
        waiting.set()
        await t.Event().wait()

    with monkeypatch.context() as patch:
        patch.setattr(t, "sleep", checkpoint)
        async with t.scope(immediate=True) as scope:
            scope.spawn(reader.recv(1))
            await waiting.wait(2)
            assert waiting.is_set()
            scope.cancel()
    assert await reader.recv(2) == b"ab"


async def test_yield_budget(
    stream: OwnedStream, monkeypatch: pytest.MonkeyPatch
) -> None:
    _chunks(monkeypatch, b"a", b"!bcdef")
    reader = Reader(stream, yield_every=2)
    yields = 0

    async def checkpoint(delay: float) -> None:
        nonlocal yields
        assert delay == 0
        with pytest.raises(RuntimeError):
            await reader.recv(1)
        yields += 1

    monkeypatch.setattr(t, "sleep", checkpoint)
    assert await reader.read_until(b"!", limit=10) == b"a"
    assert await reader.read_exactly(0) == b""
    assert await reader.recv(1) == b"b"
    assert yields == 0
    assert await reader.read_exactly(1) == b"c"
    assert await reader.recv(1) == b"d"
    assert yields == 1
    assert await reader.read_until(b"f", limit=1) == b"e"
    assert yields == 2
