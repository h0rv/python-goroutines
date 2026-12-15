from contextlib import closing
from contextvars import ContextVar
from threading import Lock
from unittest.mock import patch

import pytest
import tonio.colored as t
from tonio.colored.net import open_tcp_listeners, open_tcp_stream
from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners

import goroutines as go
from goroutines import _net

pytestmark = pytest.mark.tonio
HOST = "127.0.0.1"


async def _bind(monkeypatch: pytest.MonkeyPatch) -> int:
    # Bind once, without racing another process for a free test port.
    (listener,) = await open_owned_listeners(0, host=HOST)
    port = listener.port

    async def bound(port: int, *, host: str, backlog: int) -> list[OwnedListener]:
        assert host == HOST and port == listener.port and backlog == 4096
        return [listener]

    monkeypatch.setattr(_net, "open_owned_listeners", bound)
    return port


async def test_bounded_echo_and_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)
    entered, release, cleaned = t.Event(), t.Event(), t.Event()
    seen: list[bytes] = []
    lock = Lock()
    local = ContextVar("local", default=False)

    async def echo(conn: go.Connection) -> None:
        assert not local.get()
        local.set(True)
        with pytest.raises(ValueError):
            await conn.recv(0)
        data = await conn.recv(1)
        with lock:
            seen.append(data)
        entered.set()
        if data == b"a":
            await release.wait()
        await conn.send_all(data)
        if data == b"b":
            try:
                await conn.recv(1)
            finally:
                cleaned.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, echo, limit=1))
        with (
            closing(await open_tcp_stream(HOST, port)) as a,
            closing(await open_tcp_stream(HOST, port)) as b,
        ):
            await a.send_all(b"a")
            await entered.wait(2)
            assert entered.is_set()
            await b.send_all(b"b")
            await t.sleep(0.01)
            with lock:
                assert seen == [b"a"]
            release.set()
            assert await a.receive_some(1) == b"a"
            assert await a.receive_some(1) == b""
            assert await b.receive_some(1) == b"b"
            scope.cancel()
            assert await b.receive_some(1) == b""
    assert cleaned.is_set()
    (rebound,) = await open_tcp_listeners(port, host=HOST)
    rebound.close()


async def test_handler_failure_stops_server(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)

    async def fail(conn: go.Connection) -> None:
        raise ConnectionError("unrelated dependency")

    with closing(await open_tcp_stream(HOST, port)) as client:
        with pytest.raises(ConnectionError, match="unrelated dependency"):
            await go.select(go.serve(HOST, port, fail, limit=2), timeout=2)
        assert await client.receive_some(1) == b""


async def test_vectored_send(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)
    parts = (b"",) * 16 + (b"header", b"", b"x" * 200_000, b"tail")

    async def send(conn: go.Connection) -> None:
        await conn.send_all(*parts)

    with closing(await open_tcp_stream(HOST, port)) as client:
        async with t.scope(immediate=True) as scope:
            scope.spawn(go.serve(HOST, port, send, limit=1))
            received = bytearray()
            while chunk := await client.receive_some(4096):
                received.extend(chunk)
            assert received == b"".join(parts)
            scope.cancel()


async def test_large_limit_does_not_preallocate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = await _bind(monkeypatch)
    server = t.scope(immediate=True, cancel_on_exc=True)
    connected = t.Event()

    async def greet(conn: go.Connection) -> None:
        connected.set()
        await conn.send_all(b"!")

    async with t.scope(immediate=True) as parent:
        with (
            patch.object(t, "scope", return_value=server),
            patch.object(server, "spawn", wraps=server.spawn) as spawn,
            closing(await open_tcp_stream(HOST, port)),
        ):
            parent.spawn(go.serve(HOST, port, greet, limit=1024))
            await connected.wait(2)
            assert connected.is_set()
            assert spawn.call_count == 2  # One acceptor and one handler.
            parent.cancel()


async def test_demand_and_reuse(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)
    started = 0
    accept = OwnedListener.accept

    async def observe(listener: OwnedListener, *, nodelay: bool) -> OwnedStream:
        assert not nodelay
        return await accept(listener, nodelay=nodelay)

    monkeypatch.setattr(OwnedListener, "accept", observe)

    async def greet(conn: go.Connection) -> None:
        nonlocal started
        started += 1
        await conn.send_all(b"!")

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, greet, limit=2, yield_every=3, nodelay=False))
        for _ in range(150):
            with closing(await open_tcp_stream(HOST, port)) as client:
                assert await client.receive_some(1) == b"!"
                assert await client.receive_some(1) == b""
        scope.cancel()
    assert started == 150


async def test_buffered_frames_and_client_eof(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)
    disconnected = t.Event()

    async def echo(conn: go.Connection) -> None:
        try:
            while True:
                size = int(await conn.read_until(b":", limit=3))
                data = await conn.read_exactly(size)
                assert await conn.recv(1) == b","
                await conn.send_all(data)
        finally:
            disconnected.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, echo, limit=1, read_yield_every=2))
        with closing(await open_tcp_stream(HOST, port)) as short:
            await short.send_all(b"3:x")
        await disconnected.wait(2)
        assert disconnected.is_set()
        with closing(await open_tcp_stream(HOST, port)) as client:
            await client.send_all(b"1:a,1:b,")
            assert await client.receive_some(1) == b"a"
            assert await client.receive_some(1) == b"b"
        scope.cancel()


async def test_unrelated_eof_stops_server(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await _bind(monkeypatch)

    async def fail(conn: go.Connection) -> None:
        raise EOFError("dependency closed")

    with (
        closing(await open_tcp_stream(HOST, port)),
        pytest.raises(EOFError, match="dependency closed"),
    ):
        await go.select(go.serve(HOST, port, fail), timeout=2)


async def test_bad_limit() -> None:
    async def ignore(conn: go.Connection) -> None:
        pass

    with pytest.raises(ValueError, match="positive"):
        await go.serve(HOST, 0, ignore, limit=0)
    with pytest.raises(ValueError, match="positive"):
        await go.serve(HOST, 0, ignore, backlog=0)
    with pytest.raises(ValueError, match="positive"):
        await go.serve(HOST, 0, ignore, yield_every=0)
    with pytest.raises(ValueError, match="positive"):
        await go.serve(HOST, 0, ignore, read_yield_every=0)
