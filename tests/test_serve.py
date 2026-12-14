import sys
from contextlib import closing
from contextvars import ContextVar
from threading import Lock

import pytest
import tonio.colored as t
from tonio.colored.net import SocketListener, open_tcp_listeners, open_tcp_stream

import goroutines as go
from goroutines import _net

pytestmark = pytest.mark.tonio
HOST = "127.0.0.1"


async def _bind(monkeypatch: pytest.MonkeyPatch) -> int:
    # Bind once, without racing another process for a free test port.
    (listener,) = await open_tcp_listeners(0, host=HOST)
    port = listener.socket.getsockname()[1]
    assert isinstance(port, int)

    async def bound(port: int, *, host: str) -> list[SocketListener]:
        assert host == HOST and port == listener.socket.getsockname()[1]
        return [listener]

    monkeypatch.setattr(_net, "open_tcp_listeners", bound)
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


@pytest.mark.parametrize("prefix", [None, 2, 6, 9])
async def test_vectored_send(
    monkeypatch: pytest.MonkeyPatch, prefix: int | None
) -> None:
    port = await _bind(monkeypatch)
    if prefix is not None and sys.platform != "win32":
        from tonio.colored.net import socket

        original = socket.SocketType.sendmsg

        async def short_send(
            sock: socket.SocketType, buffers: tuple[bytes, ...]
        ) -> int:
            return await original(sock, (b"".join(buffers)[:prefix],))

        monkeypatch.setattr(socket.SocketType, "sendmsg", short_send)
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


async def test_bad_limit() -> None:
    async def ignore(conn: go.Connection) -> None:
        pass

    with pytest.raises(ValueError, match="positive"):
        await go.serve(HOST, 0, ignore, limit=0)
