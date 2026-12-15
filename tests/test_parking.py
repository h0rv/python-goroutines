import sys
from contextlib import closing
from contextvars import ContextVar

import pytest
import tonio.colored as t
from tonio.colored.net import open_tcp_stream
from tonio.colored.net.owned import OwnedListener, open_owned_listeners

import goroutines as go
from goroutines import _net

pytestmark = [
    pytest.mark.tonio,
    pytest.mark.skipif(sys.platform != "linux", reason="epoll"),
]
HOST = "127.0.0.1"


async def bind(monkeypatch: pytest.MonkeyPatch) -> int:
    (listener,) = await open_owned_listeners(0, host=HOST)

    async def bound(port: int, *, host: str, backlog: int) -> list[OwnedListener]:
        return [listener]

    monkeypatch.setattr(_net, "open_owned_listeners", bound)
    return listener.port


async def test_reactivate_at_limit_and_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = await bind(monkeypatch)
    previous: list[go.Connection] = []
    local = ContextVar("session", default=False)
    returned = t.Event()

    async def echo(conn: go.Connection) -> None:
        assert conn.reusable
        assert not local.get()
        local.set(True)
        previous.append(conn)
        await conn.send_all(await conn.read_exactly(1))
        assert conn.park()
        returned.set()

    with closing(await open_tcp_stream(HOST, port)) as client:
        async with t.scope(immediate=True) as scope:
            scope.spawn(go.serve(HOST, port, echo, limit=1, idle_limit=1))
            for data in (b"a", b"b", b"c"):
                returned.clear()
                await client.send_all(data)
                assert await client.receive_some(1) == data
                await returned.wait(2)
                assert returned.is_set()
                with pytest.raises(RuntimeError, match="parked"):
                    await previous[-1].recv(1)
                with pytest.raises(RuntimeError, match="parked"):
                    await previous[-1].send_all(data)
            scope.cancel()
        assert await client.receive_some(1) == b""
    assert len(set(previous)) == 3


async def test_idle_reservation_and_server_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = await bind(monkeypatch)

    async def greet(conn: go.Connection) -> None:
        if conn.reusable:
            await conn.send_all(b"a")
            assert conn.park()
        else:
            assert not conn.park()
            await conn.send_all(b"b")

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, greet, limit=2, idle_limit=1))
        with closing(await open_tcp_stream(HOST, port)) as first:
            assert await first.receive_some(1) == b"a"
            with closing(await open_tcp_stream(HOST, port)) as second:
                assert await second.receive_some(1) == b"b"
                assert await second.receive_some(1) == b""
            scope.cancel()


async def test_pipeline_survives_parking(monkeypatch: pytest.MonkeyPatch) -> None:
    port = await bind(monkeypatch)

    async def echo(conn: go.Connection) -> None:
        while True:
            data = await conn.read_until(b"!", limit=12)
            await conn.send_all(data)
            if conn.park():
                return

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, echo, limit=1, idle_limit=1))
        with closing(await open_tcp_stream(HOST, port)) as client:
            await client.send_all(b"x!y!z!")
            for expected in (b"x", b"y", b"z"):
                assert await client.receive_some(1) == expected
        with closing(await open_tcp_stream(HOST, port)) as other:
            await other.send_all(b"t!")
            assert await other.receive_some(1) == b"t"
        scope.cancel()
