"""go.serve on both backends, with one set of handlers.

These tests need their own current-thread runtime and a Linux kernel with io_uring, so run
this file alone and without the shared fixtures::

    python -m pytest --noconftest tests/test_serve_uring.py
"""

import errno
import os
import resource
import socket
import struct
import subprocess
import sys
import textwrap
import time
from collections.abc import Awaitable, Callable

import pytest

if sys.platform != "linux":
    pytest.skip("io_uring is Linux only", allow_module_level=True)

import tonio
import tonio.colored as t

try:
    _runtime = tonio.runtime(current_thread=True, blocking_threadpool_size=64)
except Exception as exc:  # another runtime exists
    pytest.skip(f"needs its own runtime: {exc}", allow_module_level=True)

import tonio.colored.net.uring as uring_module

import goroutines as go
from goroutines import _net

HOST = "127.0.0.1"
BACKENDS = [pytest.param("epoll", id="epoll"), pytest.param("uring", id="uring")]


def run[T](fn: Callable[[], Awaitable[T]]) -> T:
    async def entry() -> T:
        return await fn()

    return _runtime.run_until_complete(entry())


def fds() -> int:
    return len(os.listdir("/proc/self/fd"))


def free_port() -> int:
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind((HOST, 0))
        return int(probe.getsockname()[1])


def recv_exact(c: socket.socket, n: int) -> bytes:
    out = bytearray()
    while len(out) < n:
        chunk = c.recv(n - len(out))
        if not chunk:
            raise EOFError(f"eof after {len(out)} of {n}")
        out += chunk
    return bytes(out)


def connect(port: int) -> socket.socket:
    for _ in range(200):
        try:
            return socket.create_connection((HOST, port))
        except ConnectionRefusedError:
            time.sleep(0.01)
    raise AssertionError("server did not start")


async def echo(conn: go.Connection) -> None:
    # The same handler runs on both backends.
    while data := await conn.recv(8192):
        await conn.send_all(data)


async def serving(
    backend: _net.Backend,
    handler: _net.Handler,
    body: Callable[[int], Awaitable[None]],
    *,
    limit: int = 64,
    idle_timeout: float | None = None,
    **options: object,
) -> None:
    """Run serve beside body(port), then cancel serve and wait for it."""
    port = free_port()
    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve(HOST, port, handler, limit=limit, backend=backend, idle_timeout=idle_timeout, **options))
        try:
            await body(port)
        finally:
            scope.cancel()


async def settle(check: Callable[[], bool], tries: int = 300) -> None:
    for _ in range(tries):
        if check():
            return
        await t.sleep(0.01)
    raise AssertionError("condition not reached")


@pytest.mark.parametrize("backend", BACKENDS)
def test_echo_many_clients_and_no_descriptor_left_behind(backend: _net.Backend) -> None:
    before = fds()

    def client(port: int) -> None:
        with connect(port) as c:
            for i in range(20):
                msg = b"ping%d" % i
                c.sendall(msg)
                assert recv_exact(c, len(msg)) == msg
            blob = os.urandom(300_000)
            c.sendall(blob)
            assert recv_exact(c, len(blob)) == blob

    async def body(port: int) -> None:
        await t.spawn(*[t.spawn_blocking(client, port) for _ in range(20)])

    async def main() -> None:
        await serving(backend, echo, body)
        await t.sleep(0.05)

    run(main)
    assert fds() == before


@pytest.mark.parametrize("backend", BACKENDS)
def test_unrelated_connection_error_stops_serve_but_a_reset_client_does_not(backend: _net.Backend) -> None:
    seen: list[str] = []

    async def handler(conn: go.Connection) -> None:
        first = await conn.recv(100)
        if first == b"boom":
            raise ConnectionError("unrelated dependency")
        seen.append("served")
        await conn.send_all(first)
        while data := await conn.recv(100):
            await conn.send_all(data)

    def reset_client(port: int) -> None:
        c = connect(port)
        c.sendall(b"hello")
        time.sleep(0.05)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.close()

    def good_client(port: int) -> None:
        with connect(port) as c:
            c.sendall(b"again")
            assert recv_exact(c, 5) == b"again"

    def boom_client(port: int) -> None:
        with connect(port) as c:
            c.sendall(b"boom")
            assert c.recv(10) == b""

    async def survives(port: int) -> None:
        await t.spawn_blocking(reset_client, port)
        await t.spawn_blocking(good_client, port)
        await t.sleep(0.05)

    run(lambda: serving(backend, handler, survives))
    assert seen == ["served", "served"]

    async def failing() -> None:
        port = free_port()
        t.spawn.without_tracking(_poke(port))
        await go.serve(HOST, port, handler, limit=4, backend=backend)

    async def _poke(port: int) -> None:
        await t.spawn_blocking(boom_client, port)

    with pytest.raises(ConnectionError, match="unrelated dependency"):
        run(failing)


@pytest.mark.parametrize("backend", BACKENDS)
def test_reset_while_the_handler_sends_does_not_stop_serve(backend: _net.Backend) -> None:
    outcome: list[object] = []

    async def handler(conn: go.Connection) -> None:
        await conn.recv(10)
        payload = b"x" * 65536
        try:
            for _ in range(20_000):
                await conn.send_all(payload)
        except ConnectionError:
            outcome.append(conn.disconnected)

    def reset_client(port: int) -> None:
        c = connect(port)
        c.sendall(b"go")
        c.recv(10)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.close()

    async def body(port: int) -> None:
        await t.spawn_blocking(reset_client, port)
        await settle(lambda: bool(outcome))
        # The server still accepts after that.
        await t.spawn_blocking(lambda: connect(port).close())

    run(lambda: serving(backend, handler, body))
    assert outcome == [True]


@pytest.mark.parametrize("backend", BACKENDS)
def test_at_most_limit_handlers_run_and_the_rest_wait_their_turn(backend: _net.Backend) -> None:
    limit, total = 3, 25
    state = {"running": 0, "peak": 0, "done": 0}

    async def handler(conn: go.Connection) -> None:
        state["running"] += 1
        state["peak"] = max(state["peak"], state["running"])
        try:
            await conn.recv(1)
            await t.sleep(0.01)
            await conn.send_all(b"k")
        finally:
            state["running"] -= 1
            state["done"] += 1

    def client(port: int) -> bytes:
        with connect(port) as c:
            c.sendall(b"x")
            return c.recv(1)

    async def body(port: int) -> None:
        results = await t.spawn(*[t.spawn_blocking(client, port) for _ in range(total)])
        assert results == [b"k"] * total

    run(lambda: serving(backend, handler, body, limit=limit))
    assert state["peak"] <= limit and state["done"] == total


def test_idle_timeout_ends_a_silent_handler_and_leaves_a_busy_one_alone() -> None:
    ended: list[bytes] = []

    async def handler(conn: go.Connection) -> None:
        while data := await conn.recv(100):
            await conn.send_all(data)
        ended.append(b"eof")

    def silent(port: int) -> float:
        with connect(port) as c:
            c.sendall(b"hi")
            assert recv_exact(c, 2) == b"hi"
            start = time.perf_counter()
            assert c.recv(10) == b""
            return time.perf_counter() - start

    def chatty(port: int) -> None:
        with connect(port) as c:
            for _ in range(8):
                c.sendall(b"x")
                assert recv_exact(c, 1) == b"x"
                time.sleep(0.1)

    async def body(port: int) -> None:
        waited, _ = await t.spawn(t.spawn_blocking(silent, port), t.spawn_blocking(chatty, port))
        assert 0.2 < waited < 2.0, waited

    run(lambda: serving("uring", handler, body, idle_timeout=0.3))
    assert ended == [b"eof", b"eof"]


def test_unusable_choices_fail_loudly_and_never_fall_back(monkeypatch: pytest.MonkeyPatch) -> None:
    async def nothing(conn: go.Connection) -> None:
        return None

    loose: Callable[..., Awaitable[None]] = go.serve

    async def bad_backend() -> None:
        await loose(HOST, 0, nothing, backend="kqueue")

    async def timeout_without_ring() -> None:
        await go.serve(HOST, 0, nothing, idle_timeout=1.0)

    with pytest.raises(ValueError, match="unknown backend"):
        run(bad_backend)
    with pytest.raises(ValueError, match="idle_timeout needs backend='uring'"):
        run(timeout_without_ring)

    def unavailable(*args: object, **kwargs: object) -> None:
        raise OSError(errno.ENOSYS, "Function not implemented")

    async def no_ring() -> None:
        await go.serve(HOST, 0, nothing, backend="uring")

    # The kernel here has io_uring, so stand in for one that does not.
    monkeypatch.setattr(uring_module, "Uring", unavailable)
    with pytest.raises(RuntimeError, match="does not fall back to epoll.*io_uring is not available"):
        run(no_ring)


def test_second_ring_server_on_one_thread_is_refused() -> None:
    async def body(port: int) -> None:
        await t.spawn_blocking(lambda: connect(port).close())
        with pytest.raises(RuntimeError, match="one server per thread"):
            await go.serve(HOST, 0, echo, limit=1, backend="uring")

    run(lambda: serving("uring", echo, body))


def test_uring_needs_the_current_thread_runtime() -> None:
    code = textwrap.dedent(
        """
        import goroutines as go

        async def handler(conn):
            pass

        async def main():
            await go.serve("127.0.0.1", 0, handler, backend="uring")

        try:
            go.run(main, threads=2)
        except RuntimeError as exc:
            print("ERROR:", exc)
        """
    )
    done = subprocess.run(
        [sys.executable, "-X", "gil=0", "-c", code], capture_output=True, text=True, timeout=60, check=False
    )
    assert "ERROR:" in done.stdout and "threads=0" in done.stdout, (done.stdout, done.stderr)


@pytest.mark.parametrize("backend", BACKENDS)
def test_cancelling_serve_closes_parked_handlers_and_the_port_can_be_reused(backend: _net.Backend) -> None:
    before = fds()
    cleaned: list[bool] = []
    port_holder: list[int] = []

    async def handler(conn: go.Connection) -> None:
        try:
            await conn.recv(10)
        finally:
            cleaned.append(True)

    def client(port: int) -> bytes:
        with connect(port) as c:
            return c.recv(10)

    async def body(port: int) -> None:
        port_holder.append(port)
        for _ in range(5):
            t.spawn.without_tracking(collect(port))
        await t.sleep(0.2)
        # leave the block: serve is cancelled while five handlers wait in recv

    results: list[bytes] = []

    async def collect(port: int) -> None:
        results.append(await t.spawn_blocking(client, port))

    async def main() -> None:
        await serving(backend, handler, body)
        await settle(lambda: len(results) == 5)
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind((HOST, port_holder[0]))

    run(main)
    assert results == [b""] * 5 and cleaned == [True] * 5
    assert fds() == before


@pytest.mark.parametrize("backend", BACKENDS)
def test_bad_limit_is_rejected(backend: _net.Backend) -> None:
    async def nothing(conn: go.Connection) -> None:
        return None

    async def call() -> None:
        await go.serve(HOST, 0, nothing, limit=0, backend=backend)

    with pytest.raises(ValueError, match="positive"):
        run(call)


def test_direct_descriptors_run_the_same_handlers_and_take_no_process_descriptors() -> None:
    before = fds()
    held: list[socket.socket] = []
    seen: dict[str, int] = {}

    def client(port: int) -> None:
        held.append(connect(port))  # waits until the server is up, so its rings and listener exist
        base = fds()
        for _ in range(99):
            held.append(connect(port))
        for i, c in enumerate(held):
            c.sendall(b"hi%d" % i)
        for i, c in enumerate(held):
            assert recv_exact(c, len(b"hi%d" % i)) == b"hi%d" % i
        seen["extra"] = fds() - base - 99

    def release() -> None:
        for c in held:
            c.close()

    async def body(port: int) -> None:
        await t.spawn_blocking(client, port)
        await t.spawn_blocking(release)

    async def main() -> None:
        await serving("uring", echo, body, limit=120, direct=True, table_size=256)
        await t.sleep(0.05)

    run(main)
    #: 99 more connections, held open and served, added no descriptor beyond the clients' own ends
    assert seen["extra"] == 0
    assert fds() == before


def test_direct_needs_the_ring_and_a_sane_table() -> None:
    async def nothing(conn: go.Connection) -> None:
        return None

    loose: Callable[..., Awaitable[None]] = go.serve

    async def direct_on_epoll() -> None:
        await loose(HOST, 0, nothing, direct=True)

    async def table_without_direct() -> None:
        await loose(HOST, 0, nothing, backend="uring", table_size=64)

    async def table_too_big() -> None:
        soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
        await loose(HOST, 0, nothing, backend="uring", direct=True, table_size=soft + 1)

    with pytest.raises(ValueError, match="need backend='uring'"):
        run(direct_on_epoll)
    with pytest.raises(ValueError, match="needs direct=True"):
        run(table_without_direct)
    with pytest.raises(ValueError, match="RLIMIT_NOFILE"):
        run(table_too_big)
