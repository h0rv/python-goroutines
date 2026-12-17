"""go.serve_http on both backends. Run this file alone, like test_serve_uring.py::

    python -m pytest --noconftest tests/test_serve_http.py
"""

import socket
import sys
import time
from collections.abc import Awaitable, Callable

import pytest

if sys.platform != "linux":
    pytest.skip("io_uring is Linux only", allow_module_level=True)

import tonio
import tonio.colored as t
from tonio.http import Head

try:
    _runtime = tonio.runtime(current_thread=True, blocking_threadpool_size=64)
except Exception as exc:
    pytest.skip(f"needs its own runtime: {exc}", allow_module_level=True)

import goroutines as go
from goroutines import _net

HOST = "127.0.0.1"
BACKENDS = [pytest.param("epoll", id="epoll"), pytest.param("uring", id="uring")]
OK = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain"
REFUSAL = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnope"


def run[T](fn: Callable[[], Awaitable[T]]) -> T:
    async def entry() -> T:
        return await fn()

    return _runtime.run_until_complete(entry())


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return int(probe.getsockname()[1])


def connect(port: int) -> socket.socket:
    for _ in range(200):
        try:
            return socket.create_connection((HOST, port))
        except ConnectionRefusedError:
            time.sleep(0.01)
    raise AssertionError("server did not start")


def read_all(c: socket.socket) -> bytes:
    out = bytearray()
    while chunk := c.recv(65536):
        out += chunk
    return bytes(out)


def read_until(c: socket.socket, marker: bytes) -> bytes:
    out = bytearray()
    while marker not in out:
        chunk = c.recv(65536)
        if not chunk:
            break
        out += chunk
    return bytes(out)


def echo(head: Head, body: bytes) -> tuple[bytes, bytes]:
    return OK, head.path + b"|" + body


async def slow(head: Head, body: bytes) -> tuple[bytes, bytes]:
    await t.sleep(0.01)
    return OK, b"slow" + head.path


def mixed(head: Head, body: bytes) -> tuple[bytes, bytes] | Awaitable[tuple[bytes, bytes]]:
    return slow(head, body) if head.path.startswith(b"/slow") else echo(head, body)


async def serving(
    backend: _net.Backend, body: Callable[[int], Awaitable[None]], handler: go._http.HttpHandler = mixed, **options: object
) -> None:
    port = free_port()
    async with t.scope(immediate=True) as scope:
        scope.spawn(go.serve_http(HOST, port, handler, limit=64, backend=backend, refusal=REFUSAL, **options))
        try:
            await body(port)
        finally:
            scope.cancel()


@pytest.mark.parametrize("backend", BACKENDS)
def test_keep_alive_pipelining_and_ordering_with_a_slow_handler(backend: _net.Backend) -> None:
    def client(port: int) -> None:
        with connect(port) as c:
            c.sendall(b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n")
            first = read_until(c, b"/a|")
            assert first.endswith(b"\r\n\r\n/a|") and b"Content-Length: 3\r\n" in first
            c.sendall(
                b"GET /slow1 HTTP/1.1\r\nHost: x\r\n\r\n"
                b"POST /b HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nxyz"
                b"GET /c HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
            )
            rest = read_all(c)
            assert rest.index(b"slow/slow1") < rest.index(b"/b|xyz") < rest.index(b"/c|")
            assert rest.count(b"Connection: close") == 1 and rest.endswith(b"/c|")

    async def body(port: int) -> None:
        await t.spawn_blocking(client, port)

    run(lambda: serving(backend, body))


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(
    "request_bytes",
    [
        b"NOT HTTP\r\n\r\n",
        b"POST /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        b"POST /x HTTP/1.1\r\nContent-Length: 99999999\r\n\r\n",
    ],
)
def test_malformed_chunked_and_oversized_requests_get_the_refusal(backend: _net.Backend, request_bytes: bytes) -> None:
    def client(port: int) -> None:
        with connect(port) as c:
            c.sendall(request_bytes)
            assert read_until(c, b"nope") == REFUSAL
            c.shutdown(socket.SHUT_WR)
            assert read_all(c) == b""

    async def body(port: int) -> None:
        await t.spawn_blocking(client, port)

    run(lambda: serving(backend, body, max_body=1024))


@pytest.mark.parametrize("backend", BACKENDS)
def test_http_1_0_closes_and_split_writes_are_reassembled(backend: _net.Backend) -> None:
    def client(port: int) -> None:
        with connect(port) as c:
            c.sendall(b"POST /s HTTP/1.0\r\nContent-Le")
            time.sleep(0.02)
            c.sendall(b"ngth: 4\r\n\r\nab")
            time.sleep(0.02)
            c.sendall(b"cd")
            reply = read_all(c)
            assert reply.endswith(b"\r\nConnection: close\r\n\r\n/s|abcd")

    async def body(port: int) -> None:
        await t.spawn_blocking(client, port)

    run(lambda: serving(backend, body))


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_dropped_exception_closes_without_a_reply(backend: _net.Backend) -> None:
    def boom(head: Head, body: bytes) -> tuple[bytes, bytes]:
        raise ValueError("no reply")

    def client(port: int) -> None:
        with connect(port) as c:
            c.sendall(b"GET / HTTP/1.1\r\n\r\n")
            assert read_all(c) == b""

    async def body(port: int) -> None:
        await t.spawn_blocking(client, port)

    run(lambda: serving(backend, body, boom, drop=(ValueError,)))
