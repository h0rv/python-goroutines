import sys
import traceback
from functools import partial
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING

import tonio.colored as t
from tonio.http import Head, HeadError, HeadParser

from ._net import Backend, Connection, serve

if TYPE_CHECKING:
    from tonio.colored.net.uring import Transport

type Reply = tuple[bytes, bytes]
type HttpHandler = Callable[[Head, bytes], Reply | Awaitable[Reply]]

REFUSAL = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"

_FRAME = b"%b\r\nContent-Length: %d%b%b"
_KEEP = b"\r\n\r\n"
_CLOSE = b"\r\nConnection: close\r\n\r\n"
#: closing a socket with unread input makes the kernel reset it, and the client can lose the end of the reply.
_DRAIN_CHUNKS = 8
_YIELD_EVERY = 16


class _Config:
    __slots__ = ("backlog", "drop", "handler", "parser", "refusal")

    def __init__(
        self,
        handler: HttpHandler,
        parser: HeadParser,
        refusal: bytes,
        drop: tuple[type[BaseException], ...],
        backlog: int,
    ) -> None:
        self.handler = handler
        self.parser = parser
        self.refusal = refusal
        self.drop = drop
        self.backlog = backlog


class _Connection:
    """One ring connection. Runs inside the ring's completion callbacks, with no coroutine of its own.

    A synchronous reply is written before data_received returns. An awaitable reply parks the
    connection on one task until it resolves, and bytes that arrive meanwhile wait in buf.
    """

    __slots__ = (
        "buf",
        "busy",
        "config",
        "drains",
        "eof",
        "head",
        "lost",
        "paused",
        "stalled",
        "stop",
        "transport",
    )

    def __init__(self, config: _Config, transport: Transport) -> None:
        self.config = config
        self.transport = transport
        self.buf = b""
        self.head: Head | None = None
        self.stop = 0
        self.busy = False
        self.stalled = False
        self.paused = False
        self.eof = False
        self.lost = False
        self.drains = -1

    def data_received(self, data: bytes) -> None:
        if self.drains >= 0:
            self.drains += 1
            if self.drains >= _DRAIN_CHUNKS:
                self.transport.close()
            return
        buf = self.buf
        if buf:
            data = buf + data
        if self.busy or self.stalled:
            self.buf = data
            if len(data) > self.config.backlog and not self.paused:
                self.paused = True
                self.transport.pause_reading()
            return
        config = self.config
        write = self.transport.write
        parse = config.parser.parse
        buf = data
        while True:
            head = self.head
            if head is None:
                if not buf:
                    break
                try:
                    head = parse(buf)
                except HeadError:
                    return self._refuse()
                if head is None:
                    break
                if head.headers[-1] is not None:
                    return self._refuse()
                self.head = head
                self.stop = head.size + (head.content_length or 0)
            start = head.size
            stop = self.stop
            if len(buf) < stop:
                break
            body = buf[start:stop] if stop > start else b""
            buf = buf[stop:]
            self.head = None
            close = not (head.keep_alive and head.minor_version)
            try:
                reply = config.handler(head, body)
            except config.drop:
                return self.transport.abort()
            if not isinstance(reply, tuple):
                self.buf = buf
                self.busy = True
                t.spawn.without_tracking(self._finish(reply, close))
                return
            status, payload = reply
            write(_FRAME % (status, len(payload), _CLOSE if close else _KEEP, payload))
            if close:
                return self._close(buf)
        self.buf = buf

    def eof_received(self) -> bool:
        if self.busy or self.stalled:
            self.eof = True
            return True
        return False

    def connection_lost(self, exc: BaseException | None) -> None:
        self.lost = True
        self.buf = b""
        self.head = None

    def pause_writing(self) -> None:
        self.stalled = True
        if not self.paused:
            self.paused = True
            self.transport.pause_reading()

    def resume_writing(self) -> None:
        self.stalled = False
        if not (self.lost or self.busy or self.drains >= 0):
            self._run()

    def _run(self) -> None:
        buf, self.buf = self.buf, b""
        try:
            self.data_received(buf)
        except self.config.drop:
            self.transport.abort()
            return
        except Exception:
            traceback.print_exc()
            self.transport.abort()
            return
        if self.busy or self.stalled or self.drains >= 0:
            return
        if self.paused and len(self.buf) <= self.config.backlog:
            self.paused = False
            self.transport.resume_reading()
        if self.eof:
            self.transport.close()

    async def _finish(self, work: Awaitable[Reply], close: bool) -> None:
        try:
            status, payload = await work
        except self.config.drop:
            self.transport.abort()
            return
        except Exception:
            traceback.print_exc()
            self.transport.abort()
            return
        self.busy = False
        if self.lost:
            return
        self.transport.write(_FRAME % (status, len(payload), _CLOSE if close else _KEEP, payload))
        if close:
            self._close(self.buf)
            return
        self._run()

    def _close(self, buf: bytes) -> None:
        self.buf = b""
        if buf:
            self.drains = 0
        else:
            self.transport.close()

    def _refuse(self) -> None:
        self.buf = b""
        if self.paused:
            self.paused = False
            self.transport.resume_reading()
        self.transport.write(self.config.refusal)
        self.drains = 0


async def _stream_loop(config: _Config, conn: Connection) -> None:
    parse = config.parser.parse
    buf = b""
    head = None
    requests = 0
    try:
        while True:
            while head is None:
                if not (chunk := await conn.recv(8192)):
                    return
                buf += chunk
                head = parse(buf)
            if head.headers[-1] is not None:
                return await _refuse_stream(config, conn)
            start = head.size
            stop = start + (head.content_length or 0)
            while len(buf) < stop:
                if not (chunk := await conn.recv(8192)):
                    return
                buf += chunk
            body, buf = buf[start:stop], buf[stop:]
            close = not (head.keep_alive and head.minor_version)
            try:
                reply = config.handler(head, body)
                if not isinstance(reply, tuple):
                    reply = await reply
            except config.drop:
                return
            status, payload = reply
            await conn.send_all(_FRAME % (status, len(payload), _CLOSE if close else _KEEP, payload))
            if close:
                if buf:
                    await _drain_stream(conn)
                return
            head = config.parser.parse(buf) if buf else None
            requests += 1
            if requests == _YIELD_EVERY:
                requests = 0
                await t.sleep(0)
    except HeadError:
        try:
            await _refuse_stream(config, conn)
        except OSError:
            return
    except OSError:
        return


async def _drain_stream(conn: Connection) -> None:
    for _ in range(_DRAIN_CHUNKS):
        if not await conn.recv(8192):
            return


async def _refuse_stream(config: _Config, conn: Connection) -> None:
    await conn.send_all(config.refusal)
    await _drain_stream(conn)


async def _serve_ring(
    host: str,
    port: int,
    config: _Config,
    limit: int,
    idle_timeout: float | None,
    direct: bool,
    table_size: int | None,
    listeners: int,
    multishot: bool,
    wait_min: int,
    wait_max: float | None,
    lazy_rings: bool,
) -> None:
    if sys.platform != "linux":
        raise RuntimeError("backend='uring' needs Linux")
    try:
        from tonio.colored.net.uring import Uring, listen_sockets
    except ImportError as exc:
        raise RuntimeError("backend='uring' needs a TonIO build with io_uring support") from exc
    try:
        ring = Uring(
            max_connections=limit,
            idle_timeout=idle_timeout,
            direct=direct,
            table_size=table_size,
            multishot=multishot,
            wait_min=wait_min,
            wait_max=wait_max,
            lazy_rings=lazy_rings,
        )
    except OSError as exc:
        raise RuntimeError(f"io_uring is not available here: {exc}") from exc
    except RuntimeError as exc:
        raise RuntimeError(
            f"backend='uring' does not fall back to epoll. It needs go.run(..., threads=0), one server per thread "
            f"and a kernel with io_uring: {exc}"
        ) from exc
    try:
        sockets = await listen_sockets(port, host=host, listeners=listeners)
    except BaseException:
        ring.close()
        raise
    try:
        ring.serve(sockets, partial(_Connection, config))
        await t.Event().wait()
    finally:
        #: the ring closes first so its connections end before the listening sockets go
        ring.close()
        for sock in sockets:
            sock.close()


async def serve_http(
    host: str,
    port: int,
    handler: HttpHandler,
    *,
    limit: int = 256,
    backend: Backend = "epoll",
    idle_timeout: float | None = None,
    direct: bool = False,
    table_size: int | None = None,
    listeners: int = 1,
    multishot: bool = False,
    wait_min: int = 1,
    wait_max: float | None = None,
    lazy_rings: bool = False,
    headers: Sequence[str] = (),
    max_head: int = 16384,
    max_body: int = 1_048_576,
    refusal: bytes = REFUSAL,
    drop: tuple[type[BaseException], ...] = (),
) -> None:
    """Run a bounded HTTP/1.1 server until cancelled.

    The library reads, frames requests (keep-alive and pipelining included), calls
    handler(head, body) once per request, writes the reply and closes. head is a
    tonio.http.Head. Its headers tuple holds the requested names in order, then
    transfer-encoding, which is always None because a request that has one is refused.
    max_head is the longest head in bytes, final blank line included. Content-Length above
    max_body is refused. A malformed, oversized or chunked request gets refusal, then the
    connection drains a few chunks and closes.

    handler returns (head, body) or an awaitable of it. head is the status line and any
    headers, without a trailing CRLF and without Content-Length. The library adds
    Content-Length, adds Connection: close when the client asked for it or speaks HTTP/1.0,
    and ends the head. A handler that returns a tuple costs no task and no suspension on
    backend="uring". An awaitable runs as one task, and the connection waits for it.
    Replies go out in request order. Bytes that arrive meanwhile are buffered, and reading
    pauses past max_head + max_body.

    An exception in drop closes the connection with no reply. Any other exception from the
    handler is printed and closes that connection only, on the ring backend. On the epoll
    backend it stops the server, as it does in go.serve.

    backend="uring" needs go.run(..., threads=0) and has no coroutine per connection: it
    runs the parser and the handler straight from the ring's completions. limit, idle_timeout,
    direct, table_size and listeners mean what they mean for go.serve. The epoll backend
    accepts only limit.

    multishot=True arms one receive per connection that stays armed, so the ring does not
    queue a new receive after every request. wait_min and wait_max let a pass wait for
    several completions, at most wait_max seconds. All three need backend="uring".

    With lazy_rings=True the io_uring loop enters each extra ring at most once per pass
    and only when it has work. Batching can then delay replies on those rings.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    if backend not in ("epoll", "uring"):
        raise ValueError(f"unknown backend {backend!r}")
    if max_head < 1 or max_body < 0:
        raise ValueError("max_head must be positive and max_body cannot be negative")
    parser = HeadParser([*headers, "transfer-encoding"], max_head=max_head, max_content_length=max_body)
    config = _Config(handler, parser, refusal, drop, max_head + max_body)
    if backend == "epoll":
        if multishot or wait_min != 1 or wait_max is not None or lazy_rings:
            raise ValueError("multishot, wait_min, wait_max and lazy_rings need backend='uring'")
        if idle_timeout is not None or direct or table_size is not None or listeners != 1:
            raise ValueError("idle_timeout, direct, table_size and listeners need backend='uring'")
        await serve(host, port, lambda conn: _stream_loop(config, conn), limit=limit)
        return
    if idle_timeout is not None and idle_timeout <= 0:
        raise ValueError("idle_timeout needs a positive number of seconds")
    if listeners < 1:
        raise ValueError("listeners must be positive")
    if table_size is not None and not direct:
        raise ValueError("table_size needs direct=True")
    await _serve_ring(
        host, port, config, limit, idle_timeout, direct, table_size, listeners, multishot, wait_min, wait_max,
        lazy_rings,
    )
