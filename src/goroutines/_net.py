from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from typing import TYPE_CHECKING, Literal, Protocol

import tonio.colored as t
from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners
from tonio.colored.sync import Semaphore

from ._groups import ErrGroup

if TYPE_CHECKING:
    from tonio.colored.net.uring import UringAcceptor, UringStream


class Connection(Protocol):
    """A TCP stream owned by one handler. The server closes it when the handler returns.

    Both backends hand the handler an object with these calls, so one handler runs on either.
    """

    @property
    def disconnected(self) -> bool:
        """True once recv or send_all raised because the peer went away."""
        ...

    def recv(self, size: int = ..., /) -> Awaitable[bytes]:
        """Wait for up to size bytes. An empty result means the peer closed its side."""
        ...

    def send_all(self, data: bytes, /, *parts: bytes) -> Awaitable[None]: ...

    def close(self) -> None: ...


type Handler = Callable[[Connection], Awaitable[None]]
type Backend = Literal["epoll", "uring"]


async def _accept(
    listener: OwnedListener,
    handler: Handler,
    slots: Semaphore,
    group: ErrGroup,
    failed: t.Event,
) -> None:
    try:
        while True:
            # Hold a slot before accepting, so a full server leaves clients in the backlog.
            await slots.__aenter__()
            try:
                stream = await listener.accept()
            except BaseException:
                slots.release()
                raise
            group.go(_handle(stream, handler, slots, failed))
    finally:
        failed.set()


async def _handle(stream: OwnedStream, handler: Handler, slots: Semaphore, failed: t.Event) -> None:
    try:
        with stream:
            await handler(stream)
    except ConnectionError:
        # A disconnected client should not bring down other clients. Any other
        # connection error belongs to the handler and stops the server.
        if not stream.disconnected:
            failed.set()
            raise
    except BaseException:
        failed.set()
        raise
    finally:
        slots.release()


async def serve(
    host: str,
    port: int,
    handler: Handler,
    *,
    limit: int = 256,
    backend: Backend = "epoll",
    idle_timeout: float | None = None,
) -> None:
    """Run a bounded TCP server until cancelled or a handler fails.

    Each connection gets its own task. At most limit handlers run at once and
    each listener can hold one more accepted connection. On exit, cancel and
    join handlers before releasing the listeners.

    backend="uring" runs the connections on an io_uring ring owned by the runtime
    thread. It needs Linux 6.8 or newer and go.run(..., threads=0), and only one
    such server can run at a time. It never falls back to epoll: if the ring
    cannot be used, serve raises RuntimeError. With the ring, send_all returns
    without suspending when the bytes were queued and suspends only while more
    than 256 KiB of this connection's bytes are unsent. idle_timeout (seconds,
    ring only) ends a recv that has waited that long with an empty result, so
    the handler finishes as it would after a normal close.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    if backend == "uring":
        await _serve_ring(host, port, handler, limit, idle_timeout)
        return
    if backend != "epoll":
        raise ValueError(f"unknown backend {backend!r}, expected 'epoll' or 'uring'")
    if idle_timeout is not None:
        raise ValueError("idle_timeout needs backend='uring'")
    slots = Semaphore(limit)
    failed = t.Event()
    with ExitStack() as stack:
        listeners = await open_owned_listeners(port, host=host)
        for listener in listeners:
            stack.callback(listener.close)
        async with ErrGroup() as group:
            for listener in listeners:
                group.go(_accept(listener, handler, slots, group, failed))
            # The group accepts new handlers only while this block is running.
            await failed.wait()


async def _accept_ring(
    acceptor: UringAcceptor, handler: Handler, slots: Semaphore, group: ErrGroup, failed: t.Event
) -> None:
    try:
        while True:
            # Hold a slot before taking the next connection, as the epoll path does.
            await slots.__aenter__()
            try:
                stream = await acceptor.accept()
            except BaseException:
                slots.release()
                raise
            group.go(_handle_ring(stream, handler, slots, failed))
    finally:
        failed.set()


async def _handle_ring(stream: UringStream, handler: Handler, slots: Semaphore, failed: t.Event) -> None:
    try:
        with stream:
            await handler(stream)
    except OSError:
        # The ring reports every socket failure as an error that sets disconnected.
        # Anything else raised by the handler, even a ConnectionError, stops the server.
        if not stream.disconnected:
            failed.set()
            raise
    except BaseException:
        failed.set()
        raise
    finally:
        slots.release()


async def _serve_ring(host: str, port: int, handler: Handler, limit: int, idle_timeout: float | None) -> None:
    try:
        from tonio.colored.net.uring import Uring, listen_sockets
    except ImportError as exc:
        raise RuntimeError("backend='uring' needs Linux and a TonIO build with io_uring support") from exc
    try:
        ring = Uring(max_connections=limit, idle_timeout=idle_timeout)
    except OSError as exc:
        raise RuntimeError(f"io_uring is not available here ({exc}); backend='uring' does not fall back to epoll") from exc
    except RuntimeError as exc:
        raise RuntimeError(f"backend='uring' needs go.run(..., threads=0) and one server per thread: {exc}") from exc
    slots = Semaphore(limit)
    failed = t.Event()
    with ExitStack() as stack:
        # Callbacks run last to first: handlers end first (the group below), then the ring, then the sockets.
        sockets = await listen_sockets(port, host=host)
        for sock in sockets:
            stack.callback(sock.close)
        stack.callback(ring.close)
        acceptor = ring.listen(sockets)
        async with ErrGroup() as group:
            group.go(_accept_ring(acceptor, handler, slots, group, failed))
            await failed.wait()
