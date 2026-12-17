import sys
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from types import CoroutineType
from typing import Literal, Protocol, Self

import tonio.colored as t
from tonio.colored.net.tcp import listen
from tonio.colored.sync import Semaphore

from ._groups import ErrGroup

type Backend = Literal["epoll", "uring"]


class Connection(Protocol):
    """A TCP stream owned by one handler. The server closes it when the handler returns."""

    @property
    def disconnected(self) -> bool: ...

    def recv(self, size: int = 65536) -> Awaitable[bytes]: ...

    def send_all(self, data: bytes, *parts: bytes) -> Awaitable[None]: ...

    def close(self) -> None: ...

    def __enter__(self) -> Self: ...

    def __exit__(self, *args: object) -> None: ...


class Listener(Protocol):
    @property
    def port(self) -> int: ...

    def accept(self) -> Awaitable[Connection]: ...

    def close(self) -> None: ...


type Handler = Callable[[Connection], Awaitable[None]]


async def _accept(
    listener: Listener,
    handler: Handler,
    slots: Semaphore,
    group: ErrGroup,
    failed: t.Event,
) -> None:
    try:
        while True:
            # Hold a slot before accepting. A full server leaves clients in the backlog.
            # This is Semaphore.__aenter__ without a coroutine per connection.
            if event := slots.acquire():
                try:
                    await event.waiter(None)
                except t.exceptions.CancelledError:
                    # Hand back the slot if the grantor already gave it to us.
                    if not event.set():
                        slots.release()
                    raise
            try:
                stream = await listener.accept()
            except BaseException:
                slots.release()
                raise
            conn = _Session(stream, slots, group, failed)
            try:
                work = handler(stream)
                if not isinstance(work, CoroutineType):
                    work = _await(work)
            except BaseException:
                conn.done()
                raise
            group._go_hooked(work, conn.error, conn.done)
    finally:
        failed.set()


async def _await(awaitable: Awaitable[None]) -> None:
    await awaitable


class _Session:
    """What one connection needs when its handler fails or finishes."""

    __slots__ = ("failed", "group", "slots", "stream")

    def __init__(
        self, stream: Connection, slots: Semaphore, group: ErrGroup, failed: t.Event
    ) -> None:
        self.stream = stream
        self.slots = slots
        self.group = group
        self.failed = failed

    def error(self, exc: BaseException) -> None:
        # A disconnected client should not bring down other clients. Any other
        # connection error belongs to the handler and stops the server.
        if isinstance(exc, ConnectionError) and self.stream.disconnected:
            return
        self.failed.set()
        self.group._failed(exc)

    def done(self) -> None:
        self.stream.close()
        self.slots.release()


async def _listen_ring(
    port: int, host: str, limit: int, idle_timeout: float | None, direct: bool, table_size: int | None, listeners: int,
    wait_min: int, wait_max: float | None,
) -> list[Listener]:
    if sys.platform != "linux":
        raise RuntimeError("backend='uring' needs Linux")
    try:
        from tonio.colored.net.uring import listen as ring_listen
    except ImportError as exc:
        raise RuntimeError("backend='uring' needs a TonIO build with io_uring support") from exc
    try:
        return await ring_listen(
            port,
            host=host,
            max_connections=limit,
            idle_timeout=idle_timeout,
            direct=direct,
            table_size=table_size,
            listeners=listeners,
            wait_min=wait_min,
            wait_max=wait_max,
        )
    except RuntimeError as exc:
        raise RuntimeError(
            f"backend='uring' does not fall back to epoll. It needs go.run(..., threads=0), one server per thread "
            f"and a kernel with io_uring: {exc}"
        ) from exc


async def serve(
    host: str,
    port: int,
    handler: Handler,
    *,
    limit: int = 256,
    backend: Backend = "epoll",
    idle_timeout: float | None = None,
    direct: bool = False,
    table_size: int | None = None,
    listeners: int = 1,
    wait_min: int = 1,
    wait_max: float | None = None,
) -> None:
    """Run a bounded TCP server until cancelled or a handler fails.

    Each connection gets its own task. At most limit handlers run at once and
    each listener can hold one more accepted connection. On exit, cancel and
    join handlers before releasing the listeners.

    backend="uring" runs the same handlers on an io_uring ring. It is chosen
    explicitly and never falls back: if the ring cannot be used, serve raises
    RuntimeError. It needs go.run(..., threads=0) and one server per thread.
    idle_timeout (seconds, ring only) closes a connection whose handler has
    waited that long in recv with nothing queued to send; recv then returns b"".

    direct=True (ring only) keeps accepted sockets in io_uring fixed-file tables instead of the
    process descriptor table, so limit may exceed RLIMIT_NOFILE. The kernel refuses a table larger
    than the soft RLIMIT_NOFILE, so several rings carry the connections; table_size sets the
    entries per ring (default: the soft limit). Accepting stops, it never fails, when the limit
    is reached.

    listeners (ring only) opens that many sockets on the port with SO_REUSEPORT. One listen queue holds at
    most net.core.somaxconn waiting connections, so several queues carry a burst of new connections.

    wait_min and wait_max (ring only): an idle loop sleeps until wait_min completions are ready or wait_max
    seconds pass. A busy server then handles more requests per pass and enters the kernel less often, and
    each request may wait up to wait_max longer.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    if backend not in ("epoll", "uring"):
        raise ValueError(f"unknown backend {backend!r}")
    if idle_timeout is not None and (backend != "uring" or idle_timeout <= 0):
        raise ValueError("idle_timeout needs backend='uring' and a positive number of seconds")
    if (direct or table_size is not None) and backend != "uring":
        raise ValueError("direct and table_size need backend='uring'")
    if listeners < 1 or (listeners > 1 and backend != "uring"):
        raise ValueError("listeners must be positive, and more than one needs backend='uring'")
    if (wait_min != 1 or wait_max is not None) and backend != "uring":
        raise ValueError("wait_min and wait_max need backend='uring'")
    if table_size is not None and not direct:
        raise ValueError("table_size needs direct=True")
    slots = Semaphore(limit)
    failed = t.Event()
    with ExitStack() as stack:
        if backend == "uring":
            opened = await _listen_ring(port, host, limit, idle_timeout, direct, table_size, listeners, wait_min, wait_max)
        else:
            opened = list(await listen(port, host=host))
        for listener in opened:
            stack.callback(listener.close)
        async with ErrGroup() as group:
            for listener in opened:
                group.go(_accept(listener, handler, slots, group, failed))
            # The group accepts new handlers only while this block is running.
            await failed.wait()
