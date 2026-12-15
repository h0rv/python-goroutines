import sys
from collections.abc import Awaitable, Callable, Sequence
from contextlib import ExitStack
from threading import Lock
from typing import Literal

import tonio.colored as t
from tonio.colored.net.owned import OwnedListener, open_owned_listeners

from ._reader import Reader, Stream


class _Disconnected(ConnectionError):
    pass


class _IncompleteRead(EOFError):
    pass


# Only concurrent first reads need to agree on one Reader. Writes bypass it.
_INIT_LOCKS = tuple(Lock() for _ in range(64))


class Connection:
    """A TCP stream owned by one handler. Returning closes it unless parked."""

    __slots__ = ("_every", "_park", "_reader", "_reusable", "_stream")

    def __init__(self, stream: Stream, *, read_yield_every: int | None = None) -> None:
        if read_yield_every is not None and read_yield_every < 1:
            raise ValueError("read_yield_every must be positive")
        self._stream = stream
        self._reader: Reader | None = None
        self._every = read_yield_every
        self._reusable = self._park = False

    @property
    def reusable(self) -> bool:
        """Whether this connection has a reserved idle slot."""
        return self._reusable

    def park(self) -> bool:
        """Request a new handler when readable. Return immediately on success.

        False means no slot is reserved or unread bytes remain in the reader.
        In that case this handler still owns the connection.
        """
        if not self._reusable or (self._reader and self._reader.has_buffered_input()):
            return False
        self._park = True
        return True

    def _input(self) -> Reader:
        if self._park:
            raise RuntimeError("connection is parked")
        if self._reader is None:
            with _INIT_LOCKS[(id(self) >> 5) & 63]:
                if self._reader is None:
                    self._reader = Reader(self._stream, self._every)
        return self._reader

    async def recv(self, size: int = 65536) -> bytes:
        """Read up to size bytes. Empty bytes mean the peer finished sending."""
        try:
            return await self._input().recv(size)
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def read_until(self, separator: bytes, *, limit: int) -> bytes:
        """Consume a separator and return at most limit bytes preceding it."""
        try:
            return await self._input().read_until(separator, limit=limit)
        except EOFError as exc:
            raise _IncompleteRead from exc
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def read_exactly(self, size: int) -> bytes:
        """Return size bytes or raise EOFError if the peer closes too early."""
        try:
            return await self._input().read_exactly(size)
        except EOFError as exc:
            raise _IncompleteRead from exc
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        """Send every part in order. One handler must own writes to the stream."""
        if self._park:
            raise RuntimeError("connection is parked")
        try:
            await self._stream.send_all(data, *parts)
        except ConnectionError as exc:
            raise _Disconnected from exc


type Handler = Callable[[Connection], Awaitable[None]]


async def serve(
    host: str,
    port: int,
    handler: Handler,
    *,
    limit: int = 256,
    backlog: int = 4096,
    yield_every: int = 64,
    read_yield_every: int | None = None,
    nodelay: bool = True,
    transport: Literal["python", "native"] | None = None,
    idle_limit: int = 0,
) -> None:
    """Start handlers on demand. Cancel and join all on exit.

    The limit includes parked clients across all listeners. Each listener may
    hold one additional socket while full. Setting idle_limit enables explicit
    parking on Linux. The first handler always runs immediately.
    """
    if limit < 1 or backlog < 1 or yield_every < 1:
        raise ValueError("limit, backlog and yield_every must be positive")
    if read_yield_every is not None and read_yield_every < 1:
        raise ValueError("read_yield_every must be positive")
    if not 0 <= idle_limit <= limit:
        raise ValueError("idle_limit must be between zero and limit")
    if transport is None:
        transport = "native" if idle_limit else "python"
    if transport not in ("native", "python"):
        raise ValueError("transport must be native or python")
    with ExitStack() as stack:
        listeners = await open_owned_listeners(port, host=host, backlog=backlog)
        for listener in listeners:
            stack.callback(listener.close)
        if transport == "native":
            if sys.platform != "linux":
                raise RuntimeError("native TCP requires Linux")
            from tonio.colored.net.native import NativeIdlePool, accept_stream

            pool = (
                stack.enter_context(NativeIdlePool(idle_limit)) if idle_limit else None
            )
            await _serve(
                listeners,
                handler,
                limit,
                yield_every,
                read_yield_every,
                lambda listener: accept_stream(listener, nodelay=nodelay),
                idle_limit,
                pool.try_park_stream if pool else None,
                pool.ready_streams if pool else None,
            )
        else:
            if idle_limit:
                raise ValueError("idle_limit requires native TCP")
            await _serve(
                listeners,
                handler,
                limit,
                yield_every,
                read_yield_every,
                lambda listener: listener.accept(nodelay=nodelay),
            )


async def _serve[S: Stream](
    listeners: Sequence[OwnedListener],
    handler: Handler,
    limit: int,
    yield_every: int,
    read_yield_every: int | None,
    accept_one: Callable[[OwnedListener], Awaitable[S]],
    idle_limit: int = 0,
    park: Callable[[S], bool] | None = None,
    ready: Callable[[], Awaitable[Sequence[S]]] | None = None,
) -> None:
    lock = Lock()
    active: set[S] = set()
    live = 0
    full: t.Event | None = None
    failed = t.Event()
    error: BaseException | None = None
    tasks = t.scope(immediate=True, cancel_on_exc=True)

    def fail(exc: BaseException) -> None:
        nonlocal error
        with lock:
            if error is None:
                error = exc
                failed.set()

    async def run(stream: S, reusable: bool) -> None:
        nonlocal full, live
        parked = False
        try:
            conn = Connection(stream, read_yield_every=read_yield_every)
            conn._reusable = reusable
            await handler(conn)
            if conn._park and park is not None:
                parked = park(stream)
                if not parked:
                    raise RuntimeError("reserved idle slot unavailable")
        except _Disconnected, _IncompleteRead:
            pass
        finally:
            if not parked:
                stream.close()
            with lock:
                active.remove(stream)
                if not parked:
                    live -= 1
                    if full is not None:
                        full.set()
                        full = None

    async def accept(listener: OwnedListener) -> None:
        nonlocal live, full
        while True:
            for _ in range(yield_every):
                stream = await accept_one(listener)
                try:
                    while True:
                        with lock:
                            if error is not None:
                                stream.close()
                                return
                            if live < limit:
                                live += 1
                                reusable = live <= idle_limit
                                active.add(stream)
                                break
                            if full is None:
                                full = t.Event()
                            slot = full
                        await slot.wait()
                except BaseException:
                    stream.close()
                    raise
                tasks.spawn(run(stream, reusable), on_error=fail)
            await t.sleep(0)

    async def resume(collect: Callable[[], Awaitable[Sequence[S]]]) -> None:
        while True:
            batch = await collect()
            # Parked sockets already count against live. Never wait for another
            # admission slot: the pool can be the only source of free slots.
            with lock:
                active.update(batch)
            for stream in batch:
                tasks.spawn(run(stream, True), on_error=fail)
            await t.sleep(0)

    try:
        async with tasks:
            if ready is not None:
                tasks.spawn(resume(ready), on_error=fail)
            for listener in listeners:
                tasks.spawn(accept(listener), on_error=fail)
            await failed.wait()
            with lock:
                cause = error
            assert cause is not None
            raise cause
    finally:
        # Cancelled before its first instruction: the handler never took ownership.
        for stream in active:
            stream.close()
