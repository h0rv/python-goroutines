from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from threading import Lock

import tonio.colored as t
from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners

from ._reader import Reader


class _Disconnected(ConnectionError):
    pass


class _IncompleteRead(EOFError):
    pass


class Connection:
    """A TCP stream owned by one handler. The server closes it on return."""

    __slots__ = ("_reader", "_stream")

    def __init__(
        self, stream: OwnedStream, *, read_yield_every: int | None = None
    ) -> None:
        if read_yield_every is not None and read_yield_every < 1:
            raise ValueError("read_yield_every must be positive")
        self._stream = stream
        self._reader = Reader(stream, yield_every=read_yield_every)

    async def recv(self, size: int = 65536) -> bytes:
        """Read up to size bytes. Empty bytes mean the peer finished sending."""
        try:
            return await self._reader.recv(size)
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def read_until(self, separator: bytes, *, limit: int) -> bytes:
        """Consume a separator and return at most limit bytes preceding it.

        Raise EOFError for incomplete input and ValueError for oversized input.
        """
        try:
            return await self._reader.read_until(separator, limit=limit)
        except EOFError as exc:
            raise _IncompleteRead from exc
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def read_exactly(self, size: int) -> bytes:
        """Return size bytes or raise EOFError if the peer closes too early."""
        try:
            return await self._reader.read_exactly(size)
        except EOFError as exc:
            raise _IncompleteRead from exc
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        """Send every part in order. One handler must own writes to the stream."""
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
) -> None:
    """Start one task per admitted connection. Cancel and join all on exit.

    The limit is shared by all listeners. Each may hold one additional socket
    while full. Yield after each burst of yield_every admissions for fairness.
    Optionally yield between groups of read_yield_every reads per connection.
    """
    if limit < 1 or backlog < 1 or yield_every < 1:
        raise ValueError("limit, backlog and yield_every must be positive")
    if read_yield_every is not None and read_yield_every < 1:
        raise ValueError("read_yield_every must be positive")
    lock = Lock()
    active: set[OwnedStream] = set()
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

    async def run(stream: OwnedStream) -> None:
        nonlocal full
        try:
            with stream:
                await handler(Connection(stream, read_yield_every=read_yield_every))
        except _Disconnected, _IncompleteRead:
            pass
        finally:
            with lock:
                active.remove(stream)
                if full is not None:
                    full.set()
                    full = None

    async def accept(listener: OwnedListener) -> None:
        nonlocal full
        while True:
            for _ in range(yield_every):
                stream = await listener.accept(nodelay=nodelay)
                try:
                    while True:
                        with lock:
                            if error is not None:
                                stream.close()
                                return
                            if len(active) < limit:
                                active.add(stream)
                                break
                            if full is None:
                                full = t.Event()
                            ready = full
                        await ready.wait()
                except BaseException:
                    stream.close()
                    raise
                tasks.spawn(run(stream), on_error=fail)
            await t.sleep(0)

    with ExitStack() as stack:
        listeners = await open_owned_listeners(port, host=host, backlog=backlog)
        for listener in listeners:
            stack.callback(listener.close)
        try:
            async with tasks:
                for listener in listeners:
                    tasks.spawn(accept(listener), on_error=fail)
                await failed.wait()
                with lock:
                    cause = error
                assert cause is not None
                raise cause
        finally:
            # A cancelled task may never enter run(). Its stream is still ours.
            for stream in active:
                stream.close()
