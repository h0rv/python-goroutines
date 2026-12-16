from collections.abc import Awaitable, Callable
from contextlib import ExitStack

from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners
from tonio.colored.sync import Semaphore

from ._groups import ErrGroup


class _Disconnected(ConnectionError):
    pass


class Connection:
    """A TCP stream owned by one handler. The server closes it on return."""

    __slots__ = ("_stream",)

    def __init__(self, stream: OwnedStream) -> None:
        self._stream = stream

    async def recv(self, size: int = 65536) -> bytes:
        """Read up to size bytes. Empty bytes mean the peer finished sending."""
        try:
            return await self._stream.recv(size)
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        """Send every part in order. One handler must own writes to the stream."""
        try:
            await self._stream.send_all(data, *parts)
        except ConnectionError as exc:
            raise _Disconnected from exc


type Handler = Callable[[Connection], Awaitable[None]]


async def _accept(
    listener: OwnedListener, handler: Handler, slots: Semaphore, group: ErrGroup
) -> None:
    while True:
        # Hold a slot before accepting, so a full server leaves clients in the backlog.
        await slots.__aenter__()
        try:
            stream = await listener.accept()
        except BaseException:
            slots.release()
            raise
        group.go(_handle(stream, handler, slots))


async def _handle(stream: OwnedStream, handler: Handler, slots: Semaphore) -> None:
    try:
        with stream:
            await handler(Connection(stream))
    except _Disconnected:
        # A disconnected client should not bring down other clients.
        pass
    finally:
        slots.release()


async def serve(host: str, port: int, handler: Handler, *, limit: int = 256) -> None:
    """Run a bounded TCP server until cancelled or a handler fails.

    Each connection gets its own task. At most limit handlers run at once and
    each listener can hold one more accepted connection. On exit, cancel and
    join handlers before releasing the listeners.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    slots = Semaphore(limit)
    with ExitStack() as stack:
        listeners = await open_owned_listeners(port, host=host)
        for listener in listeners:
            stack.callback(listener.close)
        async with ErrGroup() as group:
            first, *others = listeners
            for listener in others:
                group.go(_accept(listener, handler, slots, group))
            # The group accepts new handlers only while this block is running.
            await _accept(first, handler, slots, group)
