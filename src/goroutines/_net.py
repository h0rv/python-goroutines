from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from types import CoroutineType

import tonio.colored as t
from tonio.colored.net.tcp import TcpListener, TcpStream, listen
from tonio.colored.sync import Semaphore

from ._groups import ErrGroup

# A TCP stream owned by one handler. The server closes it when the handler returns.
type Connection = TcpStream


type Handler = Callable[[Connection], Awaitable[None]]


async def _accept(
    listener: TcpListener,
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
        self, stream: TcpStream, slots: Semaphore, group: ErrGroup, failed: t.Event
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


async def serve(host: str, port: int, handler: Handler, *, limit: int = 256) -> None:
    """Run a bounded TCP server until cancelled or a handler fails.

    Each connection gets its own task. At most limit handlers run at once and
    each listener can hold one more accepted connection. On exit, cancel and
    join handlers before releasing the listeners.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    slots = Semaphore(limit)
    failed = t.Event()
    with ExitStack() as stack:
        listeners = await listen(port, host=host)
        for listener in listeners:
            stack.callback(listener.close)
        async with ErrGroup() as group:
            for listener in listeners:
                group.go(_accept(listener, handler, slots, group, failed))
            # The group accepts new handlers only while this block is running.
            await failed.wait()
