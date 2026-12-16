from collections.abc import Awaitable, Callable
from contextlib import ExitStack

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
            group.go(_handle(stream, handler, slots, failed))
    finally:
        failed.set()


async def _handle(
    stream: TcpStream, handler: Handler, slots: Semaphore, failed: t.Event
) -> None:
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
