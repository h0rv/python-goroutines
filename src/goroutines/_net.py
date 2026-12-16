from collections.abc import Awaitable, Callable
from contextlib import ExitStack

from tonio.colored.net.owned import OwnedListener, OwnedStream, open_owned_listeners
from tonio.colored.sync import Semaphore

from ._groups import ErrGroup

# A TCP stream owned by one handler. The server closes it when the handler returns.
type Connection = OwnedStream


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
            await handler(stream)
    except ConnectionError:
        # A disconnected client should not bring down other clients. Any other
        # connection error belongs to the handler and stops the server.
        if not stream.disconnected:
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
