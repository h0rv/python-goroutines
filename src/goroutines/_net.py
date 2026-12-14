import sys
from collections.abc import Awaitable, Callable
from contextlib import ExitStack

from tonio.colored.net import SocketListener, SocketStream, open_tcp_listeners

from ._channel import Chan
from ._groups import ErrGroup


class _Disconnected(ConnectionError):
    pass


class Connection:
    """A TCP stream owned by one handler. The server closes it on return."""

    __slots__ = ("_stream",)

    def __init__(self, stream: SocketStream) -> None:
        self._stream = stream

    async def recv(self, size: int = 65536) -> bytes:
        """Read up to size bytes. Empty bytes mean the peer finished sending."""
        if size <= 0:
            raise ValueError("size must be positive")
        try:
            return await self._stream.receive_some(size)
        except ConnectionError as exc:
            raise _Disconnected from exc

    async def send_all(self, data: bytes, *parts: bytes) -> None:
        """Send every part in order. One handler must own writes to the stream."""
        try:
            if not parts:
                await self._stream.send_all(data)
                return
            buffers = (data, *parts)
            if sys.platform == "win32":
                for part in buffers:
                    await self._stream.send_all(part)
                return
            # POSIX permits as few as 16 vectors. Never concatenate payloads.
            for start in range(0, len(buffers), 16):
                batch = buffers[start : start + 16]
                if not any(batch):
                    continue
                sent = await self._stream.socket.sendmsg(batch)
                if not sent:
                    raise BrokenPipeError("sendmsg made no progress")
                # A partial write can end inside any part. Let TonIO handle
                # backpressure on the remainder without resending the prefix.
                for part in batch:
                    if sent >= len(part):
                        sent -= len(part)
                    else:
                        await self._stream.send_all(memoryview(part)[sent:])
                        sent = 0
        except ConnectionError as exc:
            raise _Disconnected from exc


type Handler = Callable[[Connection], Awaitable[None]]


async def _accept(listener: SocketListener, incoming: Chan[SocketStream]) -> None:
    while True:
        stream = await listener.accept()
        try:
            await incoming.send(stream)
        except BaseException:
            stream.close()
            raise


async def _consume(incoming: Chan[SocketStream], handler: Handler) -> None:
    async for stream in incoming:
        with stream:
            try:
                # Each handler gets its own task, including its own context when
                # run(context=True). The consumer owns even an unstarted handler.
                async with ErrGroup() as task:
                    task.go(handler(Connection(stream)))
            except _Disconnected:
                # A disconnected client should not bring down other clients.
                continue


async def serve(host: str, port: int, handler: Handler, *, limit: int = 256) -> None:
    """Run a bounded TCP server until cancelled or a handler fails.

    At most limit handlers run at once. One connection can wait in the queue
    and each listener can hold one more while waiting to enqueue it. On exit,
    cancel and join handlers before releasing listeners and queued connections.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    incoming = Chan[SocketStream](1)
    with ExitStack() as stack:
        listeners = await open_tcp_listeners(port, host=host)
        for listener in listeners:
            stack.callback(listener.close)
        try:
            async with ErrGroup() as group:
                for listener in listeners:
                    group.go(_accept(listener, incoming))
                for _ in range(limit):
                    group.go(_consume(incoming, handler))
        finally:
            incoming.close()
            async for stream in incoming:
                stream.close()
