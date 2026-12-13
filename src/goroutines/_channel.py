from collections.abc import AsyncIterator, Awaitable, Callable, Generator
from typing import Self

from tonio.colored import Event
from tonio.colored.exceptions import WouldBlock
from tonio.colored.sync.channel import channel, unbounded


class ChannelClosed(Exception):
    """The sender closed, and for a receive, the buffer is empty."""


class _Receive[T](Awaitable[T]):
    """One reusable receive endpoint, with no reservation until try_receive."""

    def __init__(
        self,
        receive: Callable[[], Awaitable[T]],
        ready: Callable[[], Event | None],
        take: Callable[[], T],
    ) -> None:
        self._receive = receive
        self._ready = ready
        self._take = take

    def readable(self) -> Event | None:
        return self._ready()

    def try_receive(self) -> T:
        try:
            return self._take()
        except BrokenPipeError as exc:
            raise ChannelClosed from exc

    async def _wait(self) -> T:
        try:
            return await self._receive()
        except BrokenPipeError as exc:
            raise ChannelClosed from exc

    def __await__(self) -> Generator[object, None, T]:
        return self._wait().__await__()


class Chan[T]:
    """A shared TonIO queue. Zero means unbounded, not a rendezvous."""

    def __init__(self, size: int = 0) -> None:
        if size < 0:
            raise ValueError("channel size cannot be negative")
        self._send: Callable[[T], Awaitable[None] | None]
        self._try_send: Callable[[T], None]
        if size:
            sender, receiver = channel(size)
            self._try_send = sender.try_send
        else:
            sender, receiver = unbounded()
            self._try_send = sender.send
        self._send = sender.send
        self._close = sender.close
        self._receive = _Receive[T](
            receiver.receive, receiver.readable, receiver.try_receive
        )

    async def send(self, item: T) -> None:
        try:
            if (pending := self._send(item)) is not None:
                await pending
        except BrokenPipeError as exc:
            raise ChannelClosed from exc

    def try_send(self, item: T) -> bool:
        """Send immediately, or return False if full. A closed channel raises."""
        try:
            self._try_send(item)
        except WouldBlock:
            return False
        except BrokenPipeError as exc:
            raise ChannelClosed from exc
        return True

    def recv(self) -> Awaitable[T]:
        return self._receive

    def close(self) -> None:
        self._close()

    async def __aiter__(self) -> AsyncIterator[T]:
        while True:
            try:
                yield await self._receive
            except ChannelClosed:
                return

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.close()
