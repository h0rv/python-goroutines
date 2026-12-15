from threading import Lock
from types import TracebackType
from typing import Protocol

import tonio.colored as t

_CHUNK = 65536


class Stream(Protocol):
    async def recv(self, size: int) -> bytes: ...
    async def send_all(self, data: bytes, *parts: bytes) -> None: ...
    def close(self) -> None: ...


# A stripe guards only the busy flag, never the read or an await.
_LOCKS = tuple(Lock() for _ in range(256))


class _ReadTurn:
    """Reserve the whole operation, not just each individual stream.recv."""

    __slots__ = ("_busy", "_calls", "_every", "_lock")

    def __init__(self, every: int | None) -> None:
        self._lock = _LOCKS[(id(self) >> 5) & 255]
        self._busy = False
        self._every = every
        self._calls = 0

    def __enter__(self) -> bool:
        with self._lock:
            if self._busy:
                raise RuntimeError("another read is in progress")
            self._busy = True
        if self._every is None:
            return False
        if self._calls == self._every:
            self._calls = 1
            return True
        self._calls += 1
        return False

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        with self._lock:
            self._busy = False


def _fallbacks(separator: bytes) -> list[int]:
    """Length of the longest proper prefix ending at each separator byte."""
    table = [0] * len(separator)
    matched = 0
    for i in range(1, len(separator)):
        while matched and separator[matched] != separator[i]:
            matched = table[matched - 1]
        if separator[matched] == separator[i]:
            matched += 1
        table[i] = matched
    return table


class Reader(_ReadTurn):
    """One read direction. Only successful reads consume buffered bytes."""

    __slots__ = ("_buffer", "_stream")

    def __init__(self, stream: Stream, yield_every: int | None = None) -> None:
        super().__init__(yield_every)
        self._stream = stream
        self._buffer: bytearray | None = None

    def has_buffered_input(self) -> bool:
        with self._lock:
            if self._busy:
                raise RuntimeError("cannot reuse a connection during a read")
            return bool(self._buffer)

    async def recv(self, size: int) -> bytes:
        """Return up to size bytes, or empty bytes at EOF."""
        if size <= 0:
            raise ValueError("size must be positive")
        with self as should_yield:
            if should_yield:
                await t.sleep(0)
            if not self._buffer:
                return await self._stream.recv(size)
            return self._take(min(size, len(self._buffer)))

    async def read_exactly(self, size: int) -> bytes:
        """Return size bytes or raise EOFError without discarding a partial read."""
        if size < 0:
            raise ValueError("size must be nonnegative")
        if not size:
            return b""
        with self as should_yield:
            if should_yield:
                await t.sleep(0)
            if self._buffer is None:
                self._buffer = bytearray()
            while len(self._buffer) < size:
                await self._fill(size - len(self._buffer))
            return self._take(size)

    async def read_until(self, separator: bytes, *, limit: int) -> bytes:
        """Consume the first separator and return at most limit bytes before it."""
        if not separator:
            raise ValueError("separator must not be empty")
        if limit < 0:
            raise ValueError("limit must be nonnegative")
        with self as should_yield:
            if should_yield:
                await t.sleep(0)
            end = limit + len(separator)
            if not self._buffer:
                chunk = await self._stream.recv(min(end, _CHUNK))
                if not chunk:
                    raise EOFError("unexpected end of stream")
                pos = chunk.find(separator)
                if pos >= 0:
                    tail = pos + len(separator)
                    if tail < len(chunk):
                        self._buffer = bytearray(chunk[tail:])
                    return chunk[:pos]
                self._buffer = bytearray(chunk)
            else:
                pos = self._buffer.find(separator, 0, end)
                if pos >= 0:
                    return self._take(pos, len(separator))
            buf = self._buffer
            if len(buf) >= end:
                raise ValueError("read limit exceeded")

            # Only a trailing partial match can extend into the next chunk.
            # Carry its length forward, even for overlapping, fragmented patterns.
            pos = max(0, len(buf) - len(separator) + 1)
            matched = 0
            table = _fallbacks(separator)
            while True:
                while pos < len(buf):
                    if not matched:
                        pos = buf.find(separator[0], pos)
                        if pos < 0:
                            pos = len(buf)
                            break
                    while matched and separator[matched] != buf[pos]:
                        matched = table[matched - 1]
                    if separator[matched] == buf[pos]:
                        matched += 1
                    pos += 1
                    if matched == len(separator):
                        return self._take(pos - matched, matched)
                if pos - matched > limit:
                    raise ValueError("read limit exceeded")
                await self._fill(end - pos)

    async def _fill(self, size: int) -> None:
        assert self._buffer is not None
        chunk = await self._stream.recv(min(size, _CHUNK))
        if not chunk:
            raise EOFError("unexpected end of stream")
        self._buffer.extend(chunk)

    def _take(self, size: int, skip: int = 0) -> bytes:
        assert self._buffer is not None
        with memoryview(self._buffer) as view:
            result = bytes(view[:size])
        del self._buffer[: size + skip]
        return result
