"""Go-style concurrency on TonIO for free-threaded CPython."""

import tonio.colored as _tonio

from ._runtime import Handle, block_on, go, offload, run
lazy from ._batcher import Batcher, BatchFull
lazy from ._channel import Chan, ChannelClosed
lazy from ._groups import ErrGroup, WaitGroup
lazy from ._net import Connection, serve
lazy from ._pool import for_each
lazy from ._select import select

# Fixed batches use TonIO's native join, not a cancellable scope.
batch = _tonio.spawn.without_results
spawn = go
detach = go.detach

__all__ = [
    "BatchFull",
    "Batcher",
    "Chan",
    "ChannelClosed",
    "Connection",
    "ErrGroup",
    "Handle",
    "WaitGroup",
    "batch",
    "block_on",
    "detach",
    "for_each",
    "go",
    "offload",
    "run",
    "select",
    "serve",
    "spawn",
]
