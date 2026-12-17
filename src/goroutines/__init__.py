"""Go-style concurrency on TonIO for free-threaded CPython."""

import tonio.colored as _tonio

from ._channel import Chan, ChannelClosed
from ._groups import ErrGroup, WaitGroup
from ._http import serve_http
from ._net import Connection, serve
from ._pool import for_each
from ._runtime import Handle, block_on, go, offload, run
from ._select import select

# Fixed batches use TonIO's native join, not a cancellable scope.
batch = _tonio.spawn.without_results
spawn = go
detach = go.detach

__all__ = [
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
    "serve_http",
    "spawn",
]
