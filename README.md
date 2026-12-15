# Goroutines for Python

[Getting started](https://horv.co/python-goroutines/) · [Benchmarks](https://horv.co/python-goroutines/benchmarks.html) · [API](#api)

**This experimental branch requires free-threaded CPython 3.15 or newer with the GIL disabled.** It uses explicit lazy imports for optional features. The [0.2.0rc2 release](https://github.com/h0rv/python-goroutines/releases/tag/v0.2.0rc2) also supports 3.14t.

In asyncio, one blocking call on the event loop thread can delay every request on that loop. `goroutines` keeps application code off the main I/O thread. [TonIO](https://github.com/gi0baro/tonio) checks for ready sockets and timers on the main thread. Separate worker threads run your async functions, including `main()`. With the GIL disabled, those workers can run Python code in parallel on different CPU cores.

`goroutines` is an experimental, typed library. Pass a synchronous function to `go.spawn` and a thread in the blocking pool runs it. Awaiting the result leaves the async worker free to handle other jobs.

```python
import goroutines as go


async def main() -> None:
    job = go.spawn(sum, range(1_000))
    print(await job)


go.run(main)
```

## Install

With uv, Rust and Cargo installed, run this in a project that uses free-threaded Python:

```sh
uv add git+https://github.com/h0rv/python-goroutines.git
```

Check that this prints `False`:

```sh
uv run python -c "import sys; print(sys._is_gil_enabled())"
```

The only runtime dependency is a [pinned TonIO fork](https://github.com/h0rv/tonio/tree/82574fc4180d9234ffb8a9c453b60418c14dd6f4) for optional Linux TCP batches, owned sockets, channel selection, joined cancellation and worker detection. Both the fork and upstream report version 0.10.7.

To run the [audio pipeline](examples/pipeline.py) from a checkout, use `uv sync --locked` and `uv run examples/pipeline.py`. Run the tests with `uv run pytest -q`.

## Keep blocking calls off async workers

A blocking call inside `async def` stops that worker. The main thread can still notice incoming requests, but if all async workers block, none can respond.

For example, `path.read_bytes()` waits for the file on the calling thread. Pass the method itself to `go.spawn` so the blocking pool does the read:

```python
from pathlib import Path

import goroutines as go


async def read_file(path: Path) -> bytes:
    return await go.spawn(path.read_bytes)
```

We sent [four slow requests and one fast request](https://horv.co/python-goroutines/benchmarks.html#blocking) to a server with four async workers. We timed only the fast request. It took 52.43 ms at the median when the slow calls occupied all four workers. When we moved those calls to the blocking pool, it took 0.24 ms. The slow calls still took 50 ms each.

## Collect requests into batches (experimental)

Use `go.Batcher` when independent callers can share one operation. For example, `lookup_many` can send one database query and return one result for each input, in order.

```python
async with go.Batcher(lookup_many, size=32, delay=0.005, capacity=256) as lookups:
    jobs = [go.spawn(lookups.submit(key)) for key in keys]
    results = [await job for job in jobs]
```

A single collector runs the synchronous callback on the blocking pool when a batch fills or the oldest request reaches its delay in seconds. An earlier batch can delay the next one. `inline=True` runs the callback on the collector's async worker instead. A slow inline callback blocks that worker. For resources tied to a particular thread, use inline mode only with one async worker and create the resource on that worker.

`submit` raises `go.BatchFull` when queued and running items reach capacity. A callback exception or a wrong result count fails the whole batch. Cancelling a caller stops its wait, not the admitted operation. Normal exit drains work. Exceptional exit fails outstanding callers and waits for any running callback to return. A failed wait does not mean a write was rolled back.

## Serve TCP connections (experimental)

This example echoes bytes from up to 64 clients at once. The server closes each connection when its handler returns. You do not need to track sockets or start a task for each connection yourself.

```python
import goroutines as go


async def echo(conn: go.Connection) -> None:
    while data := await conn.recv(8192):
        await conn.send_all(data)


async def main() -> None:
    await go.serve("127.0.0.1", 8000, echo, limit=64)


go.run(main)
```

Use `await conn.send_all(header, body)` to send several byte strings in order without joining them first. On Unix the server can pass multiple parts to the kernel in one call. This does not guarantee a single packet or an atomic write.

For a protocol with a decimal length followed by a colon and a payload, you can read a complete message without handling partial packets yourself:

```python
async def echo_message(conn: go.Connection) -> None:
    try:
        length = await conn.read_until(b":", limit=5)
    except ValueError:
        return
    if not length.isdigit() or (size := int(length)) > 65536:
        return
    payload = await conn.read_exactly(size)
    await conn.send_all(length, b":", payload)
```

`read_until` consumes the separator and returns the bytes before it. The limit excludes the separator. Handle `ValueError` inside the handler for invalid client input. Both methods raise `EOFError` on incomplete input. Buffered bytes remain available to `recv` or another read after cancellation, a limit error or EOF. Only one read can be in progress. An uncaught incomplete read from the connection ends just that handler.

Set `read_yield_every=16` on `serve` to give other tasks a turn before every new group of 16 reads per connection, including buffered reads. Empty `read_exactly(0)` calls do not count. This setting is off by default. It cannot interrupt CPU work between reads.

TCP carries a stream of bytes. One read might return part of a message or several messages. Empty bytes mean the peer finished sending. Use the connection only inside its handler.

`limit` caps active handlers across all listeners. It does not reserve tasks or threads. The server starts a task when a connection arrives. Idle clients still occupy slots. At the limit, each listener can hold one more connection. Other clients wait in the operating system's backlog. Cancel `serve` to cancel and join its handlers. A client disconnect during a read or write ends that handler. Other unhandled errors stop the server, so catch recoverable application errors inside your handler.

For tuning, `backlog=4096` requests a kernel queue size per listener. The OS can cap it. `yield_every=64` lets other tasks run after a burst of admissions. `nodelay=True` disables Nagle's algorithm on accepted connections. Set it to `False` to let TCP combine small writes.

TonIO tries each socket operation first and registers the socket for notifications only when it would block. It handles partial writes and closes the registration before releasing the socket. `serve` starts the first handler immediately, including for protocols that send a greeting first. The default transport uses Python sockets. On Linux, `transport="native"` selects TonIO's owned TCP streams. Neither transport requires io_uring.

### Optional idle connections on Linux

When each message can be handled independently, `idle_limit` lets the server keep a socket without a waiting handler. This selects the native Linux transport. Parked sockets still count toward `limit`. The server reserves an idle slot at admission only if the number of live connections including the new one is at most `idle_limit`. This leaves room for short connections.

```python
async def lines(conn: go.Connection) -> None:
    while True:
        try:
            message = await conn.read_until(b"\n", limit=4096)
        except ValueError:
            return
        await conn.send_all(message, b"\n")
        if not conn.reusable or conn.park():
            return


async def main() -> None:
    await go.serve("127.0.0.1", 8000, lines, limit=1024, idle_limit=900)
```

A successful `park()` requests ownership transfer on normal handler return. Return immediately and do not use that connection again. If input is already buffered, `park()` returns `False` so the current handler can consume it. When the socket becomes readable, including at EOF, a fresh handler receives a new connection object. Read before parking again. Do not park if the next message needs local state from the previous handler.

## One producer, one consumer

<table><tr><th>Go</th><th>Python</th></tr><tr><td valign="top">

```go
package main

import "fmt"

func main() {
    ch := make(chan int, 2)
    go func() {
        defer close(ch)
        for i := range 5 {
            ch <- i * i
        }
    }()
    for n := range ch {
        fmt.Println(n)
    }
}
```

</td><td valign="top">

```python
import goroutines as go


async def main() -> None:
    ch = go.Chan[int](2)

    async def produce() -> None:
        async with ch:
            for i in range(5):
                await ch.send(i * i)

    producer = go.spawn(produce)
    async for n in ch:
        print(n)
    await producer


go.run(main)
```

</td></tr></table>

## API

| Call | Behavior |
| --- | --- |
| `go.run(main, threads=None, blocking_threads=None, context=False)` | Call once per process on the main thread with an async function. By default use up to four coroutine workers and one blocking thread per available CPU. Pass `context=True` to isolate request data stored in `ContextVar` and copy it into child jobs. |
| `@go.offload` | Turn a synchronous function into an async callback. Each call runs on the blocking pool when awaited. The callback keeps its original parameters for frameworks that inspect them. |
| `job = go.spawn(fn, *args, **kwargs)` | Start an async function or coroutine immediately. Send a plain function to the blocking pool. Await the handle once to get the result or raise the error. `go.detach(...)` skips the join. |
| `go.Chan[T](size=0)` | Positive sizes limit queued items. Zero means **unbounded**, unlike Go. Use `await ch.send(x)`, `await ch.recv()` and `ch.close()`. Closing lets readers drain the buffer. `async for` ends cleanly. Direct reads after draining and sends after close raise `go.ChannelClosed`. |
| `ch.try_send(item)` | Send without waiting. Return `True` if accepted or `False` if the buffer is full. A closed channel raises `go.ChannelClosed`. |
| `await go.for_each(items, fn, limit=8)` | Read an iterable or async iterable. Run up to eight calls at a time and buffer up to eight more items. Discard results and stop on the first error. |
| `await go.batch(*jobs)` | Start a fixed batch of awaitables using TonIO's `spawn.without_results`. Wait for all and group ordinary failures. Discard return values. Cancelling the wait does not cancel the children. |
| `async with go.ErrGroup() as group` | Use `group.go(fn, *args)` inside the block. A failed child cancels siblings at suspension points. The first error propagates on exit. |
| `async with go.WaitGroup() as group` | Same launch syntax. Wait for every child and report failures as a group. |
| `index, value = await go.select(a.recv(), b.recv(), timeout=0.5)` | Race direct receives, coroutines or handles. Cancel unfinished losers. Raise `TimeoutError` if the deadline expires. Pass receives directly so a losing receive cannot consume a message. |
| `go.block_on(coro)` | Only for an external Python thread during `go.run`. Calling it from a worker or coroutine raises `RuntimeError`. |

Use `import goroutines as go` for the full API. If you only need the launcher, `from goroutines import go` gives you `go(fn, ...)` and `go.detach(...)`.

## HTTP callbacks

For an ASGI app running on TonIO, use `async def` for routes that await goroutines. If a route needs a synchronous function, decorate the function with `@go.offload` before registering it with Starlette or FastAPI. The same approach works for simple synchronous FastAPI dependencies. Use `go.run(main, context=True)` and a separate task for each request if you store request data in context variables.

For existing sync handlers, the optional `goroutines_monkey` module redirects calls from Starlette 1.10.0 and FastAPI 0.168.0 to the blocking pool. Importing the library never activates it. Prefer `@go.offload` when you control the code.

```python
from goroutines_monkey import patched

with patched():
    go.run(main, context=True)
```

The patch affects the whole process. Construct the app inside `main`, stop serving before leaving the block and do not reuse the app afterward. For raw TonIO use the same `patched()` block and `tonio.colored.run(main(), context=True)`. To run [examples/asgi](examples/asgi) from a checkout, let uv install the optional packages for that command. Replace `goroutines` with `tonio` to try the same example on raw TonIO.

```sh
uv run --with fastapi==0.168.0 --with starlette==1.10.0 python examples/asgi goroutines
```

This is not a replacement for an ASGI server. An ordinary Uvicorn worker runs asyncio, not TonIO. Middleware, streaming and dependencies that call AnyIO may still need another runtime.

## Limits

TonIO can move ready jobs between workers but cannot interrupt a running coroutine. A timeout cannot undo a send or stop an arbitrary system call. Detached jobs may not finish before shutdown. Never hold `threading.Lock` across `await`. There is no asyncio or AnyIO compatibility layer.

Use `go.for_each` for large streams so you don't start a job for every item at once. The caller owns the input stream and must close it if iteration stops early.

A direct nested `go.select` owns its cases even if it loses before starting. An arbitrary coroutine that wraps a selection must manage its own resources. Create its child jobs inside the coroutine so cancellation before its first instruction does not leave them running.

[Giovanni Barillari's talk about TonIO](https://www.youtube.com/watch?v=3GwyadhJZBQ) inspired this project.
