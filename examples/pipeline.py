"""Measure signal energy in a stream of unsigned 8 bit audio samples."""

import argparse
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter, process_time

from tonio.colored import fs

import goroutines as go

CHUNK = 512 * 1024


def energy(samples: bytes) -> int:
    """Pure Python CPU work. Silence is encoded as 128."""
    return sum((sample - 128) ** 2 for sample in samples)


async def pipeline(path: Path, workers: int) -> int:
    chunks = go.Chan[bytes](workers)
    results = go.Chan[int](workers)

    async def produce() -> None:
        async with chunks, await fs.open(path, "rb") as stream:
            while data := await stream.read(CHUNK):
                await chunks.send(data)

    async def worker() -> None:
        async for chunk in chunks:
            await results.send(await go.spawn(energy, chunk))

    async def process() -> None:
        # Only the owner closes results, after the last sender has left.
        async with results, go.ErrGroup() as pool:
            for _ in range(workers):
                pool.go(worker)

    total = 0

    async def consume() -> None:
        nonlocal total
        async for value in results:
            total += value

    async with go.ErrGroup() as stages:
        stages.go(produce)
        stages.go(process)
        stages.go(consume)
    return total


async def measure(path: Path, workers: int, rounds: int) -> None:
    for _ in range(rounds):
        start, cpu = perf_counter(), process_time()
        total = await pipeline(path, workers)
        elapsed = perf_counter() - start
        cores = (process_time() - cpu) / elapsed
        print(f"{workers=}, {total=}, {elapsed:.3f}s, {cores:.2f} CPU cores on average")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--workers", type=int, default=min(4, os.process_cpu_count() or 1)
    )
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    if args.workers < 1 or args.rounds < 1:
        parser.error("workers and rounds must be positive")
    with TemporaryDirectory() as directory:
        path = Path(directory) / "audio.raw"
        path.write_bytes(bytes(range(256)) * 65536)  # 16 MiB outside the timed region
        # Keep a blocking thread available for TonIO file I/O.
        go.run(
            lambda: measure(path, args.workers, args.rounds),
            threads=2,
            blocking_threads=args.workers + 1,
        )
