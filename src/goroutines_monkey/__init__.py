"""Opt in to running selected Starlette and FastAPI sync calls on TonIO."""

from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from importlib import import_module
from importlib.metadata import version
from importlib.util import find_spec
from threading import Lock
from types import ModuleType

__all__ = ["patched"]

_active = Lock()


def _require(name: str, expected: str) -> None:
    actual = version(name)
    if actual != expected:
        raise RuntimeError(
            f"goroutines_monkey requires {name}=={expected}, got {actual}"
        )


def _targets() -> list[ModuleType]:
    _require("starlette", "1.10.0")
    names = ["starlette.routing", "starlette.background"]
    if find_spec("fastapi") is not None:
        _require("fastapi", "0.168.0")
        names.extend(("fastapi.routing", "fastapi.dependencies.utils"))
    return [import_module(name) for name in names]


@contextmanager
def patched() -> Generator[None]:
    """Use a single blocking-pool submission for both goroutines and raw TonIO.

    Enter before constructing the app and exit after runtime shutdown. Routes
    can retain the selected callback, so do not reuse the app outside this scope.
    This does not provide AnyIO support or handle dependencies that yield.
    """
    from tonio.colored import spawn_blocking

    with ExitStack() as stack:
        if not _active.acquire(blocking=False):
            raise RuntimeError("goroutines_monkey is already active")
        stack.callback(_active.release)
        for module in _targets():
            namespace = vars(module)
            original = namespace["run_in_threadpool"]
            stack.callback(namespace.__setitem__, "run_in_threadpool", original)
            namespace["run_in_threadpool"] = spawn_blocking
        yield
