import asyncio
import contextlib
import contextvars
import os
import socket
import sys
from collections.abc import Iterator, Sequence
from contextvars import ContextVar
from datetime import timedelta
from pathlib import Path
from typing import Awaitable, Literal, Protocol, TypeVar, overload

import rich.console

# todo: seeing some weird behaviour with stderr, the progress bars repeating themselves, etc.
console = rich.console.Console(record=True, file=sys.stdout)

console_lock: contextvars.ContextVar[asyncio.Lock | None] = contextvars.ContextVar(
    "console_lock", default=None
)


def current_cluster() -> str | None:
    """Returns the name of the current cluster (Mila,DRAC), or `None` if not on a cluster (or on an unknown cluster)."""
    if cluster := os.environ.get("CLUV_CLUSTER"):
        # Set by `cluv submit` so that a job knows which `[tool.cluv.clusters.<name>]` section it
        # was submitted with. This is authoritative, because a cluster doesn't always call itself
        # by the name used to reach it: a job submitted to `trillium-gpu` reports
        # `CC_CLUSTER=trillium`, and Slurm's own `ClusterName` there is `grillium`.
        return cluster
    if socket.gethostname().endswith(".server.mila.quebec"):
        return "mila"
    if "CC_CLUSTER" in os.environ:
        return os.environ["CC_CLUSTER"]
    return None


def find_pyproject(start: Path | None = None) -> Path:
    current = (start or Path.cwd()).resolve()
    for folder in (current, *current.parents):
        candidate = folder / "pyproject.toml"
        if candidate.is_file():
            return candidate
    raise RuntimeError(
        f"Could not find pyproject.toml starting from {current}!\n"
        f"Cluv can only be used within a project managed with uv."
    )


def join_names(names: list[str]) -> str:
    """Joins names for a sentence: "a", "a and b", "a, b and c"."""
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


T = TypeVar("T")


@contextlib.contextmanager
def set_context(var: ContextVar[T], value: T):
    """Equivalent of contextlib.ContextVar.set() context manager for Python < 3.14."""
    token = var.set(value)
    try:
        yield
    finally:
        var.reset(token)


def batched(iterable: Sequence[T], n: int) -> Iterator[tuple[T, ...]]:
    """Backport of `itertools.batched` (added in Python 3.12) for our Python 3.11 baseline."""
    if n < 1:
        raise ValueError("n must be at least one")
    for i in range(0, len(iterable), n):
        yield tuple(iterable[i : i + n])


class HasCluster(Protocol):
    @property
    def cluster(self) -> str: ...


JobLike = TypeVar("JobLike", bound=HasCluster)


@overload
async def gather_dict(
    awaitables_dict: dict[str, Awaitable[T]], /, *, return_exceptions: Literal[False] = False
) -> dict[str, T]: ...


@overload
async def gather_dict(
    awaitables_dict: dict[str, Awaitable[T]], /, *, return_exceptions: Literal[True] = True
) -> dict[str, T | BaseException]: ...


@overload
async def gather_dict(
    awaitables_dict: dict[str, Awaitable[T]], /, *, return_exceptions: bool
) -> dict[str, T] | dict[str, T | BaseException]: ...


async def gather_dict(
    awaitables_dict: dict[str, Awaitable[T]], /, *, return_exceptions: bool = False
) -> dict[str, T] | dict[str, T | BaseException]:
    """Simple wrapper around asyncio.gather to accept a dict and return a dict.

    Avoids having to call asyncio.gather and then zip the results.
    Particularly useful with comprehensions.
    """
    keys = list(awaitables_dict.keys())
    awaitables_list = list(awaitables_dict.values())
    results_list = await asyncio.gather(*awaitables_list, return_exceptions=return_exceptions)
    return dict(zip(keys, results_list))


def format_duration(duration: timedelta | None) -> str:
    """Format a duration compactly, with its two largest units.

    >>> format_duration(timedelta(days=2, hours=3, minutes=4))
    '2d03h'
    >>> format_duration(timedelta(hours=4, minutes=28))
    '4h28m'
    >>> format_duration(timedelta(minutes=12, seconds=5))
    '12m05s'
    """
    if duration is None:
        return ""

    d, rem = divmod(int(duration.total_seconds()), 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)

    if d:
        return f"{d}d{h:02d}h"
    elif h:
        return f"{h}h{m:02d}m"
    elif m:
        return f"{m}m{s:02d}s"
    return f"{s}s"
