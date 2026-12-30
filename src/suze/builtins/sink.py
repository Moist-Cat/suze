"""Sink adapters for the `pipe` stage.

`pipe` is the *exit* of the pipeline — the only place data leaves the
framework. Keeping `load` as the only entry and `pipe` as the only exit
means intermediate stages are guaranteed pure in-memory transforms.

Implement `Sink` (duck-typed: `async def write(data)`)
and drop it into `parameters.sink` of the pipe stage.
"""

import asyncio
import inspect
import csv
import json
from pathlib import Path
from typing import Any, Callable, Protocol, runtime_checkable, Sequence
from hashlib import md5
from functools import partial

try:
    import aiofiles
except ImportError:
    pass

from suze.meta.deps import requires

from suze.builtins.storage import LocalStorage, Storage
from suze.builtins.formats import Format, JSON, TEXT
from suze.builtins.file_io import FileSink


class Sink:
    async def write(self, data: Any) -> Any: ...

    def __str__(self):
        return self.__class__.__name__


class NullSink(Sink):
    """Discard. Default when no sink is configured."""

    async def write(self, data):
        return data


class MemorySink(Sink):
    """Collect writes in memory. Useful for tests."""

    def __init__(self):
        self.records: list = []
        self.writes = 0

    async def write(self, data):
        self.records.append(data)
        self.writes += 1
        return data


class MultiSink(Sink):
    """Fan out one write to several sinks in parallel."""

    def __init__(self, *sinks: Sink):
        self.sinks = sinks

    async def write(self, data):
        await asyncio.gather(*(s.write(data) for s in self.sinks))
        return data


local_storage = LocalStorage()

JSONSink = partial(FileSink, storage=local_storage, format=JSON, layout="dir")
TEXTSink = partial(FileSink, storage=local_storage, format=TEXT, layout="dir")


async def pipe_sink(
    data,
    dependencies=None,
    sink=None,
):
    """Exit stage. Returns `data` unchanged (for chaining).

    - `sink` is a duck-typed object with `.write(data)` (warehouse Sink, etc.)
      — delegated to unchanged.
    - `sink is None -> pass-through.
    """
    if sink is None:
        return data

    if hasattr(sink, "write"):
        return await sink.write(data)
    elif callable(sink):
        result = sink(data)
        return await result if inspect.isawaitable(result) else result
    raise TypeError(f"Unsupported sink: {type(sink).__name__}")
