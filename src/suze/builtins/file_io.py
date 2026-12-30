"""File-level orchestration. Owns paths, layout, naming, concurrency, verify.
Knows nothing about record semantics; delegates to a Format."""

from __future__ import annotations
import asyncio
import math
from hashlib import md5
from pathlib import Path

from suze.builtins.formats import Format
from suze.builtins.storage import Storage


def _equal(a, b) -> bool:
    """NaN-aware, dict-order-insensitive equality for verify."""
    if type(a) is not type(b):
        return False
    if isinstance(a, float) and isinstance(b, float):
        return (math.isnan(a) and math.isnan(b)) or a == b
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(_equal(x, y) for x, y in zip(a, b))
    return a == b


class FileLoader:
    def __init__(
        self,
        storage: Storage,
        path: str | Path,
        *,
        format: Format | None = None,
        glob: str | None = None,
        max_concurrency: int = 50,
    ):
        self.storage = storage
        self.path = str(path)
        self.format = format
        self.glob = glob
        self.max_concurrency = max_concurrency

    async def load(self):
        if self.glob is not None:
            return await self._load_dir()
        return await self._load_file()

    async def _load_file(self):
        raw = await self.storage.read_bytes(self.path)
        return raw if self.format is None else self.format.decode_many(raw)

    async def _load_dir(self):
        paths = await self.storage.list_paths(self.path, self.glob)
        sem = asyncio.Semaphore(self.max_concurrency)

        async def read(p):
            async with sem:
                return await self.storage.read_bytes(p)

        raws = await asyncio.gather(*(read(p) for p in paths))
        if self.format is None:
            return list(raws)
        records: list = []
        for raw in raws:
            records.extend(self.format.decode_many(raw))
        return records

    def __str__(self):
        return self.__class__.__name__


class FileSink:
    def __init__(
        self,
        storage: Storage,
        path: str | Path,
        *,
        format: Format | None = None,
        layout: str = "file",
        name_field: str | None = None,
        verify: bool = False,
    ):
        if layout not in ("file", "dir"):
            raise ValueError(f"Unknown layout: {layout!r}")
        self.storage = storage
        self.path = Path(path)
        self.format = format
        self.layout = layout
        self.name_field = name_field
        self.verify = verify

    async def write(self, data):
        if self.layout == "file":
            await self._write_file(data)
        else:
            await self._write_dir(data)
        return data

    async def _write_file(self, data):
        if self.format is None:
            if not isinstance(data, bytes):
                raise TypeError(f"raw sink requires bytes, got {type(data).__name__}")
            raw = data
        else:
            records = data if isinstance(data, list) else [data]
            raw = self.format.encode_many(records)
            if self.verify and self.format.lossless:
                decoded = self.format.decode_many(raw)
                if not _equal(records, decoded):
                    raise ValueError(
                        f"{self.format.name}: roundtrip verification failed"
                    )
        await self.storage.write_bytes(self.path, raw)

    async def _write_dir(self, data):
        records = data if isinstance(data, list) else [data]
        for r in records:
            if self.format is None:
                if not isinstance(r, bytes):
                    raise TypeError(
                        f"raw dir sink requires bytes, got {type(r).__name__}"
                    )
                raw, suffix = r, ""
            else:
                raw = self.format.encode_one(r)
                if self.verify and self.format.lossless:
                    if not _equal([r], self.format.decode_many(raw)):
                        raise ValueError(
                            f"{self.format.name}: roundtrip verification failed"
                        )
                suffix = f".{self.format.extension}" if self.format.extension else ""

            if self.name_field is not None:
                if not isinstance(r, dict) or self.name_field not in r:
                    raise ValueError(f"record missing naming field {self.name_field!r}")
                name = str(r[self.name_field])
            else:
                name = md5(raw).hexdigest()

            await self.storage.write_bytes(self.path / f"{name}{suffix}", raw)

    def __str__(self):
        return self.__class__.__name__
