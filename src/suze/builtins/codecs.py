from __future__ import annotations
import asyncio, csv, io, json
from abc import ABC, abstractmethod
from hashlib import md5
from pathlib import Path
from typing import Any, Literal

from suze.builtins.storage import Storage


# ---- validation ------------------------------------------------------------


def _validate(records, record_type, lossless_types, name):
    def check_value(v, path):
        t = type(v)
        if t is dict:
            if dict not in lossless_types:
                raise ValueError(f"{name}: dict not lossless at {path}")
            for k, val in v.items():
                if type(k) is not str:
                    raise ValueError(f"{name}: non-str dict key {k!r} at {path}")
                check_value(val, f"{path}[{k!r}]")
        elif t is list:
            if list not in lossless_types:
                raise ValueError(f"{name}: list not lossless at {path}")
            for i, item in enumerate(v):
                check_value(item, f"{path}[{i}]")
        else:
            if t not in lossless_types:
                raise ValueError(
                    f"{name}: type {t.__name__} not lossless at {path}"
                )

    for i, r in enumerate(records):
        if type(r) is not record_type:
            raise ValueError(
                f"{name}: record[{i}] is {type(r).__name__}, "
                f"expected {record_type.__name__}"
            )
        if record_type is dict:
            for k, v in r.items():
                if type(k) is not str:
                    raise ValueError(
                        f"{name}: non-str dict key {k!r} at record[{i}]"
                    )
                check_value(v, f"record[{i}][{k!r}]")
        else:
            check_value(r, f"record[{i}]")


# ---- base ------------------------------------------------------------------


class Codec(ABC):
    """A format. Stateless. All inputs are params."""

    name: str
    record_type: type
    lossless_types: frozenset[type]
    layout: Literal["file", "dir"]
    validate: bool = True

    async def load(self, storage: Storage, path: str, **params) -> list:
        return await self._load(storage, path, **params)

    async def dump(self, storage: Storage, path: str, records, **params) -> None:
        if not isinstance(records, list):
            records = [records]
        if self.validate:
            _validate(records, self.record_type, self.lossless_types, self.name)
        await self._dump(storage, path, records, **params)

    @abstractmethod
    async def _load(self, storage: Storage, path: str, **params) -> list: ...
    @abstractmethod
    async def _dump(
        self, storage: Storage, path: str, records: list, **params
    ) -> None: ...


# ---- concrete codecs -------------------------------------------------------


class JSONCodec(Codec):
    """Per-record JSON files. `field` names files; otherwise md5 of content."""

    name = "json-dir"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    layout = "dir"

    async def _load(self, storage, path, **params):
        paths = await storage.list_paths(path, "*")
        return await asyncio.gather(*(self._load_one(storage, p) for p in paths))

    async def _load_one(self, storage, p):
        return json.loads(await storage.read_text(p))

    async def _dump(
        self, storage, path, records, *, field: str | None = None, **params
    ):
        if field is not None:
            for i, r in enumerate(records):
                if field not in r:
                    raise ValueError(f"record[{i}] missing naming field {field!r}")
        await storage.mkdir(path)
        for r in records:
            name = (
                f"{r[field]}.json"
                if field
                else md5(json.dumps(r, sort_keys=True).encode()).hexdigest()
            )
            await storage.write_text(f"{path}/{name}", json.dumps(r))


class CSVCodec(Codec):
    """Single CSV file. No hidden header state — derived from storage."""

    name = "csv-file"
    record_type = dict
    lossless_types = frozenset({str})
    layout = "file"

    async def _load(self, storage, path, **params):
        content = await storage.read_text(path)
        return list(csv.DictReader(content.splitlines(), quotechar='"'))

    async def _dump(
        self,
        storage,
        path,
        records,
        *,
        fieldnames: list[str] | None = None,
        append: bool = False,
        **params,
    ):
        if not records:
            return
        keys = list(records[0].keys())
        for i, r in enumerate(records[1:], 1):
            if set(r.keys()) != set(keys):
                raise ValueError(f"record[{i}] keys differ from record[0]")
        fieldnames = fieldnames or keys

        # Header state is *derived*: append-mode only writes header if the file is new
        already_exists = append and await storage.exists(path)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames)
        if not already_exists:
            writer.writeheader()
        writer.writerows(records)
        await storage.write_text(path, buf.getvalue(), mode="a" if append else "w")


class JSONLCodec(Codec):
    name = "jsonl-file"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    layout = "file"

    async def _load(self, storage, path, **params):
        content = await storage.read_text(path)
        return [json.loads(l) for l in content.splitlines() if l.strip()]

    async def _dump(self, storage, path, records, *, append: bool = False, **params):
        payload = "".join(json.dumps(r) + "\n" for r in records)
        await storage.write_text(path, payload, mode="a" if append else "w")


class TEXTCodec(Codec):
    name = "text-dir"
    record_type = str
    lossless_types = frozenset({str})
    layout = "dir"

    async def _load(self, storage, path, **params):
        paths = await storage.list_paths(path, "*")
        return await asyncio.gather(*(storage.read_text(p) for p in paths))

    async def _dump(self, storage, path, records, **params):
        await storage.mkdir(path)
        for r in records:
            name = md5(r.encode()).hexdigest()
            await storage.write_text(f"{path}/{name}", r)


JSON = JSONCodec()
CSV = CSVCodec()
JSONL = JSONLCodec()
TEXT = TEXTCodec()
