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
                raise ValueError(f"{name}: type {t.__name__} not lossless at {path}")

    for i, r in enumerate(records):
        if type(r) is not record_type:
            raise ValueError(
                f"{name}: record[{i}] is {type(r).__name__}, "
                f"expected {record_type.__name__}"
            )
        if record_type is dict:
            for k, v in r.items():
                if type(k) is not str:
                    raise ValueError(f"{name}: non-str dict key {k!r} at record[{i}]")
                check_value(v, f"record[{i}][{k!r}]")
        else:
            check_value(r, f"record[{i}]")


# ---- base ------------------------------------------------------------------


class Codec(ABC):
    """A format. Stateless. All inputs are params.

    For everything file-shaped.
    """

    name: str
    record_type: type
    lossless_types: frozenset[type]
    layout: Literal["file", "dir"]
    validate: bool = True
    is_binary: bool = False
    extension: str | None = None

    @property
    def _suffix(self):
        return "" if self.extension is None else f".{self.extension}"

    async def load(
        self,
        storage: Storage,
        path: str,
        *,
        glob: str | None = None,
        max_concurrency: int = 50,
        **params,
    ) -> list:
        if self.layout == "dir":
            if glob is None:
                glob = f"*{self._suffix}"
            data = await self.read_dir(
                path,
                glob=glob,
                max_concurrency=max_concurrency,
                binary=self.is_binary,
            )
            return [self._decode(data, **params) for item in data]
        elif self.layout == "file":
            data = await self.read_file(path, self.decode)
            return self._decode(data, **params)
        raise ValueError(f"Unknown layout {self.layout}")

    async def dump(
        self, storage: Storage, path: str, records, *, name_field=None, **params
    ) -> None:
        if not isinstance(records, list):
            records = [records]
        if self.validate:
            _validate(records, self.record_type, self.lossless_types, self.name)

        path = Path(path)

        if self.layout == "dir":
            await storage.mkdir(path)

            if name_field is not None:
                for i, r in enumerate(records):
                    if name_field not in r:
                        raise ValueError(
                            f"record[{i}] missing naming field {name_field!r}"
                        )
            for r in records:
                encoded = self._encode(r, **params)
                if name_field is not None:
                    _name = r[name_field]
                else:
                    _name = md5(
                        encoded if self.is_binary else encoded.encode()
                    ).hexdigest()
                name = f"{_name}{self._suffix}"
                await storage.write_file(path / name, encoded, binary=self.is_binary)
        elif self.layout == "file":
            encoded = self._encode(r, **params)
            await storage.mkdir(path.parent)

            await self._dump(storage, path, encoded, **params)
        raise ValueError(f"Unknown layout {self.layout}")

    @abstractmethod
    async def _encode(self, record, **params) -> str | bytes: ...

    @abstractmethod
    async def _decode(self, record, **params) -> str | bytes: ...

    def __str__(self):
        return self.__class__.__name__


# ---- concrete codecs -------------------------------------------------------


class JSONCodec(Codec):
    """Per-record JSON files. `field` names files; otherwise md5 of content."""

    name = "json-dir"
    extension = "json"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    layout = "dir"

    async def _encode(self, record, **params):
        # deterministic
        return json.dumps(record, sort_keys=True, **params)

    async def _decode(self, record, **params):
        return json.loads(record, sort_keys=True, **params)


class CSVCodec(Codec):
    """Single CSV file. No hidden header state — derived from storage."""

    name = "csv-file"
    extension = "csv"
    record_type = dict
    lossless_types = frozenset({str})
    layout = "file"

    async def _encode(self, record, quotechar='"', **params):
        return list(csv.DictReader(content.splitlines(), quotechar=quotechar, **params))

    async def _decode(
        self, records, fieldnames: list[str] = None, append=False, **params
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
    extension = "jsonl"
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
        path = Path(path)
        await storage.mkdir(path)
        for r in records:
            name = md5(r.encode()).hexdigest()
            await storage.write_text(path / name, r)


JSON = JSONCodec()
CSV = CSVCodec()
JSONL = JSONLCodec()
TEXT = TEXTCodec()
