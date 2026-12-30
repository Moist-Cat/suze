"""Pure records <-> bytes. Stateless. No storage, paths, or layout."""

from __future__ import annotations
import io
import json
import math
import csv
from abc import ABC, abstractmethod

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa, pq = None, None

from suze.meta.deps import requires


class Format(ABC):
    name: str
    record_type: type
    lossless_types: frozenset[type]
    lossless: bool = False
    extension: str | None = None

    # ---- validation (the contract) ----
    def validate(self, records: list) -> None:
        self._validate(records, self.record_type, self.lossless_types, self.name)

    @staticmethod
    def _validate(records, record_type, lossless_types, name):
        def check(v, path):
            t = type(v)
            if t is dict:
                if dict not in lossless_types:
                    raise ValueError(f"{name}: dict not lossless at {path}")
                for k, val in v.items():
                    if type(k) is not str:
                        raise ValueError(f"{name}: non-str key {k!r} at {path}")
                    check(val, f"{path}[{k!r}]")
            elif t is list:
                if list not in lossless_types:
                    raise ValueError(f"{name}: list not lossless at {path}")
                for i, item in enumerate(v):
                    check(item, f"{path}[{i}]")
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
                        raise ValueError(f"{name}: non-str key {k!r} at record[{i}]")
                    check(v, f"record[{i}][{k!r}]")
            else:
                check(r, f"record[{i}]")

    # ---- the only two methods a format must implement ----
    @abstractmethod
    def encode_many(self, records: list) -> bytes: ...

    @abstractmethod
    def decode_many(self, data: bytes) -> list: ...

    # ---- optional single-record convenience (dir layout) ----
    def encode_one(self, record) -> bytes:
        return self.encode_many([record])

    def decode_one(self, data: bytes):
        records = self.decode_many(data)
        if len(records) != 1:
            raise ValueError(f"{self.name}: expected 1 record, got {len(records)}")
        return records[0]

    def __str__(self):
        return self.name


# ---- concrete formats -----------------------------------------------------


class JSONFormat(Format):
    """Batch: JSON array. Single: JSON object. Lossless for the declared types
    (key order preserved; NaN/Infinity roundtrip in Python but not strict JSON).
    """

    name = "json"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    lossless = True
    extension = "json"

    def encode_many(self, records):
        self.validate(records)
        return json.dumps(records, ensure_ascii=False).encode("utf-8")

    def decode_many(self, data):
        result = json.loads(data.decode("utf-8"))
        return result if isinstance(result, list) else [result]

    def encode_one(self, record):
        self.validate([record])
        return json.dumps(record, ensure_ascii=False).encode("utf-8")

    def decode_one(self, data):
        result = json.loads(data.decode("utf-8"))
        if isinstance(result, list):
            if len(result) != 1:
                raise ValueError(f"json: expected 1 record, got {len(result)}")
            return result[0]
        return result


class JSONLFormat(Format):
    name = "jsonl"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    lossless = True
    extension = "jsonl"

    def encode_many(self, records):
        self.validate(records)
        return b"".join(
            json.dumps(r, ensure_ascii=False).encode("utf-8") + b"\n" for r in records
        )

    def decode_many(self, data):
        return [
            json.loads(line.decode("utf-8"))
            for line in data.splitlines()
            if line.strip()
        ]


class CSVFormat(Format):
    """String-only. Lossy for non-str values — `lossless=False` is the honest
    declaration. Schema lives in the caller's model, not the file."""

    name = "csv"
    record_type = dict
    lossless_types = frozenset({str})
    lossless = False
    extension = "csv"

    def encode_many(self, records):
        self.validate(records)
        if not records:
            return b""
        keys = list(records[0].keys())
        for i, r in enumerate(records[1:], 1):
            if set(r.keys()) != set(keys):
                raise ValueError(f"csv: record[{i}] keys differ from record[0]")
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=keys, quotechar='"')
        writer.writeheader()
        writer.writerows(records)
        return buf.getvalue().encode("utf-8")

    def decode_many(self, data):
        if not data:
            return []
        return list(
            csv.DictReader(
                io.StringIO(data.decode("utf-8"), newline=""),
                quotechar='"',
            )
        )


@requires(
    "pyarrow", hint="pip install pyarrow # for suze.builtins.formats.ParquetFormat"
)
class ParquetFormat(Format):
    """Arrow-backed. Lossless for the declared Python types; the caveat is
    that dict *shape* must be consistent across rows (Arrow columns are typed)."""

    name = "parquet"
    record_type = dict
    lossless_types = frozenset({str, int, float, bool, type(None), list, dict})
    lossless = True
    extension = "parquet"

    def encode_many(self, records):
        self.validate(records)

        table = pa.Table.from_pylist(records)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        return buf.getvalue()

    def decode_many(self, data):
        return pq.read_table(io.BytesIO(data)).to_pylist()


class TEXTFormat(Format):
    """One string per line. Lossy for batch (strings with newlines corrupt);
    lossless per-record (dir layout, one file per string)."""

    name = "text"
    record_type = str
    lossless_types = frozenset({str})
    lossless = False
    extension = "txt"

    def encode_many(self, records):
        self.validate(records)
        if not records:
            return b""
        if any("\n" in r for r in records):
            raise ValueError(
                "text: batch mode cannot encode strings containing newlines; "
                "use layout='dir' (one file per record) instead"
            )
        return b"".join(r.encode("utf-8") + b"\n" for r in records)

    def decode_many(self, data):
        if not data:
            return []
        if data.endswith(b"\n"):
            data = data[:-1]
        return [line.decode("utf-8") for line in data.split(b"\n")]

    def encode_one(self, record):
        self.validate([record])
        return record.encode("utf-8")

    def decode_one(self, data):
        return data.decode("utf-8")


JSON = JSONFormat()
JSONL = JSONLFormat()
CSV = CSVFormat()
PARQUET = ParquetFormat()
TEXT = TEXTFormat()
