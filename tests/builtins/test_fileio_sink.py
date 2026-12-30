"""Format / FileLoader / FileSink / pipe_{loader,sink}.

Property-based tests assert the Format contract: for lossless formats,
``decode_many(encode_many(x)) == x`` for every x in the declared type space.
Bugs are marked ``xfail(strict=True)`` so fixing one trips CI.
"""

import math
import pytest
from hypothesis import given, settings, HealthCheck, strategies as st

from suze.builtins.formats import (
    Format, JSON, JSONL, CSV, PARQUET, TEXT,
)
from suze.builtins.file_io import FileLoader, FileSink, _equal
from suze.builtins.sink import MemorySink, pipe_sink
from suze.builtins.storage import LocalStorage


# ============================================================================
# Format contract — sync, no I/O
# ============================================================================


class TestFormatContract:
    def test_json_rejects_wrong_record_type(self):
        with pytest.raises(ValueError, match="expected dict"):
            JSON.validate(["not a dict"])

    def test_json_rejects_non_string_key(self):
        with pytest.raises(ValueError, match="non-str key"):
            JSON.validate([{1: "value"}])

    def test_json_rejects_non_lossless_leaf(self):
        with pytest.raises(ValueError, match="not lossless"):
            JSON.validate([{"x": object()}])

    def test_csv_rejects_int_values(self):
        # CSV is string-only — lossless_types = {str}
        with pytest.raises(ValueError, match="not lossless"):
            CSV.validate([{"a": 1}])

    def test_text_accepts_strings(self):
        TEXT.validate(["hello", "world"])

    def test_text_rejects_dicts(self):
        with pytest.raises(ValueError, match="expected str"):
            TEXT.validate([{"x": 1}])

    def test_csv_rejects_mismatched_keys(self):
        with pytest.raises(ValueError, match="keys differ"):
            CSV.encode_many([{"a": "1"}, {"b": "2"}])

    def test_decode_one_rejects_multiple_records(self):
        data = JSON.encode_many([{"a": 1}, {"a": 2}])
        with pytest.raises(ValueError, match="expected 1"):
            JSON.decode_one(data)


# ============================================================================
# Roundtrip — property-based
# ============================================================================
#
# The strategies must stay inside the format's declared lossless space:
#   - JSON/JSONL: str, int, float (finite), bool, None, list, dict
#   - Parquet:   same, but column shapes must be consistent across rows
#   - CSV:       str values only (lossless=False but strings do roundtrip)
#   - TEXT:      str only (single record per file)


_JSON_LEAF = st.one_of(
    st.text(max_size=20),
    st.integers(-10**9, 10**9),
    st.floats(allow_nan=False, allow_infinity=False,
              min_value=-1e9, max_value=1e9),
    st.booleans(),
    st.none(),
)

_JSON_VALUE = st.recursive(
    _JSON_LEAF,
    lambda children: st.one_of(
        st.lists(children, max_size=4),
        st.dictionaries(st.text(max_size=10), children, max_size=4),
    ),
    max_leaves=10,
)

_JSON_RECORD = st.dictionaries(st.text(max_size=10), _JSON_VALUE, max_size=5)
_JSON_RECORDS = st.lists(_JSON_RECORD, max_size=5)


class TestJSONRoundtrip:
    @given(_JSON_RECORDS)
    def test_json_encode_decode(self, records):
        assert _equal(JSON.decode_many(JSON.encode_many(records)), records)

    @given(_JSON_RECORDS)
    def test_jsonl_encode_decode(self, records):
        assert _equal(JSONL.decode_many(JSONL.encode_many(records)), records)

    @given(_JSON_RECORD)
    def test_json_single_record_roundtrip(self, record):
        assert _equal(JSON.decode_one(JSON.encode_one(record)), record)

    @given(_JSON_RECORD)
    def test_jsonl_single_record_roundtrip(self, record):
        assert _equal(JSONL.decode_one(JSONL.encode_one(record)), record)


# Parquet needs homogeneous column types across rows (Arrow constraint).
@st.composite
def _parquet_records(draw):
    n_cols = draw(st.integers(1, 4))
    col_types = [
        st.integers(-10**9, 10**9),
        st.text(max_size=20),
        st.booleans(),
        st.floats(allow_nan=False, allow_infinity=False,
                  min_value=-1e9, max_value=1e9),
    ][:n_cols]
    col_names = [f"c{i}" for i in range(n_cols)]

    n_rows = draw(st.integers(1, 5))
    return [
        {name: draw(strat) for name, strat in zip(col_names, col_types)}
        for _ in range(n_rows)
    ]


class TestParquetRoundtrip:
    @given(_parquet_records())
    def test_parquet_encode_decode(self, records):
        assert _equal(PARQUET.decode_many(PARQUET.encode_many(records)), records)


_STR_RECORD = st.dictionaries(
    st.text(min_size=1, max_size=10),
    st.text(max_size=20),
    min_size=1, max_size=5,
)
_STR_RECORDS = st.lists(_STR_RECORD, max_size=5)


class TestStringFormatRoundtrip:
    @given(_STR_RECORDS)
    def test_csv_roundtrip_strings(self, records):
        # CSV is lossless=False for non-strings but *is* lossless for str values.
        # The property here is: strings survive, schema is preserved.
        if not records:
            return
        # Same keys across all rows (CSV requirement)
        keys = set(records[0].keys())
        if not all(set(r.keys()) == keys for r in records):
            return
        res = CSV.decode_many(CSV.encode_many(records))
        assert _equal(res, records), f"{records}\n{res}"

    @given(st.lists(st.text(max_size=30), max_size=5))
    def test_text_batch_roundtrip(self, records):
        if any("\n" in r for r in records):
            with pytest.raises(ValueError, match="newline"):
                TEXT.encode_many(records)
            return
        assert _equal(TEXT.decode_many(TEXT.encode_many(records)), records)


# ============================================================================
# FileLoader / FileSink
# ============================================================================


@pytest.mark.asyncio
class TestFileSink:
    async def test_dir_layout_writes_one_file_per_record(self, storage):
        sink = FileSink(storage, "/d", format=JSON, layout="dir")
        await sink.write([{"id": "one"}, {"id": "two"}])
        assert len(storage.files_bytes) == 2

    async def test_file_layout_writes_single_file(self, storage):
        sink = FileSink(storage, "/d.json", format=JSON, layout="file")
        await sink.write([{"a": 1}, {"a": 2}])
        assert len(storage.files_bytes) == 1

    async def test_wraps_single_record(self, storage):
        sink = FileSink(storage, "/d.json", format=JSON, layout="file")
        await sink.write({"a": 1})
        loaded = await FileLoader(storage, "/d.json", format=JSON).load()
        assert loaded == [{"a": 1}]

    async def test_verify_catches_silent_corruption(self, storage):
        class CorruptJSON(JSON.__class__):
            name = "corrupt-json"
            lossless = True

            def decode_many(self, data):
                records = super().decode_many(data)
                return [{**r, "__extra__": True} for r in records]

        sink = FileSink(storage, "/d.json", format=CorruptJSON(),
                        layout="file", verify=True)
        with pytest.raises(ValueError, match="roundtrip verification failed"):
            await sink.write([{"a": 1}])

    async def test_verify_skipped_when_lossless_false(self, storage):
        # CSV is lossless=False — verify must not fire even if passed
        sink = FileSink(storage, "/d.csv", format=CSV,
                        layout="file", verify=True)
        await sink.write([{"a": "1"}])  # must not raise

    @pytest.mark.xfail(
        reason="BUG: duplicate name_field values overwrite each other in dir "
               "layout — two records named by the same key produce one file",
        strict=True,
    )
    async def test_duplicate_name_field_does_not_overwrite(self, storage):
        sink = FileSink(storage, "/d", format=JSON,
                        layout="dir", name_field="id")
        await sink.write([{"id": "x", "v": 1}, {"id": "x", "v": 2}])
        loaded = await FileLoader(storage, "/d", format=JSON, glob="*.json").load()
        assert len(loaded) == 2

    async def test_name_field_missing_raises(self, storage):
        sink = FileSink(storage, "/d", format=JSON,
                        layout="dir", name_field="id")
        with pytest.raises(ValueError, match="naming field"):
            await sink.write([{"v": 1}])

    async def test_content_addressed_by_md5(self, storage):
        sink = FileSink(storage, "/d", format=JSON, layout="dir")
        await sink.write([{"a": 1}])
        await sink.write([{"a": 1}])  # same content → same name → one file
        assert len(storage.files_bytes) == 1


@pytest.mark.asyncio
class TestFileLoader:
    async def test_load_single_file(self, storage):
        sink = FileSink(storage, "/d.json", format=JSON, layout="file")
        await sink.write([{"a": 1}, {"a": 2}])
        loaded = await FileLoader(storage, "/d.json", format=JSON).load()
        assert loaded == [{"a": 1}, {"a": 2}]

    async def test_load_dir_concatenates_in_sorted_order(self, storage):
        storage.files_bytes["/d/a.json"] = b'[{"a": 1}]'
        storage.files_bytes["/d/b.json"] = b'[{"a": 2}]'
        loaded = await FileLoader(storage, "/d", format=JSON, glob="*.json").load()
        assert loaded == [{"a": 1}, {"a": 2}]

    async def test_missing_file_raises(self, storage):
        with pytest.raises(FileNotFoundError):
            await FileLoader(storage, "/missing.json", format=JSON).load()


@pytest.mark.asyncio
class TestBronzeRawBytes:
    """Bronze contract: format=None, bytes only, no decode."""

    async def test_raw_sink_requires_bytes(self, storage):
        sink = FileSink(storage, "/d.bin", format=None, layout="file")
        with pytest.raises(TypeError, match="bytes"):
            await sink.write("string is not bytes")

    async def test_raw_roundtrip_preserves_arbitrary_bytes(self, storage):
        raw = b"\x00\x01\x02\xff\xfe\x80hello"
        sink = FileSink(storage, "/d.bin", format=None, layout="file")
        await sink.write(raw)
        loaded = await FileLoader(storage, "/d.bin", format=None).load()
        assert loaded == raw

    async def test_raw_dir_roundtrip(self, storage):
        blobs = [b"\x00\x01", b"\xff\xfe", b"ascii"]
        sink = FileSink(storage, "/d", format=None, layout="dir")
        await sink.write(blobs)
        loaded = await FileLoader(storage, "/d", format=None, glob="*").load()
        assert sorted(loaded) == sorted(blobs)


# ============================================================================
# pipe_sink (exit stage)
# ============================================================================


@pytest.mark.asyncio
class TestPipeSink:
    async def test_none_passthrough(self):
        assert await pipe_sink({"x": 1}, sink=None) == {"x": 1}

    async def test_file_sink_protocol(self, storage):
        sink = FileSink(storage, "/d.json", format=JSON, layout="file")
        data = [{"a": 1}]
        result = await pipe_sink(data, sink=sink)
        assert result == data
        assert "/d.json" in storage.files_bytes

    async def test_memory_sink(self):
        sink = MemorySink()
        await pipe_sink({"x": 1}, sink=sink)
        assert sink.records == [{"x": 1}]

    async def test_callable_sink(self):
        seen = []
        await pipe_sink({"x": 1}, sink=lambda d: seen.append(d))
        assert seen == [{"x": 1}]

    async def test_unknown_sink_type_raises(self):
        with pytest.raises(TypeError, match="Unsupported sink"):
            await pipe_sink({"x": 1}, sink=42)

    async def test_extra_kwargs_rejected_by_signature(self):
        # pipe_sink has no **kwargs — extra kwargs fail at call time rather
        # than leaking into sink.write. This is the fix for the old leak bug.
        with pytest.raises(TypeError):
            await pipe_sink({"x": 1}, sink=MemorySink(), extra="oops")

class TestHypothesisCounterexamples:
    """Concrete failures found by Hypothesis. Keep them as regression tests."""

    def test_csv_control_char_preserved(self):
        # \x1e is a "line boundary" to str.splitlines() but not to CSV
        records = [{"0": "\x1e"}]
        assert _equal(CSV.decode_many(CSV.encode_many(records)), records)

    def test_text_empty_string_roundtrip(self):
        # [''] must not be conflated with [] (empty batch)
        assert _equal(TEXT.decode_many(TEXT.encode_many([""])), [""])
        assert TEXT.encode_many([""]) != TEXT.encode_many([])

    def test_text_trailing_empty_string_roundtrip(self):
        records = ["a", ""]
        assert _equal(TEXT.decode_many(TEXT.encode_many(records)), records)
