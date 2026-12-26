"""Storage, Codec, Sink, pipe_sink — the load/pipe triad.

Bugs are marked ``xfail(strict=True)`` so fixing one trips CI until the
marker is removed.
"""

import pytest

from suze.builtins.codecs import (
    CSVCodec, JSONCodec, JSONLCodec, TEXTCodec, Codec,
)
from suze.builtins.sink import (
    MemorySink, NullSink, CallableSink, JSONSink, CSVSink, pipe_sink,
)
from suze.builtins.storage import LocalStorage


pytestmark = pytest.mark.asyncio


# ---------- Codec base ----------


class TestCodecContract:
    async def test_dump_wraps_single_record(self, storage):
        await JSONCodec().dump(storage, "/out", {"id": "one"})
        assert len(storage.files) == 1

    async def test_dump_accepts_empty_list(self, storage):
        await JSONLCodec().dump(storage, "/out.jsonl", [])
        assert storage.files["/out.jsonl"] == ""

    async def test_load_is_idempotent(self, storage):
        codec = JSONLCodec()
        await codec.dump(storage, "/a.jsonl", [{"x": 1}, {"x": 2}])
        assert await codec.load(storage, "/a.jsonl") == [{"x": 1}, {"x": 2}]
        assert await codec.load(storage, "/a.jsonl") == [{"x": 1}, {"x": 2}]


# ---------- JSONCodec ----------


class TestJSONCodec:
    async def test_roundtrip(self, storage):
        codec = JSONCodec()
        await codec.dump(storage, "/d", [{"a": 1}, {"a": 2}])
        loaded = await codec.load(storage, "/d")
        assert loaded == [{"a": 1}, {"a": 2}]

    async def test_named_by_field(self, storage):
        codec = JSONCodec()
        await codec.dump(storage, "/d", [{"id": "x", "v": 1}], field="id")
        assert any("x.json" in p for p in storage.files)

    async def test_missing_naming_field_raises(self, storage):
        codec = JSONCodec()
        with pytest.raises(ValueError, match="missing naming field"):
            await codec.dump(storage, "/d", [{"v": 1}], field="id")

    async def test_named_by_content_when_no_field(self, storage):
        codec = JSONCodec()
        await codec.dump(storage, "/d", [{"a": 1}])
        # md5 of `{"a": 1}` — check hex form is embedded
        names = list(storage.files)
        assert any(".json" not in n or n.endswith("}") is False for n in names)

    @pytest.mark.xfail(
        reason="BUG: JSONCodec._dump content-addresses md5(json.dumps(r)) "
               "without sort_keys=True — same record with different key "
               "insertion order gets different filenames",
        strict=True,
    )
    async def test_content_hash_is_key_order_independent(self, storage):
        codec = JSONCodec()
        await codec.dump(storage, "/d", [{"a": 1, "b": 2}])
        await codec.dump(storage, "/d", [{"b": 2, "a": 1}])
        # Same logical record → should map to the same file
        assert len(storage.files) == 1

    @pytest.mark.xfail(
        reason="BUG: duplicate `field` values silently overwrite each other — "
               "two records named by the same key produce one file",
        strict=True,
    )
    async def test_duplicate_field_does_not_overwrite(self, storage):
        codec = JSONCodec()
        await codec.dump(
            storage, "/d",
            [{"id": "x", "v": 1}, {"id": "x", "v": 2}],
            field="id",
        )
        # Both records must survive, or dump must raise
        loaded = await codec.load(storage, "/d")
        assert len(loaded) == 2


# ---------- CSVCodec ----------


class TestCSVCodec:
    async def test_roundtrip(self, storage):
        codec = CSVCodec()
        records = [{"a": "1", "b": "2"}, {"a": "3", "b": "4"}]
        await codec.dump(storage, "/d.csv", records)
        loaded = await codec.load(storage, "/d.csv")
        assert loaded == records

    async def test_append_preserves_header(self, storage):
        codec = CSVCodec()
        await codec.dump(storage, "/d.csv", [{"a": "1", "b": "2"}])
        await codec.dump(storage, "/d.csv", [{"a": "3", "b": "4"}], append=True)
        assert storage.files["/d.csv"].count("a,b") == 1
        loaded = await codec.load(storage, "/d.csv")
        assert loaded == [{"a": "1", "b": "2"}, {"a": "3", "b": "4"}]

    async def test_append_new_file_writes_header(self, storage):
        codec = CSVCodec()
        await codec.dump(storage, "/d.csv", [{"a": "1"}], append=True)
        assert storage.files["/d.csv"].startswith("a")

    async def test_mismatched_keys_rejected(self, storage):
        codec = CSVCodec()
        with pytest.raises(ValueError, match="keys differ"):
            await codec.dump(storage, "/d.csv", [{"a": 1}, {"b": 2}])

    @pytest.mark.xfail(
        reason="BUG: CSVCodec._dump append-mode with a new fieldnames set "
               "writes rows with mismatched columns — DictReader then "
               "misparses them silently",
        strict=True,
    )
    async def test_append_schema_mismatch_detected(self, storage):
        codec = CSVCodec()
        await codec.dump(storage, "/d.csv", [{"a": 1, "b": 2}])
        await codec.dump(storage, "/d.csv", [{"a": 3, "c": 4}], append=True)
        loaded = await codec.load(storage, "/d.csv")
        assert loaded[1] == {"a": 3, "c": 4}


# ---------- JSONLCodec / TEXTCodec ----------


class TestJSONLCodec:
    async def test_roundtrip(self, storage):
        codec = JSONLCodec()
        await codec.dump(storage, "/d.jsonl", [{"x": 1}, {"x": 2}])
        assert await codec.load(storage, "/d.jsonl") == [{"x": 1}, {"x": 2}]

    async def test_skips_blank_lines(self, storage):
        storage.files["/d.jsonl"] = '{"x": 1}\n\n{"x": 2}\n'
        assert await JSONLCodec().load(storage, "/d.jsonl") == [{"x": 1}, {"x": 2}]

    async def test_append(self, storage):
        codec = JSONLCodec()
        await codec.dump(storage, "/d.jsonl", [{"x": 1}])
        await codec.dump(storage, "/d.jsonl", [{"x": 2}], append=True)
        assert await codec.load(storage, "/d.jsonl") == [{"x": 1}, {"x": 2}]


class TestTEXTCodec:
    async def test_roundtrip(self, storage):
        codec = TEXTCodec()
        await codec.dump(storage, "/d", ["hello", "world"])
        loaded = await codec.load(storage, "/d")
        assert sorted(loaded) == ["hello", "world"]


# ---------- _validate ----------


class TestValidation:
    @pytest.mark.xfail(
        reason="BUG: _validate is a `...` stub — Codec.validate=True is "
               "advertised but never checked, so wrong-typed records pass",
        strict=True,
    )
    async def test_json_codec_rejects_non_dict_records(self, storage):
        codec = JSONCodec()
        # record_type = dict, but `"not a dict"` is a str
        with pytest.raises((ValueError, TypeError)):
            await codec.dump(storage, "/d", ["not a dict"])


# ---------- Storage ----------


class TestLocalStorage:
    async def test_roundtrip(self, tmp_path):
        storage = LocalStorage()
        target = str(tmp_path / "f.txt")
        await storage.write_text(target, "hello")
        assert await storage.read_text(target) == "hello"

    async def test_append(self, tmp_path):
        storage = LocalStorage()
        target = str(tmp_path / "f.txt")
        await storage.write_text(target, "a")
        await storage.write_text(target, "b", mode="a")
        assert await storage.read_text(target) == "ab"

    @pytest.mark.xfail(
        reason="BUG: LocalStorage.list_paths returns directories too; "
               "codecs assume files-only and crash on read_text(dir)",
        strict=True,
    )
    async def test_list_paths_excludes_directories(self, tmp_path):
        (tmp_path / "sub").mkdir()
        (tmp_path / "a.txt").write_text("x")
        storage = LocalStorage()
        paths = await storage.list_paths(str(tmp_path), "*")
        assert all(not __import__("os").path.isdir(p) for p in paths)


# ---------- Sink ----------


class TestSink:
    async def test_memory_sink_collects(self):
        sink = MemorySink()
        await sink.write({"x": 1})
        await sink.write({"x": 2})
        assert sink.records == [{"x": 1}, {"x": 2}]
        assert sink.writes == 2

    async def test_null_sink_passthrough(self):
        assert await NullSink().write({"x": 1}) == {"x": 1}

    async def test_callable_sink_sync(self):
        seen = []
        sink = CallableSink(lambda d: seen.append(d))
        await sink.write({"x": 1})
        assert seen == [{"x": 1}]

    async def test_callable_sink_async(self):
        seen = []
        async def handle(d):
            seen.append(d)
        await CallableSink(handle).write({"x": 1})
        assert seen == [{"x": 1}]


# ---------- pipe_sink ----------


class TestPipeSink:
    async def test_none_passthrough(self):
        assert await pipe_sink({"x": 1}, sink=None) == {"x": 1}

    async def test_codec_path(self, storage):
        data = [{"a": 1}]
        await pipe_sink(data, sink=JSONCodec(), storage=storage, path="/d")
        assert any("/d/" in p for p in storage.files)

    async def test_sink_protocol(self):
        sink = MemorySink()
        await pipe_sink({"x": 1}, sink=sink)
        assert sink.records == [{"x": 1}]

    async def test_callable_sink(self):
        seen = []
        await pipe_sink({"x": 1}, sink=lambda d: seen.append(d))
        assert seen == [{"x": 1}]

    @pytest.mark.xfail(
        reason="BUG: pipe_sink passes **kwargs to Sink.write(data, **kwargs), "
               "but the Sink protocol only defines write(self, data) — "
               "MemorySink etc. crash on any extra kwarg",
        strict=True,
    )
    async def test_kwargs_do_not_leak_to_sink_protocol(self):
        sink = MemorySink()
        await pipe_sink({"x": 1}, sink=sink, extra_kwarg="ignored")
        assert sink.records == [{"x": 1}]

    @pytest.mark.xfail(
        reason="BUG: pipe_sink dict spec without `codec` raises bare KeyError "
               "instead of a friendly TypeError naming the missing field",
        strict=True,
    )
    async def test_dict_spec_missing_codec_raises_clear_error(self, storage):
        with pytest.raises((TypeError, ValueError), match="codec"):
            await pipe_sink([{"a": 1}], sink={"path": "/d"}, storage=storage)
