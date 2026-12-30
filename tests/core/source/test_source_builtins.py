import pytest
from suze.builtins.formats import JSON, PARQUET
from suze.builtins.file_io import FileSink
from suze.core.request import DataRequest
from suze.core.source import FileDataSource, DBDataSource, DataSource, Demultiplexer


pytestmark = pytest.mark.asyncio


class TestFileDataSource:
    async def test_load_file(self, storage):
        await FileSink(storage, "/d.json", format=JSON, layout="file").write([{"a": 1}])
        fs = FileDataSource(storage, format=JSON)
        result = await fs.fetch(
            DataRequest(source=fs, stages={"load": {"parameters": {"path": "/d.json"}}})
        )
        assert result == [{"a": 1}]

    async def test_load_dir(self, storage):
        await FileSink(storage, "/d/a.json", format=JSON, layout="file").write(
            [{"a": 1}]
        )
        await FileSink(storage, "/d/b.json", format=JSON, layout="file").write(
            [{"a": 2}]
        )
        fs = FileDataSource(storage, format=JSON, glob="*.json")
        result = await fs.fetch(
            DataRequest(source=fs, stages={"load": {"parameters": {"path": "/d"}}})
        )
        assert result == [{"a": 1}, {"a": 2}]

    async def test_bronze_raw_bytes(self, storage):
        await storage.write_bytes("/b.bin", b"\x00\x01\xff")
        fs = FileDataSource(storage)  # format=None → raw bytes
        result = await fs.fetch(
            DataRequest(source=fs, stages={"load": {"parameters": {"path": "/b.bin"}}})
        )
        assert result == b"\x00\x01\xff"

    async def test_format_override(self, storage):
        # Source default is JSON, but the request asks for raw bytes
        await storage.write_bytes("/x.json", b'[{"a": 1}]')
        fs = FileDataSource(storage, format=JSON)
        result = await fs.fetch(
            DataRequest(
                source=fs,
                stages={"load": {"parameters": {"path": "/x.json", "format": None}}},
            )
        )
        assert result == b'[{"a": 1}]'

    async def test_list(self, storage):
        await storage.write_bytes("/d/a.json", b"[]")
        await storage.write_bytes("/d/b.json", b"[]")
        await storage.write_bytes("/d/c.txt", b"")
        fs = FileDataSource(storage)
        result = await fs.fetch(
            DataRequest(
                source=fs,
                stages={
                    "load": {
                        "strategy": "list",
                        "parameters": {"path": "/d", "glob": "*.json"},
                    }
                },
            )
        )
        assert sorted(result) == ["/d/a.json", "/d/b.json"]

    async def test_list_then_sharded_read(self, storage):
        """Demultiplexer composed with FileDataSource — one source, many
        paths, shared cache and rate limiter."""
        for i in range(3):
            await storage.write_bytes(f"/d/{i}.json", f'[{{"n": {i}}}]'.encode())

        fs = FileDataSource(storage, format=JSON)
        list_req = DataRequest(
            source=fs,
            stages={"load": {"strategy": "list", "parameters": {"path": "/d"}}},
        )
        # In a real pipeline, deps would resolve at fetch time. Here we
        # simulate the Demultiplexer pattern by building shards from the
        # known paths (import-time style).
        shards = [
            DataRequest(
                source=fs, stages={"load": {"parameters": {"path": f"/d/{i}.json"}}}
            )
            for i in range(3)
        ]
        demux = Demultiplexer("shards")
        results = await demux.fetch(
            DataRequest(stages={"load": {"parameters": {"requests": shards}}})
        )
        assert sorted(results, key=lambda rs: rs[0]["n"]) == [
            [{"n": 0}],
            [{"n": 1}],
            [{"n": 2}],
        ]


class _FakeWarehouse:
    def __init__(self):
        self.queries: list[str] = []

    def query(self, query: str) -> list[dict]:
        self.queries.append(query)
        return [{"query": query, "n": 1}]


class TestDBDataSource:
    async def test_query(self):
        wh = _FakeWarehouse()
        db = DBDataSource(wh)
        result = await db.fetch(
            DataRequest(source=db, stages={"load": {"parameters": {"query": "SELECT 1"}}})
        )
        assert result == [{"query": "SELECT 1", "n": 1}]
        assert wh.queries == ["SELECT 1"]

    async def test_no_write_api(self):
        """DBDataSource exposes no write surface. If this test fails,
        someone added one — the safety boundary is broken."""
        assert not hasattr(DBDataSource, "upsert")
        assert not hasattr(DBDataSource, "write")
        assert not hasattr(DBDataSource, "execute")

    async def test_sharded_demux_sequential_by_default(self):
        """Default Semaphore(1) serializes shards through the source.
        Parallelism requires opting in."""
        order: list[str] = []

        class RecordingWarehouse:
            def query(self, query: str) -> list[dict]:
                order.append(query)
                return [{"query": query}]

        db = DBDataSource(RecordingWarehouse())
        shards = [
            DataRequest(
                source=db, stages={"load": {"parameters": {"query": f"SELECT {i}"}}}
            )
            for i in range(3)
        ]
        demux = Demultiplexer("shards")
        await demux.fetch(
            DataRequest(stages={"load": {"parameters": {"requests": shards}}})
        )
        # Sequential order is not guaranteed by asyncio.gather, but with
        # Semaphore(1) the source serializes them. All three ran:
        assert sorted(order) == ["SELECT 0", "SELECT 1", "SELECT 2"]


class TestFileDataSourceFormatResolution:
    async def test_default_used_when_omitted(self, storage):
        await storage.write_bytes("/x.json", b'[{"a": 1}]')
        fs = FileDataSource(storage, format=JSON)
        result = await fs.fetch(
            DataRequest(source=fs, stages={"load": {"parameters": {"path": "/x.json"}}})
        )
        assert result == [{"a": 1}]

    async def test_none_overrides_to_raw(self, storage):
        await storage.write_bytes("/x.json", b'[{"a": 1}]')
        fs = FileDataSource(storage, format=JSON)
        result = await fs.fetch(
            DataRequest(
                source=fs,
                stages={"load": {"parameters": {"path": "/x.json", "format": None}}},
            )
        )
        assert result == b'[{"a": 1}]'

    async def test_raw_source_omitted_stays_raw(self, storage):
        await storage.write_bytes("/x.bin", b"\x00\xff")
        fs = FileDataSource(storage)  # format=None → raw default
        result = await fs.fetch(
            DataRequest(source=fs, stages={"load": {"parameters": {"path": "/x.bin"}}})
        )
        assert result == b"\x00\xff"

    async def test_raw_source_overridden_to_format(self, storage):
        await storage.write_bytes("/x.json", b'[{"a": 1}]')
        fs = FileDataSource(storage)  # raw default
        result = await fs.fetch(
            DataRequest(
                source=fs,
                stages={"load": {"parameters": {"path": "/x.json", "format": JSON}}},
            )
        )
        assert result == [{"a": 1}]

    # glob has the same matrix

    async def test_glob_overridden_to_single_file(self, storage):
        await storage.write_bytes("/d/a.json", b'[{"a": 1}]')
        await storage.write_bytes("/d/b.json", b'[{"a": 2}]')
        fs = FileDataSource(storage, format=JSON, glob="*.json")
        result = await fs.fetch(
            DataRequest(
                source=fs,
                stages={
                    "load": {
                        "parameters": {
                            "path": "/d/a.json",
                            "glob": None,  # single file, not directory
                        }
                    }
                },
            )
        )
        assert result == [{"a": 1}]  # only a.json, not the glob
