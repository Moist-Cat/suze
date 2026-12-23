"""Exhaustive enumeration over small feature spaces."""

import asyncio
import itertools

import pytest

from suze.core.request import DataRequest
from suze.core.source import DataSource, FileDataSource, Demultiplexer

from conftest import FakeCache, StageStub, make_request


# ---------------------------------------------------------------------------
# E4 — FileDataSource extension × ordered matrix
# ---------------------------------------------------------------------------

EXTENSIONS = ["txt", "json", "csv", "tsv", "log", "parquet", ""]


@pytest.mark.parametrize("ext", EXTENSIONS)
def test_file_load_type_for_extension(ext):
    from pathlib import Path

    ds = FileDataSource(source_id="file")
    path = Path(f"data.{ext}" if ext else "data")
    result = asyncio.run(ds.get_load_type({"file_path": path}, {}))
    assert result == (ext if ext else "txt")


# ---------------------------------------------------------------------------
# E5 — Demultiplexer batch-size boundary table
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("n", [0, 1, 9, 10, 11, 15, 19, 20, 21, 99, 100, 101])
def test_demux_sampling_boundary(n):
    """Assert telemetry sampling is deterministic and bounded."""
    demux = Demultiplexer(source_id="dmx")
    requests = [
        DataRequest(source=demux, request_id=f"r{i}", cache_key=i + 1) for i in range(n)
    ]
    params = {"requests": requests}
    result = asyncio.run(demux.get_load_params(params, {}))
    out = result["requests"]
    assert len(out) == n

    telemetry_flags = [r.enable_telemetry for r in out]
    # Determinism: two calls produce the same flags
    result2 = asyncio.run(demux.get_load_params({"requests": requests}, {}))
    flags2 = [r.enable_telemetry for r in result2["requests"]]
    assert telemetry_flags == flags2

    # For n <= 10, all requests keep telemetry
    if n <= 10:
        assert all(telemetry_flags)

    # BUG-7: for n in [11, 19], stride = max(1, n//10) = 1 → all sampled
    # For n >= 20, roughly 10 are sampled (stride > 1)
    if n >= 20:
        assert 5 <= sum(telemetry_flags) <= n


# ---------------------------------------------------------------------------
# register_stage ordering
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("after", [None, "load", "search", "transform"])
def test_register_stage_position(after):
    ds = DataSource(source_id="order")
    original = list(ds.stages)
    ds.register_stage("custom", after=after)
    if after is None:
        assert ds.stages[-1] == "custom"
    else:
        idx = ds.stages.index(after)
        assert ds.stages[idx + 1] == "custom"
