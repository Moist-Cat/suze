"""Known-bug tests for source.py, all strict xfail.

Each test documents a concrete defect and will XPASS (failing the suite)
when the bug is fixed — forcing review.
"""

import asyncio
from pathlib import Path

import pytest

from suze.core.request import DataRequest
from suze.core.source import (
    DataSource,
    FileDataSource,
    Demultiplexer,
)

from conftest import FakeCache, StageStub, make_request


@pytest.mark.xfail(
    strict=True,
    reason="BUG-1: FileDataSource.get_search_type returns 'text' for "
    "txt/log files, but only 'linear'/'binary'/'default' are "
    "registered — natural txt search raises ValueError when "
    "params are supplied.",
)
def test_file_txt_search_with_params(tmp_path):
    p = tmp_path / "data.txt"
    p.write_text("hello\nworld\nhello again", encoding="utf-8")
    ds = FileDataSource(source_id="file")

    async def _body():
        return await ds.fetch(
            {
                "load": {"parameters": {"file_path": p}},
                "search": {"parameters": {"pattern": "hello"}},
            }
        )

    asyncio.run(_body())  # Currently raises ValueError


@pytest.mark.xfail(
    strict=True,
    reason="BUG-2: get_search_type reads 'file_path' from search params, "
    "but file_path is a LOAD parameter. Natural usage always "
    "falls back to 'txt', so correct strategy selection never "
    "happens.",
)
def test_file_csv_search_type_detected_from_load_params(tmp_path):
    p = tmp_path / "data.csv"
    p.write_text("a,b\n1,2\n3,4", encoding="utf-8")
    ds = FileDataSource(source_id="file")

    # In a correct implementation, the search stage would consult the
    # load context to see that a .csv file is being searched, and pick
    # 'binary'. As implemented, get_search_type only sees search params.
    async def _body():
        return await ds.get_search_type({}, {})

    result = asyncio.run(_body())
    assert result == "binary"  # a csv file → binary, not "text"


@pytest.mark.xfail(
    strict=True,
    reason="BUG-5: duplicate dependency request_ids are uniquified only "
    "once (suffix '_'), so 3+ duplicates of the same id collide.",
)
def test_three_duplicate_dep_ids_all_preserved():
    captured = {}

    def capture(data, deps, **kw):
        captured.update(deps)
        return deps

    dep_ds = DataSource(source_id="dep", cache=FakeCache())
    dep_ds.register_strategy("load", lambda **kw: "v", "default")

    deps = [
        make_request(dep_ds, {"load": {"strategy": "default"}}, request_id="dup")
        for _ in range(3)
    ]

    root_ds = DataSource(source_id="root", cache=FakeCache())
    root_ds.register_strategy("load", lambda **kw: "r", "default")
    root_ds.register_strategy("transform", capture, "default")

    root = make_request(
        root_ds,
        {"load": {"strategy": "default"}, "transform": {"strategy": "default"}},
        deps=deps,
        request_id="root",
    )
    asyncio.run(root_ds.fetch(root))

    # Three deps should produce three distinct entries
    assert len(captured) == 3


@pytest.mark.xfail(
    strict=True,
    reason="BUG-6: async stage functions for stages other than 'load' "
    "and 'pipe' are never awaited. A coroutine object is passed "
    "to the next stage as data.",
)
def test_async_transform_is_awaited():
    ds = DataSource(source_id="t", cache=FakeCache())

    async def async_load(**kw):
        return "initial"

    async def async_transform(data, deps, **kw):
        return "transformed"

    ds.register_strategy("load", async_load, "default")
    ds.register_strategy("transform", async_transform, "default")

    async def _body():
        return await ds.fetch(
            {
                "load": {"strategy": "default"},
                "transform": {"strategy": "default"},
            }
        )

    result = asyncio.run(_body())
    assert result == "transformed"
    # If not awaited, result is a coroutine object
    assert not asyncio.iscoroutine(result)


@pytest.mark.xfail(
    strict=True,
    reason="BUG-7: Demultiplexer.get_load_params sampling uses "
    "stride = max(1, n // 10). For n in [11, 19] this yields "
    "stride=1 → all N sub-requests keep telemetry, contradicting "
    "the docstring's 'target ~10' claim.",
)
def test_demux_telemetry_sampling_caps_at_ten():
    demux = Demultiplexer(source_id="dmx", cache=FakeCache())
    n = 15
    requests = [
        DataRequest(source=demux, request_id=f"r{i}", cache_key=i + 1) for i in range(n)
    ]
    result = asyncio.run(demux.get_load_params({"requests": requests}, {}))
    telemetry_count = sum(1 for r in result["requests"] if r.enable_telemetry)
    # Should be ~10 (roughly capped), not 15
    assert telemetry_count <= 12


# ---------------------------------------------------------------------------
# Documented quirk companions (NOT xfail)
# ---------------------------------------------------------------------------


def test_demux_sampling_actual_behavior_for_11_to_19():
    """Companion to BUG-7. Locks the current behavior.

    Delete this test together with BUG-7's xfail when the bug is fixed.
    """
    demux = Demultiplexer(source_id="dmx", cache=FakeCache())
    n = 15
    requests = [
        DataRequest(source=demux, request_id=f"r{i}", cache_key=i + 1) for i in range(n)
    ]
    result = asyncio.run(demux.get_load_params({"requests": requests}, {}))
    telemetry_count = sum(1 for r in result["requests"] if r.enable_telemetry)
    # Current (buggy) behavior: all 15 keep telemetry
    assert telemetry_count == 15
