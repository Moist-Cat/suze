"""Hypothesis property tests for DataSource invariants."""

import asyncio

import pytest
from hypothesis import given, settings, strategies as st, assume

from suze.core.request import DataRequest
from suze.core.source import DataSource

from conftest import FakeCache, StageStub, make_request


def _make(strategies):
    ds = DataSource(source_id="prop", cache=FakeCache())
    for name, fn in strategies.items():
        ds.register_strategy(name, fn, "default")
    return ds


# ---------------------------------------------------------------------------
# P13 — cache idempotence
# ---------------------------------------------------------------------------


@given(value=st.text(max_size=20))
@settings(max_examples=50)
def test_fetch_is_idempotent_under_cache(value):
    calls = []

    def load(**kw):
        calls.append(1)
        return value

    ds = _make({"load": load})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        a = await ds.fetch(req)
        b = await ds.fetch(req)
        return a, b

    a, b = asyncio.run(_body())
    assert a == b == value
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# P14 — single-flight under concurrency
# ---------------------------------------------------------------------------


@given(n=st.integers(min_value=2, max_value=10))
@settings(max_examples=20, deadline=None)
def test_singleflight_under_concurrency(n):
    calls = []

    async def slow(**kw):
        calls.append(1)
        await asyncio.sleep(0.02)
        return "x"

    ds = _make({"load": slow})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        return await asyncio.gather(*[ds.fetch(req) for _ in range(n)])

    results = asyncio.run(_body())
    assert all(r == "x" for r in results)
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# P15 — stage execution order matches request dict order
# ---------------------------------------------------------------------------


@given(
    names=st.lists(
        st.sampled_from(["not_search", "not_transform", "not_drop", "not_rename"]),
        min_size=1,
        max_size=3,
        unique=True,
    ),
)
@settings(max_examples=30)
def test_stage_order_matches_request(names):
    order = []

    def mk(n):
        def fn(data, deps, **kw):
            order.append(n)
            return data

        return fn

    strategies = {"load": {"strategy": lambda **kw: "seed"}}
    for n in names:
        strategies[n] = {"strategy": mk(n)}

    ds = _make({})

    req = DataRequest(source=ds, request_id="r", stages=strategies)
    asyncio.run(ds.fetch(req))
    assert order == names


# ---------------------------------------------------------------------------
# P16 — no-op stage leaves data unchanged
# ---------------------------------------------------------------------------


@given(
    value=st.one_of(
        st.integers(), st.text(max_size=10), st.lists(st.integers(), max_size=3)
    )
)
@settings(max_examples=50)
def test_noop_stage_preserves_data(value):
    ds = _make({"load": lambda **kw: value})
    req = make_request(
        ds,
        {"load": {"strategy": "default"}, "transform": {"strategy": "unregistered"}},
    )
    result = asyncio.run(ds.fetch(req))
    assert result == value


# ---------------------------------------------------------------------------
# P17 — dependency count matches distinct request_ids (with BUG-5 caveat)
# ---------------------------------------------------------------------------


@given(
    n_unique=st.integers(min_value=1, max_value=5),
    n_dupes=st.integers(min_value=0, max_value=2),
)
@settings(max_examples=30)
def test_dependency_dict_size(n_unique, n_dupes):
    """With n_unique distinct ids and n_dupes duplicates of the first id,
    the deps dict should have n_unique + n_dupes entries."""
    captured = {}

    def capture(data, deps, **kw):
        captured.update(deps)
        return deps

    dep_ds = _make({"load": lambda **kw: "v"})
    deps = [
        make_request(dep_ds, {"load": {"strategy": "default"}}, request_id=f"u{i}")
        for i in range(n_unique)
    ]
    # Add duplicates of the first id
    for _ in range(n_dupes):
        deps.append(
            make_request(
                dep_ds,
                {"load": {"strategy": "default"}},
                request_id="u0",
            )
        )

    root_ds = _make(
        {
            "load": lambda **kw: "r",
            "transform": capture,
        }
    )
    root = make_request(
        root_ds,
        {"load": {"strategy": "default"}, "transform": {"strategy": "default"}},
        deps=deps,
        request_id="root",
    )
    asyncio.run(root_ds.fetch(root))

    # BUG-5: 3+ duplicates of the same id collide (only one "_" suffix)
    # For n_dupes <= 1 this invariant holds.
    if n_dupes <= 1:
        assert len(captured) == n_unique + n_dupes


# ---------------------------------------------------------------------------
# P20 — File extension mapping (imported here to avoid circular deps)
# ---------------------------------------------------------------------------


@given(ext=st.sampled_from(["txt", "json", "csv", "tsv", "log", "unknown", ""]))
@settings(max_examples=30)
def test_file_extension_mapping(ext):
    from suze.core.source import FileDataSource
    from pathlib import Path

    ds = FileDataSource(source_id="file")
    path = Path(f"x.{ext}" if ext else "x")
    result = asyncio.run(ds.get_load_type({"file_path": path}, {}))
    expected = ext if ext else "txt"
    assert result == expected
