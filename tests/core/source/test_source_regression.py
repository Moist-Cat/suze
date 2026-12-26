"""Unit regression tests for DataSource happy paths, edge cases,
concurrency (single-flight), and observer lifecycle.
"""

import asyncio
import inspect

import pytest
from unittest.mock import patch

from suze.core.request import DataRequest
from suze.core.source import DataSource

from conftest import (
    FakeCache,
    FakeSession,
    StageStub,
    RecordingObserver,
    make_request,
)


# ---------------------------------------------------------------------------
# Basic fetch
# ---------------------------------------------------------------------------


def test_single_load_stage(make_ds):
    ds = make_ds(strategies={"load": lambda **kw: "hello"})
    result = asyncio.run(ds.fetch({"load": {"strategy": "default"}}))
    assert result == "hello"


def test_two_stage_pipeline(make_ds):
    ds = make_ds(
        strategies={
            "load": lambda **kw: "initial",
            "transform": lambda data, deps, **kw: data + "_done",
        }
    )
    result = asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default"},
                "transform": {"strategy": "default"},
            }
        )
    )
    assert result == "initial_done"


def test_stage_absent_from_request_is_noop(make_ds):
    """Invariant J8: missing stage = no-op."""
    ds = make_ds(
        strategies={
            "load": lambda **kw: "ok",
            "transform": lambda data, deps, **kw: data + "_x",
        }
    )
    result = asyncio.run(ds.fetch({"load": {"strategy": "default"}}))
    assert result == "ok"


def test_stage_with_params_but_no_strategy_raises(make_ds):
    """Invariant J9: parameters without resolvable strategy → ValueError."""
    ds = make_ds(strategies={"load": lambda **kw: "ok"})
    with pytest.raises(ValueError, match="no strategy set"):
        asyncio.run(
            ds.fetch(
                {
                    "load": {"strategy": "unregistered", "parameters": {"x": 1}},
                }
            )
        )


def test_stage_without_params_and_no_strategy_is_noop(make_ds):
    """Invariant J9: no params + no strategy = pass-through."""
    ds = make_ds(strategies={"load": lambda **kw: "ok"})
    result = asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default"},
                "transform": {"strategy": "unregistered"},
            }
        )
    )
    assert result == "ok"


def test_async_load_is_awaited(make_ds):
    async def async_load(**kw):
        return "async-loaded"

    ds = make_ds(strategies={"load": async_load})
    result = asyncio.run(ds.fetch({"load": {"strategy": "default"}}))
    assert result == "async-loaded"
    assert not inspect.iscoroutine(result)


def test_async_pipe_is_awaited(make_ds):
    """Invariant J10: async pipe is awaited."""

    async def async_pipe(data, deps, **kw):
        return data + "_piped"

    ds = make_ds(
        strategies={
            "load": lambda **kw: "start",
            "pipe": async_pipe,
        }
    )
    result = asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default"},
                "pipe": {"strategy": "default"},
            }
        )
    )
    assert result == "start_piped"


def test_load_receives_kwargs_only(make_ds):
    captured = {}

    def load(**kw):
        captured.update(kw)
        return "ok"

    ds = make_ds(strategies={"load": load})
    asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default", "parameters": {"a": 1, "b": 2}},
            }
        )
    )
    assert captured == {"a": 1, "b": 2}


def test_transform_receives_data_and_deps(make_ds):
    captured = {}

    def transform(data, deps, **kw):
        captured["data"] = data
        captured["deps"] = deps
        return data

    ds = make_ds(
        strategies={
            "load": lambda **kw: "loaded",
            "transform": transform,
        }
    )
    asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default"},
                "transform": {"strategy": "default"},
            }
        )
    )
    assert captured["data"] == "loaded"
    assert captured["deps"] == {}


def test_fetch_accepts_dict_and_none(make_ds):
    """fetch(dict) → DataRequest; fetch(None) → empty request."""
    ds = make_ds(strategies={"load": lambda **kw: "ok"})
    assert asyncio.run(ds.fetch({"load": {"strategy": "default"}})) == "ok"
    assert asyncio.run(ds.fetch()) == None


def test_stage_execution_order(make_ds):
    order = []

    def mk(name):
        def fn(data, deps, **kw):
            order.append(name)
            return f"{data}+{name}"

        return fn

    ds = make_ds(
        strategies={
            "load": lambda **kw: (order.append("load"), "x")[1],
            "search": mk("search"),
            "transform": mk("transform"),
        }
    )
    asyncio.run(
        ds.fetch(
            {
                "load": {"strategy": "default"},
                "search": {"strategy": "default"},
                "transform": {"strategy": "default"},
            }
        )
    )
    assert order == ["load", "search", "transform"]


# ---------------------------------------------------------------------------
# Cache behavior
# ---------------------------------------------------------------------------


def test_cache_hit_skips_execution(make_ds):
    calls = []
    ds = make_ds(strategies={"load": lambda **kw: (calls.append(1), "ok")[1]})
    r1 = make_request(ds, {"load": {"strategy": "default"}}, request_id="r1")
    r2 = make_request(ds, {"load": {"strategy": "default"}}, request_id="r2")

    async def _body():
        a = await ds.fetch(r1)
        b = await ds.fetch(r2)
        return a, b

    a, b = asyncio.run(_body())
    assert a == b == "ok"
    assert len(calls) == 1  # second was cache hit


def test_cache_hit_does_not_resolve_dependencies(make_ds):
    """Invariant J7: cache hit short-circuits dependency resolution."""
    dep_calls = []
    dep_ds = make_ds(
        source_id="dep",
        strategies={
            "load": lambda **kw: (dep_calls.append(1), "dep")[1],
        },
    )

    ds = make_ds(
        strategies={
            "load": lambda **kw: None,  # won't be called on hit
        }
    )
    # Prime the cache with a successful fetch
    dep = make_request(dep_ds, {"load": {"strategy": "default"}}, request_id="d1")
    root = make_request(
        ds,
        {"load": {"strategy": "default"}},
        deps=[dep],
        request_id="root",
    )

    async def _body():
        await ds.fetch(root)
        # Second fetch — should be cache hit, deps should NOT re-execute
        await ds.fetch(root)

    asyncio.run(_body())
    assert len(dep_calls) == 1


# ---------------------------------------------------------------------------
# Single-flight deduplication
# ---------------------------------------------------------------------------


def test_singleflight_executes_once(make_ds):
    """Invariant J2: concurrent identical requests → one execution."""
    calls = []

    async def slow_load(**kw):
        calls.append(1)
        await asyncio.sleep(0.05)
        return "slow"

    ds = make_ds(strategies={"load": slow_load})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        return await asyncio.gather(*[ds.fetch(req) for _ in range(5)])

    results = asyncio.run(_body())
    assert all(r == "slow" for r in results)
    assert len(calls) == 1


def test_singleflight_failure_propagates_to_waiters(make_ds):
    """Invariant J4: leader exception reaches all waiters."""

    async def boom(**kw):
        await asyncio.sleep(0.05)
        raise RuntimeError("boom")

    ds = make_ds(strategies={"load": boom})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        return await asyncio.gather(
            *[ds.fetch(req) for _ in range(5)],
            return_exceptions=True,
        )

    results = asyncio.run(_body())
    for r in results:
        assert isinstance(r, RuntimeError)
        assert str(r) == "boom"


def test_singleflight_leader_cancellation_cancels_waiters(make_ds):
    """Invariant J5: leader cancel → waiter cancel."""

    async def slow(**kw):
        await asyncio.sleep(1.0)  # long enough
        return "never"

    ds = make_ds(strategies={"load": slow})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        leader = asyncio.create_task(ds.fetch(req))
        waiter = asyncio.create_task(ds.fetch(req))
        await asyncio.sleep(0.05)  # let both enter single-flight
        leader.cancel()
        leader_exc = None
        waiter_exc = None
        try:
            await leader
        except asyncio.CancelledError as e:
            leader_exc = e
        try:
            await waiter
        except asyncio.CancelledError as e:
            waiter_exc = e
        return leader_exc, waiter_exc

    leader_exc, waiter_exc = asyncio.run(_body())
    assert isinstance(leader_exc, asyncio.CancelledError)
    assert isinstance(waiter_exc, asyncio.CancelledError)


def test_singleflight_leader_failure_cleans_inflight(make_ds):
    """Invariant J3: _inflight is empty after failure."""

    async def boom(**kw):
        raise RuntimeError("boom")

    ds = make_ds(strategies={"load": boom})
    req = make_request(ds, {"load": {"strategy": "default"}})

    async def _body():
        with pytest.raises(RuntimeError):
            await ds.fetch(req)
        return len(ds._inflight)

    remaining = asyncio.run(_body())
    assert remaining == 0


# ---------------------------------------------------------------------------
# Dependencies
# ---------------------------------------------------------------------------


def test_dependencies_resolved_and_keyed_by_id(make_ds):
    """Invariant J6: deps dict keyed by request_id."""
    captured = {}

    def capture(data, deps, **kw):
        captured.update(deps)
        return deps

    dep_ds = make_ds(source_id="dep", strategies={"load": lambda **kw: "dep-value"})
    dep1 = make_request(dep_ds, {"load": {"strategy": "default"}}, request_id="d1")
    dep2 = make_request(dep_ds, {"load": {"strategy": "default"}}, request_id="d2")

    root_ds = make_ds(
        strategies={
            "load": lambda **kw: "root-load",
            "transform": capture,
        }
    )
    root = make_request(
        root_ds,
        {"load": {"strategy": "default"}, "transform": {"strategy": "default"}},
        deps=[dep1, dep2],
        request_id="root",
    )
    asyncio.run(root_ds.fetch(root))
    assert captured == {"d1": "dep-value", "d2": "dep-value"}


def test_dependencies_resolve_concurrently(make_ds):
    """Invariant J6: TaskGroup executes deps concurrently."""
    started = []

    async def slow(**kw):
        started.append(1)
        await asyncio.sleep(0.05)
        return "x"

    dep_ds = make_ds(source_id="dep", strategies={"load": slow})
    deps = [
        make_request(dep_ds, {"load": {"strategy": "default"}}, request_id=f"d{i}")
        for i in range(3)
    ]
    root_ds = make_ds(strategies={"load": lambda **kw: "ok"})
    root = make_request(
        root_ds,
        {"load": {"strategy": "default"}},
        deps=deps,
        request_id="root",
    )

    async def _body():
        await root_ds.fetch(root)

    import time

    start = time.time()
    asyncio.run(_body())
    elapsed = time.time() - start
    # 3 deps × 50ms each concurrently ≈ 50ms, not 150ms
    assert elapsed < 0.15
    assert len(started) == 1
    # cache hit * 2
    assert len(dep_ds.cache.get_calls) == 3


# ---------------------------------------------------------------------------
# Observers
# ---------------------------------------------------------------------------


def test_observer_lifecycle_happy_path(make_ds):
    obs = RecordingObserver()
    ds = make_ds(strategies={"load": lambda **kw: "ok"})
    req = make_request(ds, {"load": {"strategy": "default"}}, request_id="r1")

    with patch("suze.core.source.get_observer", return_value=obs):
        asyncio.run(ds.fetch(req))

    names = [e[0] for e in obs.events]
    assert "before_node" in names
    assert "node_started" in names
    assert "node_completed" in names
    # Order: before_node must precede node_started
    assert names.index("before_node") < names.index("node_started")


def test_observer_cache_hit_event(make_ds):
    obs = RecordingObserver()
    ds = make_ds(strategies={"load": lambda **kw: "ok"})
    req = make_request(ds, {"load": {"strategy": "default"}}, request_id="r1")

    with patch("suze.core.source.get_observer", return_value=obs):
        asyncio.run(ds.fetch(req))  # miss
        asyncio.run(ds.fetch(req))  # hit

    events = [(e[0], e[1]) for e in obs.events]
    assert ("before_node", "r1") in events
    assert ("cache_hit", "r1") in events


def test_observer_failure_event(make_ds):
    obs = RecordingObserver()

    async def boom(**kw):
        raise RuntimeError("boom")

    ds = make_ds(strategies={"load": boom})
    req = make_request(ds, {"load": {"strategy": "default"}}, request_id="r1")

    with patch("suze.core.source.get_observer", return_value=obs):
        with pytest.raises(RuntimeError):
            asyncio.run(ds.fetch(req))

    failures = [e for e in obs.events if e[0] == "node_failed"]
    assert any(e[1] == "r1" and e[2] == "RuntimeError" for e in failures)


# ---------------------------------------------------------------------------
# Source hashing / identity
# ---------------------------------------------------------------------------


def test_source_hash_stable():
    ds1 = DataSource(source_id="stable")
    ds2 = DataSource(source_id="stable")
    assert hash(ds1) == hash(ds2)


def test_source_str_does_not_leak_id():
    """__str__ must be ``<ClassName>`` — not include source_id."""
    ds = DataSource(source_id="secret-id")
    assert str(ds) == "<DataSource>"
    assert repr(ds) == "<DataSource>"


# ---------------------------------------------------------------------------
# register_stage
# ---------------------------------------------------------------------------


def test_register_stage_inserts_after():
    ds = DataSource(source_id="order")
    ds.register_stage("enrich", after="load")
    assert ds.stages.index("enrich") == ds.stages.index("load") + 1


def test_register_stage_appends_by_default():
    ds = DataSource(source_id="order")
    n = len(ds.stages)
    ds.register_stage("extra")
    assert ds.stages[-1] == "extra"
    assert len(ds.stages) == n + 1
