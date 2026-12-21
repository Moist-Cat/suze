"""Tests for manage.py — DAG building, execution, control, and observer."""

import asyncio

import pytest

from suze.core.request import DataRequest
from suze.management.manage import (
    NodeStatus,
    PipelineManager,
    PipelineStatus,
    sync_run,
)

from conftest import TinySource, make_req


# ---------------------------------------------------------------------------
# register_pipeline — DAG structure
# ---------------------------------------------------------------------------

def test_register_pipeline_single_node(tiny_source):
    m = PipelineManager()
    tail = make_req(tiny_source, request_id="t")
    pid = m.register_pipeline(tail)
    assert pid == "t"
    state = m.pipelines[pid]
    assert state.total_nodes == 1
    assert set(state.node_states) == {"t"}


def test_register_pipeline_with_deps(tiny_source):
    m = PipelineManager()
    d1 = make_req(tiny_source, request_id="d1")
    d2 = make_req(tiny_source, request_id="d2")
    tail = make_req(tiny_source, request_id="t", deps=[d1, d2])
    pid = m.register_pipeline(tail)
    state = m.pipelines[pid]
    assert set(state.node_states) == {"t", "d1", "d2"}


def test_register_pipeline_dedupes_shared_dep(tiny_source):
    """diamond: t -> d1, t -> d2, d1 -> shared, d2 -> shared."""
    m = PipelineManager()
    shared = make_req(tiny_source, request_id="shared")
    d1 = make_req(tiny_source, request_id="d1", deps=[shared])
    d2 = make_req(tiny_source, request_id="d2", deps=[shared])
    tail = make_req(tiny_source, request_id="t", deps=[d1, d2])
    pid = m.register_pipeline(tail)
    state = m.pipelines[pid]
    assert set(state.node_states) == {"t", "d1", "d2", "shared"}
    assert state.total_nodes == 4


def test_execution_levels_diamond(tiny_source):
    """shared at level 0; d1/d2 at level 1; t at level 2."""
    m = PipelineManager()
    shared = make_req(tiny_source, request_id="shared")
    d1 = make_req(tiny_source, request_id="d1", deps=[shared])
    d2 = make_req(tiny_source, request_id="d2", deps=[shared])
    tail = make_req(tiny_source, request_id="t", deps=[d1, d2])
    pid = m.register_pipeline(tail)
    levels = m.pipelines[pid].execution_order
    assert set(levels[0]) == {"shared"}
    assert set(levels[1]) == {"d1", "d2"}
    assert set(levels[2]) == {"t"}


# ---------------------------------------------------------------------------
# run_pipeline / status
# ---------------------------------------------------------------------------

def test_run_pipeline_completes(tiny_source):
    m = PipelineManager()
    pid = m.register_pipeline(make_req(tiny_source, request_id="t"))

    async def _run():
        await m.run_pipeline(pid)
        return m.pipelines[pid]

    state = asyncio.run(_run())
    assert state.status == PipelineStatus.COMPLETED
    assert state.result == "ok"
    assert state.node_states["t"].status == NodeStatus.COMPLETED


def test_run_pipeline_propagates_failure(tiny_source):
    class BoomSource(TinySource):
        async def fetch(self, req):
            obs = self._observer(req)
            if obs:
                obs.node_started(req)
                obs.node_failed(req, RuntimeError("boom"))
            raise RuntimeError("boom")

        def _observer(self, req):
            from suze.meta.observe import get_observer
            return get_observer()

    m = PipelineManager()
    boom = BoomSource()
    pid = m.register_pipeline(make_req(boom, request_id="t"))

    async def _run():
        await m.run_pipeline(pid)
        return m.pipelines[pid]

    state = asyncio.run(_run())
    assert state.status == PipelineStatus.FAILED
    assert "boom" in (state.error or "")


# ---------------------------------------------------------------------------
# pause / resume / cancel
# ---------------------------------------------------------------------------

def test_pause_requires_running(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    with pytest.raises(ValueError, match="not running"):
        m.pause_pipeline("t")


def test_resume_requires_running(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    with pytest.raises(ValueError, match="not running"):
        m.resume_pipeline("t")


def test_cancel_pipeline_sets_status(tiny_source):
    class SlowSource(TinySource):
        async def fetch(self, req):
            from suze.meta.observe import get_observer
            obs = get_observer()
            if obs:
                await obs.before_node(req)
                obs.node_started(req)
            await asyncio.sleep(5)  # long enough to be cancelled
            return "never"

    m = PipelineManager()
    slow = SlowSource()
    pid = m.register_pipeline(make_req(slow, request_id="t"))

    async def _run():
        m.start_pipeline(pid)
        await asyncio.sleep(0.05)
        await m.cancel_pipeline(pid, "test cancel")
        return m.pipelines[pid]

    state = asyncio.run(_run())
    assert state.status == PipelineStatus.CANCELLED
    assert "test cancel" in (state.error or "")


def test_cancel_nonexistent_is_noop():
    m = PipelineManager()
    asyncio.run(m.cancel_pipeline("nope", "r"))  # no raise


# ---------------------------------------------------------------------------
# Status listeners
# ---------------------------------------------------------------------------

def test_status_listener_called_on_register(tiny_source):
    m = PipelineManager()
    events = []
    m.register_status_listener(lambda pid, snap: events.append((pid, snap)))
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    assert any(pid == "t" for pid, _ in events)


def test_status_listener_exception_is_swallowed(tiny_source):
    """A broken listener must not break registration."""

    def bad(pid, snap):
        raise RuntimeError("boom")

    m = PipelineManager()
    m.register_status_listener(bad)
    m.register_pipeline(make_req(tiny_source, request_id="t"))  # no raise


# ---------------------------------------------------------------------------
# get_* introspection
# ---------------------------------------------------------------------------

def test_get_pipeline_status(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    d = m.get_pipeline_status("t")
    assert d["pipeline_id"] == "t"
    assert "progress" in d
    assert "node_summary" in d


def test_get_pipeline_status_missing_raises():
    m = PipelineManager()
    with pytest.raises(ValueError, match="not found"):
        m.get_pipeline_status("nope")


def test_visualization_data(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    d = m.get_pipeline_visualization_data("t")
    assert d["pipeline_id"] == "t"
    assert d["nodes"]
    assert d["edges"] == []
    assert d["timeline"]


def test_node_details(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    d = m.get_node_details("t", "t")
    assert d["pipeline_id"] == "t"
    assert d["pipeline_status"] == "created"


def test_node_details_missing_node_raises(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="t"))
    with pytest.raises(ValueError, match="not found"):
        m.get_node_details("t", "nope")


# ---------------------------------------------------------------------------
# sync_run — blocking convenience
# ---------------------------------------------------------------------------

def test_sync_run_happy_path(tiny_source):
    req = make_req(tiny_source, request_id="t")
    assert sync_run(req) == "ok"


def test_sync_run_failure_raises():
    class Boom(TinySource):
        async def fetch(self, req):
            raise RuntimeError("nope")

    req = make_req(Boom(), request_id="t")
    with pytest.raises(RuntimeError, match="nope"):
        sync_run(req)


# ---------------------------------------------------------------------------
# Cache analysis
# ---------------------------------------------------------------------------

def test_analyze_cache_marks_cached_tail(tiny_source):
    """If the tail request is cached, node is COMPLETED+cached at register."""
    m = PipelineManager()
    tail = make_req(tiny_source, request_id="t")
    tiny_source.cache.set(hash(tail), "cached-value")

    pid = m.register_pipeline(tail)
    node = m.pipelines[pid].node_states["t"]
    assert node.status == NodeStatus.COMPLETED
    assert node.metadata.get("cached") is True


def test_analyze_cache_marks_cached_dep_and_its_deps_skipped(tiny_source):
    """If a dep is cached, its own deps become SKIPPED."""
    m = PipelineManager()
    grand = make_req(tiny_source, request_id="grand")
    dep = make_req(tiny_source, request_id="dep", deps=[grand])
    tail = make_req(tiny_source, request_id="t", deps=[dep])
    tiny_source.cache.set(hash(dep), "dep-value")

    pid = m.register_pipeline(tail)
    states = m.pipelines[pid].node_states
    assert states["dep"].status == NodeStatus.COMPLETED
    assert states["grand"].status == NodeStatus.SKIPPED
