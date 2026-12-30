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
from tests.management.conftest import make_req, TinySource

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
        result = await m.run_pipeline(pid)
        return m.pipelines[pid], result

    state, result = asyncio.run(_run())
    assert state.status == PipelineStatus.COMPLETED
    assert result == "ok"
    assert state.result is None  # results are not retained by default
    assert state.node_states["t"].status == NodeStatus.COMPLETED
    assert "result" not in state.node_states["t"].metadata
    assert pid not in m._tasks  # completed Tasks are not manager-retained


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
    assert state.node_states["t"].status == NodeStatus.CANCELLED
    assert state.cancelled_nodes == 1
    assert pid not in m._tasks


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
# Result lifetime / debugging
# ---------------------------------------------------------------------------


def test_capture_and_take_pipeline_result(tiny_source):
    m = PipelineManager(capture_results=True)
    pid = m.register_pipeline(make_req(tiny_source, request_id="debug"))

    async def _run():
        task = m.start_pipeline(pid)
        assert await task == "ok"

    asyncio.run(_run())
    state = m.pipelines[pid]
    assert state.result_available is True
    assert state.result == "ok"
    assert "result" not in state.to_dict()
    assert m.take_pipeline_result(pid) == "ok"
    assert state.result is None
    assert state.result_available is False
    with pytest.raises(ValueError, match="No retained result"):
        m.take_pipeline_result(pid)


def test_capture_can_be_enabled_for_one_run(tiny_source):
    m = PipelineManager()
    pid = m.register_pipeline(make_req(tiny_source, request_id="debug-one-run"))

    async def _run():
        await m.run_pipeline(pid, capture_result=True)

    asyncio.run(_run())
    assert m.take_pipeline_result(pid) == "ok"


# ---------------------------------------------------------------------------
# DAG validation / lifecycle cleanup
# ---------------------------------------------------------------------------


def test_register_pipeline_rejects_duplicate_pipeline_id(tiny_source):
    m = PipelineManager()
    m.register_pipeline(make_req(tiny_source, request_id="same"))
    with pytest.raises(ValueError, match="already registered"):
        m.register_pipeline(make_req(tiny_source, request_id="same"))


def test_dependency_cycle_is_rejected(tiny_source):
    m = PipelineManager()
    a = make_req(tiny_source, request_id="a")
    b = make_req(tiny_source, request_id="b", deps=[a])
    a.dependency_requirements.append(b)

    with pytest.raises(ValueError, match="Dependency cycle"):
        m.register_pipeline(a)
    assert "a" not in m.pipelines
    assert "a" not in m._requests


def test_remove_pipeline_releases_manager_references(tiny_source):
    m = PipelineManager()
    pid = m.register_pipeline(make_req(tiny_source, request_id="remove-me"))
    assert pid in m._requests
    m.remove_pipeline(pid)
    assert pid not in m.pipelines
    assert pid not in m._requests
    with pytest.raises(ValueError, match="not found"):
        m.get_pipeline_status(pid)


def test_remove_running_pipeline_is_rejected(tiny_source):
    class SlowSource(TinySource):
        async def fetch(self, req):
            await asyncio.sleep(1)
            return "ok"

    m = PipelineManager()
    pid = m.register_pipeline(make_req(SlowSource(), request_id="busy"))

    async def _run():
        m.start_pipeline(pid)
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="still running"):
            m.remove_pipeline(pid)
        await m.cancel_pipeline(pid)

    asyncio.run(_run())


def test_cancel_before_task_first_step_finalizes_pipeline(tiny_source):
    m = PipelineManager()
    pid = m.register_pipeline(make_req(tiny_source, request_id="immediate-cancel"))

    async def _run():
        task = m.start_pipeline(pid)
        task.cancel("immediate cancel")
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)  # allow the done callback to run

    asyncio.run(_run())
    state = m.pipelines[pid]
    assert state.status == PipelineStatus.CANCELLED
    assert state.node_states[pid].status == NodeStatus.CANCELLED
    assert state.cancelled_nodes == 1
    assert pid not in m._tasks
    assert pid not in m._observers


def test_retry_resets_failed_and_skipped_nodes(tiny_source):
    class FlakySource(TinySource):
        def __init__(self):
            super().__init__()
            self.should_fail = True

        async def fetch(self, req):
            from suze.meta.observe import get_observer

            observer = get_observer()
            if observer:
                observer.node_started(req)
            if self.should_fail:
                exc = RuntimeError("first attempt fails")
                if observer:
                    observer.node_failed(req, exc)
                raise exc
            if observer:
                observer.node_completed(req, "recovered")
            return "recovered"

    source = FlakySource()
    m = PipelineManager()
    pid = m.register_pipeline(make_req(source, request_id="retry"))

    async def _run():
        await m.run_pipeline(pid)
        assert m.pipelines[pid].status == PipelineStatus.FAILED
        source.should_fail = False
        return await m.run_pipeline(pid)

    assert asyncio.run(_run()) == "recovered"
    state = m.pipelines[pid]
    assert state.status == PipelineStatus.COMPLETED
    assert state.node_states[pid].status == NodeStatus.COMPLETED
    assert state.failed_nodes == 0
    assert state.completed_nodes == 1


# ---------------------------------------------------------------------------
# Observer / snapshot consistency
# ---------------------------------------------------------------------------


def test_listener_snapshots_cannot_mutate_state_or_other_listeners(tiny_source):
    m = PipelineManager()
    recorded = []

    def mutating_listener(pid, snapshot):
        snapshot["metadata"]["stages"].append("corrupted")
        snapshot["execution_order"][0].append("corrupted")
        snapshot["node_summary"]["snapshot"]["dependencies"].append("corrupted")

    def recording_listener(pid, snapshot):
        recorded.append(snapshot)

    m.register_status_listener(mutating_listener)
    m.register_status_listener(recording_listener)
    pid = m.register_pipeline(make_req(tiny_source, request_id="snapshot"))

    state = m.pipelines[pid]
    assert "corrupted" not in state.metadata["stages"]
    assert "corrupted" not in state.execution_order[0]
    assert "corrupted" not in state.node_states[pid].dependencies
    assert "corrupted" not in recorded[-1]["metadata"]["stages"]


def test_status_listener_can_unsubscribe(tiny_source):
    m = PipelineManager()
    events = []
    callback = lambda pid, snapshot: events.append(pid)
    unsubscribe = m.register_status_listener(callback)
    unsubscribe()
    m.register_pipeline(make_req(tiny_source, request_id="no-listener"))
    assert events == []
    assert m.unregister_status_listener(callback) is False


def test_node_failure_callback_is_idempotent(tiny_source):
    from suze.management.manage import PipelineObserver

    m = PipelineManager()
    pid = m.register_pipeline(make_req(tiny_source, request_id="failure-once"))
    observer = PipelineObserver(m, pid)
    request = m._requests[pid][pid]
    error = RuntimeError("once")
    observer.node_failed(request, error)
    observer.node_failed(request, error)
    assert m.pipelines[pid].failed_nodes == 1
    assert m.pipelines[pid].node_states[pid].status == NodeStatus.FAILED


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Without node_failed callbacks, a propagated exception cannot be "
        "attributed reliably when multiple independent RUNNING frontier nodes "
        "are active"
    ),
)
def test_uninstrumented_failure_with_multiple_running_nodes_is_attributed():
    """Documents the ambiguity when multiple independent fetches are active."""
    from types import SimpleNamespace
    from suze.meta.observe import get_observer

    class FakeRequest:
        def __init__(self, request_id):
            self.request_id = request_id
            self.source = SimpleNamespace(source_id=request_id)
            self.stages = {}
            self.dependency_requirements = []

        def validate(self):
            return None

        def __hash__(self):
            return hash(self.request_id)

        async def fetch(self):
            observer = get_observer()
            observer.node_started(left)
            observer.node_started(right)
            raise RuntimeError("ambiguous source")

    class LeafRequest(FakeRequest):
        async def fetch(self):
            return None

    left = LeafRequest("left")
    right = LeafRequest("right")
    tail = FakeRequest("tail")
    tail.dependency_requirements = [left, right]

    # Replace the tail request's fetch with an operation that simulates two
    # concurrent in-flight DAG nodes before propagating an unreported error.
    async def failing_fetch():
        observer = get_observer()
        observer.node_started(left)
        observer.node_started(right)
        raise RuntimeError("ambiguous source")

    tail.fetch = failing_fetch
    manager = PipelineManager()
    pipeline_id = manager.register_pipeline(tail)

    async def _run():
        await manager.run_pipeline(pipeline_id)

    asyncio.run(_run())
    assert any(
        node.status == NodeStatus.FAILED
        for node in manager.pipelines[pipeline_id].node_states.values()
    )


def test_visualization_data_is_detached_from_manager_state(tiny_source):
    manager = PipelineManager()
    pipeline_id = manager.register_pipeline(
        make_req(tiny_source, request_id="visualization-copy")
    )
    visualization = manager.get_pipeline_visualization_data(pipeline_id)
    visualization["timeline"][0]["nodes"].append("mutated")
    assert "mutated" not in manager.pipelines[pipeline_id].execution_order[0]


def test_request_ids_are_scoped_per_pipeline(tiny_source):
    manager = PipelineManager()
    shared_a = make_req(tiny_source, request_id="shared")
    shared_b = make_req(tiny_source, request_id="shared")
    pipeline_a = manager.register_pipeline(
        make_req(tiny_source, request_id="tail-a", deps=[shared_a])
    )
    pipeline_b = manager.register_pipeline(
        make_req(tiny_source, request_id="tail-b", deps=[shared_b])
    )
    assert manager._requests[pipeline_a]["shared"] is shared_a
    assert manager._requests[pipeline_b]["shared"] is shared_b
