"""Known-bug tests, all strict xfail. When fixed → XPASS → review."""

import asyncio
import time

import pytest

from suze.management.protocol import Trigger
from suze.management.scheduler import Scheduler


class FakeManager:
    def __init__(self):
        self.pipelines = {}
        self.started = []
        self.cancelled = []

    def start_pipeline(self, pid):
        self.started.append(pid)

        class _St:
            value = "completed"

        class _State:
            status = _St()

        self.pipelines[pid] = _State()

        async def _run():
            await asyncio.sleep(0.01)

        return asyncio.create_task(_run())

    async def cancel_pipeline(self, pid, reason=""):
        self.cancelled.append((pid, reason))


# ---------------------------------------------------------------------------
# M-BUG-1: remove() doesn't remove from heap
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-1: Scheduler.remove() pops from _entries but leaves the "
           "Entry in the heap. The _loop pops it and calls _dispatch anyway, "
           "so a removed pipeline can still fire.",
)
def test_removed_entry_never_dispatches():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        await s.remove("p1")
        await s.start()
        await asyncio.sleep(0.15)
        await s.stop()
        assert m.started == []

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# M-BUG-2: duplicate add → double dispatch
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-2: Scheduler.add() called twice for the same pipeline_id "
           "pushes two entries. Both fire. The old entry still references "
           "the old entry object even after _entries[pid] is replaced.",
)
def test_duplicate_add_does_not_double_dispatch():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        await s.start()
        await asyncio.sleep(0.2)
        await s.stop()
        # Only one dispatch should have happened per add — not two
        assert m.started.count("p1") <= 1

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# M-BUG-3: disable loses schedule
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-3: when _loop pops a due entry and finds it disabled, it "
           "`continue`s without re-pushing. Re-enabling via set_enabled has "
           "no effect — the entry is gone from the heap forever.",
)
def test_reenable_after_disable_reschedules():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=0.05, first_run_at=0)
        await s.set_enabled("p1", False)
        await s.start()
        await asyncio.sleep(0.15)  # loop pops disabled entry, drops it
        await s.set_enabled("p1", True)
        await asyncio.sleep(0.15)  # would fire if entry were still in heap
        await s.stop()
        assert m.started  # should have fired after re-enable

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# M-BUG-4: first_run_at uses monotonic but callers pass wall-clock
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-4: `first_run_at` is documented as a timestamp but "
           "internally compares against time.monotonic(). A caller passing "
           "time.time() (e.g. 1.7e9) never fires — next_check is astronomically "
           "larger than the monotonic clock (~1e5).",
)
def test_first_run_at_wall_clock_works():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        # Naive caller passes wall-clock time
        await s.add(
            "p1",
            trigger=Trigger.INTERVAL,
            interval=60,
            first_run_at=time.time(),
        )
        await s.start()
        await asyncio.sleep(0.2)
        await s.stop()
        assert m.started, "first_run_at=time.time() did not fire"

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# M-BUG-5: stop() doesn't await in-flight dispatch tasks
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-5: stop() cancels active pipelines but does not await "
           "in-flight _dispatch tasks. A dispatch that is blocked on "
           "CreditPool.acquire continues after stop() returns and can "
           "start a pipeline post-shutdown.",
)
def test_stop_awaits_in_flight_dispatches():
    async def _run():
        class SlowStartManager(FakeManager):
            def start_pipeline(self, pid):
                self.started.append(pid)
                return asyncio.create_task(asyncio.sleep(5))

        m = SlowStartManager()
        s = Scheduler(m, total_credits=1)
        # Fill the pool so dispatch blocks
        await s.pool.acquire(1)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        await s.start()
        await asyncio.sleep(0.05)  # dispatch is now blocked in acquire
        await s.stop()
        # Give time for the blocked acquire to fire if leaked
        await asyncio.sleep(0.1)
        # Release the pool — dispatch would now proceed
        await s.pool.release(1)
        await asyncio.sleep(0.05)
        # No dispatch should have happened after stop()
        assert m.started == []

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# M-BUG-7: cache analysis skips shared deps
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-7: _analyze_cache marks all deps of a cached node SKIPPED. "
           "If a sibling non-cached node needs the same dep, that dep is "
           "still marked SKIPPED — but it WILL be fetched when the sibling runs.",
)
def test_shared_dep_still_fetched_when_sibling_needs_it():
    from conftest import TinySource, make_req
    from suze.management.manage import PipelineManager, NodeStatus

    src = TinySource()
    m = PipelineManager()
    shared = make_req(src, request_id="shared")
    cached_dep = make_req(src, request_id="cached", deps=[shared])
    non_cached = make_req(src, request_id="live", deps=[shared])
    tail = make_req(src, request_id="t", deps=[cached_dep, non_cached])

    # Only `cached_dep` is cached
    src.cache.set(hash(cached_dep), "yes")

    pid = m.register_pipeline(tail)
    states = m.pipelines[pid].node_states
    # shared should NOT be SKIPPED — `live` still needs it
    assert states["shared"].status != NodeStatus.SKIPPED


# ---------------------------------------------------------------------------
# M-BUG-8: FAILED state persists across re-runs
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-8: start_pipeline resets failed_nodes counter but not "
           "per-node status. A node that FAILED on run 1 stays FAILED on "
           "run 2 even after the pipeline completes successfully.",
)
def test_rerun_after_failure_resets_node_status():
    from conftest import TinySource, make_req
    from suze.management.manage import PipelineManager, NodeStatus, PipelineStatus

    attempt = {"n": 0}

    class FlakySource(TinySource):
        async def fetch(self, req):
            from suze.meta.observe import get_observer
            obs = get_observer()
            attempt["n"] += 1
            if obs:
                await obs.before_node(req)
                obs.node_started(req)
            if attempt["n"] == 1:
                if obs:
                    obs.node_failed(req, RuntimeError("transient"))
                raise RuntimeError("transient")
            if obs:
                obs.node_completed(req, "ok")
            return "ok"

    src = FlakySource()
    m = PipelineManager()
    pid = m.register_pipeline(make_req(src, request_id="t"))

    async def _run():
        await m.run_pipeline(pid)
        assert m.pipelines[pid].status == PipelineStatus.FAILED
        # retry
        await m.run_pipeline(pid)
        return m.pipelines[pid]

    state = asyncio.run(_run())
    assert state.status == PipelineStatus.COMPLETED
    assert state.node_states["t"].status == NodeStatus.COMPLETED


# ---------------------------------------------------------------------------
# M-BUG-9: protocol version not validated
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-9: decode() never checks the `protocol` field. A client "
           "using protocol version 99 hits the same handlers as version 1 — "
           "no warning, no error.",
)
def test_decode_rejects_unknown_protocol():
    from suze.management.protocol import decode, encode

    bad = encode({"protocol": 99, "cmd": "ping", "args": {}})
    with pytest.raises(Exception):
        decode(bad)


# ---------------------------------------------------------------------------
# M-BUG-10: _cmd_trigger discards request_run result
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-10: _cmd_trigger discards request_run's return value "
           "(the actual status string), then re-reads summaries()[pid]. "
           "If the entry was removed concurrently, or the summary wasn't "
           "updated yet, the response is inconsistent with the run outcome.",
)
def test_trigger_returns_actual_run_status(monkeypatch, tmp_path):
    from suze.management.daemon import (
        Daemon,
        DaemonConfig,
        CoordinatorConfig,
    )
    from suze.management.scheduler import Scheduler
    from conftest import TinySource, make_req

    monkeypatch.setenv("SUZE_SOCKET", str(tmp_path / "d.sock"))

    cfg = DaemonConfig(
        socket=tmp_path / "d.sock",
        pidfile=tmp_path / "d.pid",
        socket_mode=0o600,
        coordinator_config=CoordinatorConfig(Scheduler, {}),
        max_retained_pipelines=100,
        report_interval=0,
        pipelines=[],
    )
    d = Daemon(cfg, install_signals=False)

    # Override coordinator to force a specific status
    async def fake_request_run(pid):
        return "custom-status"

    d.coordinator.request_run = fake_request_run
    d.coordinator.summaries = lambda: {"p1": {"enabled": True, "last_status": "stale"}}

    resp = asyncio.run(d._dispatch(
        {"cmd": "trigger", "args": {"pipeline_id": "p1"}, "id": "1"}
    ))
    # Should reflect the actual run outcome, not the stale summary
    assert resp["result"]["status"]["last_status"] == "custom-status"


# ---------------------------------------------------------------------------
# M-BUG-11: _resolve expects DataRequest instance, not factory
# ---------------------------------------------------------------------------

@pytest.mark.xfail(
    strict=True,
    reason="M-BUG-11: docstring says factory must be 'module:callable', but "
           "the type check uses isinstance(obj, cls) with cls=DataRequest. "
           "A factory FUNCTION that returns a DataRequest is rejected — "
           "callers must store a fully-built DataRequest at module level.",
)
def test_resolve_accepts_factory_callable():
    """A module-level factory function returning a DataRequest should work."""
    import sys
    import types

    # Create a fake module with a factory function
    mod = types.ModuleType("_fake_factory_mod_for_test")

    def make_request():
        from suze.core.request import DataRequest
        from suze.core.cache import MemCache

        class S:
            source_id = "s"
            stages = []
            regs = {}
            cache = MemCache()

        return DataRequest(source=S(), request_id="from-factory", stages={})

    mod.make_request = make_request
    sys.modules["_fake_factory_mod_for_test"] = mod
    try:
        from suze.management.daemon import _resolve_entry
        # Should accept the callable and call it
        req = _resolve_entry("_fake_factory_mod_for_test:make_request")
        assert req.request_id == "from-factory"
    finally:
        sys.modules.pop("_fake_factory_mod_for_test", None)
