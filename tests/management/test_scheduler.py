"""Tests for scheduler.py — CreditPool, Entry ordering, Scheduler dispatch."""

import asyncio
import heapq
import time

import pytest

from suze.management.protocol import Trigger
from suze.management.scheduler import CreditPool, Entry, Scheduler


# ---------------------------------------------------------------------------
# Entry — dataclass ordering (heap key is next_check)
# ---------------------------------------------------------------------------

def test_entry_orders_by_next_check():
    a = Entry(next_check=1.0, pipeline_id="a")
    b = Entry(next_check=2.0, pipeline_id="b")
    heap = [a, b]
    heapq.heapify(heap)
    assert heap[0].pipeline_id == "a"


def test_entry_other_fields_not_compared():
    """Equal next_check with different pipeline_id must not raise."""
    a = Entry(next_check=1.0, pipeline_id="a")
    b = Entry(next_check=1.0, pipeline_id="b")
    assert heapq.nsmallest(2, [a, b])  # does not raise


# ---------------------------------------------------------------------------
# CreditPool
# ---------------------------------------------------------------------------

def test_credit_pool_basic():
    async def _run():
        pool = CreditPool(total=4)
        assert pool.available == 4
        await pool.acquire(2)
        assert pool.available == 2
        await pool.release(2)
        assert pool.available == 4

    asyncio.run(_run())


def test_credit_pool_blocks_until_release():
    async def _run():
        pool = CreditPool(total=2)
        await pool.acquire(2)
        assert pool.available == 0

        async def release_later():
            await asyncio.sleep(0.05)
            await pool.release(2)

        asyncio.create_task(release_later())
        start = time.monotonic()
        await pool.acquire(2)
        elapsed = time.monotonic() - start
        assert elapsed >= 0.04
        await pool.release(2)

    asyncio.run(_run())


def test_credit_pool_timeout():
    async def _run():
        pool = CreditPool(total=1)
        await pool.acquire(1)
        with pytest.raises(asyncio.TimeoutError):
            await pool.acquire(1, timeout=0.05)
        await pool.release(1)

    asyncio.run(_run())


def test_credit_pool_cost_capped_at_total():
    """BUG-6: cost > total silently caps. Test documents current behavior."""
    async def _run():
        pool = CreditPool(total=4)
        cost = await pool.acquire(100)  # exceeds total
        assert cost == 4  # capped
        assert pool.available == 0
        await pool.release(4)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Fake manager for scheduler unit tests
# ---------------------------------------------------------------------------

class FakeManager:
    """Minimal PipelineManager stand-in."""

    def __init__(self):
        self.pipelines = {}
        self.started = []
        self.cancelled = []
        self._fail_pipeline = None

    def start_pipeline(self, pid):
        self.started.append(pid)

        class _Status:
            value = "completed"

        class _State:
            status = _Status()

        self.pipelines[pid] = _State()

        async def _run():
            if self._fail_pipeline == pid:
                raise RuntimeError("forced failure")
            await asyncio.sleep(0.01)
            return "ok"

        return asyncio.create_task(_run())

    async def cancel_pipeline(self, pid, reason=""):
        self.cancelled.append((pid, reason))


# ---------------------------------------------------------------------------
# Scheduler lifecycle
# ---------------------------------------------------------------------------

def test_scheduler_start_stop():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.start()
        assert s._task is not None
        await s.stop()
        assert s._task is None

    asyncio.run(_run())


def test_scheduler_double_start_raises():
    async def _run():
        s = Scheduler(FakeManager())
        await s.start()
        try:
            with pytest.raises(RuntimeError, match="already started"):
                await s.start()
        finally:
            await s.stop()

    asyncio.run(_run())


def test_scheduler_context_manager():
    async def _run():
        m = FakeManager()
        async with Scheduler(m) as s:
            assert s._task is not None
        assert s._task is None

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# add / remove
# ---------------------------------------------------------------------------

def test_scheduler_add_registers_entry():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60)
        assert "p1" in s._entries
        assert len(s._heap) == 1
        await s.stop()  # not started but stop is safe

    asyncio.run(_run())


def test_scheduler_cron_requires_croniter():
    """If croniter is absent, CRON trigger must raise at add()."""
    from suze.management import scheduler as sched_mod

    if sched_mod.croniter is not None:
        pytest.skip("croniter is installed; skipping absence test")

    async def _run():
        s = Scheduler(FakeManager())
        with pytest.raises(RuntimeError, match="croniter"):
            await s.add("p1", trigger=Trigger.CRON, cron="* * * * *")

    asyncio.run(_run())


def test_scheduler_set_enabled_unknown_raises():
    async def _run():
        s = Scheduler(FakeManager())
        with pytest.raises(KeyError):
            await s.set_enabled("nope", True)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Dispatch — integration with FakeManager
# ---------------------------------------------------------------------------

def test_scheduler_dispatches_due_entry():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        await s.start()
        await asyncio.sleep(0.2)
        await s.stop()
        assert "p1" in m.started

    asyncio.run(_run())


def test_scheduler_request_run_direct():
    async def _run():
        m = FakeManager()
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        status = await s.request_run("p1")
        assert status == "completed"
        assert m.started == ["p1"]
        await s.stop()

    asyncio.run(_run())


def test_scheduler_request_run_unknown_raises():
    async def _run():
        s = Scheduler(FakeManager())
        with pytest.raises(KeyError):
            await s.request_run("nope")
        await s.stop()

    asyncio.run(_run())


def test_scheduler_request_run_failure():
    async def _run():
        m = FakeManager()
        m._fail_pipeline = "p1"
        s = Scheduler(m)
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60, first_run_at=0)
        status = await s.request_run("p1")
        assert status == "failed"
        await s.stop()

    asyncio.run(_run())


def test_scheduler_timeout_triggers_cancel():
    """An entry with a very short timeout must cancel its pipeline."""
    async def _run():
        class SlowManager(FakeManager):
            def start_pipeline(self, pid):
                self.started.append(pid)

                class _St:
                    value = "running"

                class _State:
                    status = _St()

                self.pipelines[pid] = _State()

                async def _run():
                    await asyncio.sleep(5)

                return asyncio.create_task(_run())

        m = SlowManager()
        s = Scheduler(m)
        await s.add(
            "p1",
            trigger=Trigger.INTERVAL,
            interval=60,
            first_run_at=0,
            timeout_seconds=0.05,
        )
        status = await s.request_run("p1")
        assert status == "timeout"
        assert any(pid == "p1" for pid, _ in m.cancelled)
        await s.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# summaries / report
# ---------------------------------------------------------------------------

def test_summaries_shape():
    async def _run():
        s = Scheduler(FakeManager())
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60)
        summaries = s.summaries()
        assert set(summaries) == {"p1"}
        assert set(summaries["p1"]) == {"enabled", "last_status"}
        await s.stop()

    asyncio.run(_run())


def test_report_shape():
    async def _run():
        s = Scheduler(FakeManager())
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60)
        r = s.report()
        assert "credits" in r
        assert r["credits"]["total"] == 4
        assert "entries" in r
        assert "p1" in r["entries"]
        await s.stop()

    asyncio.run(_run())


def test_entry_report_for_unknown_returns_empty():
    async def _run():
        s = Scheduler(FakeManager())
        assert s.entry_report("nope") == {}
        await s.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Reschedule semantics (with injected clock)
# ---------------------------------------------------------------------------

def test_reschedule_interval_advances_by_interval():
    async def _run():
        fake_now = [100.0]
        s = Scheduler(FakeManager(), clock=lambda: fake_now[0])
        await s.add("p1", trigger=Trigger.INTERVAL, interval=60)
        entry = s._entries["p1"]
        s._reschedule(entry)
        assert entry.next_check == 100.0 + 60.0
        await s.stop()

    asyncio.run(_run())


def test_reschedule_ttl_uses_half_threshold():
    async def _run():
        fake_now = [100.0]
        s = Scheduler(FakeManager(), clock=lambda: fake_now[0])
        await s.add("p1", trigger=Trigger.TTL, ttl_threshold=60.0)
        entry = s._entries["p1"]
        s._reschedule(entry)
        # max(60/2, 10) = 30
        assert entry.next_check == 100.0 + 30.0
        await s.stop()

    asyncio.run(_run())


def test_reschedule_ttl_floor_is_ten():
    """Small ttl_threshold still waits 10s minimum."""
    async def _run():
        fake_now = [100.0]
        s = Scheduler(FakeManager(), clock=lambda: fake_now[0])
        await s.add("p1", trigger=Trigger.TTL, ttl_threshold=2.0)
        entry = s._entries["p1"]
        s._reschedule(entry)
        assert entry.next_check == 100.0 + 10.0
        await s.stop()

    asyncio.run(_run())
