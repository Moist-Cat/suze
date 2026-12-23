import asyncio
import heapq
import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Optional

try:
    from croniter import croniter
except ImportError:
    croniter = None

from suze.meta.log import get_logger
from suze.management.protocol import Trigger
from suze.management.manage import PipelineManager

logger = get_logger("scheduler")


@dataclass(order=True)
class Entry:
    next_check: float  # monotonic; heap key
    pipeline_id: str = field(compare=False)
    trigger: Trigger = field(compare=False, default=Trigger.TTL)
    interval: Optional[float] = field(compare=False, default=None)
    cron_expr: Optional[str] = field(compare=False, default=None)
    ttl_threshold: float = field(compare=False, default=60.0)
    cost: int = field(compare=False, default=1)
    timeout_seconds: Optional[float] = field(compare=False, default=None)
    enabled: bool = field(compare=False, default=True)
    last_run: Optional[float] = field(compare=False, default=None)
    last_status: Optional[str] = field(compare=False, default=None)


class CreditPool:
    """Cost-weighted semaphore. `cost` slots per pipeline, `total` overall."""

    def __init__(self, total: int):
        self.total = total
        self.available = total
        self._cond = asyncio.Condition()

    async def acquire(self, cost: int, timeout: Optional[float] = None) -> int:
        cost = min(cost, self.total)
        async with self._cond:
            if timeout is None:
                while self.available < cost:
                    await self._cond.wait()
            else:
                deadline = time.monotonic() + timeout
                while self.available < cost:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise asyncio.TimeoutError(f"credit acquire({cost}) timed out")
                    try:
                        await asyncio.wait_for(self._cond.wait(), remaining)
                    except asyncio.TimeoutError:
                        raise
            self.available -= cost
            return cost

    async def release(self, cost: int):
        async with self._cond:
            self.available += cost
            self._cond.notify_all()


class Scheduler:
    def __init__(self, manager: PipelineManager, total_credits: int = 4, clock=None):
        self.manager = manager
        self.pool = CreditPool(total_credits)
        self._heap: list[Entry] = []
        self._entries: dict[str, Entry] = {}
        self._active: dict[str, asyncio.Task] = {}
        self._wakeup = asyncio.Event()
        self._stopped = False
        self._task: Optional[asyncio.Task] = None
        # R4: injectable clock for deterministic tests
        self._clock = clock or time.monotonic

    # ---------- registration ----------

    async def add(
        self,
        pipeline_id,
        *,
        trigger: Trigger = Trigger.TTL,
        interval: Optional[float] = None,
        cron: Optional[str] = None,
        ttl_threshold: float = 60.0,
        cost: int = 1,
        timeout_seconds: Optional[float] = None,
    ) -> None:
        if pipeline_id in self._entries:
            logger.warning("%s was sheduled twice", pipeline_id)
            return

        if trigger == Trigger.CRON and croniter is None:
            raise RuntimeError("cron trigger requires `croniter`")
        entry = Entry(
            next_check=self._clock(),
            pipeline_id=pipeline_id,
            trigger=trigger,
            interval=interval,
            cron_expr=cron,
            ttl_threshold=ttl_threshold,
            cost=cost,
            timeout_seconds=timeout_seconds,
        )
        self._entries[pipeline_id] = entry
        heapq.heappush(self._heap, entry)
        self._wakeup.set()

    async def remove(self, pipeline_id: str) -> None:
        self._entries.pop(pipeline_id, None)
        # do not schedule a removed pipeline
        for entry in self._heap.copy():
            if entry.pipeline_id == pipeline_id:
                self._heap.remove(entry)
        task = self._active.pop(pipeline_id, None)
        if task is not None and not task.done():
            task.cancel()

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._task is not None:
            raise RuntimeError("scheduler already started")
        self._stopped = False
        self._task = asyncio.create_task(self._loop(), name="Scheduler")

    async def stop(self, *, cancel_active: bool = True) -> None:
        self._stopped = True
        self._wakeup.set()
        if cancel_active:
            for pid in list(self._active.keys()):
                try:
                    await self.manager.cancel_pipeline(pid, "scheduler stopped")
                except Exception as e:
                    logger.warning("cancel %s failed: %s", pid, e)
        if self._task is not None:
            await self._task
            self._task = None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop()

    # ---------- main loop ----------

    async def _loop(self) -> None:
        while not self._stopped:
            if not self._heap:
                self._wakeup.clear()
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
                continue

            now = self._clock()
            entry = self._heap[0]
            if entry.next_check <= now:
                heapq.heappop(self._heap)
                if not entry.enabled:
                    # in case it's enabled again
                    self._reschedule(entry)
                    continue
                asyncio.create_task(self._dispatch(entry))
                continue

            wait = entry.next_check - now
            self._wakeup.clear()
            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass

    async def _dispatch(self, entry: Entry) -> None:
        try:
            await self._run_entry(entry)
        except Exception as e:
            logger.error(f"Scheduler: dispatch {entry.pipeline_id} failed: {e}")
        finally:
            self._reschedule(entry)

    async def _run_entry(self, entry: Entry) -> str:
        """Credit-gated run. Returns terminal status string.

        Timeout policy lives here (scheduler choice): on timeout, cancel the
        pipeline via manager.cancel_pipeline. Alternatives (immediate retry,
        remove-from-schedule) are one-line swaps.
        """
        acquired = await self.pool.acquire(entry.cost)

        if self._stopped:
            return

        try:
            try:
                task = self.manager.start_pipeline(entry.pipeline_id)
            except Exception as e:
                entry.last_status = "failed"
                logger.error(f"start failed for {entry.pipeline_id}: {e}")
                return "failed"

            self._active[entry.pipeline_id] = task
            entry.last_run = time.time()
            try:
                if entry.timeout_seconds is not None:
                    await asyncio.wait_for(
                        asyncio.shield(task), timeout=entry.timeout_seconds
                    )
                else:
                    await task
            except asyncio.TimeoutError:
                logger.warning(
                    f"pipeline {entry.pipeline_id} exceeded {entry.timeout_seconds}s; cancelling"
                )
                await self.manager.cancel_pipeline(
                    entry.pipeline_id, f"timeout {entry.timeout_seconds}s"
                )
                entry.last_status = "timeout"
                return "timeout"
            except asyncio.CancelledError:
                entry.last_status = "cancelled"
                return "cancelled"
            except Exception as e:
                entry.last_status = "failed"
                logger.error(f"pipeline {entry.pipeline_id} raised: {e}")
                return "failed"

            entry.last_status = self.manager.pipelines[entry.pipeline_id].status.value
            return entry.last_status
        finally:
            self._active.pop(entry.pipeline_id, None)
            await self.pool.release(acquired)

    def _reschedule(self, entry: Entry) -> None:
        if self._stopped:
            return
        now = self._clock()
        if entry.trigger == Trigger.CRON:
            if croniter is None:
                return
            base = datetime.now()
            entry.next_check = (
                now
                + (
                    croniter(entry.cron_expr, base).get_next(datetime) - base
                ).total_seconds()
            )
        elif entry.trigger == Trigger.INTERVAL:
            entry.next_check = now + (entry.interval or 60.0)
        else:  # TTL
            entry.next_check = now + max(entry.ttl_threshold / 2, 10.0)
        heapq.heappush(self._heap, entry)
        self._wakeup.set()

    # ---------- coordinator surface ----------

    async def request_run(self, pipeline_id: str) -> str:
        entry = self._entries.get(pipeline_id)
        if entry is None:
            raise KeyError(f"no scheduler entry: {pipeline_id}")
        return await self._run_entry(entry)

    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None:
        entry = self._entries.get(pipeline_id)
        if entry is None:
            raise KeyError(f"no scheduler entry: {pipeline_id}")
        entry.enabled = enabled

    def summaries(self) -> dict[str, dict]:
        """Canonical: only `enabled` and `last_status`. Anything else is
        backend-specific and belongs in `report()` / `entry_report()`."""
        return {
            pid: {
                "enabled": e.enabled,
                "last_status": e.last_status,
            }
            for pid, e in self._entries.items()
        }

    # ---------- opaque introspection ----------

    def report(self) -> dict:
        return {
            "credits": {
                "total": self.pool.total,
                "available": self.pool.available,
            },
            "active": list(self._active.keys()),
            "entries": {
                pid: {
                    "trigger": e.trigger,
                    "cost": e.cost,
                    "next_check": e.next_check,
                    "last_run": e.last_run,
                    "interval": e.interval,
                    "cron": e.cron_expr,
                    "ttl_threshold": e.ttl_threshold,
                }
                for pid, e in self._entries.items()
            },
        }

    def entry_report(self, pipeline_id: str) -> dict:
        e = self._entries.get(pipeline_id)
        if e is None:
            return {}
        return {
            "trigger": e.trigger.value,
            "cost": e.cost,
            "next_check": e.next_check,
            "last_run": e.last_run,
            "interval": e.interval,
            "cron": e.cron_expr,
            "ttl_threshold": e.ttl_threshold,
            "timeout_seconds": e.timeout_seconds,
        }
