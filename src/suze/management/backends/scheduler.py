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

logger = get_logger("suze.management.backends.scheduler")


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
        if total <= 0:
            raise ValueError("total credits must be positive")
        self.total = total
        self.available = total
        self._cond = asyncio.Condition()
        logger.debug("CreditPool initialized: total=%d available=%d", total, total)

    async def acquire(self, cost: int, timeout: Optional[float] = None) -> int:
        requested_cost = cost
        cost = min(cost, self.total)
        if cost < 0:
            raise ValueError("credit cost cannot be negative")
        async with self._cond:
            if self.available < cost:
                logger.debug(
                    "Waiting for credits: requested=%d effective=%d available=%d total=%d timeout=%s",
                    requested_cost,
                    cost,
                    self.available,
                    self.total,
                    timeout,
                )
            if timeout is None:
                while self.available < cost:
                    await self._cond.wait()
            else:
                deadline = time.monotonic() + timeout
                while self.available < cost:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        logger.warning(
                            "Credit acquisition timed out: requested=%d effective=%d available=%d",
                            requested_cost,
                            cost,
                            self.available,
                        )
                        raise asyncio.TimeoutError(f"credit acquire({cost}) timed out")
                    try:
                        await asyncio.wait_for(self._cond.wait(), remaining)
                    except asyncio.TimeoutError:
                        logger.warning(
                            "Credit acquisition timed out: requested=%d effective=%d available=%d",
                            requested_cost,
                            cost,
                            self.available,
                        )
                        raise
            self.available -= cost
            logger.debug(
                "Credits acquired: cost=%d available=%d/%d",
                cost,
                self.available,
                self.total,
            )
            return cost

    async def release(self, cost: int):
        async with self._cond:
            self.available += cost
            if self.available > self.total:
                logger.error(
                    "CreditPool over-release detected: released=%d available=%d total=%d",
                    cost,
                    self.available,
                    self.total,
                )
            logger.debug(
                "Credits released: cost=%d available=%d/%d",
                cost,
                self.available,
                self.total,
            )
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
        logger.info(
            "Scheduler initialized: total_credits=%d clock=%s",
            total_credits,
            "custom" if clock is not None else "monotonic",
        )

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
        trigger = Trigger(trigger)
        logger.debug(
            "Registering pipeline: pipeline_id=%s trigger=%s interval=%s cron=%s "
            "ttl_threshold=%s cost=%s timeout=%s",
            pipeline_id,
            trigger,
            interval,
            cron,
            ttl_threshold,
            cost,
            timeout_seconds,
        )
        if pipeline_id in self._entries:
            logger.warning(
                "Pipeline %s is already scheduled; duplicate registration ignored",
                pipeline_id,
            )
            return

        if trigger == Trigger.CRON and croniter is None:
            logger.error(
                "Cannot register pipeline %s: CRON trigger requires croniter",
                pipeline_id,
            )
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
        logger.info(
            "Pipeline scheduled: pipeline_id=%s trigger=%s next_check=%.6f "
            "cost=%d enabled=%s entry_count=%d",
            pipeline_id,
            trigger,
            entry.next_check,
            cost,
            entry.enabled,
            len(self._entries),
        )

    async def remove(self, pipeline_id: str) -> None:
        entry = self._entries.pop(pipeline_id, None)
        if entry is None:
            logger.debug(
                "Remove requested for unknown pipeline: pipeline_id=%s", pipeline_id
            )
        else:
            logger.info("Removing scheduled pipeline: pipeline_id=%s", pipeline_id)
        # do not schedule a removed pipeline
        for entry in self._heap.copy():
            if entry.pipeline_id == pipeline_id:
                self._heap.remove(entry)
        task = self._active.pop(pipeline_id, None)
        if task is not None and not task.done():
            logger.info(
                "Cancelling active task for removed pipeline: pipeline_id=%s",
                pipeline_id,
            )
            task.cancel()
        logger.debug(
            "Pipeline removal complete: pipeline_id=%s remaining_entries=%d active=%s",
            pipeline_id,
            len(self._entries),
            pipeline_id in self._active,
        )

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._task is not None:
            logger.error("Scheduler start requested while already started")
            raise RuntimeError("scheduler already started")
        self._stopped = False
        self._task = asyncio.create_task(self._loop(), name="Scheduler")
        logger.info(
            "Scheduler started: entries=%d active=%d credits=%d",
            len(self._entries),
            len(self._active),
            self.pool.total,
        )

    async def stop(self, *, cancel_active: bool = True) -> None:
        logger.info(
            "Scheduler stopping: cancel_active=%s active_pipelines=%s",
            cancel_active,
            list(self._active.keys()),
        )
        self._stopped = True
        self._wakeup.set()
        if cancel_active:
            for pid in list(self._active.keys()):
                try:
                    await self.manager.cancel_pipeline(pid, "scheduler stopped")
                except Exception:
                    logger.exception(
                        "Failed to cancel pipeline during scheduler shutdown: pipeline_id=%s",
                        pid,
                    )
        if self._task is not None:
            await self._task
            self._task = None
        logger.info(
            "Scheduler stopped: active=%d entries=%d credits_available=%d/%d",
            len(self._active),
            len(self._entries),
            self.pool.available,
            self.pool.total,
        )

    async def __aenter__(self):
        logger.debug("Entering Scheduler async context")
        await self.start()
        return self

    async def __aexit__(self, *exc):
        logger.debug("Exiting Scheduler async context")
        await self.stop()

    # ---------- main loop ----------

    async def _loop(self) -> None:
        logger.debug("Scheduler loop entered")
        while not self._stopped:
            if not self._heap:
                logger.debug(
                    "Scheduler heap empty; waiting for registration or shutdown"
                )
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
                logger.debug(
                    "Schedule due: pipeline_id=%s now=%.6f next_check=%.6f enabled=%s",
                    entry.pipeline_id,
                    now,
                    entry.next_check,
                    entry.enabled,
                )
                if not entry.enabled:
                    logger.debug(
                        "Skipping disabled pipeline and rescheduling: pipeline_id=%s",
                        entry.pipeline_id,
                    )
                    self._reschedule(entry)
                    continue
                logger.info(
                    "Dispatching scheduled pipeline: pipeline_id=%s", entry.pipeline_id
                )
                asyncio.create_task(
                    self._dispatch(entry), name=f"SchedulerDispatch:{entry.pipeline_id}"
                )
                continue

            wait = entry.next_check - now
            logger.debug(
                "Scheduler sleeping: next_pipeline=%s delay=%.3fs",
                entry.pipeline_id,
                wait,
            )
            self._wakeup.clear()
            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=wait)
            except asyncio.TimeoutError:
                pass
        logger.debug("Scheduler loop exited: stopped=%s", self._stopped)

    async def _dispatch(self, entry: Entry) -> None:
        started_at = self._clock()
        logger.debug("Dispatch started: pipeline_id=%s", entry.pipeline_id)
        try:
            status = await self._run_entry(entry)
            logger.info(
                "Dispatch finished: pipeline_id=%s status=%s duration=%.3fs",
                entry.pipeline_id,
                status,
                self._clock() - started_at,
            )
        except asyncio.CancelledError:
            logger.info("Dispatch cancelled: pipeline_id=%s", entry.pipeline_id)
            raise
        except Exception:
            logger.exception("Dispatch failed: pipeline_id=%s", entry.pipeline_id)
        finally:
            self._reschedule(entry)

    async def _run_entry(self, entry: Entry) -> str:
        """Credit-gated run. Returns terminal status string.

        Timeout policy lives here (scheduler choice): on timeout, cancel the
        pipeline via manager.cancel_pipeline. Alternatives (immediate retry,
        remove-from-schedule) are one-line swaps.
        """
        run_started_at = self._clock()
        logger.info(
            "Pipeline run requested: pipeline_id=%s trigger=%s cost=%d timeout=%s",
            entry.pipeline_id,
            entry.trigger,
            entry.cost,
            entry.timeout_seconds,
        )
        acquired = await self.pool.acquire(entry.cost)

        if self._stopped:
            logger.debug(
                "Scheduler stopped while waiting for credits; run abandoned: pipeline_id=%s",
                entry.pipeline_id,
            )
            await self.pool.release(acquired)
            return "stopped"

        try:
            try:
                logger.debug(
                    "Starting pipeline through manager: pipeline_id=%s",
                    entry.pipeline_id,
                )
                task = self.manager.start_pipeline(entry.pipeline_id)
            except Exception:
                entry.last_status = "failed"
                logger.exception(
                    "Pipeline start failed: pipeline_id=%s", entry.pipeline_id
                )
                return "failed"

            self._active[entry.pipeline_id] = task
            entry.last_run = time.time()
            logger.info(
                "Pipeline started: pipeline_id=%s active_count=%d credits_available=%d/%d",
                entry.pipeline_id,
                len(self._active),
                self.pool.available,
                self.pool.total,
            )
            try:
                if entry.timeout_seconds is not None:
                    await asyncio.wait_for(
                        asyncio.shield(task), timeout=entry.timeout_seconds
                    )
                else:
                    await task
            except asyncio.TimeoutError:
                logger.warning(
                    "Pipeline timed out: pipeline_id=%s timeout_seconds=%s",
                    entry.pipeline_id,
                    entry.timeout_seconds,
                )
                await self.manager.cancel_pipeline(
                    entry.pipeline_id, f"timeout {entry.timeout_seconds}s"
                )
                entry.last_status = "timeout"
                return "timeout"
            except asyncio.CancelledError:
                entry.last_status = "cancelled"
                logger.info(
                    "Pipeline task cancelled: pipeline_id=%s", entry.pipeline_id
                )
                raise
            except Exception:
                entry.last_status = "failed"
                logger.exception(
                    "Pipeline execution raised: pipeline_id=%s", entry.pipeline_id
                )
                return "failed"

            entry.last_status = self.manager.pipelines[entry.pipeline_id].status.value
            logger.info(
                "Pipeline completed: pipeline_id=%s status=%s duration=%.3fs",
                entry.pipeline_id,
                entry.last_status,
                self._clock() - run_started_at,
            )
            return entry.last_status
        finally:
            self._active.pop(entry.pipeline_id, None)
            await self.pool.release(acquired)
            logger.debug(
                "Pipeline run cleanup complete: pipeline_id=%s active_count=%d",
                entry.pipeline_id,
                len(self._active),
            )

    def _reschedule(self, entry: Entry) -> None:
        if self._stopped:
            logger.debug(
                "Not rescheduling pipeline because scheduler is stopped: pipeline_id=%s",
                entry.pipeline_id,
            )
            return
        now = self._clock()
        previous_check = entry.next_check
        if entry.trigger == Trigger.CRON:
            if croniter is None:
                logger.error(
                    "croniter is not installed in %s! "
                    "CRON trigger requires croniter; Pipelines are imported lazily "
                    "so they might not respect a custom PYTHONPATH. Make sure ",
                    entry.pipeline_id,
                )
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
        elif entry.trigger == Trigger.TTL:  # TTL
            entry.next_check = now + max(entry.ttl_threshold / 2, 10.0)
        else:
            raise ValueError(f"Invalid triggerer {entry.trigger}")
        heapq.heappush(self._heap, entry)
        self._wakeup.set()
        logger.debug(
            "Pipeline rescheduled: pipeline_id=%s trigger=%s previous_check=%.6f "
            "next_check=%.6f delay=%.3fs heap_size=%d",
            entry.pipeline_id,
            entry.trigger,
            previous_check,
            entry.next_check,
            entry.next_check - now,
            len(self._heap),
        )

    # ---------- coordinator surface ----------

    async def request_run(self, pipeline_id: str) -> str:
        logger.info("Manual pipeline run requested: pipeline_id=%s", pipeline_id)
        entry = self._entries.get(pipeline_id)
        if entry is None:
            logger.warning(
                "Manual run requested for unknown pipeline: pipeline_id=%s", pipeline_id
            )
            raise KeyError(f"no scheduler entry: {pipeline_id}")
        return await self._run_entry(entry)

    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None:
        entry = self._entries.get(pipeline_id)
        if entry is None:
            logger.warning(
                "Enable-state change requested for unknown pipeline: pipeline_id=%s",
                pipeline_id,
            )
            raise KeyError(f"no scheduler entry: {pipeline_id}")
        previous = entry.enabled
        entry.enabled = enabled
        logger.info(
            "Pipeline enabled state changed: pipeline_id=%s previous=%s enabled=%s",
            pipeline_id,
            previous,
            enabled,
        )
        if enabled:
            self._wakeup.set()

    def summaries(self) -> dict[str, dict]:
        """Canonical: only `enabled` and `last_status`. Anything else is
        backend-specific and belongs in `report()` / `entry_report()`."""
        logger.debug("Building scheduler summaries: entry_count=%d", len(self._entries))
        return {
            pid: {
                "enabled": e.enabled,
                "last_status": e.last_status,
            }
            for pid, e in self._entries.items()
        }

    # ---------- opaque introspection ----------

    def report(self) -> dict:
        logger.debug(
            "Building scheduler report: entries=%d active=%d credits=%d/%d heap_size=%d",
            len(self._entries),
            len(self._active),
            self.pool.available,
            self.pool.total,
            len(self._heap),
        )
        return {
            "credits": {
                "total": self.pool.total,
                "available": self.pool.available,
            },
            "active": list(self._active.keys()),
            "entries": {
                pid: {
                    "trigger": e.trigger.value,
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
            logger.debug(
                "Entry report requested for unknown pipeline: pipeline_id=%s",
                pipeline_id,
            )
            return {}
        logger.debug("Building entry report: pipeline_id=%s", pipeline_id)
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
