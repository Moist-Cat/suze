"""Temporal coordinator backend.

One daemon per machine; one worker per task queue the daemon serves (the
default queue, plus any additional queues in ``task_queues``). The daemon
creates one Temporal Schedule per shard pipeline, targeting that shard's
task queue. When the schedule fires, Temporal starts ``RunPipelineWorkflow``
on a worker polling that queue; the workflow runs the ``run_pipeline``
activity, which calls ``manager.start_pipeline(pid)``.

Schedules are kept in sync with the server's pipeline registry:
  * ``add`` upserts (creates or updates) the schedule, so edits take effect.
  * ``remove`` deletes the schedule and clears local state.
  * ``reconcile(pipelines)`` performs a full authoritative sync.
  * ``start`` reconciles against ``manager.pipelines`` and prunes stale
    schedules left behind by previous runs or offline config deletions.

Shard groups
------------
``pipeline_id`` is either ``{parent}`` (unsharded) or
``{parent}#shard-{i}`` (sharded). The coordinator tracks a group map so
parent-id operations fan out across shards:

  * ``request_run(parent)`` triggers all shards and returns an aggregate
    status: ``"completed"`` | ``"failed"`` | ``"partial"``.
  * ``set_enabled(parent, bool)`` pauses/resumes every shard schedule.
  * ``remove(parent)`` deletes every shard schedule.

Per-shard operations (using the full ``{parent}#shard-{i}`` id) target
one shard only. ``summaries()`` stays per-shard (canonical wire format);
``group_summaries()`` gives the parent-level rollup.

Config ([coordinator]):
    backend                    = "suze.management.temporal:TemporalCoordinator"
    address                    = "localhost:7233"
    namespace                  = "default"
    task_queue                 = "suze-machine-a"   # default, backward compat
    task_queues                = ["suze-machine-a", "io-cluster"]
    total_credits              = 8                   # optional credit pool
    max_concurrent_activities  = 100                 # per worker
    # optional: tls, api_key, ...

Config ([[pipelines]]): consumed by the coordinator —
    trigger           TTL | INTERVAL | CRON (default TTL)
    ttl_threshold     seconds, for TTL trigger
    interval          seconds, for INTERVAL trigger
    cron              cron expression, for CRON trigger
    timeout_seconds   start-to-close timeout for the activity
    cost              credit weight (default 1); only used if total_credits is set
    task_queue        override; must be in coordinator.task_queues
    retry             {initial_interval, backoff_coefficient, maximum_interval,
                       maximum_attempts, non_retryable_errors}

Retry policy
------------
The activity **raises** on pipeline failure (so Temporal can retry). On
retry, the activity resets the failed pipeline's manager state via
``register_pipeline`` before re-running. Default retry policy: 3 attempts
with exponential backoff from 1s, capped at 60s. Override per pipeline
with ``[pipelines.retry]``. The cost is that a persistent failure retries
the whole DAG — dependency results are cached, so only the failed node
re-executes on retry.

Limitations
-----------
- Partition-count reduction does not prune surplus shard schedules while
  the daemon is running. It is pruned on next ``start()`` (or an explicit
  ``reconcile``). Call ``reconcile`` after changing ``partitions``.
- No cross-shard coordination beyond the group operations above; see
  ``Partition``'s module docstring for the sharding invariants.
- ``CreditPool`` is per-process. Multiple daemons do not share credits.
"""

from __future__ import annotations

import asyncio
import socket
import uuid
from datetime import timedelta
from typing import Any, Optional

from temporalio import activity, workflow
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleHandle,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
)
from temporalio.common import RetryPolicy
from temporalio.worker import Worker

from suze.core.cache import CacheBackend
from suze.management.manage import PipelineManager, PipelineStatus
from suze.management.protocol import Trigger
from suze.meta.log import get_logger

logger = get_logger("temporal")

# Optional credit-weighted concurrency. Imported lazily from the local
# scheduler so a deployment without scheduler.py still works.
try:
    from suze.management.backends.scheduler import CreditPool
except Exception:  # pragma: no cover
    CreditPool = None


# ---------- workflow ----------


@workflow.defn
class RunPipelineWorkflow:
    @workflow.run
    async def run(
        self,
        pipeline_id: str,
        timeout_seconds: Optional[float] = None,
        retry_config: Optional[dict] = None,
    ) -> str:
        timeout = (
            timedelta(seconds=timeout_seconds)
            if timeout_seconds is not None
            else timedelta(hours=1)
        )
        return await workflow.execute_activity(
            "run_pipeline",
            pipeline_id,
            start_to_close_timeout=timeout,
            retry_policy=_build_retry_policy(retry_config),
        )


def _build_retry_policy(cfg: Optional[dict]) -> RetryPolicy:
    cfg = cfg or {}
    return RetryPolicy(
        initial_interval=timedelta(seconds=float(cfg.get("initial_interval", 1.0))),
        backoff_coefficient=float(cfg.get("backoff_coefficient", 2.0)),
        maximum_interval=timedelta(seconds=float(cfg.get("maximum_interval", 60.0))),
        maximum_attempts=int(cfg.get("maximum_attempts", 3)),
        non_retryable_error_types=cfg.get("non_retryable_errors"),
    )


# ---------- activity factory ----------


def _make_activity(coordinator: "TemporalCoordinator"):
    @activity.defn(name="run_pipeline")
    async def run_pipeline(pipeline_id: str) -> str:
        manager = coordinator.manager
        state = manager.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"unknown pipeline {pipeline_id}")

        # Reset failed/cancelled state before re-running. On the first
        # attempt state is CREATED/RUNNING so this is a no-op. On Temporal
        # retry state is FAILED so we rebuild the DAG from the tail
        # request — fresh node_states, same pipeline_id.
        if state.status in (PipelineStatus.FAILED, PipelineStatus.CANCELLED):
            tail = manager.request_map.get(state.tail_request_id)
            if tail is None:
                raise RuntimeError(
                    f"cannot reset {pipeline_id}: tail request missing"
                )
            manager.register_pipeline(tail)
            state = manager.pipelines[pipeline_id]

        # Cost-weighted concurrency if a credit pool is configured.
        pool = coordinator._credit_pool
        cost = coordinator._costs.get(pipeline_id, 1)
        acquired = 0
        if pool is not None:
            acquired = await pool.acquire(cost)
        try:
            try:
                task = manager.start_pipeline(pipeline_id)
            except RuntimeError as e:
                # Another run already holds the slot.
                coordinator._last_status[pipeline_id] = "skipped"
                return f"skipped: {e}"

            try:
                await task
            except asyncio.CancelledError:
                await manager.cancel_pipeline(pipeline_id, "temporal cancelled")
                coordinator._last_status[pipeline_id] = "cancelled"
                raise

            state = manager.pipelines[pipeline_id]
            if state.status == PipelineStatus.FAILED:
                coordinator._last_status[pipeline_id] = "failed"
                # Raise so Temporal's RetryPolicy sees the failure.
                raise RuntimeError(state.error or "pipeline failed")

            status = state.status.value
            coordinator._last_status[pipeline_id] = status
            return status
        finally:
            if pool is not None and acquired > 0:
                await pool.release(acquired)

    return run_pipeline


# ---------- coordinator ----------


class TemporalCoordinator:
    def __init__(
        self,
        manager: PipelineManager,
        *,
        address: str,
        namespace: str = "default",
        task_queue: Optional[str] = None,
        task_queues: Optional[list[str]] = None,
        total_credits: Optional[int] = None,
        max_concurrent_activities: int = 100,
        **extra: Any,
    ):
        self.manager = manager
        self.address = address
        self.namespace = namespace
        self.task_queue = task_queue or f"suze-{socket.gethostname()}"
        # Queues served by this daemon. Default: just the default queue.
        self._task_queues: list[str] = list(task_queues or [self.task_queue])
        self._served_queues: set[str] = set(self._task_queues)
        self._max_concurrent_activities = max_concurrent_activities
        self.extra = extra

        self._client: Optional[Client] = None
        self._workers: dict[str, Worker] = {}
        self._worker_tasks: dict[str, asyncio.Task] = {}

        self._schedules: dict[str, ScheduleHandle] = {}
        self._pipelines: dict[str, dict] = {}
        self._enabled: dict[str, bool] = {}
        self._last_status: dict[str, Optional[str]] = {}
        self._timeouts: dict[str, Optional[float]] = {}
        self._costs: dict[str, int] = {}

        # parent_id -> {shard pipeline_ids}
        self._groups: dict[str, set[str]] = {}

        self._activity_def = None

        self._credit_pool = (
            CreditPool(total_credits)
            if total_credits and CreditPool is not None
            else None
        )
        if total_credits and CreditPool is None:
            logger.warning(
                "total_credits=%s set but CreditPool unavailable; "
                "cost-weighted concurrency disabled",
                total_credits,
            )

    # ---- lifecycle ----

    async def start(self) -> None:
        self._client = await Client.connect(self.address, namespace=self.namespace)

        # Create one worker per served queue.
        for tq in self._task_queues:
            await self._ensure_worker(tq)

        # Flush pipelines registered before start.
        for pid, cfg in list(self._pipelines.items()):
            await self._upsert_schedule(pid, cfg)

        # Prune orphan schedules on our served queues.
        known = set(self._pipelines) | set(self.manager.pipelines)
        await self._prune_orphans(known)

        logger.info(
            "Temporal ready: address=%s namespace=%s queues=%s",
            self.address,
            self.namespace,
            self._task_queues,
        )

    async def stop(self) -> None:
        for tq, worker in list(self._workers.items()):
            try:
                await worker.shutdown()
            except Exception as e:
                logger.warning("worker %s shutdown failed: %s", tq, e)
        for tq, task in list(self._worker_tasks.items()):
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.warning("worker %s task failed: %s", tq, e)
        self._workers.clear()
        self._worker_tasks.clear()
        self._client = None
        logger.info("Temporal stopped")

    async def _ensure_worker(self, task_queue: str) -> None:
        if task_queue in self._workers:
            return
        if self._activity_def is None:
            self._activity_def = _make_activity(self)
        worker = Worker(
            self._client,
            task_queue=task_queue,
            workflows=[RunPipelineWorkflow],
            activities=[self._activity_def],
            max_concurrent_activities=self._max_concurrent_activities,
        )
        task = asyncio.create_task(
            worker.run(), name=f"TemporalWorker-{task_queue}"
        )
        self._workers[task_queue] = worker
        self._worker_tasks[task_queue] = task
        logger.info("started worker for queue %s", task_queue)

    # ---- registration ----

    async def add(self, pipeline_id: str, **config: Any) -> None:
        self._pipelines[pipeline_id] = config
        self._enabled.setdefault(pipeline_id, True)
        self._last_status.setdefault(pipeline_id, None)
        self._timeouts[pipeline_id] = config.get("timeout_seconds")
        self._costs[pipeline_id] = int(config.get("cost", 1) or 1)

        # Group tracking: parent_id -> set of shard ids.
        parent = self._parent_of(pipeline_id)
        self._groups.setdefault(parent, set()).add(pipeline_id)

        # Route to a specific queue if configured; otherwise default.
        tq = config.get("task_queue", self.task_queue)
        if tq not in self._served_queues:
            logger.warning(
                "pipeline %s routes to task_queue=%s, which this daemon "
                "does not serve (served=%s). The schedule will be created "
                "but no worker on this daemon will poll it. Deploy a "
                "daemon with that queue in task_queues, or fix the config.",
                pipeline_id, tq, sorted(self._served_queues),
            )

        if self._client is not None:
            # Always upsert: an edited pipeline's schedule must reflect the
            # new config (trigger/cron/interval/timeout/retry/task_queue).
            await self._upsert_schedule(pipeline_id, config)

    async def remove(self, pipeline_id: str) -> None:
        for target in self._resolve_targets(pipeline_id):
            await self._remove_one(target)

    async def _remove_one(self, pipeline_id: str) -> None:
        self._pipelines.pop(pipeline_id, None)
        self._enabled.pop(pipeline_id, None)
        self._last_status.pop(pipeline_id, None)
        self._timeouts.pop(pipeline_id, None)
        self._costs.pop(pipeline_id, None)
        self._schedules.pop(pipeline_id, None)
        parent = self._parent_of(pipeline_id)
        if parent in self._groups:
            self._groups[parent].discard(pipeline_id)
            if not self._groups[parent]:
                del self._groups[parent]
        if self._client is None:
            return
        try:
            await self._client.get_schedule_handle(f"suze-{pipeline_id}").delete()
        except Exception as e:
            logger.warning("delete schedule %s failed: %s", pipeline_id, e)

    async def reconcile(self, pipelines: dict[str, dict[str, Any]]) -> None:
        """Authoritative sync against the server's pipeline set.

        * Pipelines in ``pipelines`` are added or updated (schedule upserted).
        * Pipelines tracked locally but absent are removed.
        * Any orphan schedules on served queues are pruned.

        Call this after a config change (e.g., a ``partitions`` reduction)
        so surplus shard schedules are removed without a daemon restart.
        """
        incoming = dict(pipelines)
        for pid in list(self._pipelines):
            if pid not in incoming:
                await self._remove_one(pid)
        for pid, cfg in incoming.items():
            await self.add(pid, **cfg)
        if self._client is not None:
            await self._prune_orphans(set(incoming))

    # ---- control ----

    def _resolve_targets(self, pipeline_id: str) -> list[str]:
        """Parent id -> shards; shard id -> itself; unknown -> [id]."""
        if self._is_shard(pipeline_id):
            return [pipeline_id]
        shards = self._groups.get(pipeline_id)
        if not shards:
            # Unknown parent: pass through (will error downstream if bad).
            return [pipeline_id]
        if len(shards) == 1 and pipeline_id in shards:
            # Unsharded standalone pipeline.
            return [pipeline_id]
        return sorted(shards)

    async def request_run(self, pipeline_id: str) -> str:
        if self._client is None:
            raise RuntimeError("TemporalCoordinator not started")
        targets = self._resolve_targets(pipeline_id)
        if len(targets) == 1:
            return await self._run_one(targets[0])
        results = await asyncio.gather(
            *(self._run_one(t) for t in targets), return_exceptions=True
        )
        statuses: list[str] = []
        for r in results:
            if isinstance(r, asyncio.CancelledError):
                statuses.append("cancelled")
            elif isinstance(r, BaseException):
                statuses.append("failed")
            else:
                statuses.append(r)
        return self._aggregate_status(statuses) or "failed"

    async def _run_one(self, pipeline_id: str) -> str:
        cfg = self._pipelines.get(pipeline_id, {})
        timeout = cfg.get("timeout_seconds")
        retry_cfg = cfg.get("retry")
        tq = cfg.get("task_queue", self.task_queue)
        handle = await self._client.start_workflow(
            RunPipelineWorkflow.run,
            pipeline_id,
            timeout,
            retry_cfg,
            id=f"suze-manual-{pipeline_id}-{uuid.uuid4().hex[:8]}",
            task_timeout=(
                timedelta(seconds=timeout) if timeout is not None else None
            ),
            task_queue=tq,
        )
        return await handle.result()

    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None:
        for target in self._resolve_targets(pipeline_id):
            self._enabled[target] = enabled
            await self._apply_enabled(target, enabled)

    async def _apply_enabled(self, pipeline_id: str, enabled: bool) -> None:
        if self._client is None:
            return
        handle = self._schedules.get(pipeline_id)
        if handle is None:
            handle = self._client.get_schedule_handle(f"suze-{pipeline_id}")
        try:
            if enabled:
                await handle.resume()
            else:
                await handle.pause()
        except Exception as e:
            logger.warning("set_enabled %s failed: %s", pipeline_id, e)

    # ---- introspection ----

    def summaries(self) -> dict:
        """Canonical per-shard summary. Wire format is one entry per
        schedule, matching what the manager exposes."""
        return {
            pid: {
                "enabled": self._enabled.get(pid, True),
                "last_status": self._last_status.get(pid),
            }
            for pid in self._pipelines
        }

    def group_summaries(self) -> dict:
        """Parent-level rollup. Not part of the wire protocol; exposed via
        ``report()`` for operators who want a whole-pipeline view."""
        out: dict[str, dict] = {}
        for parent, shards in self._groups.items():
            statuses = [self._last_status.get(s) for s in sorted(shards)]
            enableds = [self._enabled.get(s, True) for s in shards]
            out[parent] = {
                "shards": len(shards),
                "enabled": all(enableds),
                "last_status": {
                    s: self._last_status.get(s) for s in sorted(shards)
                },
                "aggregate": self._aggregate_status(statuses),
            }
        return out

    @staticmethod
    def _aggregate_status(statuses: list[Optional[str]]) -> Optional[str]:
        if not statuses:
            return None
        ran = [s for s in statuses if s is not None]
        if not ran:
            return "pending"
        if all(s in ("completed", "skipped") for s in ran):
            return "completed" if len(ran) == len(statuses) else "partial"
        if any(s == "failed" for s in ran):
            return "failed"
        if any(s == "running" for s in ran):
            return "running"
        if all(s == "cancelled" for s in ran):
            return "cancelled" if len(ran) == len(statuses) else "partial"
        return "partial"

    def report(self) -> dict:
        return {
            "temporal_address": self.address,
            "namespace": self.namespace,
            "task_queues": list(self._task_queues),
            "worker_running": {
                tq: (task is not None and not task.done())
                for tq, task in self._worker_tasks.items()
            },
            "schedules": list(self._schedules.keys()),
            "groups": self.group_summaries(),
            "credits": (
                {
                    "total": self._credit_pool.total,
                    "available": self._credit_pool.available,
                }
                if self._credit_pool is not None
                else None
            ),
        }

    def entry_report(self, pipeline_id: str) -> dict:
        cfg = self._pipelines.get(pipeline_id, {})
        return {
            "schedule_id": f"suze-{pipeline_id}",
            "task_queue": cfg.get("task_queue", self.task_queue),
            "parent": self._parent_of(pipeline_id),
            "is_shard": self._is_shard(pipeline_id),
        }

    # ---- internals ----

    @staticmethod
    def _parent_of(pipeline_id: str) -> str:
        return pipeline_id.split("#shard-", 1)[0]

    @staticmethod
    def _is_shard(pipeline_id: str) -> bool:
        return "#shard-" in pipeline_id

    async def _upsert_schedule(self, pipeline_id: str, config: dict) -> None:
        assert self._client is not None
        schedule_id = f"suze-{pipeline_id}"
        schedule = self._build_schedule(pipeline_id, config)
        try:
            handle = await self._client.create_schedule(schedule_id, schedule)
        except Exception as e:
            if "already" not in str(e).lower():
                raise
            handle = self._client.get_schedule_handle(schedule_id)
            try:
                await self._update_schedule(handle, schedule)
                logger.info("schedule %s updated in place", schedule_id)
            except Exception as ue:
                logger.warning(
                    "update schedule %s failed: %s; recreating",
                    schedule_id, ue,
                )
                try:
                    await handle.delete()
                except Exception:
                    pass
                handle = await self._client.create_schedule(schedule_id, schedule)
        self._schedules[pipeline_id] = handle
        # Preserve an explicit pause across updates/recreates.
        if not self._enabled.get(pipeline_id, True):
            try:
                await handle.pause()
            except Exception:
                pass

    @staticmethod
    async def _update_schedule(handle: ScheduleHandle, schedule: Schedule) -> None:
        def _apply(update):
            if hasattr(update, "schedule"):
                update.schedule = schedule
                return update
            return schedule

        await handle.update(_apply)

    async def _prune_orphans(self, known_ids: set[str]) -> None:
        """Delete ``suze-*`` schedules not in ``known_ids`` for served queues."""
        assert self._client is not None
        try:
            async for desc in self._client.list_schedules():
                sid = desc.id
                if not sid.startswith("suze-"):
                    continue
                pid = sid[len("suze-"):]
                if pid in known_ids:
                    continue
                try:
                    handle = self._client.get_schedule_handle(sid)
                    full = await handle.describe()
                    tq = getattr(full.schedule.action, "task_queue", None)
                    if tq not in self._served_queues:
                        # Belongs to another daemon's queue; leave it.
                        continue
                    await handle.delete()
                    logger.info("pruned orphan schedule %s", sid)
                except Exception as e:
                    logger.warning("failed to prune schedule %s: %s", sid, e)
                    continue
                self._pipelines.pop(pid, None)
                self._enabled.pop(pid, None)
                self._last_status.pop(pid, None)
                self._timeouts.pop(pid, None)
                self._costs.pop(pid, None)
                self._schedules.pop(pid, None)
                parent = self._parent_of(pid)
                if parent in self._groups:
                    self._groups[parent].discard(pid)
                    if not self._groups[parent]:
                        del self._groups[parent]
        except Exception as e:
            logger.warning("list_schedules failed: %s", e)

    def _build_schedule(self, pipeline_id: str, config: dict) -> Schedule:
        schedule_id = f"suze-{pipeline_id}"
        timeout = config.get("timeout_seconds")
        retry_cfg = config.get("retry")
        tq = config.get("task_queue", self.task_queue)
        return Schedule(
            action=ScheduleActionStartWorkflow(
                RunPipelineWorkflow.run,
                args=[pipeline_id, timeout, retry_cfg],
                id=schedule_id,
                task_queue=tq,
            ),
            spec=self._build_spec(config),
            policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
        )

    @staticmethod
    def _build_spec(config: dict) -> ScheduleSpec:
        trigger = Trigger(config.get("trigger", "ttl"))
        if trigger == Trigger.CRON:
            return ScheduleSpec(cron_expressions=[config["cron"]])
        if trigger == Trigger.INTERVAL:
            interval = float(config.get("interval", 60.0))
            return ScheduleSpec(
                intervals=[ScheduleIntervalSpec(every=timedelta(seconds=interval))]
            )
        # TTL: check periodically; fetch() short-circuits on cache hits
        threshold = float(config.get("ttl_threshold", 60.0))
        interval = max(threshold / 2, 10.0)
        return ScheduleSpec(
            intervals=[ScheduleIntervalSpec(every=timedelta(seconds=interval))]
        )
