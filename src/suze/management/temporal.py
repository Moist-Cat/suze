"""Temporal coordinator backend.

One daemon per machine; one Temporal Worker per daemon; one task queue per
machine (`suze-<machine>`). The daemon creates a Temporal Schedule per
pipeline, targeting its own task queue. When the schedule fires, Temporal
starts `RunPipelineWorkflow` on the machine's worker; the workflow runs
`run_pipeline` activity, which calls `manager.start_pipeline(pid)`.

Schedules are kept in sync with the server's pipeline registry:
  * `add` upserts (creates or updates) the schedule, so edits take effect.
  * `remove` deletes the schedule and clears local state.
  * `reconcile(pipelines)` performs a full authoritative sync (add/update/
    remove + prune orphan schedules).
  * `start` reconciles against `manager.pipelines` and prunes stale
    schedules left behind by previous runs or offline config deletions.

Config ([coordinator]):
    backend    = "suze.management.temporal:TemporalCoordinator"
    address    = "localhost:7233"
    namespace  = "default"
    task_queue = "suze-machine-a"   # unique per machine
    # optional: tls, api_key, ...

Config ([[pipelines]]): every key except `entry` is passed as **config to
`add`; this backend consumes `trigger`, `cron`, `interval`, `ttl_threshold`,
`timeout_seconds`. Anything else is ignored.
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

from suze.management.manage import PipelineManager
from suze.management.protocol import Trigger
from suze.meta.log import get_logger

logger = get_logger("temporal")


# ---------- workflow ----------


@workflow.defn
class RunPipelineWorkflow:
    @workflow.run
    async def run(
        self, pipeline_id: str, timeout_seconds: Optional[float] = None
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
            retry_policy=RetryPolicy(maximum_attempts=1),
        )


# ---------- activity factory ----------


def _make_activity(coordinator: "TemporalCoordinator"):
    @activity.defn(name="run_pipeline")
    async def run_pipeline(pipeline_id: str) -> str:
        manager = coordinator.manager
        try:
            task = manager.start_pipeline(pipeline_id)
        except RuntimeError as e:
            # pipeline already running (manager guards against double-start)
            coordinator._last_status[pipeline_id] = "skipped"
            return f"skipped: {e}"
        try:
            await task
        except asyncio.CancelledError:
            await manager.cancel_pipeline(pipeline_id, "temporal cancelled")
            coordinator._last_status[pipeline_id] = "cancelled"
            raise
        except Exception as e:
            coordinator._last_status[pipeline_id] = "failed"
            logger.error("pipeline %s failed: %s", pipeline_id, e)
            return "failed"
        status = manager.pipelines[pipeline_id].status.value
        coordinator._last_status[pipeline_id] = status
        return status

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
        **extra: Any,
    ):
        self.manager = manager
        self.address = address
        self.namespace = namespace
        self.task_queue = task_queue or f"suze-{socket.gethostname()}"
        self.extra = extra

        self._client: Optional[Client] = None
        self._worker: Optional[Worker] = None
        self._worker_task: Optional[asyncio.Task] = None
        self._schedules: dict[str, ScheduleHandle] = {}
        self._pipelines: dict[str, dict] = {}
        self._enabled: dict[str, bool] = {}
        self._last_status: dict[str, Optional[str]] = {}
        self._timeouts: dict[str, Optional[float]] = {}

    # ---- lifecycle ----

    async def start(self) -> None:
        self._client = await Client.connect(self.address, namespace=self.namespace)
        self._worker = Worker(
            self._client,
            task_queue=self.task_queue,
            workflows=[RunPipelineWorkflow],
            activities=[_make_activity(self)],
        )
        self._worker_task = asyncio.create_task(
            self._worker.run(), name="TemporalWorker"
        )

        # Flush pipelines registered before start (create or update schedules).
        for pid, cfg in list(self._pipelines.items()):
            await self._upsert_schedule(pid, cfg)

        # Reconcile against the server's authoritative pipeline set: remove
        # schedules that no longer correspond to a known pipeline (e.g.
        # deleted from config while the daemon was down, or leftover from a
        # previous process).
        known = set(self._pipelines) | set(self.manager.pipelines)
        if known:
            await self._prune_orphans(known)

        logger.info(
            "Temporal ready: address=%s namespace=%s task_queue=%s",
            self.address,
            self.namespace,
            self.task_queue,
        )

    async def stop(self) -> None:
        if self._worker is not None:
            await self._worker.shutdown()
            if self._worker_task is not None:
                try:
                    await self._worker_task
                except asyncio.CancelledError:
                    pass
            self._worker = None
            self._worker_task = None
        if self._client is not None:
            # client doesn't seem to need .close
            self._client = None
        logger.info("Temporal stopped")

    # ---- registration ----

    async def add(self, pipeline_id: str, **config: Any) -> None:
        self._pipelines[pipeline_id] = config
        self._enabled.setdefault(pipeline_id, True)
        self._last_status.setdefault(pipeline_id, None)
        self._timeouts[pipeline_id] = config.get("timeout_seconds")
        if self._client is not None:
            # Always upsert: an edited pipeline's schedule must reflect the
            # new trigger/cron/interval/timeout rather than the stale one.
            await self._upsert_schedule(pipeline_id, config)

    async def remove(self, pipeline_id: str) -> None:
        self._pipelines.pop(pipeline_id, None)
        self._enabled.pop(pipeline_id, None)
        self._last_status.pop(pipeline_id, None)
        self._timeouts.pop(pipeline_id, None)
        self._schedules.pop(pipeline_id, None)
        if self._client is None:
            # Nothing to delete yet; start()/reconcile() will prune it.
            return
        try:
            await self._client.get_schedule_handle(f"suze-{pipeline_id}").delete()
        except Exception as e:
            logger.warning("delete schedule %s failed: %s", pipeline_id, e)

    async def reconcile(self, pipelines: dict[str, dict[str, Any]]) -> None:
        """Authoritative sync against the server's pipeline set.

        * Pipelines in `pipelines` are added or updated (schedule upserted).
        * Pipelines tracked locally but absent are removed.
        * Any orphan schedules in Temporal (not in `pipelines`) are pruned.
        """
        incoming = dict(pipelines)
        for pid in list(self._pipelines):
            if pid not in incoming:
                await self.remove(pid)
        for pid, cfg in incoming.items():
            await self.add(pid, **cfg)
        if self._client is not None:
            await self._prune_orphans(set(incoming))

    # ---- control ----

    async def request_run(self, pipeline_id: str) -> str:
        if self._client is None:
            raise RuntimeError("TemporalCoordinator not started")
        timeout = self._timeouts.get(pipeline_id)
        handle = await self._client.start_workflow(
            RunPipelineWorkflow.run,
            pipeline_id,
            id=f"suze-manual-{pipeline_id}-{uuid.uuid4().hex[:8]}",
            task_timeout=(
                timedelta(seconds=timeout) if timeout is not None else None
            ),
            task_queue=self.task_queue,
        )
        return await handle.result()

    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None:
        self._enabled[pipeline_id] = enabled
        await self._apply_enabled(pipeline_id, enabled)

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
        return {
            pid: {
                "enabled": self._enabled.get(pid, True),
                "last_status": self._last_status.get(pid),
            }
            for pid in self._pipelines
        }

    def report(self) -> dict:
        return {
            "temporal_address": self.address,
            "namespace": self.namespace,
            "task_queue": self.task_queue,
            "schedules": list(self._schedules.keys()),
            "worker_running": (
                self._worker_task is not None and not self._worker_task.done()
            ),
        }

    def entry_report(self, pipeline_id: str) -> dict:
        return {
            "schedule_id": f"suze-{pipeline_id}",
            "task_queue": self.task_queue,
        }

    # ---- internals ----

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
                    schedule_id,
                    ue,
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
            # Recent SDKs pass a ScheduleUpdate with a `.schedule` field;
            # older ones pass the Schedule directly.
            if hasattr(update, "schedule"):
                update.schedule = schedule
                return update
            return schedule

        await handle.update(_apply)

    async def _prune_orphans(self, known_ids: set[str]) -> None:
        """Delete `suze-*` schedules not in `known_ids` for this task queue."""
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
                    action = full.schedule.action
                    tq = getattr(action, "task_queue", None)
                    if tq != self.task_queue:
                        # Belongs to another machine's task queue; leave it.
                        continue
                    await handle.delete()
                    logger.info("pruned orphan schedule %s", sid)
                except Exception as e:
                    logger.warning("failed to prune schedule %s: %s", sid, e)
                    continue
                self._schedules.pop(pid, None)
                self._pipelines.pop(pid, None)
                self._enabled.pop(pid, None)
                self._last_status.pop(pid, None)
                self._timeouts.pop(pid, None)
        except Exception as e:
            logger.warning("list_schedules failed: %s", e)

    def _build_schedule(self, pipeline_id: str, config: dict) -> Schedule:
        schedule_id = f"suze-{pipeline_id}"
        timeout = config.get("timeout_seconds")
        return Schedule(
            action=ScheduleActionStartWorkflow(
                RunPipelineWorkflow.run,
                args=[pipeline_id, timeout],
                id=schedule_id,
                task_queue=self.task_queue,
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
