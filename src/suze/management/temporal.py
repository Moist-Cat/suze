"""Temporal coordinator backend.

One daemon per machine; one Temporal Worker per daemon; one task queue per
machine (`suze-<machine>`). The daemon creates a Temporal Schedule per
pipeline, targeting its own task queue. When the schedule fires, Temporal
starts `RunPipelineWorkflow` on the machine's worker; the workflow runs
`run_pipeline` activity, which calls `manager.start_pipeline(pid)`.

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
        # Flush any pipelines added before start (not the normal path; add
        # after start creates schedules immediately).
        for pid, cfg in list(self._pipelines.items()):
            await self._ensure_schedule(pid, cfg)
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
        self._enabled[pipeline_id] = True
        self._last_status[pipeline_id] = None
        self._timeouts[pipeline_id] = config.get("timeout_seconds")
        if self._client is not None:
            await self._ensure_schedule(pipeline_id, config)

    async def remove(self, pipeline_id: str) -> None:
        self._pipelines.pop(pipeline_id, None)
        self._schedules.pop(pipeline_id, None)
        if self._client is not None:
            try:
                await self._client.get_schedule_handle(f"suze-{pipeline_id}").delete()
            except Exception as e:
                logger.warning("delete schedule %s failed: %s", pipeline_id, e)

    # ---- control ----

    async def request_run(self, pipeline_id: str) -> str:
        if self._client is None:
            raise RuntimeError("TemporalCoordinator not started")
        timeout = self._timeouts.get(pipeline_id)
        handle = await self._client.start_workflow(
            RunPipelineWorkflow.run,
            pipeline_id,
            id=f"suze-manual-{pipeline_id}-{uuid.uuid4().hex[:8]}",
            task_timeout=timedelta(seconds=timeout),
            task_queue=self.task_queue,
        )
        return await handle.result()

    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None:
        self._enabled[pipeline_id] = enabled
        if self._client is not None:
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

    async def _ensure_schedule(self, pipeline_id: str, config: dict) -> None:
        assert self._client is not None
        schedule_id = f"suze-{pipeline_id}"
        timeout = config.get("timeout_seconds")
        schedule = Schedule(
            action=ScheduleActionStartWorkflow(
                RunPipelineWorkflow.run,
                args=[pipeline_id, timeout],
                id=schedule_id,
                task_queue=self.task_queue,
            ),
            spec=self._build_spec(config),
            policy=SchedulePolicy(ScheduleOverlapPolicy(ScheduleOverlapPolicy.SKIP)),
        )
        try:
            handle = await self._client.create_schedule(schedule_id, schedule)
        except Exception as e:
            if "already" in str(e).lower():
                handle = self._client.get_schedule_handle(schedule_id)
                logger.info("schedule %s already exists; reusing", schedule_id)
            else:
                raise
        self._schedules[pipeline_id] = handle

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
