"""Fixtures for Temporal coordinator tests.

All tests are skipped if ``temporalio`` is not installed — the SDK is
required even for pure-logic tests because it owns the ``Schedule`` /
``RetryPolicy`` dataclasses we assert on.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

pytest.importorskip("temporalio")

from suze.management.manage import PipelineStatus
from suze.management.backends.temporal import TemporalCoordinator


class FakePipelineState:
    def __init__(self, pipeline_id: str):
        self.pipeline_id = pipeline_id
        self.tail_request_id = pipeline_id
        self.status = PipelineStatus.CREATED
        self.error: str | None = None


class FakeManager:
    def __init__(self):
        self.pipelines: dict[str, FakePipelineState] = {}
        self.request_map: dict[str, object] = {}
        self._next_status = "completed"
        self._start_raises: BaseException | None = None

    def register_pipeline(self, tail_request):
        pid = tail_request.request_id
        self.pipelines[pid] = FakePipelineState(pid)
        self.request_map[pid] = tail_request
        return pid

    def start_pipeline(self, pipeline_id: str):
        if self._start_raises is not None:
            raise self._start_raises
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        next_status = self._next_status

        async def _run():
            state.status = PipelineStatus[next_status.upper()]

        return asyncio.create_task(_run())

    async def cancel_pipeline(self, pipeline_id: str, reason: str = "cancelled"):
        state = self.pipelines.get(pipeline_id)
        if state:
            state.status = PipelineStatus.CANCELLED
            state.error = reason


class FakeScheduleUpdate:
    schedule = None


class FakeScheduleHandle:
    def __init__(self, schedule_id: str, task_queue: str):
        self._schedule_id = schedule_id
        self._task_queue = task_queue
        self._paused = False
        self._deleted = False
        self._on_delete = None
        self._on_update = None
        self.updated_schedule = None

    async def describe(self):
        return SimpleNamespace(
            id=self._schedule_id,
            schedule=SimpleNamespace(
                action=SimpleNamespace(task_queue=self._task_queue),
            ),
        )

    async def update(self, fn):
        update = FakeScheduleUpdate()
        result = fn(update)
        new_schedule = getattr(result, "schedule", result)
        self.updated_schedule = new_schedule
        # Propagate the update to the client's schedule table so subsequent
        # `schedules[sid][0]` reads see the new spec — matching the server
        # contract where `update` replaces the stored schedule in place.
        if self._on_update is not None:
            self._on_update(self._schedule_id, new_schedule)

    async def delete(self):
        self._deleted = True
        if self._on_delete:
            self._on_delete(self._schedule_id)

    async def pause(self):
        self._paused = True

    async def resume(self):
        self._paused = False


class FakeWorkflowHandle:
    def __init__(self, result="completed", exception: BaseException | None = None):
        self._result = result
        self._exception = exception

    async def result(self):
        if self._exception is not None:
            raise self._exception
        return self._result


class FakeClient:
    def __init__(self):
        self.schedules: dict[str, tuple[object, FakeScheduleHandle]] = {}
        self.workflows_started: list[dict] = []
        self._next_result = "completed"
        self._next_exception: BaseException | None = None

    async def create_schedule(self, schedule_id, schedule):
        if schedule_id in self.schedules:
            raise RuntimeError(f"Schedule {schedule_id} already exists")
        tq = schedule.action.task_queue
        handle = FakeScheduleHandle(schedule_id, tq)

        def _on_delete(sid):
            self.schedules.pop(sid, None)

        def _on_update(sid, sched):
            # The handle is preserved across updates (real Temporal keeps
            # the same ScheduleHandle instance and mutates the server-side
            # schedule), so only the schedule slot changes.
            if sid in self.schedules:
                self.schedules[sid] = (sched, self.schedules[sid][1])

        handle._on_delete = _on_delete
        handle._on_update = _on_update
        self.schedules[schedule_id] = (schedule, handle)
        return handle

    def get_schedule_handle(self, schedule_id):
        entry = self.schedules.get(schedule_id)
        if entry is not None:
            return entry[1]
        return FakeScheduleHandle(schedule_id, "unknown")

    async def list_schedules(self):
        for _sid, (_schedule, handle) in list(self.schedules.items()):
            yield await handle.describe()

    async def start_workflow(self, workflow, *args, **kwargs):
        self.workflows_started.append(
            {"workflow": workflow, "args": args, "kwargs": kwargs}
        )
        return FakeWorkflowHandle(
            result=self._next_result, exception=self._next_exception
        )


@pytest.fixture
def fake_manager():
    return FakeManager()


@pytest.fixture
def fake_client():
    return FakeClient()


@pytest.fixture
def coordinator(fake_manager):
    return TemporalCoordinator(
        fake_manager,
        address="localhost:7233",
        task_queue="test-queue",
    )


@pytest.fixture
def coordinator_with_client(coordinator, fake_client):
    coordinator._client = fake_client
    return coordinator
