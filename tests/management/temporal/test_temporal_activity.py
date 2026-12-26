"""Activity-closure tests: the retry/reset/cost logic."""

from types import SimpleNamespace

import pytest

from suze.management.manage import PipelineStatus
from suze.management.backends.temporal import TemporalCoordinator, _make_activity


pytestmark = pytest.mark.asyncio


@pytest.fixture
def activity(coordinator_with_client):
    return _make_activity(coordinator_with_client)


def _register(fake_manager, pid="foo"):
    req = SimpleNamespace(request_id=pid)
    fake_manager.register_pipeline(req)
    return req


async def test_completes(coordinator_with_client, fake_manager, activity):
    _register(fake_manager)
    fake_manager._next_status = "completed"

    assert await activity("foo") == "completed"
    assert coordinator_with_client._last_status["foo"] == "completed"
    assert fake_manager.pipelines["foo"].status == PipelineStatus.COMPLETED


async def test_raises_on_failure(coordinator_with_client, fake_manager, activity):
    _register(fake_manager)
    fake_manager._next_status = "failed"

    with pytest.raises(RuntimeError, match="pipeline failed"):
        await activity("foo")

    assert coordinator_with_client._last_status["foo"] == "failed"


async def test_resets_failed_state_before_rerun(
    coordinator_with_client, fake_manager, activity
):
    _register(fake_manager)
    fake_manager.pipelines["foo"].status = PipelineStatus.FAILED
    fake_manager._next_status = "completed"

    assert await activity("foo") == "completed"
    assert fake_manager.pipelines["foo"].status == PipelineStatus.COMPLETED


async def test_unknown_pipeline_raises(coordinator_with_client, activity):
    with pytest.raises(ValueError, match="unknown pipeline"):
        await activity("foo")


async def test_already_running_returns_skipped(
    coordinator_with_client, fake_manager, activity
):
    _register(fake_manager)
    fake_manager._start_raises = RuntimeError("already running")

    result = await activity("foo")
    assert result.startswith("skipped:")
    assert coordinator_with_client._last_status["foo"] == "skipped"


async def test_cancelled(coordinator_with_client, fake_manager, activity):
    import asyncio

    _register(fake_manager)

    def cancelled_start(pid):
        async def _run():
            raise asyncio.CancelledError()

        return asyncio.create_task(_run())

    fake_manager.start_pipeline = cancelled_start

    with pytest.raises(asyncio.CancelledError):
        await activity("foo")

    assert coordinator_with_client._last_status["foo"] == "cancelled"
    assert fake_manager.pipelines["foo"].status == PipelineStatus.CANCELLED


async def test_credit_pool_acquire_and_release(fake_manager):
    coord = TemporalCoordinator(
        fake_manager,
        address="localhost:7233",
        task_queue="test-queue",
        total_credits=10,
    )
    _register(fake_manager)
    fake_manager._next_status = "completed"
    coord._costs["foo"] = 3
    activity = _make_activity(coord)

    assert await activity("foo") == "completed"
    assert coord._credit_pool.available == 10


async def test_credit_pool_clamps_oversize_cost(fake_manager):
    """Regression: cost > total_credits must not over-release."""
    coord = TemporalCoordinator(
        fake_manager,
        address="localhost:7233",
        task_queue="test-queue",
        total_credits=4,
    )
    _register(fake_manager)
    fake_manager._next_status = "completed"
    coord._costs["foo"] = 100  # >> total_credits
    activity = _make_activity(coord)

    assert await activity("foo") == "completed"
    assert coord._credit_pool.available == 4
