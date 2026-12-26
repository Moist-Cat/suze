"""Coordinator tests with a fake Temporal client (no server needed)."""

import pytest

from suze.management.backends.temporal import TemporalCoordinator


pytestmark = pytest.mark.asyncio


# ---------- add / upsert ----------


async def test_add_creates_schedule(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo", trigger="interval", interval=60)
    assert "foo" in coordinator_with_client._pipelines
    assert "suze-foo" in fake_client.schedules


async def test_add_stores_config(coordinator_with_client):
    cfg = {"trigger": "interval", "interval": 60, "cost": 3}
    await coordinator_with_client.add("foo", **cfg)
    assert coordinator_with_client._pipelines["foo"] == cfg
    assert coordinator_with_client._costs["foo"] == 3
    assert coordinator_with_client._enabled["foo"] is True


async def test_add_without_client_stores_only(coordinator):
    await coordinator.add("foo", trigger="interval", interval=60)
    assert "foo" in coordinator._pipelines
    assert coordinator._schedules == {}


async def test_add_updates_existing_schedule(coordinator_with_client, fake_client):
    old = 636
    await coordinator_with_client.add("foo", trigger="ttl", ttl_threshold=old)
    old_schedule, old_handle = fake_client.schedules["suze-foo"]
    old_every = old_schedule.spec.intervals[0].every
    assert old_every.total_seconds() == old // 2

    new = 777
    await coordinator_with_client.add("foo", trigger="interval", interval=new)
    new_schedule, new_handle = fake_client.schedules["suze-foo"]

    # Handle is reused: update happened in place on the server side.
    assert new_handle is old_handle
    # A fresh Schedule object is sent on the update.
    assert new_schedule is not old_schedule
    # The update took effect.
    assert new_schedule.spec.intervals[0].every.total_seconds() == new
    # The old Schedule object is immutable / unmutated.
    assert old_schedule.spec.intervals[0].every == old_every
    # And the handle records what was pushed.
    assert old_handle.updated_schedule is new_schedule


async def test_add_recreates_when_update_fails(
    coordinator_with_client, fake_client, monkeypatch
):
    await coordinator_with_client.add("foo")
    handle = fake_client.schedules["suze-foo"][1]

    async def fail_update(fn):
        raise RuntimeError("update failed")

    monkeypatch.setattr(handle, "update", fail_update)
    await coordinator_with_client.add("foo", trigger="interval", interval=30)

    new_handle = fake_client.schedules["suze-foo"][1]
    assert new_handle is not handle


async def test_add_preserves_disabled_state(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    await coordinator_with_client.set_enabled("foo", False)
    assert fake_client.schedules["suze-foo"][1]._paused is True

    # Re-add with updated config — must stay paused.
    await coordinator_with_client.add("foo", trigger="interval", interval=30)
    assert fake_client.schedules["suze-foo"][1]._paused is True


async def test_add_warns_unserved_queue(coordinator_with_client, caplog):
    await coordinator_with_client.add("foo", task_queue="other-cluster")
    assert "other-cluster" in caplog.text
    assert "does not serve" in caplog.text


# ---------- remove ----------


async def test_remove_deletes_and_cleans_state(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    handle = fake_client.schedules["suze-foo"][1]
    await coordinator_with_client.remove("foo")
    assert handle._deleted is True
    assert "foo" not in coordinator_with_client._pipelines
    assert "foo" not in coordinator_with_client._groups


async def test_remove_unknown_is_noop(coordinator_with_client):
    await coordinator_with_client.remove("unknown")  # should not raise


# ---------- set_enabled ----------


async def test_set_enabled_pauses(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    await coordinator_with_client.set_enabled("foo", False)
    assert fake_client.schedules["suze-foo"][1]._paused is True
    assert coordinator_with_client._enabled["foo"] is False


async def test_set_enabled_resumes(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    await coordinator_with_client.set_enabled("foo", False)
    await coordinator_with_client.set_enabled("foo", True)
    assert fake_client.schedules["suze-foo"][1]._paused is False


async def test_set_enabled_fans_out_to_shards(coordinator_with_client, fake_client):
    for i in range(3):
        await coordinator_with_client.add(f"parent#shard-{i}")
    await coordinator_with_client.set_enabled("parent", False)
    for i in range(3):
        assert fake_client.schedules[f"suze-parent#shard-{i}"][1]._paused is True


# ---------- request_run ----------


async def test_request_run_single(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    result = await coordinator_with_client.request_run("foo")
    assert result == "completed"
    assert len(fake_client.workflows_started) == 1
    assert fake_client.workflows_started[0]["args"][0] == "foo"


async def test_request_run_uses_pipeline_task_queue(
    coordinator_with_client, fake_client
):
    await coordinator_with_client.add("foo", task_queue="io-cluster")
    await coordinator_with_client.request_run("foo")
    call = fake_client.workflows_started[0]
    assert call["kwargs"]["task_queue"] == "io-cluster"


async def test_request_run_fans_out_to_shards(coordinator_with_client, fake_client):
    for i in range(3):
        await coordinator_with_client.add(f"parent#shard-{i}")
    result = await coordinator_with_client.request_run("parent")
    assert result == "completed"
    assert len(fake_client.workflows_started) == 3
    args = {c["args"][0] for c in fake_client.workflows_started}
    assert args == {"parent#shard-0", "parent#shard-1", "parent#shard-2"}


async def test_request_run_aggregates_failed(coordinator_with_client, monkeypatch):
    for i in range(2):
        await coordinator_with_client.add(f"parent#shard-{i}")

    async def fake_run_one(pid):
        return "failed" if pid == "parent#shard-0" else "completed"

    monkeypatch.setattr(coordinator_with_client, "_run_one", fake_run_one)
    assert await coordinator_with_client.request_run("parent") == "failed"


async def test_request_run_aggregates_skipped_as_completed(
    coordinator_with_client, monkeypatch
):
    for i in range(2):
        await coordinator_with_client.add(f"parent#shard-{i}")

    async def fake_run_one(pid):
        return "skipped" if pid == "parent#shard-0" else "completed"

    monkeypatch.setattr(coordinator_with_client, "_run_one", fake_run_one)
    assert await coordinator_with_client.request_run("parent") == "completed"


async def test_request_run_aggregates_cancelled(coordinator_with_client, monkeypatch):
    import asyncio

    for i in range(2):
        await coordinator_with_client.add(f"parent#shard-{i}")

    async def fake_run_one(pid):
        raise asyncio.CancelledError()

    monkeypatch.setattr(coordinator_with_client, "_run_one", fake_run_one)
    assert await coordinator_with_client.request_run("parent") == "cancelled"


# ---------- _resolve_targets ----------


async def test_resolve_targets_shard(coordinator_with_client):
    await coordinator_with_client.add("parent#shard-0")
    await coordinator_with_client.add("parent#shard-1")
    assert coordinator_with_client._resolve_targets("parent#shard-0") == [
        "parent#shard-0"
    ]


async def test_resolve_targets_parent(coordinator_with_client):
    for i in range(3):
        await coordinator_with_client.add(f"parent#shard-{i}")
    assert coordinator_with_client._resolve_targets("parent") == [
        "parent#shard-0",
        "parent#shard-1",
        "parent#shard-2",
    ]


async def test_resolve_targets_unsharded(coordinator_with_client):
    await coordinator_with_client.add("solo")
    assert coordinator_with_client._resolve_targets("solo") == ["solo"]


async def test_resolve_targets_unknown(coordinator_with_client):
    assert coordinator_with_client._resolve_targets("mystery") == ["mystery"]


# ---------- introspection ----------


async def test_group_summaries_rollup(coordinator_with_client):
    for i in range(3):
        await coordinator_with_client.add(f"parent#shard-{i}")
    for i in range(3):
        coordinator_with_client._last_status[f"parent#shard-{i}"] = "completed"
    g = coordinator_with_client.group_summaries()
    assert g["parent"]["shards"] == 3
    assert g["parent"]["aggregate"] == "completed"


async def test_group_summaries_mixed(coordinator_with_client):
    for i in range(2):
        await coordinator_with_client.add(f"parent#shard-{i}")
    coordinator_with_client._last_status["parent#shard-0"] = "completed"
    coordinator_with_client._last_status["parent#shard-1"] = "failed"
    assert coordinator_with_client.group_summaries()["parent"]["aggregate"] == "failed"


async def test_entry_report(coordinator_with_client):
    await coordinator_with_client.add("parent#shard-0", task_queue="io")
    e = coordinator_with_client.entry_report("parent#shard-0")
    assert e["parent"] == "parent"
    assert e["is_shard"] is True
    assert e["task_queue"] == "io"
    assert e["schedule_id"] == "suze-parent#shard-0"


# ---------- reconcile / prune ----------


async def test_reconcile_adds_new(coordinator_with_client, fake_client):
    await coordinator_with_client.reconcile(
        {
            "foo": {"trigger": "interval", "interval": 60},
            "bar": {"trigger": "interval", "interval": 60},
        }
    )
    assert "suze-foo" in fake_client.schedules
    assert "suze-bar" in fake_client.schedules


async def test_reconcile_removes_old(coordinator_with_client, fake_client):
    await coordinator_with_client.add("foo")
    await coordinator_with_client.add("bar")
    await coordinator_with_client.reconcile({"foo": {}})
    assert "suze-foo" in fake_client.schedules
    assert "suze-bar" not in fake_client.schedules


async def test_reconcile_prunes_orphans(coordinator_with_client, fake_client):
    await coordinator_with_client.add("orphan")
    await coordinator_with_client.reconcile({"other": {}})
    assert "suze-orphan" not in fake_client.schedules
    assert "suze-other" in fake_client.schedules


async def test_prune_orphans_leaves_other_queues(coordinator_with_client, fake_client):
    from datetime import timedelta
    from temporalio.client import (
        Schedule,
        ScheduleActionStartWorkflow,
        ScheduleIntervalSpec,
        ScheduleOverlapPolicy,
        SchedulePolicy,
        ScheduleSpec,
    )
    from suze.management.backends.temporal import RunPipelineWorkflow

    await coordinator_with_client.add("mine", task_queue="test-queue")
    await coordinator_with_client.add("theirs", task_queue="other-cluster")

    orphan = Schedule(
        action=ScheduleActionStartWorkflow(
            RunPipelineWorkflow.run,
            args=[],
            id="suze-orphan-other",
            task_queue="other-cluster",
        ),
        spec=ScheduleSpec(
            intervals=[ScheduleIntervalSpec(every=timedelta(seconds=60))]
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )
    await fake_client.create_schedule("suze-orphan-other", orphan)

    await coordinator_with_client._prune_orphans({"mine"})
    assert "suze-theirs" in fake_client.schedules
    assert "suze-orphan-other" in fake_client.schedules
