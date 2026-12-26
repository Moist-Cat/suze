"""Pure-logic tests: no coordinator IO, no fake client."""

import pytest
from datetime import timedelta

from suze.management.backends.temporal import TemporalCoordinator, _build_retry_policy


class TestBuildRetryPolicy:
    def test_defaults(self):
        p = _build_retry_policy(None)
        assert p.maximum_attempts == 3
        assert p.initial_interval == timedelta(seconds=1)
        assert p.backoff_coefficient == 2.0
        assert p.maximum_interval == timedelta(seconds=60)

    def test_overrides(self):
        p = _build_retry_policy(
            {
                "initial_interval": 5,
                "backoff_coefficient": 1.5,
                "maximum_interval": 300,
                "maximum_attempts": 10,
            }
        )
        assert p.maximum_attempts == 10
        assert p.initial_interval == timedelta(seconds=5)
        assert p.backoff_coefficient == 1.5
        assert p.maximum_interval == timedelta(seconds=300)

    def test_non_retryable_errors(self):
        p = _build_retry_policy({"non_retryable_errors": ["ValueError"]})
        assert "ValueError" in p.non_retryable_error_types


class TestBuildSpec:
    def test_ttl_default(self):
        spec = TemporalCoordinator._build_spec({})
        assert spec.intervals[0].every == timedelta(seconds=30)

    def test_ttl_threshold_override(self):
        spec = TemporalCoordinator._build_spec({"ttl_threshold": 120})
        assert spec.intervals[0].every == timedelta(seconds=60)

    def test_ttl_minimum_interval(self):
        spec = TemporalCoordinator._build_spec({"ttl_threshold": 5})
        assert spec.intervals[0].every == timedelta(seconds=10)

    def test_interval_trigger(self):
        spec = TemporalCoordinator._build_spec(
            {
                "trigger": "interval",
                "interval": 90,
            }
        )
        assert spec.intervals[0].every == timedelta(seconds=90)

    def test_interval_trigger_default(self):
        spec = TemporalCoordinator._build_spec({"trigger": "interval"})
        assert spec.intervals[0].every == timedelta(seconds=60)

    def test_cron_trigger(self):
        spec = TemporalCoordinator._build_spec(
            {
                "trigger": "cron",
                "cron": "0 * * * *",
            }
        )
        assert spec.cron_expressions == ["0 * * * *"]


class TestParentOf:
    @pytest.mark.parametrize(
        "pid,expected",
        [
            ("foo", "foo"),
            ("foo#shard-0", "foo"),
            ("foo#shard-10", "foo"),
            ("foo#shard-bar#shard-0", "foo"),  # first #shard- wins
        ],
    )
    def test_parent(self, pid, expected):
        assert TemporalCoordinator._parent_of(pid) == expected


class TestIsShard:
    def test_sharded(self):
        assert TemporalCoordinator._is_shard("foo#shard-0") is True

    def test_unsharded(self):
        assert TemporalCoordinator._is_shard("foo") is False


class TestAggregateStatus:
    def test_empty(self):
        assert TemporalCoordinator._aggregate_status([]) is None

    def test_all_none_pending(self):
        assert TemporalCoordinator._aggregate_status([None, None]) == "pending"

    def test_all_completed(self):
        assert (
            TemporalCoordinator._aggregate_status(["completed", "completed"])
            == "completed"
        )

    def test_completed_and_skipped_counts_as_completed(self):
        assert (
            TemporalCoordinator._aggregate_status(["completed", "skipped"])
            == "completed"
        )

    def test_one_failed(self):
        assert (
            TemporalCoordinator._aggregate_status(["completed", "failed"]) == "failed"
        )

    def test_running(self):
        assert (
            TemporalCoordinator._aggregate_status(["running", "pending"]) == "running"
        )

    def test_all_cancelled(self):
        assert (
            TemporalCoordinator._aggregate_status(["cancelled", "cancelled"])
            == "cancelled"
        )

    def test_mixed_partial(self):
        assert TemporalCoordinator._aggregate_status(["completed", None]) == "partial"


class TestBuildSchedule:
    def test_action_args(self, coordinator):
        schedule = coordinator._build_schedule(
            "parent#shard-0",
            {
                "timeout_seconds": 300,
                "retry": {"maximum_attempts": 5},
            },
        )
        assert schedule.action.args == [
            "parent#shard-0",
            300,
            {"maximum_attempts": 5},
        ]

    def test_action_id(self, coordinator):
        schedule = coordinator._build_schedule("foo", {})
        assert schedule.action.id == "suze-foo"

    def test_action_task_queue_default(self, coordinator):
        schedule = coordinator._build_schedule("foo", {})
        assert schedule.action.task_queue == "test-queue"

    def test_action_task_queue_override(self, coordinator):
        schedule = coordinator._build_schedule("foo", {"task_queue": "io"})
        assert schedule.action.task_queue == "io"

    def test_overlap_policy(self, coordinator):
        from temporalio.client import ScheduleOverlapPolicy

        schedule = coordinator._build_schedule("foo", {})
        assert schedule.policy.overlap == ScheduleOverlapPolicy.SKIP
