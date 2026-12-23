"""Tests for migrate.py — plan and apply."""

import pytest

from suze.warehouse.app import Application
from suze.warehouse.base import AddColumn, CreateTable
from suze.warehouse.core import CoreItem
from suze.warehouse.construct import columns_for_model
from suze.warehouse.migrate import apply, plan
from suze.warehouse.utils import add_metadata

from conftest import AppSchema, SimpleSat, SecondSat


@pytest.fixture
def app_with_satellite():
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    return app


# ---------------------------------------------------------------------------
# plan
# ---------------------------------------------------------------------------


def test_plan_creates_hub_when_missing(fake_warehouse, app_with_satellite):
    actions, errors = plan(fake_warehouse)
    table_names = [a.table for a in actions if isinstance(a, CreateTable)]
    assert "entities" in table_names


def test_plan_does_not_recreate_existing_hub(fake_warehouse, app_with_satellite):
    fake_warehouse.seed_hub()
    actions, _ = plan(fake_warehouse)
    assert not any(
        isinstance(a, CreateTable) and a.table == "entities" for a in actions
    )


def test_plan_creates_satellite_table(fake_warehouse, app_with_satellite):
    fake_warehouse.seed_hub()
    actions, _ = plan(fake_warehouse)
    sat_actions = [
        a for a in actions if isinstance(a, CreateTable) and a.table == "facts_s1"
    ]
    assert len(sat_actions) == 1
    assert "entity_id" in sat_actions[0].columns
    assert "valid_from" in sat_actions[0].columns
    assert sat_actions[0].primary_key == ["entity_id", "valid_from"]


def test_plan_creates_add_column_for_new_field(fake_warehouse, app_with_satellite):
    fake_warehouse.seed_hub()
    # Pre-create the satellite without the `label` column
    fake_warehouse.seed_table("facts_s1", {"entity_id": "TEXT NOT NULL"})
    actions, _ = plan(fake_warehouse)
    added = [a for a in actions if isinstance(a, AddColumn)]
    added_names = {a.name for a in added}
    assert "label" in added_names


def test_plan_add_column_for_not_null_is_also_an_error(
    fake_warehouse, app_with_satellite
):
    fake_warehouse.seed_hub()
    fake_warehouse.seed_table("facts_s1", {"entity_id": "TEXT NOT NULL"})
    _, errors = plan(fake_warehouse)
    assert any("cannot auto-add NOT NULL" in e for e in errors)


def test_plan_optional_add_column_is_not_an_error(fake_warehouse):
    from conftest import OptionalSat

    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=OptionalSat, retention_days=None)
    fake_warehouse.seed_hub()
    fake_warehouse.seed_table("facts_s1", {"entity_id": "TEXT NOT NULL"})
    actions, errors = plan(fake_warehouse)
    added_optional = [
        a for a in actions if isinstance(a, AddColumn) and a.name in ("count", "label")
    ]
    assert added_optional  # optional columns are added
    assert not any("count" in e for e in errors)


def test_plan_reports_dropped_column_as_error(fake_warehouse, app_with_satellite):
    """Additive-only policy: dropped columns are never auto-removed."""
    fake_warehouse.seed_hub()
    fake_warehouse.seed_table(
        "facts_s1",
        {
            "entity_id": "TEXT NOT NULL",
            "count": "BIGINT NOT NULL",
            "label": "TEXT NOT NULL",
            "legacy_column": "TEXT NOT NULL",
        },
    )
    _, errors = plan(fake_warehouse)
    assert any("legacy_column" in e for e in errors)


def test_plan_unmanaged_satellite_skipped(fake_warehouse):
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None, managed=False)
    fake_warehouse.seed_hub()
    actions, errors = plan(fake_warehouse)
    assert not any(a.table == "facts_s1" for a in actions)


def test_plan_apps_filter(fake_warehouse):
    app1 = Application("app1", schema=AppSchema)
    app1.register_pipeline("s1", model=SimpleSat, retention_days=None)

    class Schema2(CoreItem):
        pass

    class Sat2(Schema2):
        x: int

    app2 = Application("app2", schema=Schema2)
    app2.register_pipeline("s2", model=Sat2, retention_days=None)

    fake_warehouse.seed_hub()
    actions, _ = plan(fake_warehouse, apps={"app1"})
    sat_tables = {a.table for a in actions if isinstance(a, CreateTable)}
    assert "facts_s1" in sat_tables
    assert "facts_s2" not in sat_tables


def test_plan_type_change_reported():
    """BUG: docstring says type changes are reported; code only diffs names.

    This test locks the docstring promise. See W-4 in test_xfails.
    """
    pass  # actual assertion is in test_xfails


# ---------------------------------------------------------------------------
# apply
# ---------------------------------------------------------------------------


def test_apply_executes_rendered_statements(fake_warehouse, app_with_satellite):
    fake_warehouse.seed_hub()
    actions, _ = plan(fake_warehouse)
    executed = apply(fake_warehouse, actions)
    assert len(executed) == len(fake_warehouse._executed)
    assert all(sql in executed for sql in fake_warehouse._executed)


def test_apply_empty_actions():
    from conftest import FakeWarehouse

    wh = FakeWarehouse()
    assert apply(wh, []) == []
    assert wh._executed == []
