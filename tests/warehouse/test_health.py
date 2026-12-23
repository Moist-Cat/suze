"""Tests for health.py — check_satellite / check_hub / check_views / check_all."""

import pytest

from suze.warehouse.app import Application
from suze.warehouse.health import (
    Issue,
    Level,
    MigrationRequired,
    check_all,
    check_hub,
    check_satellite,
    check_views,
    raise_on_errors,
)
from suze.warehouse.utils import add_metadata
from suze.warehouse.construct import columns_for_model

from conftest import AppSchema, SimpleSat


@pytest.fixture
def app_with_sat():
    app = Application("testapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    return app, spec


def _desired(fake_warehouse, spec):
    return add_metadata(
        columns_for_model(spec.model, type_map=fake_warehouse.type_map()),
        fake_warehouse.type_map(),
    )


# ---------------------------------------------------------------------------
# check_satellite
# ---------------------------------------------------------------------------


def test_check_satellite_missing_table(fake_warehouse, app_with_sat):
    app, spec = app_with_sat
    issues = check_satellite(fake_warehouse, app, spec)
    assert len(issues) == 1
    assert issues[0].level == Level.ERROR
    assert "table missing" in issues[0].message


def test_check_satellite_ok_when_all_columns_present(fake_warehouse, app_with_sat):
    app, spec = app_with_sat
    fake_warehouse.seed_table(spec.table, _desired(fake_warehouse, spec))
    issues = check_satellite(fake_warehouse, app, spec)
    assert issues == []


def test_check_satellite_missing_column(fake_warehouse, app_with_sat):
    app, spec = app_with_sat
    cols = _desired(fake_warehouse, spec)
    cols.pop("label", None)
    fake_warehouse.seed_table(spec.table, cols)
    issues = check_satellite(fake_warehouse, app, spec)
    assert any(i.level == Level.ERROR and "label" in i.message for i in issues)


def test_check_satellite_extra_column(fake_warehouse, app_with_sat):
    app, spec = app_with_sat
    cols = _desired(fake_warehouse, spec)
    cols["legacy"] = "TEXT"
    fake_warehouse.seed_table(spec.table, cols)
    issues = check_satellite(fake_warehouse, app, spec)
    assert any(i.level == Level.WARN and "legacy" in i.message for i in issues)


def test_check_satellite_case_insensitive_column_match(fake_warehouse, app_with_sat):
    """A DB with uppercase column names must not report false positives."""
    app, spec = app_with_sat
    cols = {k.upper(): v for k, v in _desired(fake_warehouse, spec).items()}
    fake_warehouse.seed_table(spec.table, cols)
    issues = check_satellite(fake_warehouse, app, spec)
    # All desired lowercase names match the uppercase DB names → no error
    assert not any(i.level == Level.ERROR for i in issues)


# ---------------------------------------------------------------------------
# check_hub
# ---------------------------------------------------------------------------


def test_check_hub_missing(fake_warehouse):
    issues = check_hub(fake_warehouse)
    assert len(issues) == 1
    assert issues[0].level == Level.ERROR
    assert issues[0].target == "entities"


def test_check_hub_present(fake_warehouse):
    fake_warehouse.seed_hub()
    assert check_hub(fake_warehouse) == []


# ---------------------------------------------------------------------------
# check_views
# ---------------------------------------------------------------------------


def test_check_views_missing(fake_warehouse):
    app = Application("testapp", schema=AppSchema)
    app.add_view("myview", depends_on=[])
    issues = check_views(fake_warehouse, app)
    assert len(issues) == 1
    assert issues[0].level == Level.WARN
    assert "v_testapp_myview" in issues[0].target


def test_check_views_present(fake_warehouse):
    app = Application("testapp", schema=AppSchema)
    app.add_view("myview", depends_on=[])
    fake_warehouse._views["v_testapp_myview"] = "CREATE VIEW ..."
    assert check_views(fake_warehouse, app) == []


# ---------------------------------------------------------------------------
# check_all
# ---------------------------------------------------------------------------


def test_check_all_combines(fake_warehouse, app_with_sat):
    issues = check_all(fake_warehouse)
    levels = {i.level for i in issues}
    assert Level.ERROR in levels  # missing hub


# ---------------------------------------------------------------------------
# raise_on_errors
# ---------------------------------------------------------------------------


def test_raise_on_errors_with_errors():
    issues = [Issue(Level.ERROR, "s", "t", "bad")]
    with pytest.raises(MigrationRequired, match="bad"):
        raise_on_errors(issues, "scope")


def test_raise_on_errors_with_only_warnings():
    issues = [Issue(Level.WARN, "s", "t", "note")]
    raise_on_errors(issues, "scope")  # no raise


def test_raise_on_errors_empty():
    raise_on_errors([], "scope")
