"""Tests for views.py — build_view_sql and sync_views."""

import pytest

from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem
from suze.warehouse.views import _ref_parts, build_view_sql, sync_views

from conftest import AppSchema, FakeWarehouse, SimpleSat, SecondSat


# ---------------------------------------------------------------------------
# _ref_parts
# ---------------------------------------------------------------------------


def test_ref_parts_with_slash():
    app, pipe = _ref_parts("myapp/s1")
    assert app == "myapp"
    assert pipe == "s1"


def test_ref_parts_shorthand_unique():
    app = Application("app1", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    a, p = _ref_parts("s1")
    assert a == "app1"
    assert p == "s1"


def test_ref_parts_shorthand_ambiguous():
    app1 = Application("app1", schema=AppSchema)
    app1.register_pipeline("s1", model=SimpleSat, retention_days=None)
    app2 = Application("app2", schema=AppSchema)
    app2.register_pipeline("s1", model=SecondSat, retention_days=None)
    with pytest.raises(ValueError, match="Ambiguous"):
        _ref_parts("s1")


def test_ref_parts_unknown():
    with pytest.raises(ValueError, match="Ambiguous or unknown"):
        _ref_parts("nonexistent")


# ---------------------------------------------------------------------------
# build_view_sql
# ---------------------------------------------------------------------------


@pytest.fixture
def app_with_satellites():
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    app.register_pipeline("s2", model=SecondSat, retention_days=None)
    return app


def test_build_view_sql_basic(app_with_satellites):
    view = app_with_satellites.add_view("v1", depends_on=["testapp/s1", "testapp/s2"])
    sql = build_view_sql(app_with_satellites, view)
    assert "CREATE OR REPLACE VIEW v_testapp_v1" in sql
    assert "SELECT" in sql
    assert "FROM entities e" in sql


def test_build_view_sql_selects_id(app_with_satellites):
    view = app_with_satellites.add_view("v1", depends_on=["testapp/s1"])
    sql = build_view_sql(app_with_satellites, view)
    assert "e.id AS id" in sql


def test_build_view_sql_joins_satellites(app_with_satellites):
    view = app_with_satellites.add_view("v1", depends_on=["testapp/s1", "testapp/s2"])
    sql = build_view_sql(app_with_satellites, view)
    assert "facts_s1" in sql
    assert "facts_s2" in sql
    # CURRENT-row filter
    assert "valid_to IS NULL" in sql
    assert "quarantined IS false" in sql


def test_build_view_sql_required_sources_use_inner_join(app_with_satellites):
    view = app_with_satellites.add_view(
        "v1",
        depends_on=["testapp/s1", "testapp/s2"],
        required_sources=["testapp/s2"],
    )
    sql = build_view_sql(app_with_satellites, view)
    # `s2` gets JOIN, `s1` gets LEFT JOIN
    assert "JOIN facts_s2" in sql
    assert "LEFT JOIN facts_s1" in sql


def test_build_view_sql_core_field_coalesce(app_with_satellites):
    view = app_with_satellites.add_view("v1", depends_on=["testapp/s1", "testapp/s2"])
    sql = build_view_sql(app_with_satellites, view)
    # `quarantined` is a core field (from CoreItem) — coalesced across sources
    assert "COALESCE" in sql
    assert "AS quarantined" in sql


def test_build_view_sql_field_priority(app_with_satellites):
    view = app_with_satellites.add_view(
        "v1",
        depends_on=["testapp/s1", "testapp/s2"],
        field_priority={"common": ["testapp/s2", "testapp/s1"]},
    )
    sql = build_view_sql(app_with_satellites, view)
    # s2 comes first in COALESCE for `common`
    assert sql.index("s_testapp_s2.common") < sql.index("s_testapp_s1.common")


def test_build_view_sql_satellite_specific_field(app_with_satellites):
    """Fields unique to one satellite are aliased by name."""
    view = app_with_satellites.add_view("v1", depends_on=["testapp/s1"])
    sql = build_view_sql(app_with_satellites, view)
    assert "s_testapp_s1.count AS count" in sql
    assert "s_testapp_s1.label AS label" in sql


# ---------------------------------------------------------------------------
# sync_views
# ---------------------------------------------------------------------------


def test_sync_views_dry_run(app_with_satellites):
    app_with_satellites.add_view("v1", depends_on=["testapp/s1"])
    wh = FakeWarehouse()
    statements = sync_views(wh, dry_run=True)
    assert len(statements) == 1
    assert wh._view_calls == []


def test_sync_views_executes(app_with_satellites):
    app_with_satellites.add_view("v1", depends_on=["testapp/s1"])
    wh = FakeWarehouse()
    statements = sync_views(wh, dry_run=False)
    assert len(statements) == 1
    assert len(wh._view_calls) == 1
    assert wh._view_calls[0][0] == "v_testapp_v1"


def test_sync_views_empty(app_with_satellites):
    wh = FakeWarehouse()
    assert sync_views(wh) == []
