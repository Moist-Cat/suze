"""Tests for Application / SatelliteSpec / ViewSpec."""

import pytest
from pydantic import BaseModel

from suze.warehouse.app import Application, SatelliteSpec, ViewSpec
from suze.warehouse.core import CoreItem

from conftest import AppSchema, SimpleSat, SecondSat, OptionalSat


# ---------------------------------------------------------------------------
# Application registration
# ---------------------------------------------------------------------------


def test_application_registers_itself():
    from suze.warehouse.registry import get_app

    app = Application("myapp", schema=AppSchema)
    assert get_app("myapp") is app


def test_application_requires_coreitem_subclass():
    with pytest.raises(TypeError, match="must subclass CoreItem"):
        Application("bad", schema=BaseModel)


# ---------------------------------------------------------------------------
# register_pipeline
# ---------------------------------------------------------------------------


def test_register_pipeline_happy_path():
    app = Application("myapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    assert isinstance(spec, SatelliteSpec)
    assert spec.app == "myapp"
    assert spec.name == "s1"
    assert spec.table == "facts_s1"
    assert spec.model is SimpleSat


def test_register_pipeline_duplicate_name_raises():
    app = Application("myapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    with pytest.raises(ValueError, match="already registered"):
        app.register_pipeline("s1", model=SimpleSat, retention_days=None)


def test_register_pipeline_model_must_extend_schema():
    class Wrong(CoreItem):
        pass

    app = Application("myapp", schema=AppSchema)
    with pytest.raises(TypeError, match="must extend"):
        app.register_pipeline("s1", model=Wrong, retention_days=None)


def test_register_pipeline_field_collision_raises():
    app = Application("myapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)

    class Colliding(AppSchema):
        count: int  # collides with SimpleSat.count

    with pytest.raises(ValueError, match="collide"):
        app.register_pipeline("s2", model=Colliding, retention_days=None)


def test_register_pipeline_reserved_field_raises():
    class BadSat(AppSchema):
        entity_id: str

    app = Application("myapp", schema=AppSchema)
    with pytest.raises(ValueError, match="reserved"):
        app.register_pipeline("s1", model=BadSat, retention_days=None)


def test_register_pipeline_reserved_valid_from_raises():
    class BadSat(AppSchema):
        valid_from: str

    app = Application("myapp", schema=AppSchema)
    with pytest.raises(ValueError, match="reserved"):
        app.register_pipeline("s1", model=BadSat, retention_days=None)


def test_register_pipeline_with_columnar_fields():
    app = Application("myapp", schema=AppSchema)
    spec = app.register_pipeline(
        "s1",
        model=SimpleSat,
        retention_days=None,
        columnar_fields={"label"},
    )
    assert spec.columnar_fields == {"label"}


# ---------------------------------------------------------------------------
# add_view
# ---------------------------------------------------------------------------


def test_add_view_happy_path():
    app = Application("myapp", schema=AppSchema)
    view = app.add_view("v1", depends_on=["myapp/s1"])
    assert isinstance(view, ViewSpec)
    assert view.table_name == "v_myapp_v1"
    assert view.depends_on == ["myapp/s1"]


def test_add_view_defaults():
    app = Application("myapp", schema=AppSchema)
    view = app.add_view("v1", depends_on=[])
    assert view.required_sources == []
    assert view.field_priority == {}


def test_add_view_with_priority():
    app = Application("myapp", schema=AppSchema)
    view = app.add_view(
        "v1",
        depends_on=["a/s1", "b/s2"],
        field_priority={"name": ["b/s2", "a/s1"]},
    )
    assert view.field_priority == {"name": ["b/s2", "a/s1"]}


# ---------------------------------------------------------------------------
# sink()
# ---------------------------------------------------------------------------


def test_sink_unknown_pipeline_raises():
    app = Application("myapp", schema=AppSchema)
    with pytest.raises(KeyError, match="not registered"):
        app.sink("nope")


def test_sink_returns_lazy_sink():
    from suze.warehouse.sink import LazySink

    app = Application("myapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    s = app.sink("s1")
    assert isinstance(s, LazySink)


def test_sink_lazy_does_not_resolve_until_write():
    """Construction must not require a configured warehouse."""
    app = Application("myapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    # No configure(...) yet — sink construction must succeed
    app.sink("s1")  # no raise
