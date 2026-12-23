"""Tests for registry — register / get / iter / isolated_registry."""

import pytest

from suze.warehouse import registry as reg
from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem


class _Schema(CoreItem):
    pass


def _make_app(name="a"):
    return Application(name, schema=_Schema)


def test_register_app_happy_path():
    app = _make_app("app1")
    assert reg.get_app("app1") is app


def test_register_app_duplicate_different_instance_raises():
    _make_app("app1")
    with pytest.raises(ValueError, match="already registered"):
        _make_app("app1")


def test_register_app_same_instance_is_idempotent():
    app = _make_app("app1")
    reg.register_app(app)  # no raise


def test_get_app_missing_raises_lookup_error():
    with pytest.raises(LookupError):
        reg.get_app("nope")


def test_get_app_message_mentions_entry():
    with pytest.raises(LookupError, match="warehouse.entry"):
        reg.get_app("nope")


def test_unregister_app():
    _make_app("app1")
    reg.unregister_app("app1")
    with pytest.raises(LookupError):
        reg.get_app("app1")


def test_unregister_missing_is_noop():
    reg.unregister_app("nope")  # no raise


def test_iter_apps():
    a = _make_app("a")
    b = _make_app("b")
    assert set(reg.iter_apps()) == {a, b}


def test_iter_satellites():
    from conftest import AppSchema, SimpleSat

    app = Application("withsat", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    pairs = list(reg.iter_satellites())
    assert len(pairs) == 1
    assert pairs[0][0] is app
    assert pairs[0][1] == "s1"


def test_isolated_registry_clears_and_restores():
    """A leak outside the block must survive; a leak inside must be cleared."""
    outer = _make_app("outer")
    with reg.isolated_registry():
        assert list(reg.iter_apps()) == []
        _make_app("inner")
        assert reg.get_app("inner")
    # outer restored
    assert reg.get_app("outer") is outer
    with pytest.raises(LookupError):
        reg.get_app("inner")


def test_isolated_registry_restores_on_exception():
    outer = _make_app("outer")
    with pytest.raises(RuntimeError):
        with reg.isolated_registry():
            _make_app("inner")
            raise RuntimeError("boom")
    assert reg.get_app("outer") is outer


def test_isolated_registry_nested():
    _make_app("outer")
    with reg.isolated_registry():
        _make_app("mid")
        with reg.isolated_registry():
            assert list(reg.iter_apps()) == []
            _make_app("inner")
        assert reg.get_app("mid")
    assert reg.get_app("outer")
