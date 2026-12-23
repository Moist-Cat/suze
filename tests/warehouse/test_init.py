"""Tests for suze.warehouse.__init__ — configure / get_warehouse / reset."""

import pytest

from suze.warehouse import (
    configure,
    get_warehouse,
    reset_warehouse,
)


def test_get_warehouse_without_configure_raises():
    with pytest.raises(RuntimeError, match="not configured"):
        get_warehouse()


def test_configure_with_warehouse_instance(fake_warehouse):
    configure(warehouse=fake_warehouse)
    assert get_warehouse() is fake_warehouse


def test_configure_with_both_warehouse_and_engine_raises(fake_warehouse):
    with pytest.raises(ValueError, match="either"):
        configure(warehouse=fake_warehouse, engine="postgres", uri="postgresql://x")


def test_configure_with_engine_only_raises():
    with pytest.raises(ValueError, match="requires either"):
        configure(engine="postgres")


def test_configure_with_uri_only_raises():
    with pytest.raises(ValueError, match="requires either"):
        configure(uri="postgresql://x")


def test_configure_with_nothing_raises():
    with pytest.raises(ValueError, match="requires either"):
        configure()


def test_configure_unknown_engine_raises():
    with pytest.raises(ValueError, match="unknown warehouse engine"):
        configure(engine="mysql", uri="mysql://x")


def test_configure_twice_overwrites(fake_warehouse):
    """Docstring: second call overwrites; it's a slot, not a registry."""
    w1 = fake_warehouse
    w2 = type(fake_warehouse)()
    configure(warehouse=w1)
    configure(warehouse=w2)
    assert get_warehouse() is w2


def test_reset_clears(fake_warehouse):
    configure(warehouse=fake_warehouse)
    reset_warehouse()
    with pytest.raises(RuntimeError):
        get_warehouse()


def test_reset_is_idempotent():
    reset_warehouse()  # already None
    reset_warehouse()
