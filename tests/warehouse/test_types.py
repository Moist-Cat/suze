"""Tests for TypeMap."""

import pytest
from typing import Any

from suze.warehouse.types import REJECTION_TABLE, TypeMap

from conftest import make_type_map


def test_primitives_registered():
    tm = make_type_map()
    assert tm.for_type(str) == "TEXT"
    assert tm.for_type(int) == "BIGINT"
    assert tm.for_type(float) == "DOUBLE"
    assert tm.for_type(bool) == "BOOLEAN"


def test_unregistered_type_returns_none():
    tm = make_type_map()
    assert tm.for_type(bytes) is None


def test_register_new_type():
    tm = make_type_map()
    tm.register(bytes, "BYTEA")
    assert tm.for_type(bytes) == "BYTEA"


def test_register_duplicate_raises():
    tm = make_type_map()
    with pytest.raises(ValueError, match="already registered"):
        tm.register(str, "VARCHAR")


def test_coerce_reuses_target_type():
    tm = make_type_map()
    tm.coerce(object, int)
    assert tm.for_type(object) == "BIGINT"


def test_coerce_to_unregistered_raises():
    tm = make_type_map()
    with pytest.raises(ValueError, match="unregistered"):
        tm.coerce(bytes, object)


def test_array():
    tm = make_type_map()
    assert tm.array("TEXT") == "TEXT[]"


def test_properties():
    tm = make_type_map()
    assert tm.json == "JSONB"
    assert tm.text == "TEXT"
    assert tm.timestamp_tz == "TIMESTAMPTZ"


def test_rejection_table_contains_naive_datetime():
    from datetime import datetime

    assert datetime in REJECTION_TABLE
    assert REJECTION_TABLE[datetime].__name__ == "AwareDatetime"


def test_construct_with_custom_array():
    tm = TypeMap(
        {str: "STRING"},
        json="STRING",
        text="STRING",
        timestamp_tz="TIMESTAMP",
        array_of=lambda t: f"ARRAY<{t}>",
    )
    assert tm.array("STRING") == "ARRAY<STRING>"
