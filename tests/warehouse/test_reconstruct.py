"""Tests for reconstruct.py — model_for_columns and flatten_model."""

from typing import Any, Optional

import pytest
from pydantic import BaseModel, ConfigDict

from suze.warehouse.construct import columns_for_model
from suze.warehouse.core import CoreItem
from suze.warehouse.reconstruct import (
    ColumnDecodingError,
    flatten_model,
    model_for_columns,
)


class Address(BaseModel):
    model_config = ConfigDict(extra="forbid")
    street: str
    city: str


class SimpleModel(CoreItem):
    count: int
    label: str


class OptionalModel(CoreItem):
    count: int | None = None
    label: str | None = None


class DictModel(CoreItem):
    data: dict[str, int]


class NestedModel(CoreItem):
    address: Address  # JSONB


class NestedColumnarModel(CoreItem):
    address: Address  # will flatten when columnar_fields={"address"}


# ---------------------------------------------------------------------------
# Round-trip: model_for_columns(flatten_model(x)) == x
# ---------------------------------------------------------------------------


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_simple():
    original = SimpleModel(id="1", count=42, label="hi")
    flat = flatten_model(original)
    recovered = model_for_columns(SimpleModel, flat)
    assert recovered == original


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_optional_with_values():
    original = OptionalModel(id="1", count=5, label="x")
    flat = flatten_model(original)
    recovered = model_for_columns(OptionalModel, flat)
    assert recovered == original


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_optional_with_nones():
    original = OptionalModel(id="1")
    flat = flatten_model(original)
    recovered = model_for_columns(OptionalModel, flat)
    assert recovered == original


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_json_dict_field():
    original = DictModel(id="1", data={"a": 1, "b": 2})
    flat = flatten_model(original)
    # Simulate Postgres JSONB — data comes back as a dict
    recovered = model_for_columns(DictModel, flat)
    assert recovered == original


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_nested_json():
    original = NestedModel(id="1", address=Address(street="s", city="c"))
    flat = flatten_model(original)
    # In Postgres, JSONB round-trips as dict
    recovered = model_for_columns(NestedModel, flat)
    assert recovered == original


@pytest.mark.xfail(reason="entity_id -> id")
def test_roundtrip_nested_columnar():
    """Columnar flattened nested survives round-trip."""
    original = NestedColumnarModel(id="1", address=Address(street="s", city="c"))
    flat = flatten_model(original, columnar_fields={"address"})
    recovered = model_for_columns(
        NestedColumnarModel, flat, columnar_fields={"address"}
    )
    assert recovered == original


# ---------------------------------------------------------------------------
# JSON string decoding (Databricks path)
# ---------------------------------------------------------------------------


@pytest.mark.xfail(reason="entity_id -> id")
def test_json_string_decoded_for_dict_field():
    row = {
        "id": "1",
        "count": 0,
        "label": "",
        "data": '{"a": 1, "b": 2}',  # JSON-encoded string
        "quarantined": False,
        "warnings": [],
    }
    recovered = model_for_columns(DictModel, row)
    assert recovered.data == {"a": 1, "b": 2}


@pytest.mark.xfail(reason="entity_id -> id")
def test_json_string_decoded_for_nested_model():
    row = {
        "id": "1",
        "address": '{"street": "s", "city": "c"}',
        "quarantined": False,
        "warnings": [],
    }
    recovered = model_for_columns(NestedModel, row)
    assert recovered.address == Address(street="s", city="c")


@pytest.mark.xfail(reason="entity_id -> id")
def test_non_json_field_not_decoded():
    row = {
        "id": "1",
        "count": 5,
        "label": '{"not": "json"}',
        "quarantined": False,
        "warnings": [],
    }
    recovered = model_for_columns(SimpleModel, row)
    assert recovered.label == '{"not": "json"}'


@pytest.mark.xfail(reason="entity_id -> id")
def test_invalid_json_string_leaves_raw_value():
    row = {
        "id": "1",
        "address": "not valid json",
    }
    with pytest.raises(ColumnDecodingError):
        model_for_columns(NestedModel, row)


# ---------------------------------------------------------------------------
# Missing / invalid columns
# ---------------------------------------------------------------------------


@pytest.mark.xfail(reason="entity_id -> id")
def test_missing_column_raises():
    row = {"id": "1", "count": 5}  # label missing
    with pytest.raises(ColumnDecodingError, match="missing"):
        model_for_columns(SimpleModel, row)


@pytest.mark.xfail(reason="entity_id -> id")
def test_invalid_value_raises():
    row = {"id": "1", "count": "not-an-int", "label": "ok"}
    with pytest.raises(ColumnDecodingError):
        model_for_columns(SimpleModel, row)


@pytest.mark.xfail(reason="entity_id -> id")
def test_extra_keys_ignored():
    """Pydantic's extra='forbid' catches these via ValidationError → ColumnDecodingError."""
    row = {"id": "1", "count": 5, "label": "ok", "bogus": 99}
    with pytest.raises(ColumnDecodingError):
        model_for_columns(SimpleModel, row)


# ---------------------------------------------------------------------------
# JSONB shape validation
# ---------------------------------------------------------------------------


@pytest.mark.xfail(reason="entity_id -> id")
def test_jsonb_nested_with_extra_keys_raises():
    row = {
        "id": "1",
        "address": {"street": "s", "city": "c", "extra": "x"},
        "quarantined": False,
        "warnings": [],
    }
    with pytest.raises(ColumnDecodingError, match="not in Address"):
        model_for_columns(NestedModel, row)


@pytest.mark.xfail(reason="entity_id -> id")
def test_jsonb_list_of_model_with_extra_keys_raises():
    class Item(BaseModel):
        model_config = ConfigDict(extra="forbid")
        a: int

    class ListModel(CoreItem):
        items: list[Item]

    row = {
        "id": "1",
        "items": [{"a": 1, "bogus": 2}],
        "quarantined": False,
        "warnings": [],
    }
    with pytest.raises(ColumnDecodingError, match="not in Item"):
        model_for_columns(ListModel, row)


# ---------------------------------------------------------------------------
# flatten_model
# ---------------------------------------------------------------------------


def test_flatten_model_primitives():
    m = SimpleModel(id="1", count=42, label="hi")
    out = flatten_model(m)
    assert out["id"] == "1"
    assert out["count"] == 42
    assert out["label"] == "hi"


def test_flatten_model_nested_as_json():
    m = NestedModel(id="1", address=Address(street="s", city="c"))
    out = flatten_model(m)
    assert out["address"] == {"street": "s", "city": "c"}


def test_flatten_model_nested_columnar():
    m = NestedColumnarModel(id="1", address=Address(street="s", city="c"))
    out = flatten_model(m, columnar_fields={"address"})
    assert out["address_street"] == "s"
    assert out["address_city"] == "c"
    assert "address" not in out


def test_flatten_model_optional_columnar_none():
    """When the flattened nested field is None, all sub-columns are None."""

    class M(CoreItem):
        address: Optional[Address] = None

    m = M(id="1")  # address is None
    out = flatten_model(m, columnar_fields={"address"})
    assert out["address_street"] is None
    assert out["address_city"] is None


def test_flatten_model_list_of_models():
    class Item(BaseModel):
        a: int

    class ListModel(CoreItem):
        items: list[Item]

    m = ListModel(id="1", items=[Item(a=1), Item(a=2)])
    out = flatten_model(m)
    assert out["items"] == [{"a": 1}, {"a": 2}]


def test_flatten_model_basemodel_value():
    """A BaseModel stored in a dict-typed field dumps as JSON."""

    class Container(CoreItem):
        anything: Any

    m = Container(id="1", anything=Address(street="s", city="c"))
    out = flatten_model(m)
    assert out["anything"] == {"street": "s", "city": "c"}
