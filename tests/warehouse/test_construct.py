"""Tests for columns_for_model — Pydantic → SQL DDL."""

from datetime import datetime
from typing import Any, Optional

import pytest
from pydantic import AwareDatetime, BaseModel

from suze.warehouse.construct import columns_for_model
from suze.warehouse.core import CoreItem

from conftest import Address, make_type_map


@pytest.fixture
def tm():
    return make_type_map()


# ---------------------------------------------------------------------------
# Primitive types
# ---------------------------------------------------------------------------


def test_primitive_str(tm):
    class M(CoreItem):
        x: str

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "TEXT NOT NULL"


def test_primitive_int(tm):
    class M(CoreItem):
        x: int

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "BIGINT NOT NULL"


def test_primitive_float(tm):
    class M(CoreItem):
        x: float

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "DOUBLE NOT NULL"


def test_primitive_bool(tm):
    class M(CoreItem):
        x: bool

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "BOOLEAN NOT NULL"


def test_optional_primitive_is_nullable(tm):
    class M(CoreItem):
        x: Optional[int] = None

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "BIGINT"
    assert "NOT NULL" not in out["x"]


def test_optional_primitive_pep604_syntax(tm):
    class M(CoreItem):
        x: int | None = None

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "BIGINT"


# ---------------------------------------------------------------------------
# Container types
# ---------------------------------------------------------------------------


def test_list_of_primitive(tm):
    class M(CoreItem):
        xs: list[str]

    out = columns_for_model(M, type_map=tm)
    assert out["xs"] == "TEXT[] NOT NULL"


def test_list_of_int(tm):
    class M(CoreItem):
        xs: list[int]

    out = columns_for_model(M, type_map=tm)
    assert out["xs"] == "BIGINT[] NOT NULL"


def test_set_of_primitive(tm):
    class M(CoreItem):
        xs: set[str]

    out = columns_for_model(M, type_map=tm)
    assert out["xs"] == "TEXT[] NOT NULL"


def test_tuple_of_primitive(tm):
    class M(CoreItem):
        xs: tuple[int]

    out = columns_for_model(M, type_map=tm)
    assert out["xs"] == "BIGINT[] NOT NULL"


def test_dict_becomes_json(tm):
    class M(CoreItem):
        d: dict

    out = columns_for_model(M, type_map=tm)
    assert out["d"] == "JSONB NOT NULL"


def test_typed_dict_becomes_json(tm):
    class M(CoreItem):
        d: dict[str, int]

    out = columns_for_model(M, type_map=tm)
    assert out["d"] == "JSONB NOT NULL"


def test_any_becomes_json(tm):
    class M(CoreItem):
        x: Any

    out = columns_for_model(M, type_map=tm)
    assert out["x"] == "JSONB NOT NULL"


def test_list_of_dict_becomes_json(tm):
    class M(CoreItem):
        xs: list[dict]

    out = columns_for_model(M, type_map=tm)
    assert out["xs"] == "JSONB NOT NULL"


def test_list_of_basemodel_becomes_json(tm):
    class Item(BaseModel):
        a: int

    class M(CoreItem):
        items: list[Item]

    out = columns_for_model(M, type_map=tm)
    assert out["items"] == "JSONB NOT NULL"


# ---------------------------------------------------------------------------
# Nested BaseModel — non-columnar (JSON path)
# ---------------------------------------------------------------------------


def test_nested_model_not_in_columnar_fields_is_json(tm):
    class M(CoreItem):
        address: Address

    out = columns_for_model(M, type_map=tm)
    assert out["address"] == "JSONB NOT NULL"


def test_nested_model_optional_is_json_nullable(tm):
    class M(CoreItem):
        address: Optional[Address] = None

    out = columns_for_model(M, type_map=tm)
    assert out["address"] == "JSONB"


# ---------------------------------------------------------------------------
# Nested BaseModel — columnar (flattening)
# ---------------------------------------------------------------------------


def test_nested_model_optional_with_columnar_flattens(tm):
    """Optional nested flattens; sub-fields still get NOT NULL (W-9)."""

    class M(CoreItem):
        address: Optional[Address] = None

    out = columns_for_model(M, type_map=tm, columnar_fields={"address"})
    assert "address_street" in out
    assert "address_city" in out
    # address_street is NOT NULL — see W-9 xfail for the semantics bug


def test_nested_model_columnar_field_types(tm):
    """Sub-field types come from type_map, with their own NOT NULL."""

    class OptAddr(BaseModel):
        street: str
        zipcode: int | None = None

    class M(CoreItem):
        address: OptAddr

    # Known-bug free path: address is Optional so the outer NOT NULL loop skips
    class M2(CoreItem):
        address: OptAddr | None = None

    out = columns_for_model(M2, type_map=tm, columnar_fields={"address"})
    assert out["address_street"] == "TEXT NOT NULL"
    assert out["address_zipcode"] == "BIGINT"  # nullable


# ---------------------------------------------------------------------------
# Rejected types
# ---------------------------------------------------------------------------


def test_naive_datetime_rejected(tm):
    class M(CoreItem):
        when: datetime

    with pytest.raises(ValueError, match="AwareDatetime"):
        columns_for_model(M, type_map=tm)


def test_unknown_type_rejected(tm):
    class M(CoreItem):
        w: set

    with pytest.raises(ValueError, match="Unable to serialize"):
        c = columns_for_model(M, type_map=tm)


# ---------------------------------------------------------------------------
# NOT NULL policy
# ---------------------------------------------------------------------------


def test_all_non_optional_fields_get_not_null(tm):
    class M(CoreItem):
        a: str
        b: int
        c: float

    out = columns_for_model(M, type_map=tm)
    for col in ("a", "b", "c"):
        assert "NOT NULL" in out[col]


def test_all_optional_fields_lack_not_null(tm):
    class M(CoreItem):
        a: str | None = None
        b: int | None = None

    out = columns_for_model(M, type_map=tm)
    for col in ("a", "b"):
        assert "NOT NULL" not in out[col]
