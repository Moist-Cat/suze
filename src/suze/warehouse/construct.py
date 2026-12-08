"""Pydantic model -> Postgres column mapping.

Policy:
  1. primitive -> native type
  2. Optional[T] ->T
  3. list[primitive] ->native array
  4. nested BaseModel ->flatten recursively (depth <= MAX_FLAT_DEPTH)
  5. dict / Any / list[dict] / list[BaseModel] -> JSONB
  6. user can force JSONB per field via `json_columns`
"""

import types as pytypes
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Union, get_args, get_origin, get_type_hints
from uuid import UUID

from pydantic import BaseModel, AwareDatetime

from suze.meta.log import get_logger

logger = get_logger("suze.warehouse.construct")


PRIMITIVES: dict[type, str] = {
    str: "TEXT",
    int: "BIGINT",
    float: "DOUBLE PRECISION",
    bool: "BOOLEAN",
    # datetime: "TIMESTAMPTZ",
    date: "DATE",
    AwareDatetime: "TIMESTAMPTZ",
    Decimal: "NUMERIC",
    UUID: "UUID",
    bytes: "BYTEA",
}
REJECTION_TABLE = {
    datetime: AwareDatetime,
}
ARRAY_OF = {sql: f"{sql}[]" for sql in PRIMITIVES.values()}

NOT_OPTIONAL = " NOT NULL"


def _unwrap_optional(annotation: Any) -> Any:
    """Strip `Optional[...]` / `T | None`. Non-optional is returned as-is."""
    origin = get_origin(annotation)
    if origin is Union or origin is pytypes.UnionType:
        non_none = [a for a in get_args(annotation) if a is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


def columns_for_model(
    model: type[BaseModel],
    *,
    columnar_fields: set[str] | None = None,
) -> dict[str, str]:
    """Column DDL for a model.

    Default: primitives -> native; arrays of primitives -> arrays;
    nested model / dict / Any / list[dict] / list[BaseModel] -> JSONB.

    `columnar_fields` names nested-model fields to flatten instead
    (one level, using the nested model's own columns). Only applies to
    fields whose declared type is a BaseModel.
    """
    columnar_fields = columnar_fields or set()
    hints = get_type_hints(model, include_extras=True)
    out: dict[str, str] = {}

    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))
        if ann in PRIMITIVES:
            out[name] = PRIMITIVES[ann]
            continue
        origin = get_origin(ann)
        if origin in (list, tuple, set):
            args = get_args(ann)
            if len(args) == 1 and args[0] in PRIMITIVES:
                out[name] = ARRAY_OF[PRIMITIVES[args[0]]]
            else:
                out[name] = "JSONB"
            continue
        if origin is dict:
            out[name] = "JSONB"
            continue
        if isinstance(ann, type) and issubclass(ann, BaseModel):
            if name in columnar_fields:
                for sub_name, sub_type in columns_for_model(ann).items():
                    out[f"{name}_{sub_name}"] = sub_type
            else:
                out[name] = "JSONB"
            continue
        extra = (
            f" Please use {REJECTION_TABLE[ann]} instead."
            if ann in REJECTION_TABLE
            else ""
        )
        raise ValueError(f"Unable to serialize {name} ({field}).{extra}")
        # out[name] = "JSONB"
    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))
        is_optional = hints.get(name, field.annotation) is not ann

        if not is_optional:
            out[name] += NOT_OPTIONAL
    return out


def register_type(key, value):
    """
    Register a new type. The user must ensure the model can be serialized/deserialized without causing corruption.
    """
    if key in PRIMITIVES:
        raise ValueError(f"{key} already registered as {PRIMITIVES[key]}")
    PRIMITIVES[key] = value


def register_coercion(key, primitive):
    """
    Coerce a value to a known primitive.
    """
    PRIMITIVES[key] = PRIMITIVES[primitive]
