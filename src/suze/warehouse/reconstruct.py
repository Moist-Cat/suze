"""Inverse of `columns_for_model`: reconstruct a pydantic instance from a row.

Contract:

    flatten_model(instance)              -> {column: value}
    (DB roundtrip)
    model_for_columns(model, row)        -> instance'

    instance == instance'      for every valid instance

When it can't hold -- missing column, JSONB written by an older model, NULL
in a required field -- we raise `ColumnDecodingError`.
"""

import json
import types as pytypes
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, ValidationError

from suze.meta.log import get_logger
from suze.warehouse.construct import _unwrap_optional

logger = get_logger("suze.warehouse.reconstruct")


class ColumnDecodingError(ValueError):
    """Row cannot be reconstructed into the declared model."""


def _validate_jsonb_shape(value, model, path):
    if value is None or not isinstance(value, dict):
        return
    if not hasattr(model, "model_fields"):
        return
    if model.model_config.get("extra") != "forbid":
        return  # pydantic's own contract is authoritative
    extras = set(value) - set(model.model_fields)
    if extras:
        raise ColumnDecodingError(
            f"JSONB for {path!r} contains keys not in {model.__name__}: "
            f"{sorted(extras)} — the model changed since this row was written"
        )


def _is_json_field(ann: Any) -> bool:
    """True when the field's SQL type is the backend's JSON type."""
    if ann is Any or ann is dict:
        return True
    origin = get_origin(ann)
    if origin is dict:
        return True
    if isinstance(ann, type) and issubclass(ann, BaseModel):
        return True
    # list[...] is JSON unless the element is a scalar that maps to an array.
    # We approximate: lists of BaseModels are JSON; the array-of-primitive
    # path is handled by the backend's native array type and won't come
    # back as a STRING.
    if origin in (list, tuple) and get_args(ann):
        elem = get_args(ann)[0]
        if isinstance(elem, type) and issubclass(elem, BaseModel):
            return True
    return False


def _maybe_json_decode(value, ann: Any):
    """Decode a JSON-encoded string when the field expects JSON.

    Postgres JSONB returns a Python object (dict/list), so this is a
    no-op there. Databricks stores JSON as STRING, so a JSON-encoded
    string needs to be parsed before pydantic sees it.
    """
    if not isinstance(value, str):
        return value
    if not _is_json_field(ann):
        return value
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return value


def model_for_columns(
    model: type[BaseModel],
    row: dict,
    *,
    columnar_fields: set[str] | None = None,
) -> BaseModel:
    columnar_fields = columnar_fields or set()
    hints = get_type_hints(model, include_extras=True)
    kwargs: dict[str, Any] = {}

    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))

        if (
            isinstance(ann, type)
            and issubclass(ann, BaseModel)
            and name in columnar_fields
        ):
            sub = model_for_columns(
                ann,
                {
                    k.removeprefix(f"{name}_"): v
                    for k, v in row.items()
                    if k.startswith(f"{name}_")
                },
            )
            kwargs[name] = sub
            continue

        if name not in row:
            raise ColumnDecodingError(
                f"column {name!r} missing -- migration may not be applied"
            )
        value = _maybe_json_decode(row[name], ann)

        if (
            get_origin(ann) is dict
            or ann is dict
            or ann is Any
            or (
                isinstance(ann, type)
                and issubclass(ann, BaseModel)
                and name not in columnar_fields
            )
        ):
            # Only BaseModel-typed JSONB has a schema to validate against.
            # dict / Any payloads have no "unknown key" concept.
            if isinstance(ann, type) and issubclass(ann, BaseModel):
                _validate_jsonb_shape(value, ann, name)
        elif get_origin(ann) in (list, tuple) and get_args(ann):
            elem = _unwrap_optional(get_args(ann)[0])
            if isinstance(elem, type) and issubclass(elem, BaseModel):
                for i, item in enumerate(value or []):
                    _validate_jsonb_shape(item, elem, f"{name}[{i}]")

        kwargs[name] = value

    try:
        return model(**kwargs)
    except ValidationError as e:
        raise ColumnDecodingError(f"cannot reconstruct {model.__name__}: {e}") from e


def flatten_model(instance: BaseModel, *, columnar_fields=None) -> dict:
    """Inverse of ``model_for_columns``."""
    columnar_fields = columnar_fields or set()
    out: dict[str, Any] = {}
    for name, field in type(instance).model_fields.items():
        value = getattr(instance, name)
        ann = _unwrap_optional(type(instance).model_fields[name].annotation)
        if (
            isinstance(ann, type)
            and issubclass(ann, BaseModel)
            and name in columnar_fields
        ):
            if value is None:
                # Null flatten: enumerate the sub-model's own fields so the
                # column set matches what `columns_for_model` produced.
                for sub_col in ann.model_fields:
                    out[f"{name}_{sub_col}"] = None
            else:
                for k, v in flatten_model(value).items():
                    out[f"{name}_{k}"] = v
        elif isinstance(value, BaseModel):
            out[name] = value.model_dump(mode="json")   # JSONB path
        elif isinstance(value, list):
            out[name] = [
                v.model_dump(mode="json") if isinstance(v, BaseModel) else v
                for v in value
            ]
        else:
            out[name] = value
    return out
