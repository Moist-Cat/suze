"""Inverse of `columns_for_model`: reconstruct a pydantic instance from a row.

Contract:

    flatten_model(instance)             -> {column: value}
    (DB roundtrip)
    model_for_columns(model, row)       -> instance'

    instance == instance'      for every valid instance

When it can't hold — missing column, JSONB written by an older model, NULL
in a required field — we raise `ColumnDecodingError`. This is the only
correct behavior; silently filling Nones hides schema drift and produces
rows that "look fine" for weeks.
"""

import types as pytypes
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, ValidationError

from suze.meta.log import get_logger
from suze.warehouse.construct import _unwrap_optional, PRIMITIVES, columns_for_model

logger = get_logger("suze.warehouse.reconstruct")


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------
class ColumnDecodingError(ValueError):
    """Row cannot be reconstructed into the declared model."""


def _validate_jsonb_shape(value, model, path):
    if value is None or not isinstance(value, dict):
        return
    extras = set(value) - set(model.model_fields)
    if extras:
        raise ColumnDecodingError(
            f"JSONB for {path!r} contains keys not in {model.__name__}: "
            f"{sorted(extras)} — the model changed since this row was written"
        )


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
            # Flattened — recurse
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
                f"column {name!r} missing — migration may not be applied"
            )
        value = row[name]

        # Only JSONB columns need shape validation; primitives and arrays
        # are trusted because the DB type enforces them.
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
            _validate_jsonb_shape(value, ann if isinstance(ann, type) else dict, name)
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
    """Inverse of `model_for_columns`. Pydantic round-trips nested via dicts."""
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
                for sub_col in columns_for_model(ann):
                    out[f"{name}_{sub_col}"] = None
            else:
                for k, v in flatten_model(value).items():
                    out[f"{name}_{k}"] = v
        elif isinstance(value, BaseModel):
            out[name] = value.model_dump(mode="json")  # JSONB path
        elif isinstance(value, list):
            out[name] = [
                v.model_dump(mode="json") if isinstance(v, BaseModel) else v
                for v in value
            ]
        else:
            out[name] = value
    return out
