"""Inverse of ``columns_for_model``: reconstruct a pydantic instance from a row.

Contract:

    flatten_model(instance)              -> {column: value}
    (DB roundtrip)
    model_for_columns(model, row)        -> instance'

    instance == instance'      for every valid instance

When it can't hold -- missing column, JSONB written by an older model, NULL
in a required field -- we raise ``ColumnDecodingError``.

The SCALAR/ARRAY/JSON/FLATTEN decision is delegated to
``construct.classify_field`` so the read side cannot drift from the write
side. ``type_map`` is therefore required: the primitive/array test is
dialect-specific.
"""

import json
from datetime import datetime, timezone
from typing import Any, get_args, get_origin, get_type_hints

from pydantic import AwareDatetime, BaseModel, ValidationError

from suze.meta.log import get_logger
from suze.warehouse.construct import (
    FieldKind,
    _unwrap_optional,
    classify_field,
)
from suze.warehouse.types import TypeMap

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


def _maybe_json_decode(value):
    """Decode a JSON-encoded string. Postgres JSONB returns a Python object
    (dict/list) so this is a no-op there. Databricks stores JSON as STRING,
    so the string needs parsing before pydantic sees it.
    """
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return value


def _coerce_datetime(value, ann):
    """Attach UTC to naive datetimes when the field expects an aware one.

    Some backends (Databricks TIMESTAMP_LTZ via the SQL connector) return
    naive datetimes in session timezone. Storage is UTC, so we attach UTC
    and let pydantic's ``AwareDatetime`` validate the rest.
    """
    if (
        isinstance(value, datetime)
        and value.tzinfo is None
        and ann is AwareDatetime
    ):
        return value.replace(tzinfo=timezone.utc)
    return value


def model_for_columns(
    model: type[BaseModel],
    row: dict,
    *,
    type_map: TypeMap,
    columnar_fields: set[str] | None = None,
) -> BaseModel:
    """Inverse of ``columns_for_model``.

    ``type_map`` is required because ``classify_field`` needs it to decide
    SCALAR vs ARRAY vs JSON — the same input ``columns_for_model`` uses.
    """
    columnar_fields = columnar_fields or set()
    hints = get_type_hints(model, include_extras=True)
    kwargs: dict[str, Any] = {}

    for name, field in model.model_fields.items():
        ann = hints.get(name, field.annotation)
        kind = classify_field(
            ann, name=name, type_map=type_map, columnar_fields=columnar_fields,
        )
        ann_u = _unwrap_optional(ann)

        if kind is None:
            raise ColumnDecodingError(
                f"field {name!r} has unclassifiable annotation {ann!r}"
            )

        if kind is FieldKind.FLATTEN:
            sub = model_for_columns(
                ann_u,
                {
                    k.removeprefix(f"{name}_"): v
                    for k, v in row.items()
                    if k.startswith(f"{name}_")
                },
                type_map=type_map,
                columnar_fields=columnar_fields,
            )
            kwargs[name] = sub
            continue

        if name not in row:
            raise ColumnDecodingError(
                f"column {name!r} missing -- migration may not be applied"
            )
        value = row[name]

        if kind is FieldKind.JSON:
            value = _maybe_json_decode(value)
            # Shape validation only for models with a schema to validate
            # against: BaseModel and list[BaseModel]. dict / Any have no
            # "unknown key" concept.
            if isinstance(ann_u, type) and issubclass(ann_u, BaseModel):
                _validate_jsonb_shape(value, ann_u, name)
            elif get_origin(ann_u) in (list, tuple) and get_args(ann_u):
                elem = _unwrap_optional(get_args(ann_u)[0])
                if isinstance(elem, type) and issubclass(elem, BaseModel):
                    for i, item in enumerate(value or []):
                        _validate_jsonb_shape(item, elem, f"{name}[{i}]")
        elif kind is FieldKind.SCALAR:
            value = _coerce_datetime(value, ann_u)

        kwargs[name] = value

    try:
        return model(**kwargs)
    except ValidationError as e:
        raise ColumnDecodingError(f"cannot reconstruct {model.__name__}: {e}") from e


def flatten_model(instance: BaseModel, *, columnar_fields=None) -> dict:
    """Inverse of ``model_for_columns``.

    Runtime-value-driven; does not need the ``TypeMap``. The backend's
    ``_format`` chooses JSON encoding from ``column_types`` (which came
    from ``columns_for_model``), so a ``list[dict]`` field is correctly
    ``json.dumps``'d even though this function returns a plain list.
    """
    columnar_fields = columnar_fields or set()
    out: dict[str, Any] = {}
    for name, field in type(instance).model_fields.items():
        value = getattr(instance, name)
        ann = _unwrap_optional(field.annotation)
        if (
            isinstance(ann, type)
            and issubclass(ann, BaseModel)
            and name in columnar_fields
        ):
            if value is None:
                for sub_col in ann.model_fields:
                    out[f"{name}_{sub_col}"] = None
            else:
                for k, v in flatten_model(value).items():
                    out[f"{name}_{k}"] = v
        elif isinstance(value, BaseModel):
            out[name] = value.model_dump(mode="json")
        elif isinstance(value, list):
            out[name] = [
                v.model_dump(mode="json") if isinstance(v, BaseModel) else v
                for v in value
            ]
        else:
            out[name] = value
    return out
