"""Pydantic model -> SQL column mapping (backend-agnostic rules).

Policy:
  1. primitive               -> type_map.for_type(T)
  2. Optional[T]             -> nullable T
  3. list[primitive]         -> type_map.array(for_type(T))
  4. nested BaseModel        -> flatten if in `columnar_fields`, else JSON
  5. dict / Any / list[dict] / list[BaseModel] -> JSON

The *rules* above are core (they are schema semantics, not dialect
detail). The *concrete SQL type* comes from the ``TypeMap`` supplied by
the active ``Warehouse`` — which is why the same schema compiles to
``TEXT`` on Postgres and ``STRING`` on Databricks.
"""

import types as pytypes
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel

from suze.warehouse.types import TypeMap, REJECTION_TABLE

NOT_OPTIONAL = " NOT NULL"


def _unwrap_optional(annotation: Any) -> Any:
    """Strip ``Optional[...]`` / ``T | None``. Non-optional returned as-is."""
    origin = get_origin(annotation)
    if origin is Union or origin is pytypes.UnionType:
        non_none = [a for a in get_args(annotation) if a is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


def columns_for_model(
    model: type[BaseModel],
    *,
    type_map: TypeMap,
    columnar_fields: set[str] | None = None,
) -> dict[str, str]:
    columnar_fields = columnar_fields or set()
    hints = get_type_hints(model, include_extras=True)
    out: dict[str, str] = {}

    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))

        sql_type = type_map.for_type(ann)
        if sql_type is not None:
            out[name] = sql_type
            continue

        origin = get_origin(ann)
        if origin in (list, tuple, set):
            args = get_args(ann)
            if len(args) == 1:
                elem_sql = type_map.for_type(args[0])
                if elem_sql is not None:
                    out[name] = type_map.array(elem_sql)
                    continue
            out[name] = type_map.json
            continue

        if origin is dict or ann is dict:
            out[name] = type_map.json
            continue

        if isinstance(ann, type) and issubclass(ann, BaseModel):
            if name in columnar_fields:
                for sub_name, sub_type in columns_for_model(
                    ann, type_map=type_map
                ).items():
                    out[f"{name}_{sub_name}"] = sub_type
            else:
                out[name] = type_map.json
            continue

        if ann is Any:
            out[name] = type_map.json
            continue

        extra = (
            f" Please use {REJECTION_TABLE[ann]} instead."
            if ann in REJECTION_TABLE
            else ""
        )
        raise ValueError(f"Unable to serialize {name} ({field}).{extra}")

    # NOT NULL for non-optional fields -- this is core policy, appended
    # after the backend has chosen the SQL type.
    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))
        is_optional = hints.get(name, field.annotation) is not ann
        # columnar fields are excluded
        if not is_optional and name in out:
            out[name] += NOT_OPTIONAL

    return out
