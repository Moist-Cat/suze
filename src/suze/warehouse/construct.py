"""Pydantic model -> SQL column mapping (backend-agnostic rules).

Policy:
  1. primitive                       -> type_map.for_type(T)
  2. Optional[T]                     -> nullable T
  3. list[primitive]                 -> type_map.array(for_type(T))
  4. nested BaseModel                -> flatten if in `columnar_fields`, else JSON
  5. dict / Any / list[non-primitive] -> JSON

The *rules* are core (schema semantics, not dialect detail). The *concrete
SQL type* comes from the ``TypeMap`` supplied by the active ``Warehouse``.

The single classification shared by ``columns_for_model`` (write/DDL) and
``model_for_columns`` (read) lives in ``classify_field``. Both directions
consume it, so they cannot disagree about whether a field is a scalar,
an array, a JSON payload, or a flattened sub-model — which is what
guarantees the roundtrip.
"""

import types as pytypes
from enum import Enum
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel

from suze.warehouse.types import TypeMap, REJECTION_TABLE

NOT_OPTIONAL = " NOT NULL"


class FieldKind(Enum):
    """How a pydantic field is stored in SQL.

    SCALAR  -> type_map.for_type(ann)
    ARRAY   -> type_map.array(type_map.for_type(elem))
    JSON    -> type_map.json
    FLATTEN -> recurse into a nested BaseModel
    """
    SCALAR = "scalar"
    ARRAY = "array"
    JSON = "json"
    FLATTEN = "flatten"


def _unwrap_optional(annotation: Any) -> Any:
    """Strip ``Optional[...]`` / ``T | None``. Non-optional returned as-is."""
    origin = get_origin(annotation)
    if origin is Union or origin is pytypes.UnionType:
        non_none = [a for a in get_args(annotation) if a is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return annotation


def classify_field(
    annotation: Any,
    *,
    name: str,
    type_map: TypeMap,
    columnar_fields: set[str] = frozenset(),
) -> FieldKind | None:
    """Classify how ``annotation`` is stored. ``None`` if unsupported.

    Order matters:
      1. SCALAR first, so registered primitives don't fall through.
      2. ARRAY for list/tuple/set of a registered primitive.
      3. JSON for the ambiguous containers: dict, Any, and list/set/tuple
         whose element is *not* a registered primitive (e.g. ``list[dict]``,
         ``list[Any]``, ``list[SomeModel]``).
      4. FLATTEN for a nested BaseModel in ``columnar_fields``, else JSON.

    ``type_map`` is required because the primitive test is dialect-specific:
    ``list[CustomType]`` is ARRAY only if the backend registered
    ``CustomType``.
    """
    ann = _unwrap_optional(annotation)

    if type_map.for_type(ann) is not None:
        return FieldKind.SCALAR

    origin = get_origin(ann)
    if origin in (list, tuple, set):
        args = get_args(ann)
        if len(args) == 1 and type_map.for_type(args[0]) is not None:
            return FieldKind.ARRAY
        return FieldKind.JSON

    if origin is dict or ann is dict or ann is Any:
        return FieldKind.JSON

    if isinstance(ann, type) and issubclass(ann, BaseModel):
        return FieldKind.FLATTEN if name in columnar_fields else FieldKind.JSON

    return None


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
        ann = hints.get(name, field.annotation)
        kind = classify_field(
            ann, name=name, type_map=type_map, columnar_fields=columnar_fields,
        )

        if kind is None:
            ann_u = _unwrap_optional(ann)
            extra = (
                f" Please use {REJECTION_TABLE[ann_u]} instead."
                if ann_u in REJECTION_TABLE
                else ""
            )
            raise ValueError(f"Unable to serialize {name} ({field}).{extra}")

        if kind is FieldKind.SCALAR:
            out[name] = type_map.for_type(_unwrap_optional(ann))
        elif kind is FieldKind.ARRAY:
            elem = get_args(_unwrap_optional(ann))[0]
            out[name] = type_map.array(type_map.for_type(elem))
        elif kind is FieldKind.JSON:
            out[name] = type_map.json
        elif kind is FieldKind.FLATTEN:
            sub = _unwrap_optional(ann)
            for sub_name, sub_type in columns_for_model(
                sub, type_map=type_map, columnar_fields=columnar_fields,
            ).items():
                out[f"{name}_{sub_name}"] = sub_type

    # NOT NULL for non-optional fields -- core policy, appended after the
    # backend has chosen the SQL type.
    for name, field in model.model_fields.items():
        ann = _unwrap_optional(hints.get(name, field.annotation))
        is_optional = hints.get(name, field.annotation) is not ann
        if not is_optional and name in out:
            out[name] += NOT_OPTIONAL

    return out
