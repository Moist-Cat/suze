"""Metadata helpers shared across backends.

``add_metadata`` and ``strip_metadata`` implement the SCD2 column
convention (``entity_id`` + ``valid_from`` / ``valid_to`` / ``_ingested_at``)
and are backend-agnostic — they only need a ``TypeMap`` for the type of
each column, not a live connection.
"""

from __future__ import annotations

from suze.warehouse.types import TypeMap

METADATA_COLUMNS = ("valid_from", "valid_to", "_ingested_at")


def temporal_columns(tm: TypeMap) -> dict[str, str]:
    """The three temporal columns with their backend-specific types."""
    ts = tm.timestamp_tz
    return {
        "valid_from": f"{ts} NOT NULL",
        "valid_to": ts,
        "_ingested_at": f"{ts} NOT NULL",
    }


def add_metadata(columns: dict[str, str], tm: TypeMap) -> dict[str, str]:
    """Rename ``id`` -> ``entity_id`` and append temporal columns.

    Preserves the ``id`` column's rendered type (including NOT NULL) so
    ``entity_id`` inherits the model's id semantics.
    """
    result = dict(columns)
    if "id" in result:
        result["entity_id"] = result.pop("id")
    else:
        result["entity_id"] = f"{tm.text} NOT NULL"
    result.update(temporal_columns(tm))
    return result


def strip_metadata(row: dict | None) -> dict | None:
    """Inverse of ``add_metadata`` on a single row.

    Drops the temporal columns and renames ``entity_id`` back to ``id``.
    No type information involved — works with any backend's row shape.
    """
    if row is None:
        return row
    row = row.copy()
    for col in METADATA_COLUMNS:
        row.pop(col, None)
    if "entity_id" in row:
        row["id"] = row.pop("entity_id")
    return row


# ---- diff_models ----

def _to_dict(model):
    if hasattr(model, "model_dump"):
        return model.model_dump()
    if hasattr(model, "dict"):
        return model.dict()
    if hasattr(model, "__dict__"):
        return {k: v for k, v in vars(model).items() if not k.startswith("_")}
    return dict(model)


def _clip(value, max_len=80):
    s = repr(value)
    if max_len and len(s) > max_len:
        s = s[: max_len - 3] + "..."
    return s


def diff_models(old, new, *, max_value_len=80, max_fields=20, exclude=()):
    old_d = _to_dict(old)
    new_d = _to_dict(new)
    keys = (set(old_d) | set(new_d)) - set(exclude)

    changes = []
    for k in sorted(keys):
        ov = old_d.get(k)
        nv = new_d.get(k)
        if ov != nv:
            changes.append((k, ov, nv))

    if not changes:
        return []

    lines = []
    for k, ov, nv in changes[:max_fields]:
        lines.append(f"  {k}: {_clip(ov, max_value_len)} -> {_clip(nv, max_value_len)}")
    hidden = len(changes) - len(lines)
    if hidden > 0:
        lines.append(f"  ... and {hidden} more field(s) changed")
    return lines
