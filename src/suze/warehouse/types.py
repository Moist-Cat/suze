"""Per-backend Python -> SQL type mapping.

`TypeMap` describes how Python types map to a specific SQL dialect.
Backends construct their own; `columns_for_model` takes one as input so
the same schema-compilation rules produce Postgres or Databricks DDL.
No global mutable state -- two backends can coexist in one process.
"""

from __future__ import annotations

from datetime import datetime
from typing import Callable

from pydantic import AwareDatetime


class TypeMap:
    """Python type -> SQL type, per dialect.

    Attributes:
        json: SQL type used for nested objects, dicts, Any, and
            list[BaseModel] (Postgres: JSONB, Databricks: STRING).
        text: SQL type for unbounded text (used for the entity's id).
        timestamp_tz: SQL type for timezone-aware timestamps
            (valid_from / valid_to / _ingested_at).
        array_of: callable mapping an element SQL type to its array
            type. Postgres: ``TEXT -> TEXT[]``. Databricks:
            ``STRING -> ARRAY<STRING>``.
    """

    def __init__(
        self,
        primitives: dict[type, str],
        *,
        json: str,
        text: str,
        timestamp_tz: str,
        array_of: Callable[[str], str],
    ):
        self._primitives = dict(primitives)
        self._json = json
        self._text = text
        self._timestamp_tz = timestamp_tz
        self._array_of = array_of

    def register(self, py_type: type, sql_type: str) -> None:
        """Register a Python type. Raises if already registered."""
        if py_type in self._primitives:
            raise ValueError(
                f"{py_type} already registered as {self._primitives[py_type]}"
            )
        self._primitives[py_type] = sql_type

    def coerce(self, py_type: type, target: type) -> None:
        """Register ``py_type`` to reuse the SQL type of ``target``."""
        if target not in self._primitives:
            raise ValueError(f"cannot coerce to unregistered {target}")
        self.register(py_type, self._primitives[target])

    def for_type(self, py_type: type) -> str | None:
        return self._primitives.get(py_type)

    def array(self, sql_type: str) -> str:
        return self._array_of(sql_type)

    @property
    def json(self) -> str:
        return self._json

    @property
    def text(self) -> str:
        return self._text

    @property
    def timestamp_tz(self) -> str:
        return self._timestamp_tz


# Types rejected regardless of backend -- the ambiguity is in the Python
# type (naive vs aware datetime), not the dialect.
REJECTION_TABLE: dict[type, type] = {
    datetime: AwareDatetime,
}
