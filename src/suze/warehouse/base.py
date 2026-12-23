"""Warehouse protocol and DDL action vocabulary.

``migrate.plan()`` produces ``Action`` objects (backend-agnostic). Each
``Warehouse`` renders them to its own SQL via ``render()``, which returns
a list of statements (a backend may need more than one — e.g. split
``CREATE TABLE`` and ``ADD CONSTRAINT``).

Backend implementations live in ``suze.warehouse.backends.<name>``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, Sequence

from suze.warehouse.types import TypeMap


@dataclass(frozen=True)
class CreateTable:
    table: str
    columns: dict[str, str]   # name -> rendered type (may include NOT NULL)
    primary_key: list[str]


@dataclass(frozen=True)
class AddColumn:
    table: str
    name: str
    type_: str


@dataclass(frozen=True)
class DropColumn:
    """Reported only; the additive-only policy never auto-applies drops."""

    table: str
    name: str


Action = CreateTable | AddColumn | DropColumn


class Warehouse(Protocol):
    """Contract every storage backend implements.

    DDL *rendering* is separated from *execution* so ``plan()`` can stay
    a pure schema diff. Everything below is either introspection or a
    write operation the sink/CLI call.
    """

    # ---- types + rendering ----

    def type_map(self) -> TypeMap: ...
    def render(self, action: Action) -> list[str]: ...
    def execute(self, sql: str) -> None: ...

    # ---- introspection ----

    def table_exists(self, table: str) -> bool: ...
    def table_columns(self, table: str) -> dict[str, str]: ...
    def view_exists(self, name: str) -> bool: ...

    # ---- DDL ----

    def create_or_replace_view(self, name: str, sql: str) -> None: ...

    # ---- query ----

    def query(self, sql: str) -> list[dict]: ...

    # ---- hub ----

    def ensure_hub_rows(self, table: str, key: str, ids: Sequence[str]) -> None: ...

    # ---- satellite writes ----

    def upsert(
        self,
        table: str,
        primary_key: list[str],
        rows: list[dict],
        *,
        column_types: dict[str, str] | None = None,
    ) -> None: ...

    def backfill_upsert(
        self,
        table: str,
        columns: dict[str, str],
        rows: list[dict],
        *,
        on_overlap: str = "fail",
        dry_run: bool = False,
    ) -> dict: ...

    def fetch_current(
        self, table: str, key: str, ids: Sequence[str]
    ) -> dict[str, dict]: ...

    def prune(
        self, table: str, retention_days: int | None, dry: bool = False
    ) -> int: ...
