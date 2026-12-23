"""Shared fixtures for warehouse tests.

A FakeWarehouse implements the Warehouse Protocol. Tests assert on its
observable state (recorded SQL, rows, hub membership) rather than on any
call-shape — implementation independent.
"""

import pytest
from pydantic import BaseModel, ConfigDict

from suze.warehouse.app import Application
from suze.warehouse.base import AddColumn, CreateTable, DropColumn
from suze.warehouse.core import CoreItem
from suze.warehouse.registry import isolated_registry
from suze.warehouse.types import TypeMap


# ---------------------------------------------------------------------------
# TypeMap factory (backend-neutral)
# ---------------------------------------------------------------------------


def make_type_map():
    return TypeMap(
        {str: "TEXT", int: "BIGINT", float: "DOUBLE", bool: "BOOLEAN"},
        json="JSONB",
        text="TEXT",
        timestamp_tz="TIMESTAMPTZ",
        array_of=lambda t: f"{t}[]",
    )


# ---------------------------------------------------------------------------
# FakeWarehouse
# ---------------------------------------------------------------------------


class FakeWarehouse:
    """In-memory Warehouse Protocol implementation."""

    def __init__(self, type_map=None):
        self._tm = type_map or make_type_map()
        self._tables: dict[str, dict[str, str]] = {}
        self._rows: dict[str, list[dict]] = {}
        self._views: dict[str, str] = {}
        self._hub: set[str] = set()
        self._view_calls: list[tuple[str, str]] = []
        self._executed: list[str] = []
        self._upsert_calls: list[tuple] = []
        self._hub_calls: list[tuple] = []
        self._backfill_calls: list[tuple] = []
        self._fetch_current_calls: list[tuple] = []

    # ---- protocol surface ----

    def type_map(self):
        return self._tm

    def render(self, action):
        if isinstance(action, CreateTable):
            cols = ", ".join(f"{k} {v}" for k, v in action.columns.items())
            pk = ", ".join(action.primary_key)
            return [f"CREATE TABLE {action.table} ({cols}, PRIMARY KEY ({pk}))"]
        if isinstance(action, AddColumn):
            return [
                f"ALTER TABLE {action.table} ADD COLUMN {action.name} {action.type_}"
            ]
        if isinstance(action, DropColumn):
            return [f"ALTER TABLE {action.table} DROP COLUMN {action.name}"]
        raise TypeError(action)

    def execute(self, sql):
        self._executed.append(sql)

    def table_exists(self, table):
        return table in self._tables

    def table_columns(self, table):
        return dict(self._tables.get(table, {}))

    def view_exists(self, name):
        return name in self._views

    def create_or_replace_view(self, name, sql):
        self._view_calls.append((name, sql))
        self._views[name] = sql

    def query(self, sql):
        # Not needed by sink; extended by subclasses when testing CLI
        return []

    def ensure_hub_rows(self, table, key, ids):
        self._hub_calls.append((table, key, list(ids)))
        if table == "entities":
            self._hub.update(ids)

    def upsert(self, table, primary_key, rows, *, column_types=None):
        self._upsert_calls.append((table, list(primary_key), list(rows), column_types))
        self._rows.setdefault(table, []).extend(rows)

    def backfill_upsert(
        self, table, columns, rows, *, on_overlap="fail", dry_run=False
    ):
        self._backfill_calls.append(
            (table, dict(columns), list(rows), on_overlap, dry_run)
        )
        if dry_run:
            return {"written": 0, "skipped": [], "overlaps": []}
        self._rows.setdefault(table, []).extend(rows)
        return {"written": len(rows), "skipped": [], "overlaps": []}

    def fetch_current(self, table, key, ids):
        self._fetch_current_calls.append((table, key, list(ids)))
        out = {}
        for row in self._rows.get(table, []):
            if row.get("valid_to") is None and row.get(key) in set(ids):
                out[row[key]] = row
        return out

    def prune(self, table, retention_days, dry=False):
        return 0

    # ---- helpers ----

    def seed_table(self, table, columns, rows=()):
        """Register a table with given column types and optionally seed rows."""
        self._tables[table] = dict(columns)
        if rows:
            self._rows.setdefault(table, []).extend(rows)

    def seed_hub(self):
        self._tables["entities"] = {"id": f"{self._tm.text} NOT NULL"}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_warehouse():
    return FakeWarehouse()


@pytest.fixture(autouse=True)
def clean_registry():
    """Every test starts with an empty app registry."""
    with isolated_registry():
        yield


@pytest.fixture(autouse=True)
def clean_warehouse_config():
    """Every test starts with no configured warehouse."""
    from suze.warehouse import reset_warehouse

    reset_warehouse()
    yield
    reset_warehouse()


# ---------------------------------------------------------------------------
# Schema / model factories
# ---------------------------------------------------------------------------


class AppSchema(CoreItem):
    """A minimal app schema."""

    common: int = 0


class Address(BaseModel):
    street: str
    city: str


class SimpleSat(AppSchema):
    count: int
    label: str


class SecondSat(AppSchema):
    value: float


class OptionalSat(AppSchema):
    count: int | None = None


class ColumnarSat(AppSchema):
    address: Address  # required, will be flattened when columnar_fields={"address"}


@pytest.fixture
def make_app():
    """Factory: build an Application in the current isolated registry."""

    def _make(name="testapp", schema=AppSchema):
        return Application(name, schema=schema)

    return _make
