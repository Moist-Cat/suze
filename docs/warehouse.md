# Warehouse

The warehouse stores pipeline output in a hub-and-satellite schema with
temporal (SCD Type 2) history.

## Application

```python
from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem

class MyAppSchema(CoreItem):
    # app-wide fields every satellite inherits
    pass

app = Application("myapp", schema=MyAppSchema)
```

`Application` registers itself globally on construction. Pipelines are
registered against it:

```python
app.register_pipeline("items", model=ItemModel, retention_days=90)
```

Rules enforced at registration:

- `model` must subclass `app.schema` (which subclasses `CoreItem`).
- Satellite fields must be disjoint from other satellites' fields, except for
  core fields (duplicated per satellite).
- Fields named `valid_from`, `valid_to`, or `_ingested_at` are reserved and
  rejected.

## CoreItem

```python
from suze.warehouse.core import CoreItem

class Item(CoreItem):
    title: str
    price: float
```

`CoreItem` provides:

- `id: str`: required primary key.
- `quarantined: bool = False`.
- `warnings: list[QualityWarning]` — populated by checks, sorted by code.
- `__checks__`: collected from class attributes that define `__check__`.
- A `model_validator` that runs every check after construction.

## Type mapping

Each backend supplies a `TypeMap`:

```python
TypeMap(
    primitives={int: "BIGINT", str: "TEXT", ...},
    json="JSONB",              # or STRING on Databricks
    text="TEXT",
    timestamp_tz="TIMESTAMPTZ",
    array_of=lambda t: f"{t}[]",
)
```

`columns_for_model(model, type_map=..., columnar_fields=...)` walks the model
and emits `{column_name: sql_type}`:

| Python annotation | Classification | SQL |
|-------------------|----------------|-----|
| `int`, `str`, `float`, `datetime`, ... | `SCALAR` | `type_map.for_type` |
| `Optional[T]` | `SCALAR` (nullable) | same |
| `list[primitive]` | `ARRAY` | `type_map.array(...)` |
| `dict`, `Any`, `list[non-primitive]` | `JSON` | `type_map.json` |
| nested `BaseModel` in `columnar_fields` | `FLATTEN` | recursed |
| nested `BaseModel` not in `columnar_fields` | `JSON` | `type_map.json` |

Non-optional fields get `NOT NULL`. Naive `datetime` is rejected; use
`AwareDatetime` (the rejection table is backend-independent).

### Columnar flattening

If a nested model is listed in `columnar_fields`, its fields become top-level
columns (`address_city`, `address_zip`, ...). The same classification is used
on read (`model_for_columns`) and write (`flatten_model`), so the roundtrip is
guaranteed:

```
instance == model_for_columns(model, flatten_model(instance))
```

## Migrations

`plan(warehouse)` diffs the registered models against the live schema and
returns `(actions, errors)`. Actions are backend-agnostic dataclasses:

- `CreateTable(table, columns, primary_key)`
- `AddColumn(table, name, type_)`
- `DropColumn(table, name)` -- reported only; never applied.

`warehouse.render(action)` turns an action into SQL statements (a backend may
need more than one, e.g. split `CREATE TABLE` and `ADD CONSTRAINT`).

The policy is **additive-only**: no automatic drops, no destructive changes.

### Warehouse protocol

```python
class Warehouse(Protocol):
    def type_map(self) -> TypeMap: ...
    def render(self, action: Action) -> list[str]: ...
    def execute(self, sql: str) -> None: ...
    def table_exists(self, table: str) -> bool: ...
    def table_columns(self, table: str) -> dict[str, str]: ...
    def view_exists(self, name: str) -> bool: ...
    def create_or_replace_view(self, name: str, sql: str) -> None: ...
    def query(self, sql: str) -> list[dict]: ...
    def ensure_hub_rows(self, table: str, key: str, ids: Sequence[str]) -> None: ...
    def upsert(self, table, primary_key, rows, *, column_types=None) -> None: ...
    def backfill_upsert(self, table, columns, rows, *, on_overlap="fail",
                        dry_run=False) -> dict: ...
    def fetch_current(self, table, key, ids) -> dict[str, dict]: ...
    def prune(self, table, retention_days, dry=False) -> int: ...
```

## Views

A view combines multiple satellites:

```python
app.add_view(
    "item_summary",
    depends_on=["shop/items", "shop/prices"],
    required_sources=["shop/items"],
    field_priority={"title": ["shop/items", "shop/prices"]},
)
```

`build_view_sql(app, view)` produces the SQL; `sync_views(warehouse)` applies
it. View table names are `v_<app>_<name>`.

## SCD Type 2

Each satellite row carries:

- `valid_from`: when this version became current.
- `valid_to`: when it was superseded (`NULL` for the current version).
- `_ingested_at`: when the row was written.

The current slice is `WHERE valid_to IS NULL AND quarantined IS FALSE`.
`prune(table, retention_days)` deletes old versions past retention.

## SatelliteSink

```python
sink = app.sink("items")
await sink.write(rows)
```

The write path:

1. **Normalize**: each row becomes a flat dict (`flatten_model` for models,
   `strip_metadata` + re-instantiation for dicts). Missing `id` raises.
2. **Dedupe**: duplicate ids in the batch raise.
3. **Chunked diff**: in chunks of 50,000, fetch current rows and compare each
   new row to the current one via `model_for_columns`. Changed rows are
   collected; unchanged rows are counted and dropped.
4. **Hub**: `ensure_hub_rows` for *changed* ids only.
5. **Upsert**: write changed rows to the satellite table.

If nothing changed, the sink returns early with an `up_to_date` log line.

The chunk size (`_DIFF_CHUNK_SIZE = 50_000`) bounds peak memory: a 1.7M-row
batch would otherwise hold all current rows and all reconstructed models in
memory at once.

## BackfillSink

```python
from suze.warehouse.sink import BackfillSink

sink = BackfillSink(warehouse, spec, commit_hub=True)
result = await sink.write(batch, on_overlap="fail", dry_run=False)
```

Invariants:

- Every row carries explicit `valid_from` and `valid_to`.
- Rows with `valid_to IS NULL` (live current) are never touched.
- Idempotent on `(id, valid_from)` -- re-running replaces.
- Overlaps with existing rows raise by default (`on_overlap="fail"`).
- Hub rows are committed only after every batch succeeds if `commit_hub`.
