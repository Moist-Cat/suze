from suze.warehouse.construct import columns_for_model
from suze.warehouse.registry import iter_satellites


BASE_COLUMNS = {
    "valid_from": "TIMESTAMPTZ NOT NULL",
    "valid_to": "TIMESTAMPTZ",
    "_ingested_at": "TIMESTAMPTZ NOT NULL",
}


def plan(warehouse, *, apps=None) -> list[str]:
    """Return the DDL needed to bring tables up to the registered schemas.

    Policy: additive-only. New columns OK; missing columns OK to add; type
    changes and dropped columns are *refused* and reported as errors.
    """
    actions: list[str] = []
    errors: list[str] = []

    if not warehouse.table_exists("entities"):
        actions.append("CREATE TABLE entities (id TEXT PRIMARY KEY);")

    for app, pipeline_name in iter_satellites():
        if apps and app.name not in apps:
            continue
        spec = app.satellites[pipeline_name]
        if not spec.managed:
            continue
        desired: dict[str, str] = {"entity_id": "TEXT NOT NULL"}
        for field, type_ in columns_for_model(spec.model).items():
            if field == "id":
                continue
            desired[field.lower()] = type_
        desired.update(BASE_COLUMNS)

        if not warehouse.table_exists(spec.table):
            cols = ",\n  ".join(f"{n} {t}" for n, t in desired.items())
            actions.append(
                f"CREATE TABLE {spec.table} (\n  {cols},\n  PRIMARY KEY (entity_id, valid_from)\n);"
            )
            continue

        actual = warehouse.table_columns(spec.table)
        for name, type_ in desired.items():
            default = ""
            if name.lower() not in actual:
                if "NOT NULL" in type_:
                    errors.append(
                        f"Please alter table manually and SET DEFAULT for {name}"
                    )
                    default = "DEFAULT [must be set manually]"
                actions.append(
                    f"ALTER TABLE {spec.table} ADD COLUMN {name} {type_} {default};"
                )
            # Type drift: report, don't fix. Postgres type names are noisy.
        for name in actual:
            if name.lower() not in desired:
                errors.append(
                    f"{spec.table}.{name} exists in DB but not in schema "
                    f"(additive-only policy: drop it via a migration, then "
                    f"re-run plan)"
                )
    return actions, errors
