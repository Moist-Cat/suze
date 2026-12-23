"""Schema diff and DDL execution.

``plan()`` returns ``(actions, errors)``. ``actions`` are ``base.Action``
instances (backend-agnostic); ``apply()`` renders and executes them
against the active warehouse.

Policy: additive-only. New columns are added; dropped columns and type
changes are reported as errors, never auto-applied.
"""

from suze.warehouse.base import Action, AddColumn, CreateTable
from suze.warehouse.construct import columns_for_model
from suze.warehouse.registry import iter_satellites
from suze.warehouse.utils import add_metadata


def plan(
    warehouse,
    *,
    apps: set[str] | None = None,
) -> tuple[list[Action], list[str]]:
    actions: list[Action] = []
    errors: list[str] = []
    tm = warehouse.type_map()

    if not warehouse.table_exists("entities"):
        actions.append(CreateTable(
            table="entities",
            columns={"id": f"{tm.text} NOT NULL"},
            primary_key=["id"],
        ))

    for app, pipeline_name in iter_satellites():
        if apps and app.name not in apps:
            continue
        spec = app.satellites[pipeline_name]
        if not spec.managed:
            continue

        desired = add_metadata(
            columns_for_model(
                spec.model, type_map=tm, columnar_fields=spec.columnar_fields,
            ),
            tm,
        )

        if not warehouse.table_exists(spec.table):
            actions.append(CreateTable(
                table=spec.table,
                columns=desired,
                primary_key=["entity_id", "valid_from"],
            ))
            continue

        actual = warehouse.table_columns(spec.table)
        actual_lower = {k.lower() for k in actual}
        desired_lower = {k.lower() for k in desired}

        for name, type_ in desired.items():
            if name.lower() not in actual_lower:
                if "NOT NULL" in type_:
                    errors.append(
                        f"{spec.table}.{name}: cannot auto-add NOT NULL column; "
                        f"ALTER TABLE manually with a default, or make the "
                        f"field Optional"
                    )
                actions.append(AddColumn(
                    table=spec.table, name=name, type_=type_,
                ))

        for name in sorted(set(actual)):
            if name.lower() not in desired_lower:
                errors.append(
                    f"{spec.table}.{name} exists in DB but not in schema "
                    f"(additive-only policy: drop it via a migration, then "
                    f"re-run plan)"
                )

    return actions, errors


def apply(warehouse, actions: list[Action]) -> list[str]:
    """Render and execute each action. Returns the executed statements."""
    executed: list[str] = []
    for action in actions:
        for stmt in warehouse.render(action):
            warehouse.execute(stmt)
            executed.append(stmt)
    return executed
