"""Detect migrations that haven't been applied.

Three entry points:
  - Daemon startup:  ``check_all()``.
  - First write:     ``check_satellite()``; raise ``MigrationRequired``.
  - CLI:             ``suze warehouse check``; exit 1 if any ERROR.
"""

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

from suze.warehouse.construct import columns_for_model
from suze.warehouse.utils import add_metadata

if TYPE_CHECKING:
    from suze.warehouse.app import Application, SatelliteSpec


class MigrationRequired(RuntimeError):
    """Raised at first write when the table is out of sync with the schema."""


class Level(Enum):
    OK = "ok"
    INFO = "info"
    WARN = "warn"
    ERROR = "error"


@dataclass
class Issue:
    level: Level
    scope: str
    target: str
    message: str


def _desired_columns(spec: "SatelliteSpec", tm) -> dict[str, str]:
    return add_metadata(
        columns_for_model(
            spec.model, type_map=tm, columnar_fields=spec.columnar_fields,
        ),
        tm,
    )


def check_satellite(warehouse, app, spec) -> list[Issue]:
    scope = f"{app.name}/{spec.name}"
    if not warehouse.table_exists(spec.table):
        return [Issue(
            Level.ERROR, scope, spec.table,
            "table missing — run `suze warehouse apply`",
        )]

    actual = warehouse.table_columns(spec.table)
    desired = _desired_columns(spec, warehouse.type_map())

    actual_lower = {k.lower() for k in actual}
    desired_lower = {k.lower() for k in desired}

    issues: list[Issue] = []
    for col in sorted(desired_lower - actual_lower):
        issues.append(Issue(
            Level.ERROR, scope, spec.table,
            f"column {col!r} missing (schema requires it) — "
            f"run `suze warehouse apply`",
        ))
    for col in sorted(set(actual) - desired_lower):
        if col.lower() not in desired_lower:
            issues.append(Issue(
                Level.WARN, scope, spec.table,
                f"column {col!r} in DB but not in schema — additive-only "
                f"policy; drop it manually or add it to the model",
            ))
    return issues


def check_hub(warehouse) -> list[Issue]:
    if not warehouse.table_exists("entities"):
        return [Issue(
            Level.ERROR, "<hub>", "entities",
            "hub table missing — run `suze warehouse apply`",
        )]
    return []


def check_views(warehouse, app) -> list[Issue]:
    issues: list[Issue] = []
    for name in app.views:
        physical = f"v_{app.name}_{name}"
        if not warehouse.view_exists(physical):
            issues.append(Issue(
                Level.WARN, f"{app.name}/view:{name}", physical,
                "view missing -- run `suze apps sync`",
            ))
    return issues


def check_all(warehouse) -> list[Issue]:
    from suze.warehouse.registry import iter_apps, iter_satellites

    issues = check_hub(warehouse)
    for app, name in iter_satellites():
        spec = app.satellites[name]
        if spec.managed:
            issues.extend(check_satellite(warehouse, app, spec))
    for app in iter_apps():
        issues.extend(check_views(warehouse, app))
    return issues


def raise_on_errors(issues: list[Issue], scope: str) -> None:
    errors = [i for i in issues if i.level == Level.ERROR]
    if errors:
        raise MigrationRequired(
            f"{scope}: " + "; ".join(i.message for i in errors)
        )
