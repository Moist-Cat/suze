"""Detect migrations that haven't been applied.

Three entry points:
  - Daemon startup:  `check_all()`; log / fail per config.
  - First write:     `check_satellite()`; raise MigrationRequired.
  - CLI:             `suze warehouse check`; exit 1 if any ERROR.
"""

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

from suze.warehouse.migrate import BASE_COLUMNS
from suze.warehouse.construct import columns_for_model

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
    scope: str  # "app/pipeline" or "app/view:name" or "<hub>"
    target: str  # physical table/view name
    message: str


def _desired_columns(spec: "SatelliteSpec") -> dict[str, str]:
    columns = columns_for_model(spec.model)
    columns["entity_id"] = columns["id"]
    del columns["id"]
    return columns | BASE_COLUMNS


def check_satellite(warehouse, app, spec) -> list[Issue]:
    scope = f"{app.name}/{spec.name}"
    if not warehouse.table_exists(spec.table):
        return [
            Issue(
                Level.ERROR,
                scope,
                spec.table,
                f"table missing — run `suze warehouse apply`",
            )
        ]

    actual = warehouse.table_columns(spec.table)
    desired = _desired_columns(spec)

    issues: list[Issue] = []
    for col in sorted(set(desired) - set(actual)):
        issues.append(
            Issue(
                Level.ERROR,
                scope,
                spec.table,
                f"column {col!r} missing (schema requires it) — run `suze warehouse apply`",
            )
        )
    extras = set(actual) - set(desired)
    for col in sorted(extras):
        issues.append(
            Issue(
                Level.WARN,
                scope,
                spec.table,
                f"column {col!r} in DB but not in schema — additive-only policy; "
                f"drop it manually or add it to the model",
            )
        )
    return issues


def check_hub(warehouse) -> list[Issue]:
    if not warehouse.table_exists("entities"):
        return [
            Issue(
                Level.ERROR,
                "<hub>",
                "entities",
                "hub table missing — run `suze warehouse apply`",
            )
        ]
    return []


def check_views(warehouse, app) -> list[Issue]:
    issues: list[Issue] = []
    for name in app.views:
        physical = f"v_{app.name}_{name}"
        if not warehouse.view_exists(physical):
            issues.append(
                Issue(
                    Level.WARN,
                    f"{app.name}/view:{name}",
                    physical,
                    "view missing — run `suze apps sync`",
                )
            )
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
        raise MigrationRequired(f"{scope}: " + "; ".join(i.message for i in errors))
