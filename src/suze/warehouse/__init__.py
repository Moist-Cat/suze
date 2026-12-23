"""suze.warehouse — declarative, versioned data warehouse on Pydantic models.

Public API:

    configure(engine=..., uri=...)          # set up the process's warehouse
    configure(warehouse=instance)           # or inject one (tests, custom)
    get_warehouse() -> Warehouse            # fetch the configured instance
    reset_warehouse()                       # clear it (tests)

    Application, SatelliteSpec, ViewSpec    # declarative interface
    CoreItem                                # base class for models
    dump, SatelliteSink, LazySink           # write path

    Warehouse, TypeMap, Action              # backend contracts
    CreateTable, AddColumn, DropColumn      # action vocabulary
    plan, apply                             # migration helpers

Registry helpers live at ``suze.warehouse.registry``; the backends live at
``suze.warehouse.backends.<name>``.
"""

from suze.warehouse.app import Application, SatelliteSpec, ViewSpec
from suze.warehouse.base import (
    Action,
    AddColumn,
    CreateTable,
    DropColumn,
    Warehouse,
)
from suze.warehouse.core import CoreItem
from suze.warehouse.migrate import apply, plan
from suze.warehouse.registry import (
    get_app,
    isolated_registry,
    iter_apps,
    iter_satellites,
    register_app,
    unregister_app,
)
from suze.warehouse.sink import LazySink, SatelliteSink, dump
from suze.warehouse.types import TypeMap

_warehouse = None


def configure(
    *,
    engine: str | None = None,
    uri: str | None = None,
    warehouse=None,
) -> None:
    """Configure the warehouse for this process.

    Either pass ``engine`` + ``uri``, or pass a pre-built ``warehouse``
    instance (for tests, custom backends, or eager construction):

        configure(engine="postgres", uri="postgresql://...")
        configure(engine="databricks",
                  uri="databricks://token:dapi...@host?http_path=/sql/...")
        configure(warehouse=DatabricksWarehouse.from_uri(uri))

    The last form bypasses ``engine`` dispatch entirely — useful when a
    backend has non-URI constructor args (a mock, a test fixture with
    injected state). A second call overwrites the previous configuration.

    Idempotency: this is a ``None -> instance`` slot, not a registry.
    Calling it twice with different engines is a program bug; call
    ``reset_warehouse()`` between tests to get a clean slot.
    """
    global _warehouse

    if warehouse is not None:
        if engine is not None or uri is not None:
            raise ValueError(
                "configure() accepts either warehouse=<instance> or "
                "engine=+uri=, not both"
            )
        _warehouse = warehouse
        return

    if engine is None or uri is None:
        raise ValueError(
            "configure() requires either warehouse=<instance> or "
            "engine=<name>+uri=<string>"
        )

    if engine == "postgres":
        from suze.warehouse.backends.postgres import PostgresWarehouse

        _warehouse = PostgresWarehouse(uri)
    elif engine == "databricks":
        from suze.warehouse.backends.databricks import DatabricksWarehouse

        _warehouse = DatabricksWarehouse.from_uri(uri)
    else:
        raise ValueError(f"unknown warehouse engine: {engine!r}")


def get_warehouse():
    if _warehouse is None:
        raise RuntimeError(
            "warehouse not configured; call `configure(...)` from the "
            "module named by `warehouse.entry` in warehouse.toml"
        )
    return _warehouse


def reset_warehouse() -> None:
    """Clear the configured warehouse. Intended for tests and for
    long-running processes that want to switch backends. Not part of
    the normal user path."""
    global _warehouse
    _warehouse = None
