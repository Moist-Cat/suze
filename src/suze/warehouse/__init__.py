from suze.warehouse.core import CoreItem
from suze.warehouse.app import Application, SatelliteSpec, ViewSpec
from suze.warehouse.sink import dump, SatelliteSink, LazySink
from suze.warehouse.registry import get_app, iter_apps, iter_satellites

_warehouse = None


def configure(*, engine: str, uri: str) -> None:
    global _warehouse
    if engine == "postgres":
        from suze.warehouse.postgres import PostgresWarehouse

        _warehouse = PostgresWarehouse(uri)
    elif engine == "delta":  # not implemented
        from suze.warehouse.delta import DeltaWarehouse

        _warehouse = DeltaWarehouse(uri)
    else:
        raise ValueError(f"unknown warehouse engine: {engine}")


def get_warehouse():
    if _warehouse is None:
        raise RuntimeError(
            "warehouse not configured; call `configure(...)` from the "
            "module named by `warehouse.entry` in warehouse.toml"
        )
    return _warehouse
