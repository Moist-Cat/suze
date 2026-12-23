from dataclasses import dataclass, field
from typing import Optional, Type
from pydantic import BaseModel

from suze.warehouse.core import CoreItem
from suze.warehouse.sink import LazySink

RESERVED_WAREHOUSE_FIELDS = {
    "entity_id", "valid_from", "valid_to", "_ingested_at",
}

@dataclass
class SatelliteSpec:
    app: str
    name: str
    table: str
    retention_days: int | None
    model: Type[BaseModel]
    managed: bool = True  # False = user owns DDL
    # flattens models
    columnar_fields: set[str] = field(default_factory=set)


@dataclass
class ViewSpec:
    name: str
    depends_on: list[str]  # "app/pipeline" refs
    table_name: str
    required_sources: list[str] = field(default_factory=list)
    field_priority: dict[str, list[str]] = field(default_factory=dict)


class Application:
    def __init__(self, name: str, *, schema: Type[CoreItem], history=None):
        if not issubclass(schema, CoreItem):
            raise TypeError(f"{schema.__name__} must subclass CoreItem")
        self.name = name
        self.schema = schema
        self.satellites: dict[str, SatelliteSpec] = {}
        self.views: dict[str, ViewSpec] = {}
        # Register at construction; import-side-effect is the contract.
        from suze.warehouse.registry import register_app

        register_app(self)

    # ---- write path ----

    def register_pipeline(
        self,
        name: str,
        *,
        model: Type[BaseModel],
        **kwargs,
    ) -> SatelliteSpec:
        if name in self.satellites:
            raise ValueError(f"{self.name}: pipeline {name!r} already registered")
        if not issubclass(model, self.schema):
            raise TypeError(
                f"{self.name}/{name}: {model.__name__} must extend "
                f"{self.schema.__name__}"
            )
        # Fields must be disjoint from other satellites in the same app,
        # except for core fields + id (each satellite carries its own copy).
        core_fields = set(self.schema.model_fields.keys())
        new_fields = set(model.model_fields.keys()) - core_fields
        for other_name, spec in self.satellites.items():
            other = set(spec.model.model_fields.keys()) - core_fields
            overlap = new_fields & other
            if overlap:
                raise ValueError(
                    f"{self.name}/{name}: fields {sorted(overlap)} collide "
                    f"with {other_name}. Rename or move to core."
                )

        # Fields the warehouse adds to every satellite table are reserved:
        # a user-defined field with one of these names would collide with
        # the metadata columns when add_metadata renames `id` -> `entity_id`.
        reserved_overlap = (
            set(model.model_fields.keys()) & RESERVED_WAREHOUSE_FIELDS
        )
        if reserved_overlap:
            raise ValueError(
                f"{self.name}/{name}: fields {sorted(reserved_overlap)} are "
                f"reserved for warehouse metadata (entity_id, valid_from, "
                f"valid_to, _ingested_at). Rename or remove them."
            )

        spec = SatelliteSpec(
            app=self.name,
            name=name,
            table=f"facts_{name}",
            model=model,
            **kwargs,
        )
        self.satellites[name] = spec
        return spec

    def sink(self, pipeline_name: str, **kwargs):
        if pipeline_name not in self.satellites:
            raise KeyError(f"{self.name}: pipeline {pipeline_name!r} not registered")
        return LazySink(lambda: _make_sink(self.name, pipeline_name, **kwargs))

    # ---- read path ----

    def add_view(
        self,
        name: str,
        *,
        depends_on: list[str],
        required_sources: Optional[list[str]] = None,
        field_priority: Optional[dict[str, list[str]]] = None,
    ) -> ViewSpec:
        spec = ViewSpec(
            name=name,
            depends_on=list(depends_on),
            required_sources=list(required_sources or []),
            field_priority=dict(field_priority or {}),
            table_name=f"v_{self.name}_{name}",
        )
        self.views[name] = spec
        return spec


def _make_sink(app_name: str, pipeline_name: str, **kwargs):
    """Deferred: resolve the default warehouse only when first write happens."""
    from suze.warehouse import get_warehouse
    from suze.warehouse.registry import get_app
    from suze.warehouse.sink import SatelliteSink

    app = get_app(app_name)
    return SatelliteSink(
        warehouse=get_warehouse(), spec=app.satellites[pipeline_name], **kwargs
    )
