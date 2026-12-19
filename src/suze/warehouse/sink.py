import asyncio
from typing import Optional, Callable
from pydantic import BaseModel

from suze.meta.log import get_logger
from suze.warehouse.construct import columns_for_model
from suze.warehouse.reconstruct import flatten_model
from suze.warehouse.utils import diff_models

logger = get_logger("suze.warehouse.sink")


# could be moved to suze.sink
class LazySink:
    """Defers warehouse resolution to first write. Safe with any import order."""

    def __init__(self, factory: Callable[[], "SatelliteSink"]):
        self._factory = factory
        self._sink: Optional["SatelliteSink"] = None
        self._lock = asyncio.Lock()

    async def write(self, data, *, request=None):
        if self._sink is None:
            async with self._lock:
                if self._sink is None:
                    self._sink = self._factory()
        return await self._sink.write(data, request=request)

    def __str__(self):
        return self.__class__.__name__


class SatelliteSink:
    """Writes one pipeline's batch to its satellite table.

    Invariants:
      - every input row is normalised to a dict with `id`
      - hub rows are upserted (idempotent) before the satellite write
      - previous versions of each entity are closed (`valid_to = now`)
      - rows are typed by the satellite's `model`
    """

    def __init__(
        self,
        warehouse,
        spec: "SatelliteSpec",
        sort_fields=None,
        ignore_fields=None,
    ):
        self.warehouse = warehouse
        self.spec = spec

        self._health_checked = False

        self.sort_fields = sort_fields or []

        self.sort_fields.append(("warnings", lambda i: i["code"]))
        self.ignore_fields = ignore_fields or []

    async def write(self, data, *, request=None, **kwargs):
        if not isinstance(data, list):
            data = [data]
        if not data:
            return data

        # explode if we haven't applied migrations
        self._check_health_once()

        prepared = [self._normalize(row) for row in data]

        # Fetch current rows for this batch's keys (one query, not N).
        keys = [r["entity_id"] for r in prepared]
        if len(keys) > len(set(keys)):
            raise ValueError(
                "You have duplicate ids in your batch! Please filter them before writing."
            )
        current = await asyncio.to_thread(
            self.warehouse.fetch_current, self.spec.table, "entity_id", keys
        )

        changed = []
        for r in prepared:
            eid = r["entity_id"]
            if current.get(eid) is None:
                changed.append(r)
                continue

            d_new = self.warehouse.strip_metadata(r)
            d_old = self.warehouse.strip_metadata(current.get(eid))
            # sort before deleting
            for field, key in self.sort_fields:
                d_new[field].sort(key=key)
                d_old[field].sort(key=key)
            for field in self.ignore_fields:
                del d_new[field]
                del d_old[field]

            new = self.spec.model(**d_new)
            old = self.spec.model(**d_old)

            if new != old:
                if new != old:
                    logger.info(
                        "entity_id=%s differs. Updating...\n%s",
                        eid,
                        "\n".join(diff_models(old, new)),
                    )
                changed.append(r)
        if not changed:
            logger.info("Warehouse is up-to-date; nothing to do")
            return data  # zero rows written -- no-op run

        await asyncio.to_thread(self.warehouse.ensure_hub_rows, "entities", "id", keys)
        await asyncio.to_thread(
            self.warehouse.upsert, self.spec.table, ["entity_id"], changed
        )
        return data

    def _normalize(self, row) -> dict:
        if isinstance(row, BaseModel):
            d = row.model_dump()
        elif isinstance(row, dict):
            # standarize using the model
            d = self.spec.model(**self.warehouse.strip_metadata(dict(row))).model_dump(
                mode="json"
            )
        else:
            raise TypeError(
                f"{self.spec.app}/{self.spec.name}: cannot write "
                f"{type(row).__name__}; expected dict or BaseModel"
            )
        if "id" not in d:
            raise ValueError(
                f"{self.spec.app}/{self.spec.name}: row missing 'id': {d!r}"
            )
        d["entity_id"] = d.pop("id")
        return d

    def _check_health_once(self):
        from suze.warehouse.health import check_satellite, raise_on_errors
        from suze.warehouse.registry import get_app

        if self._health_checked:
            return
        issues = check_satellite(self.warehouse, get_app(self.spec.app), self.spec)
        raise_on_errors(issues, f"{self.spec.app}/{self.spec.name}")
        self._health_checked = True


class BackfillSink:
    """Write historical rows without disturbing current state.

    Invariants (deliberately disjoint from SatelliteSink):
      - every row carries explicit `valid_from` AND `valid_to`
      - NEVER touches rows with `valid_to IS NULL` (live current)
      - idempotent on (entity_id, valid_from) — re-run replaces
      - overlaps with existing rows are a hard error by default
      - hub rows are added only after every batch succeeds (commit_hub=True)
    """

    def __init__(self, warehouse, spec: "SatelliteSpec", *, commit_hub=False):
        self.warehouse = warehouse
        self.spec = spec
        self.columns = warehouse.add_metadata(columns_for_model(spec.model))
        self.commit_hub = commit_hub
        self._health_checked = False

    async def write(self, rows, *, on_overlap="fail", dry_run=False):
        """rows: iterable of {**model_fields, 'id', 'valid_from', 'valid_to'}."""
        if not rows:
            return {"written": 0, "overlaps": []}

        self._check_health_once()
        prepared = [self._prepare(row) for row in rows]

        result = await asyncio.to_thread(
            self.warehouse.backfill_upsert,
            self.spec.table,
            self.columns,
            prepared,
            on_overlap=on_overlap,
            dry_run=dry_run,
        )

        if self.commit_hub and not dry_run:
            keys = [r["entity_id"] for r in prepared if r not in result["skipped"]]
            if keys:
                await asyncio.to_thread(
                    self.warehouse.ensure_hub_rows, "entities", "id", keys
                )

        logger.info(
            "backfill %s/%s: written=%d skipped=%d overlaps=%d (dry_run=%s)",
            self.spec.app,
            self.spec.name,
            result["written"],
            len(result["skipped"]),
            len(result["overlaps"]),
            dry_run,
        )
        return result

    def _prepare(self, row: dict) -> dict:
        # Explicit period is mandatory.
        if "valid_from" not in row or "valid_to" not in row:
            raise ValueError(
                f"{self.spec.app}/{self.spec.name}: backfill rows must carry "
                f"explicit 'valid_from' and 'valid_to'"
            )
        period = {"valid_from": row["valid_from"], "valid_to": row["valid_to"]}
        payload = {k: v for k, v in row.items() if k not in period}

        instance = (
            self.spec.model.model_validate(payload)
            if isinstance(payload, dict)
            else payload
        )
        # d = instance.model_dump()
        d = row.copy()
        d["entity_id"] = d.pop("id")
        d.update(period)
        return d

    def _check_health_once(self):
        from suze.warehouse.health import check_satellite, raise_on_errors
        from suze.warehouse.registry import get_app

        if self._health_checked:
            return
        raise_on_errors(
            check_satellite(self.warehouse, get_app(self.spec.app), self.spec),
            f"{self.spec.app}/{self.spec.name}",
        )
        self._health_checked = True


def dump(app: str, pipeline: str, model: Optional[type[BaseModel]] = None) -> LazySink:
    """Convenience alias for pipelines that don't import the app object."""
    return LazySink(lambda: _resolve(app, pipeline, model))


def _resolve(app_name: str, pipeline_name: str, model):
    from suze.warehouse.registry import get_app

    app = get_app(app_name)
    if pipeline_name not in app.satellites:
        raise KeyError(f"{app_name}: pipeline {pipeline_name!r} not registered")
    spec = app.satellites[pipeline_name]
    if model is not None and model is not spec.model:
        raise ValueError(f"Schema mismatch for {app_name}/{pipeline_name}")
    from suze.warehouse import get_warehouse

    return SatelliteSink(warehouse=get_warehouse(), spec=spec)
