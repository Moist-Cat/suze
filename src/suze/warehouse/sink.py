import asyncio
import time
from typing import Optional, Callable
from pydantic import BaseModel

from suze.meta.log import get_logger
from suze.warehouse.construct import columns_for_model
from suze.warehouse.reconstruct import flatten_model
from suze.warehouse.utils import add_metadata, strip_metadata, diff_models

logger = get_logger("suze.warehouse.sink")


class LazySink:
    """Defers warehouse resolution to first write. Safe with any import order."""

    def __init__(self, factory: Callable[[], "SatelliteSink"]):
        self._factory = factory
        self._sink: Optional["SatelliteSink"] = None
        self._lock = asyncio.Lock()

    async def write(self, data):
        if self._sink is None:
            async with self._lock:
                if self._sink is None:
                    self._sink = self._factory()
        return await self._sink.write(data)

    def __str__(self):
        return self.__class__.__name__


class SatelliteSink:
    """Writes one pipeline's batch to its satellite table.

    Invariants:
      - every input row is normalised to a dict with `entity_id`
      - `columnar_fields` flattening is applied consistently on write
        and read (via `flatten_model` / `model_for_columns`)
      - hub rows are upserted (idempotent) *only for changed entities*
        before the satellite write — unchanged rows already have a hub row
      - previous versions of each changed entity are closed (`valid_to = now`)
      - rows are typed by the satellite's `model`

    Performance:
      - `_DIFF_CHUNK_SIZE` bounds peak memory during the fetch + diff loop.
        Set to 50k: ~1 row-size x 50k x (dict + Pydantic instance) ~100 MB
        peak instead of ~3.5 GB for a 1.7M-row batch. Each iteration calls
        `warehouse.fetch_current` (which itself chunks internally), diffs
        in Python, then drops the chunk.
    """

    _DIFF_CHUNK_SIZE = 50_000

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

        self.sort_fields = list(sort_fields or [])
        self.sort_fields.append(("warnings", lambda i: i["code"]))
        self.ignore_fields = list(ignore_fields or [])

        # Precompute column types once — passed to `warehouse.upsert` so
        # backends that need the target type (Databricks) format values
        # correctly without re-introspecting the table. Postgres ignores it.
        tm = warehouse.type_map()
        self._column_types = add_metadata(
            columns_for_model(
                spec.model, type_map=tm, columnar_fields=spec.columnar_fields,
            ),
            tm,
        )

    async def write(self, data, **kwargs):
        t_start = time.perf_counter()
        pipeline = f"{self.spec.app}/{self.spec.name}"

        if not isinstance(data, list):
            data = [data]
        if not data:
            logger.debug(
                "satellite.write pipeline=%s skipped (empty)",
                pipeline,
                extra={"op": "satellite_write", "pipeline": pipeline, "input": 0},
            )
            return data

        self._check_health_once()
        n_input = len(data)

        # ---- normalize ----
        t = time.perf_counter()
        prepared = [self._normalize(row) for row in data]
        normalize_s = time.perf_counter() - t

        # ---- dedupe check -- pure set op, no DB, no per-row Pydantic ----
        keys = [r["entity_id"] for r in prepared]
        if len(keys) > len(set(keys)):
            raise ValueError(
                "You have duplicate ids in your batch! "
                "Please filter them before writing."
            )
        del keys

        # ---- chunked fetch_current + diff ----
        # Each chunk: 50k keys -> fetch_current (chunks internally) ->
        # per-row Pydantic compare. The current-row dict and the Pydantic
        # instances are released at the end of each iteration.
        changed = []
        n_unchanged = 0
        n_new = 0
        n_current = 0
        fetch_s = 0.0
        diff_s = 0.0

        for i in range(0, len(prepared), self._DIFF_CHUNK_SIZE):
            batch = prepared[i : i + self._DIFF_CHUNK_SIZE]
            batch_keys = [r["entity_id"] for r in batch]

            t_fetch = time.perf_counter()
            current = await asyncio.to_thread(
                self.warehouse.fetch_current,
                self.spec.table, "entity_id", batch_keys,
            )
            fetch_s += time.perf_counter() - t_fetch
            n_current += len(current)

            t_diff = time.perf_counter()
            for r in batch:
                eid = r["entity_id"]
                cur = current.get(eid)
                if cur is None:
                    changed.append(r)
                    n_new += 1
                    continue

                d_new = strip_metadata(r)
                d_old = strip_metadata(cur)

                for field, key in self.sort_fields:
                    if d_new.get(field) is not None:
                        d_new[field].sort(key=key)
                    if d_old.get(field) is not None:
                        d_old[field].sort(key=key)
                for field in self.ignore_fields:
                    d_new.pop(field, None)
                    d_old.pop(field, None)

                new = self.spec.model(**d_new)
                old = self.spec.model(**d_old)

                if new != old:
                    logger.info(
                        "entity_id=%s differs. Updating...\n%s",
                        eid,
                        "\n".join(diff_models(old, new)),
                        extra={
                            "op": "satellite_diff",
                            "pipeline": pipeline,
                            "entity_id": eid,
                        },
                    )
                    changed.append(r)
                else:
                    n_unchanged += 1
            diff_s += time.perf_counter() - t_diff

            del batch, current

        n_changed = len(changed)

        if not changed:
            total_s = time.perf_counter() - t_start
            logger.info(
                "satellite.write pipeline=%s UP-TO-DATE input=%d current=%d "
                "new=%d unchanged=%d normalize_s=%.2f fetch_s=%.2f diff_s=%.2f "
                "total_s=%.2f",
                pipeline, n_input, n_current, n_new, n_unchanged,
                normalize_s, fetch_s, diff_s, total_s,
                extra={
                    "op": "satellite_write", "pipeline": pipeline,
                    "status": "up_to_date", "input": n_input,
                    "current": n_current, "new": n_new,
                    "unchanged": n_unchanged,
                    "normalize_s": normalize_s, "fetch_s": fetch_s,
                    "diff_s": diff_s, "total_s": total_s,
                },
            )
            return data

        # ---- hub: only changed entity_ids ----
        # Unchanged rows already have a hub row; no-op inserts are pure waste.
        t = time.perf_counter()
        changed_keys = [r["entity_id"] for r in changed]
        await asyncio.to_thread(
            self.warehouse.ensure_hub_rows, "entities", "id", changed_keys
        )
        hub_s = time.perf_counter() - t

        # ---- upsert ----
        t = time.perf_counter()
        await asyncio.to_thread(
            self.warehouse.upsert,
            self.spec.table, ["entity_id"], changed,
            column_types=self._column_types,
        )
        upsert_s = time.perf_counter() - t

        total_s = time.perf_counter() - t_start
        rate = n_changed / total_s if total_s > 0 else 0.0
        logger.info(
            "satellite.write pipeline=%s WRITE input=%d current=%d "
            "new=%d changed=%d unchanged=%d "
            "normalize_s=%.2f fetch_s=%.2f diff_s=%.2f hub_s=%.2f "
            "upsert_s=%.2f total_s=%.2f rows/s=%.0f",
            pipeline, n_input, n_current, n_new, n_changed, n_unchanged,
            normalize_s, fetch_s, diff_s, hub_s, upsert_s, total_s, rate,
            extra={
                "op": "satellite_write", "pipeline": pipeline,
                "status": "written", "input": n_input,
                "current": n_current, "new": n_new,
                "changed": n_changed, "unchanged": n_unchanged,
                "normalize_s": normalize_s, "fetch_s": fetch_s,
                "diff_s": diff_s, "hub_s": hub_s, "upsert_s": upsert_s,
                "total_s": total_s, "rows_per_s": rate,
                "diff_chunk_size": self._DIFF_CHUNK_SIZE,
            },
        )
        return data

    def _normalize(self, row) -> dict:
        # use flatten_model so `columnar_fields`
        # matches the DDL that `columns_for_model` emitted. Bare model_dump()
        # would write a nested JSONB object while the DDL has flattened
        # columns.
        if isinstance(row, BaseModel):
            d = flatten_model(row, columnar_fields=self.spec.columnar_fields)
        elif isinstance(row, dict):
            instance = self.spec.model(**strip_metadata(dict(row)))
            d = flatten_model(instance, columnar_fields=self.spec.columnar_fields)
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
        t = time.perf_counter()
        issues = check_satellite(self.warehouse, get_app(self.spec.app), self.spec)
        raise_on_errors(issues, f"{self.spec.app}/{self.spec.name}")
        self._health_checked = True
        logger.debug(
            "health_check pipeline=%s/%s duration_s=%.3f",
            self.spec.app, self.spec.name, time.perf_counter() - t,
            extra={
                "op": "health_check",
                "pipeline": f"{self.spec.app}/{self.spec.name}",
                "duration_s": time.perf_counter() - t,
            },
        )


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
        self.commit_hub = commit_hub
        self._health_checked = False

        tm = warehouse.type_map()
        self.columns = add_metadata(
            columns_for_model(
                spec.model, type_map=tm, columnar_fields=spec.columnar_fields,
            ),
            tm,
        )

    async def write(self, rows, *, on_overlap="fail", dry_run=False):
        t_start = time.perf_counter()
        pipeline = f"{self.spec.app}/{self.spec.name}"

        if not rows:
            logger.debug(
                "backfill.write pipeline=%s skipped (empty)", pipeline,
                extra={"op": "backfill_write", "pipeline": pipeline, "rows": 0},
            )
            return {"written": 0, "skipped": [], "overlaps": []}

        self._check_health_once()
        n_input = len(rows)

        t = time.perf_counter()
        prepared = [self._prepare(row) for row in rows]
        prepare_s = time.perf_counter() - t

        t = time.perf_counter()
        result = await asyncio.to_thread(
            self.warehouse.backfill_upsert,
            self.spec.table,
            self.columns,
            prepared,
            on_overlap=on_overlap,
            dry_run=dry_run,
        )
        upsert_s = time.perf_counter() - t

        hub_s = 0.0
        if self.commit_hub and not dry_run:
            t = time.perf_counter()
            skipped = set(result.get("skipped") or [])
            keys = [r["entity_id"] for r in prepared if r["entity_id"] not in skipped]
            if keys:
                await asyncio.to_thread(
                    self.warehouse.ensure_hub_rows, "entities", "id", keys
                )
            hub_s = time.perf_counter() - t

        total_s = time.perf_counter() - t_start
        n_written = result["written"]
        rate = n_written / total_s if total_s > 0 else 0.0
        logger.info(
            "backfill.write pipeline=%s input=%d written=%d skipped=%d "
            "overlaps=%d prepare_s=%.2f upsert_s=%.2f hub_s=%.2f "
            "total_s=%.2f rows/s=%.0f dry_run=%s on_overlap=%s",
            pipeline, n_input, n_written, len(result["skipped"]),
            len(result["overlaps"]), prepare_s, upsert_s, hub_s,
            total_s, rate, dry_run, on_overlap,
            extra={
                "op": "backfill_write", "pipeline": pipeline,
                "status": "dry_run" if dry_run else "written",
                "input": n_input, "written": n_written,
                "skipped": len(result["skipped"]),
                "overlaps": len(result["overlaps"]),
                "prepare_s": prepare_s, "upsert_s": upsert_s,
                "hub_s": hub_s, "total_s": total_s,
                "rows_per_s": rate, "dry_run": dry_run,
                "on_overlap": on_overlap,
            },
        )
        return result

    def _prepare(self, row: dict) -> dict:
        if "valid_from" not in row or "valid_to" not in row:
            raise ValueError(
                f"{self.spec.app}/{self.spec.name}: backfill rows must carry "
                f"explicit 'valid_from' and 'valid_to'"
            )
        period = {"valid_from": row["valid_from"], "valid_to": row["valid_to"]}
        payload = {k: v for k, v in row.items() if k not in period}

        # validate the payload, then use the
        # validated + flattened form. The perf version created `instance`
        # but discarded it and used row.copy() — so `columnar_fields` never
        # took effect on backfill.
        instance = self.spec.model.model_validate(payload)
        d = flatten_model(instance, columnar_fields=self.spec.columnar_fields)
        d["entity_id"] = d.pop("id")
        d.update(period)
        return d

    def _check_health_once(self):
        from suze.warehouse.health import check_satellite, raise_on_errors
        from suze.warehouse.registry import get_app

        if self._health_checked:
            return
        raise_on_errors(
            check_satellite(
                self.warehouse, get_app(self.spec.app), self.spec
            ),
            f"{self.spec.app}/{self.spec.name}",
        )
        self._health_checked = True


def dump(app: str, pipeline: str, model: Optional[type[BaseModel]] = None) -> LazySink:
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
