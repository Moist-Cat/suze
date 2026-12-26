# Concepts

This document explains the mental model behind suze. Read it once and the API
will make sense.

## The four primitives

| Primitive | Role | Lives in |
|-----------|------|----------|
| `DataSource` | Fetches + transforms data through stages | `suze.core.source` |
| `DataRequest` | Declares *what* to fetch: stages, parameters, dependencies | `suze.core.request` |
| `Application` | Declares *how* data is stored: pipelines -> satellite tables | `suze.warehouse.app` |
| `Coordinator` | Declares *when* pipelines run: TTL / interval / cron | `suze.management.protocol` |

Plus two supporting concepts:

- `CoreItem`: the Pydantic base class for every row. Carries `id`,
  `quarantined`, `warnings`, and runs model-level `Check`s.
- `PipelineManager`: builds the dependency DAG for a request and tracks
  per-node execution state.

## Execution lifecycle

A single `await source.fetch(request)` does the following:

1. **Bind.** `request.bind(source)` attaches the source and validates stage
   order against the source's stage list (this is skipped if you include the source in the request with `source=...`).
2. **Cache lookup.** If you configured a cache backend, `hash(request)` is the cache key. If the cache has a
   value, return it.
3. **Singleflight.** Under a per-source lock, check an in-flight map keyed by
   the same hash. If another coroutine is already running this request, await
   its future instead of running it again.
4. **Dependency resolution.** `dependency_requirements` are fetched concurrently
   in an `asyncio.TaskGroup`. Each dependency's `fetch()` runs the same
   lifecycle. Results are collected by `request_id`.
5. **Rate limit.** Acquire the source's rate limiter (e.g. a semaphore or a
   sliding window).
6. **Stages.** For each stage name in `request.stages`, in order, execute that
   stage's strategy. `load` runs first (async, no input); `pipe` runs last
   (async, gets data + dependencies); everything in between is synchronous and
   in-memory.
7. **Cache store.** Write the result under the cache key.
8. **Telemetry.** Record traces and metrics; notify the observer if one is
   active (used by `PipelineManager`).

A `DataRequest` is a **node** in a DAG. The tail request is the pipeline's
entry point; `PipelineManager` walks `dependency_requirements` to discover
every node and compute execution levels.

## Stages

Default stage order:

| Stage | Async? | Input | Purpose |
|-------|--------|-------|---------|
| `load` | ✅ | - | Fetch raw data. Only stage that creates data from nothing. |
| `search` | ❌ | data + deps | Filter / select. |
| `validate` | ❌ | data + deps | Enforce schema. |
| `transform` | ❌ | data + deps | Reshape. |
| `drop` | ❌ | data + deps | Remove columns/fields. |
| `rename` | ❌ | data + deps | Rename columns/fields. |
| `pipe` | ✅ | data + deps | Emit to a sink (e.g. another source, warehouse). |

A stage is only executed if it appears in `request.stages`. Stages listed out
of the source's declared order are rejected by `validate()`.

Each stage has a `Registry` mapping strategy names to functions. A strategy is
resolved in this order:

1. If `stage.strategy` is a callable -> use it.
2. If it is a string -> look up in `source.regs[stage].get(name)` (strategy registry).
3. Otherwise -> ask the source for a dynamic format via `get_<stage>_type`
   (e.g. `FileDataSource` derives the load strategy from the file extension).

## Cache keys

`hash(request)` is the cache key. It is built from:

- the request's class (stable across runs),
- `stages` (serialized with a JSON encoder that understands callables and
  user types),
- `dependency_requirements` (sorted hashes of dependencies),
- an explicit `cache_key` if supplied.

If `cache_key` is a string or list it is hashed. Callables are not allowed.

Objects whose `str` contains a memory address (`at 0x...`) raise during
hashing: a key that changes every process start silently invalidates the cache.
To make an object hashable in a key, define `__str__` (or set `_use_hash = True`
and implement `__hash__`).

## Warehouse model

suze uses a **hub-and-satellite** schema:

- `entities` holds one row per `id` (ensured before satellite writes).
- Each satellite table holds *versions* of an entity. The current version is
  the row where `valid_to IS NULL`. Historical versions have a closing
  `valid_to`.
- Metadata columns (`valid_from`, `valid_to`, `_ingested_at`) are reserved; a
  model that uses those names is rejected.
- A satellite's fields must be disjoint from other satellites in the same app
  (except the core fields, which are duplicated per satellite).

## Design principles

1. **Declarative over imperative.** Requests describe *what*, not *how*.
2. **Determinism where it matters.** Cache keys, execution levels, and
   sampling in `Demultiplexer` are all deterministic.
3. **Additive migrations.** Schema changes only add. Drops are surfaced in
   `plan` output but never applied automatically.
4. **Idempotent writes.** The sink diffs against the live table and writes
   only changed rows.
5. **Fail loudly on ambiguity.** Memory addresses in cache keys, callable
   `cache_key`s, and naive `datetime` fields all raise.
