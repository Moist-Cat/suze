# suze

**Async, dependency-aware data pipelines with a built-in temporal warehouse.**

suze is a framework for fetching data from external sources, transforming it
through declarative stages, and storing it in a versioned warehouse--with
caching, request deduplication, DAG scheduling, schema evolution, and quality
checks handled for you.

## Why

Data pipelines tend to accumulate the same boilerplate:

- Re-fetching the same URL on every run, even when nothing changed.
- Two branches of a DAG hitting the same endpoint in parallel.
- Hand-written `INSERT ... ON CONFLICT` and history-tracking columns.
- Drift between the code and the database.
- Cron jobs scattered across crontabs with no visibility.

`suze` gives you a small set of composable primitives (`DataSource`,
`DataRequest`, `Application`, and `Coordinator`) that make these problems
disappear.

## What you get

### Pipelines

- **Declarative stages.** A request describes a pipeline as an ordered mapping
  of stage -> strategy + parameters. Default order is
  `load -> search -> validate -> transform -> drop -> rename -> pipe`.
- **Pluggable strategies.** Each stage has a registry; a strategy is a string
  (looked up in the registry), a callable, or auto-detected from the data
  source (`get_<stage>_type`).
- **Dependencies as a DAG.** A request can declare `dependency_requirements`;
  they resolve concurrently and can be combined with `Multiplexer` or split
  with `Demultiplexer`.
- **Async where it matters.** The `load` and `pipe` stages may be async (I/O).
  All other stages are synchronous, in-memory transforms.
- **Deterministic cache keys.** Cache keys are automatically generated based on the request's structure and is consistent between runs.
- **Singleflight.** When the same logical request appears on multiple DAG
  branches, exactly one pipeline runs; the rest await its result.

### Warehouse

- **Hub-and-satellite storage.** Every entity gets a row in `entities`; each
  pipeline writes to its own `facts_<name>` table with `valid_from` /
  `valid_to` for SCD Type 2 history.
- **Pydantic contracts.** A pipeline's model *is* its schema. DDL is generated
  from it, and rows are reconstructed into it on read.
- **Additive-only migrations.** `plan` diffs the model against the live schema
  and emits `CreateTable` / `AddColumn`. Drops are reported, never applied
  automatically.
- **Diff-based writes.** A batch is compared against the current rows in the
  database; unchanged entities are not rewritten, and hub rows are upserted
  only for changed ids.
- **Backfill without disturbing live state.** `BackfillSink` writes historical
  rows with explicit `valid_from`/`valid_to` and never touches the current
  slice.

### Quality

- **Model-level checks.** Subclass `CoreItem` and attach `Check`s; failures
  become `warnings` or raise, and `Disposition.QUARANTINE` flags the row.
- **Audit CLI.** Sample tables, profile columns, decode rows, and surface
  structured findings in text or JSON.

### Operations

- **Daemon + CLI.** A long-running process owns the pipelines and exposes a
  Unix-socket JSON protocol; the `suze` CLI is a thin client.
- **Coordinator.** Pluggable scheduling with TTL, interval, and cron triggers.
- **PipelineManager.** DAG construction, per-node state, pause/resume/cancel,
  status listeners, and per-pipeline visualization data.
- **Observability.** OpenTelemetry traces + metrics, structured logging,
  `sd_notify` heartbeat for systemd.

## Install

```bash
pip install moist-suze
# optional extras
pip install "moist-suze[schedulers]"      # TemporalCoordinator
pip install "moist-suze[http]"            # aiohttp, for WebDataSource
pip install "moist-suze[all]"             # Install all optional dependencies
```

`suze` has a lot of optional extras. If you have multiple pipelines that share a codebase, you might want to define a `suze.toml` file and use `suze freeze --config suze.toml` to collect all the optional dependencies.

```toml
[coordinator]
backend = "suze.management.backends.scheduler:Scheduler"
total_credits = 4

[daemon]
socket = "/tmp/suze.sock"
pidfile = "/tmp/suze.pid"
socket_mode = "0600"

[[pipelines]]
entry = "myapp.pipelines:make_prices_request"
trigger = "cron"
cron = "0 */1 * * *"
timeout_seconds = 300
```

## 30-second example

Make sure you installed `suze` via `pip install moist-suze[all]` or at least `pip install moist-suze[http]`.

```python
import asyncio

from suze.core.request import DataRequest
from suze.core.source import WebDataSource

def extract(data):
    for item in data:
        yield item["full_text"]

source = WebDataSource(source_id="python")
request = DataRequest(
    request_id="fetch_title",
    source=source,
    stages={
        "load": {
            "parameters": {
                "url": "https://python.org"
            },
        },
        "search": {
            # these parameters are passed to a selectolax/bs4 wrapper
            "parameters": {"name": "title", "get_attrs": ["full_text"]},
        },
        "transform": {
            "strategy": lambda data: list(map(str.lower, extract(data)))
        }
    }
)

print(asyncio.run(request.fetch()))
```

Register it with a warehouse application:

```python
import asyncio

from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem
from suze.warehouse import configure

class Shop(CoreItem):
    pass

class Item(Shop):
    title: str
    price: float

configure(uri=..., engine="databricks")

app = Application("shop", schema=Shop)
app.register_pipeline("items", model=Item, retention_days=None)

# the app generates a "Sink" that connects to the database
# use it inside a DataRequest to dump your data
# ... "pipe": {"parameters": {"sink": app.sink("items")}}
```

## How it fits together

A `DataRequest` is executed by a `DataSource`. Its dependencies form a DAG;
each node runs the same pipeline. The result is a Python value (usually a
list of dicts or `CoreItem` instances) which an `Application`'s sink writes
to the warehouse.

## Documentation

- [Concepts](docs/concepts.md): the mental model, glossary, and execution
  lifecycle.
- [Pipelines](docs/pipelines.md): DataRequest, stages, strategies,
  dependencies, cache keys.
- [Warehouse](docs/warehouse.md): applications, satellites, migrations,
  SCD, views, backfill.
- [Quality](docs/quality.md): CoreItem, checks, warnings, quarantine, audit.
- [Operations](docs/operations.md): daemon, coordinator, CLI, protocol,
  observability.
- [Cookbook](docs/cookbook.md): common patterns.

## Status

suze is under active development. The core pipeline and warehouse APIs are
stable.
