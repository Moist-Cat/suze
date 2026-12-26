# Operations

Running suze in production means running a **daemon** that owns pipelines, plus
a **CLI** that talks to it over a Unix socket.

## Daemon

```bash
suze daemon --config suze.toml
```

The `Daemon`:

1. Acquires a pidfile.
2. Installs signal handlers (SIGTERM/SIGINT -> stop).
3. Starts a Unix-socket server (`asyncio.start_unix_server`).
4. Starts the coordinator.
5. Registers every pipeline (and partition) with the coordinator.
6. Starts a systemd heartbeat (`sd_notify("WATCHDOG=1")`) if `WATCHDOG_USEC`
   is set.
7. Starts a periodic report loop if `report_interval > 0`.
8. Calls `sd_notify("READY=1")` and waits for a stop signal.

On shutdown it cancels tasks, stops the coordinator, closes the socket, and
releases the pidfile.

### Configuration

`DaemonConfig` supplies:

- `pipelines`: entries with a `request`, a `partition`, and coordinator
  `config`.
- `coordinator_config`: `backend` (a `Coordinator` class) + `config`.
- `socket`, `socket_mode`, `pidfile`, `report_interval`.

Partitioning: each pipeline entry's `partitioner.plan(request)` returns one or
more partitions, each with its own request. Each becomes a registered pipeline
in `PipelineManager`. Partitions are an experimental feature. Set `partitions` to a value greater than 1 to opt-in.

## Coordinator

A `Coordinator` owns *when/whether* a pipeline runs. It delegates *how* to
`PipelineManager`. The protocol:

```python
class Coordinator(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def add(self, pipeline_id, request, partition=None, **config) -> None: ...
    async def remove(self, pipeline_id) -> None: ...
    async def request_run(self, pipeline_id) -> str: ...
    async def set_enabled(self, pipeline_id, enabled: bool) -> None: ...
    def summaries(self) -> dict: ...
    def report(self) -> dict: ...
    def entry_report(self, pipeline_id) -> dict: ...
```

Built-in triggers:

- `TTL`: run when the last successful run is older than TTL.
- `INTERVAL`: run every N seconds.
- `CRON`: run on a cron schedule.

Backends: local (`suze.management.backends.scheduler.Scheduler`, in-process), remote (`suze.management.backends.temporal.Temporal`). `summaries()` returns the canonical per-entry summary (`enabled`, `last_status`); richer data goes in `report()`.

## PipelineManager

`PipelineManager`:

- `register_pipeline(tail_request)`: builds the DAG from
  `dependency_requirements`, creates `NodeState`s, computes execution levels,
  stores the pipeline.
- `start_pipeline(pipeline_id)`: creates a task running `tail.fetch()` with a
  `PipelineObserver` attached.
- `pause_pipeline` / `resume_pipeline`: toggle the observer's pause event.
- `cancel_pipeline`: cancels the task and marks pending nodes cancelled.
- `get_pipeline_status`, `get_all_pipelines_status`, `get_node_details`,
  `get_pipeline_visualization_data`: introspection.
- `register_status_listener(callback)`: called on every state change.

Per-node status values: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `SKIPPED`,
`CANCELLED`. When a node fails, its descendants are marked `SKIPPED`.

Execution levels (for visualization and batch status) are computed by Kahn's
algorithm over the dependency adjacency.

## CLI

```bash
suze --socket /run/suze.sock list
suze status my_pipeline
suze view my_pipeline --format mermaid
suze trigger my_pipeline
suze pause my_pipeline
suze resume my_pipeline
suze cancel my_pipeline
suze enable my_pipeline
suze disable my_pipeline
suze report
suze shutdown
```

Global options: `--socket`, `--json`. Commands: `list` (alias `ps`), `status`,
`view`, `pause`, `resume`, `cancel`, `trigger`, `enable`, `disable`, `report`,
`shutdown`, `freeze`, `daemon`. The warehouse commands are under
`suze warehouse` (see `warehouse.md`).

## Protocol

The daemon <-> CLI protocol is newline-delimited JSON over a Unix socket.

Request:

```json
{"id": "<uuid>", "protocol": 1, "cmd": "list", "args": {}}
```

Response:

```json
{"id": "<uuid>", "protocol": 1, "ok": true, "result": {...}}
```

Errors:

```json
{"id": "<uuid>", "protocol": 1, "ok": false, "error": "..."}
```

`protocol` must be `<= PROTOCOL_VERSION` (currently 1). A higher version raises
`ProtocolError`.

Commands map to `_cmd_<name>` methods on `Daemon`. Unknown commands return
`ok: false` with `unknown cmd: <name>`. Handler exceptions are caught and
returned as `ok: false` with the exception string.

The client (`suze.management.client.Client`) raises `RemoteError` on `ok: false`
and `ConnectionError` on connection failures. The CLI maps these to exit codes
(1 for remote errors, 3 for connection errors).

## Observability

- **Traces.** `DataSource._do_fetch` opens a `datasource.fetch` span; each stage
  opens a child span. Dependency fetches nest under the parent span because
  contextvars propagate into the `TaskGroup`.
- **Metrics.** Per-source counters (`requests_total`, `requests_failed`) and
  histograms (`execution.time`, `result.size`, `result.count`, `stage.time`,
  `dependency.resolution.time`, `rate_limit.wait.time`).
- **Logs.** Structured extra fields include `datasource_id`, `cache_key`,
  `request_id`, `stage_name`, `error_type`, `stack_trace`.
- **Report.** `suze report` returns the daemon's `_build_report()`: version,
  timestamp, pid, uptime, pipelines, coordinator, backend.
