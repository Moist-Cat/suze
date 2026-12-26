# Pipelines

This document covers `DataSource`, `DataRequest`, stages, strategies, and
dependencies.

## DataSource

`DataSource` is an abstract base class. It owns:

- `source_id`: unique identity, used in logs and cache paths.
- `stages`: ordered list of stage names (default:
  `load, search, validate, transform, drop, rename, pipe`).
- `regs`: per-stage `Registry` of strategies.
- `cache`: a `CacheBackend` (default: `NoCache()`).
- `rate_limiter`: default `asyncio.Semaphore(1)` (i.e., sequential execution)
- `metrics`: per-source counters and timings.

Subclasses register strategies in `__init__` and optionally override
`get_<stage>_type` / `get_<stage>_params` to adapt strategy selection and
parameters.

### Built-in sources

| Source | Load strategies | Search strategies |
|--------|-----------------|-------------------|
| `FileDataSource` | `txt`, `json`, `tsv`, `csv`, `log` (auto-selected by extension) | `linear`, `binary`, `text` |
| `WebDataSource` | `default` (HTTP) | `default` (HTML) |
| `Multiplexer` | `flatten`, `select`, `merge` | `default`, `html` |
| `Demultiplexer` | `default` (split) | `default`, `html` |

### Writing a DataSource

```python
from suze.core.source import DataSource

class MySource(DataSource):
    def __init__(self, source_id):
        super().__init__(source_id)
        self.register_strategy("load", my_loader, label="default")
        self.register_strategy("transform", my_transform, label="normalize")

    def get_load_type(self, params, dependencies):
        return "default"
```

The loader signature for the `load` stage is `func(**kwargs)` where `kwargs`
comes from the request's `stage.parameters` (merged with `get_load_params`).
For all other stages the signature is `func(data, dependencies, **kwargs)`.

`func(data)` is also allowed for sync stages to allow ad-hoc inline transforms.

## DataRequest

```python
from suze.core.request import DataRequest

request = DataRequest(
    stages={
        "load":   {"strategy": "default", "parameters": {...}},
        "search": {"parameters": {"query": "..."}},
    },
    dependency_requirements=[dep_request_1, dep_request_2],
    cache_key=None,           # or a string / list / int
    enable_telemetry=True,
)
```

Fields:

- `stages`: `dict[str, StageConfig]`. Values may be `StageConfig` instances or
  plain dicts; dicts are normalized in `__post_init__`.
- `dependency_requirements`: list of other `DataRequest`s. Resolved
  concurrently and passed to `load` (via `get_load_params`) and `pipe` as the
  `dependencies` argument.
- `cache_key`: optional. If a string, hashed with MD5. If a list, the tuple is
  stringified and hashed. If a callable, raises. If `None`, the structural hash
  is used. It's important to notice that any hash is truncated (using `cache_key % 2**31`) because it must fit a `Py_ssize_t`.
  (refer to the Python docs for `object.__hash__(self)`).
- `enable_telemetry`: toggles OTel spans/metrics for this request.
- `request_id`: auto-assigned (`ClassName0`, `ClassName1`, ...) unless you
  supply one. Auto-IDs consume a per-class counter; user-supplied IDs do not
  perturb the sequence.

### StageConfig

```python
@dataclass
class StageConfig:
    strategy: str | Callable | None
    parameters: dict
```

`strategy` can be:

- a string name -> looked up in the source's registry for that stage,
- a callable -> called directly,
- `None` -> falls back to `get_<stage>_type` or the registry's `default`.

## Stages in detail

### load

The only stage that may be async besides `pipe` and the only one that receives no input data.
Its parameters come from `stage.parameters`, after `get_load_params` has a
chance to transform them (e.g. `WebDataSource` injects the HTTP session;
`Multiplexer` injects `sources` from dependencies).

If `get_load_type` is defined, it determines the default strategy when none is
specified. `FileDataSource.get_load_type` returns the file extension.

### search

Synchronous, in-memory. Registered strategies include `linear_search`,
`binary_search`, `text_search`, `html_search`. The request's `parameters` dict
is passed through as keyword arguments.

### validate

Synchronous. Default strategy is `validate_stage`. Enforces the `model` contract;
failed checks can raise (ERROR severity) or annotate warnings.

The scope of the model can be either a row or a batch. The choice is decided automatically based on the `model`'s structure.

### transform

Synchronous. Default strategy is user-provided or the registry's default. Used
for reshaping data (renaming keys, computing fields, etc.).

### drop / rename

Synchronous. Default strategies are `drop_transform` and `rename_transform`.

### pipe

Async, receives `(data, dependencies)`. Default strategy is `pipe_sink`. Used to
hand data to another source or a warehouse sink.

## Dependencies and the DAG

A `DataRequest` can depend on other `DataRequest`s:

```python
users  = DataRequest(stages={"load": {"parameters": {"url": ".../users"}}})
orders = DataRequest(stages={"load": {"parameters": {"url": ".../orders"}}})
joined = DataRequest(
    stages={"load": {"strategy": "merge"}},
    dependency_requirements=[users, orders],
)
```

When `joined.fetch()` runs:

1. `users` and `orders` are fetched concurrently in a `TaskGroup`.
2. Their results are keyed by `request_id`.
3. The `load` stage of `joined` receives
   `dependencies={user_id: ..., order_id: ...}`.

`Multiplexer` combines dependencies via the `merge` / `flatten` / `select`
loaders. `Demultiplexer` does the inverse: its `requests` parameter is a list
(or a callable returning a list) of `DataRequest`s that are executed in
parallel. For batches larger than 10, `Demultiplexer` retains telemetry for a
deterministic stride sample (~10 requests) to bound metric allocation.

## Cache keys and singleflight

The cache key is `hash(request)`. Two requests with the same class, stages, and
dependency hashes produce the same key. Setting `cache_key="..."` forces a
specific key; `dummy_key()` returns a random string that always misses.

Singleflight is implemented in `DataSource.fetch`:

```python
async with self.lock:
    fut = self._inflight.get(cache_key)
    is_leader = fut is None
    if is_leader:
        fut = loop.create_future()
        self._inflight[cache_key] = fut
        fut.add_done_callback(lambda f: f.cancelled() or f.exception())
if not is_leader:
    return await fut
```

Only the leader runs the pipeline; waiters await the leader's future. This is
what makes `asyncio.gather` / `TaskGroup` safe when the same request appears on
multiple DAG branches.

## Writing a custom strategy

It can be as easy as:

```python
from suze.core.request import DataRequest
import operator

req = DataRequest(stages={
    "transform": {
        # [["A", "B"], ["C"]] -> ['a', 'b', 'c']
        "strategy": lambda data: list(map(str.lower, reduce(operator.add, data, [])))
    },
})
```


But you can register strategies and call them using a label (useful if you are defining a custom source).

```python
from suze.core.request import DataRequest
from suze.core.source import DataSource

source = DataSource()

def my_transform(data, dependencies, **kwargs):
    threshold = kwargs.get("threshold", 0)
    return [row for row in data if row["score"] > threshold]

source.register_strategy("transform", my_transform, label="threshold")

req = DataRequest(source=source, stages={
    "transform": {"strategy": "threshold", "parameters": {"threshold": 10}},
})

```

Async strategies are only allowed in `load` and `pipe`. The executor raises
`ValueError` if it sees an async function in any other stage.
