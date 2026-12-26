# Cookbook

Common patterns, with the code to express them.

## Fetch -> transform -> store

```python
from pathlib import Path
from suze.core.request import DataRequest
from suze.core.source import FileDataSource

source = FileDataSource("local")
request = DataRequest(stages={
    "load":   {"parameters": {"file_path": Path("items.csv")}},
    "search": {"parameters": {"query": "active"}},
})

rows = await source.fetch(request)
await app.sink("items").write(rows)
```

## Merge N sources (Multiplexer)

```python
from suze.core.source import Multiplexer

users  = DataRequest(stages={"load": {"parameters": {"url": ".../users"}}})
orders = DataRequest(stages={"load": {"parameters": {"url": ".../orders"}}})

mux = Multiplexer("combined")
merged = DataRequest(
    stages={"load": {"strategy": "merge"}},
    dependency_requirements=[users, orders],
)

result = await mux.fetch(merged)
```

The `load` stage receives `sources={user_id: ..., order_id: ...}` (injected by
`Multiplexer.get_load_params`) merged with any additional parameters.

## Fan out (Demultiplexer)

```python
from suze.core.source import Demultiplexer

demux = Demultiplexer("batch")
fan_out = DataRequest(stages={
    "load": {
        "parameters": {
            "requests": lambda deps: [
                DataRequest(
                    stages={"load": {"parameters": {"url": f"https://api/{i}"}}},
                    cache_key=f"page-{i}",
                )
                for i in range(10)
            ]
        }
    }
})

pages = await demux.fetch(fan_out)
```

`requests` can be a list or a callable receiving resolved `dependencies`. For
batches > 10, telemetry is retained for a deterministic stride sample.

## Share a dependency across branches (singleflight)

```python
shared = DataRequest(
    stages={"load": {"parameters": {"url": "https://api/common"}}},
    cache_key="common",
)

branch_a = DataRequest(
    stages={"load": {"strategy": "merge"}},
    dependency_requirements=[shared],
)
branch_b = DataRequest(
    stages={"load": {"strategy": "merge"}},
    dependency_requirements=[shared],
)
tail = DataRequest(
    stages={"load": {"strategy": "merge"}},
    dependency_requirements=[branch_a, branch_b],
)

await source.fetch(tail)   # `shared` runs once
```

Singleflight + cache guarantee one execution.

## Custom quality check

```python
from suze.quality.checks import Check, Disposition
from suze.quality.types import Severity

class Item(CoreItem):
    price: float

    non_negative = Check(
        predicate=lambda self: self.price >= 0,
        code="NEGATIVE_PRICE",
        message="price must be non-negative",
        severity=Severity.WARNING,
        disposition=Disposition.QUARANTINE,
    )
```

Failed checks become `warnings` and (optionally) quarantine the row.

## Backfill history

```python
from suze.warehouse.sink import BackfillSink
from suze.warehouse.registry import get_app

spec = get_app("shop").satellites["items"]
sink = BackfillSink(warehouse, spec, commit_hub=True)

result = await sink.write(
    historical_rows,          # each row has valid_from / valid_to
    on_overlap="fail",
    dry_run=False,
)
```

Backfill never touches rows with `valid_to IS NULL`.

## Cache busting

```python
from suze.core.request import DataRequest, dummy_key

request = DataRequest(
    stages={"load": {"parameters": {"url": "..."}}},
    cache_key=dummy_key(),          # always misses
)
```

## Custom transform strategy

```python
DataRequest(stages={
    "transform": {"strategy": lambda data: ...},
})
```
