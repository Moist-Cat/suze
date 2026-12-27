# Quickstart

By the end of this page you will have scraped three websites, extracted their
titles, and stored them in a Postgres table with full SCD Type 2 history. It
should take about ten minutes.

The runnable script is [`examples/quickstart.py`](../examples/quickstart.py).
This page is the narrative: setup, expected output, and a tour of what the
code is doing and why.

## What you'll end up with

```sql
SELECT id, title, valid_from, valid_to
FROM facts_items
WHERE valid_to IS NULL;
```

```
                  id                  |         title          |          valid_from           | valid_to
--------------------------------------+------------------------+-------------------------------+----------
 8f14e45fceea167a5a36dedd4bea2543     | Welcome to Python.org  | 2024-06-01 12:00:00+00        |
 e1671797c52e15f763380b45e841ec32     | Example Domain         | 2024-06-01 12:00:00+00        |
 ...
```

Re-run the script: unchanged rows are a no-op. Edit a page's title: only that
row gets a new version, the old one closed with `valid_to`.

## 1. Start Postgres

```bash
docker run --rm --publish 5000:5432 \
    -e POSTGRES_USER=user \
    -e POSTGRES_PASSWORD=password \
    postgres
```

Host port 5000 is arbitrary; the container listens on 5432 either way. Use
whatever host port doesn't conflict with a local Postgres.

## 2. Install suze

```bash
pip install suze[http,warehouse]
```

The `http` extra pulls in `aiohttp` for `WebDataSource`. The `warehouse` extra
pulls in the Postgres driver and SQLAlchemy.

## 3. Apply the migration

```bash
# inspect what will be created
python -m suze.cli warehouse plan examples.quickstart

# create the tables
python -m suze.cli warehouse apply examples.quickstart
```

`plan` prints `CREATE TABLE` statements for `entities` and `facts_items`. It
needs to import your module to read the model — that's why `examples.quickstart`
is passed as a dotted path rather than a file path, and why the
`Application(...)` / `register_pipeline(...)` calls live at module level.

`apply` executes the statements. Both commands are additive-only: drops are
reported, never applied.

## 4. Run the script

```bash
python examples/quickstart.py
```

```
wrote 3 rows
```

## 5. A tour of the script

### Warehouse setup

```python
configure(
    uri="postgresql+psycopg://user:password@127.0.0.1:5000/postgres",
    engine="postgres",
)

class Item(CoreItem):
    title: str

app = Application("main", schema=CoreItem)
app.register_pipeline("items", model=Item, retention_days=None)
```

`Application` is the *write contract*: it names an app, names its schema
(every satellite extends it), and registers each pipeline with its model. The
model is the schema — DDL is generated from it, and rows are reconstructed
into it on read.

`Item` subclasses `CoreItem`, which gives it `id`, `quarantined`, and
`warnings`, plus model-level quality checks.

### The fan-out

```python
web = WebDataSource(rate_limiter=asyncio.Semaphore(10))

scrape_requests = [
    DataRequest(
        source=web,
        request_id=f"scrape-{i}",
        stages={
            "load": {"parameters": {"url": url}},
            "search": {"parameters": {"name": "title", "get_attrs": ["full_text"]}},
            "transform": {"strategy": compute_id},
            "rename": {"parameters": {"alias_dict": {"full_text": "title"}}},
        },
    )
    for i, url in enumerate(SITES)
]
```

Three `DataRequest`s, one per site. Each runs the same pipeline:

- `load`: HTTP GET via `WebDataSource`'s `http_loader`. Only stage that
  receives no input; the only stage besides `pipe` that may be async.
- `search`: extract the `title` element and its full text.
- `transform`: `compute_id` adds an `id` field derived from each row's own
  text (stable across runs, which is what makes writes idempotent).
- `rename`: promote `full_text` to `title` to match the model.

The shared `web` source means one aiohttp session (connection pool) across all
three. The permissive `Semaphore(10)` rate limiter lets the `Multiplexer`'s
`TaskGroup` run all three in parallel; the default `WindowRateLimiter(1/5)`
would serialise them at 1 request per 5s.

### The fan-in

```python
main = DataRequest(
    request_id="main",
    source=Multiplexer(),
    stages={
        "load": {},                                       # merge dependencies
        "validate": {"parameters": {"model": Item}},
        "pipe": {"parameters": {"sink": app.sink(PIPELINE)}},
    },
    dependency_requirements=scrape_requests,
)
```

`Multiplexer`'s job is merging dependencies. Its `get_load_params` injects
`sources={request_id: result}` into the `load` stage, which the `merge`
strategy flattens into a single list. `validate` checks each row against
`Item` (running the model's quality checks); `pipe` hands the list to the
satellite sink, which writes it to `facts_items` and (for changed ids) to
`entities`.

### Running

```python
result = asyncio.run(main.fetch())
```

`main.fetch()` triggers the whole lifecycle:

1. Hash the request -> cache key.
2. Cache miss -> singleflight lock -> become the leader.
3. Resolve `dependency_requirements` concurrently in a `TaskGroup` (the three
   `scrape-*` requests, each of which runs its own lifecycle).
4. Run `main`'s stages: merge -> validate -> pipe.
5. Cache the result.
6. `pipe` writes to the sink.

## 6. Verify

```bash
psql -U user -h localhost -p 5000 -d postgres \
    -c "SELECT id, title, valid_to FROM facts_items ORDER BY valid_from;"
```

You should see three rows with `valid_to IS NULL`.

## 7. Run it again

```bash
python examples/quickstart.py
```

The sink diffs each fetched row against the current one. Same input -> no
writes. `facts_items` still has three rows. Change one site's title and re-run
and you'll see that entity get a second version with the previous one closed
by `valid_to`.

That's the whole pattern: **declarative request ->  DAG execution -> diff-based
write -> temporal history**.

## Next steps

- [Pipelines](pipelines.md) — stages, strategies, custom transforms, cache
  keys.
- [Warehouse](warehouse.md) — type mapping, columnar flattening, views,
  backfill, migrations.
- [Operations](operations.md) — run this as a scheduled daemon instead of a
  one-shot script.
- [Cookbook](cookbook.md) — multiplexer/demultiplexer patterns, custom checks,
  backfill.
