"""Quickstart: scrape three sites, extract titles, store in Postgres.

Setup (see docs/quickstart.md for the full walkthrough):

    docker run --rm --publish 5000:5432 \\
        -e POSTGRES_USER=user -e POSTGRES_PASSWORD=password postgres

    pip install suze[http,warehouse]

    python -m suze.cli warehouse apply examples.quickstart

    python examples/quickstart.py
"""

import asyncio
import hashlib

from suze.core.request import DataRequest
from suze.core.source import Multiplexer, WebDataSource
from suze.warehouse import configure
from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem

# ---- warehouse ----

configure(
    uri="postgresql+psycopg://user:password@127.0.0.1:5000/postgres",
    engine="postgres",
)


class Item(CoreItem):
    title: str


app = Application("main", schema=CoreItem)
PIPELINE = "items"
app.register_pipeline(PIPELINE, model=Item, retention_days=None)


# ---- pipeline ----

def compute_id(data):
    """Each row gets a stable id derived from its own text."""
    for item in data:
        item["id"] = hashlib.md5(item["full_text"].encode()).hexdigest()
    return data


SITES = [
    "https://python.org",
    "https://example.com",
    "https://google.com",
]

# One shared source: one HTTP session, one connection pool.
# The default rate limiter is 1 request / 5s; loosen it so the three
# dependencies can run in parallel.
web = WebDataSource(rate_limiter=asyncio.Semaphore(10))

scrape_requests = [
    DataRequest(
        source=web,
        request_id=f"scrape-{i}",
        stages={
            "load": {"parameters": {"url": url}},
            "search": {
                "parameters": {"name": "title", "get_attrs": ["full_text"]},
            },
            "transform": {"strategy": compute_id},
            "rename": {"parameters": {"alias_dict": {"full_text": "title"}}},
        },
    )
    for i, url in enumerate(SITES)
]

main = DataRequest(
    request_id="main",
    source=Multiplexer(),
    dependency_requirements=scrape_requests,
    stages={
        "load": {},                                       # merge dependencies
        "validate": {"parameters": {"model": Item}},
        "pipe": {"parameters": {"sink": app.sink(PIPELINE)}},
    },
)


if __name__ == "__main__":
    result = asyncio.run(main.fetch())
    print(f"wrote {len(result)} rows")
