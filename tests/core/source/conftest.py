"""Shared test doubles for DataSource tests.

Deliberately minimal: only the surface used by ``DataSource.fetch`` and its
subclasses is provided. Nothing here mocks internal methods — every test
asserts on the public contract.
"""

import asyncio
import inspect
from typing import Any, Dict, Optional, Callable

from suze.builtins.storage import MemoryStorage
import pytest


class FakeCache:
    """In-memory cache backend with call tracking.

    Implements only the interface ``DataSource`` uses: ``.get(key)`` and
    ``.set(key, value)``. Calls are recorded for assertion.
    """

    def __init__(self):
        self._store: Dict[Any, Any] = {}
        self.get_calls: list = []
        self.set_calls: list = []

    def get(self, key):
        self.get_calls.append(key)
        return self._store.get(key)

    def set(self, key, value):
        self.set_calls.append((key, value))
        self._store[key] = value

    def __contains__(self, key):
        return key in self._store


class StageStub:
    """Minimal StageConfig test double.

    Provides only what ``DataRequest.validate``, ``_execute_stage``, and
    ``DataRequest.__hash__`` touch.
    """

    def __init__(self, strategy=None, parameters=None):
        self.strategy = strategy
        self.parameters = dict(parameters) if parameters else {}

    def model_dump(self):
        return {"strategy": self.strategy, "parameters": dict(self.parameters)}


class FakeSession:
    """Fake aiohttp.ClientSession for WebDataSource tests.

    Records lifecycle events; ``request`` returns a fake response whose
    text/status surface is enough for ``http_loader`` if tests exercise it.
    """

    def __init__(self, payload: str = "ok", status: int = 200):
        self.payload = payload
        self.status = status
        self.calls: list = []
        self.closed = False

    async def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return _FakeResponse(self.payload, self.status)

    async def close(self):
        self.closed = True


class _FakeResponse:
    def __init__(self, text: str, status: int):
        self._text = text
        self.status = status

    async def text(self, **kwargs):
        return self._text

    async def read(self):
        return self._text.encode()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class RecordingObserver:
    """Observer that records lifecycle events into a list."""

    def __init__(self):
        self.events: list = []

    async def before_node(self, request):
        self.events.append(("before_node", request.request_id))

    def cache_hit(self, request, value):
        self.events.append(("cache_hit", request.request_id))

    def node_started(self, request):
        self.events.append(("node_started", request.request_id))

    def node_completed(self, request, value):
        self.events.append(("node_completed", request.request_id))

    def node_failed(self, request, exc):
        self.events.append(("node_failed", request.request_id, type(exc).__name__))


@pytest.fixture
def cache():
    return FakeCache()


@pytest.fixture
def storage():
    return MemoryStorage()


@pytest.fixture
def make_ds():
    """Factory: build a DataSource with the given stage→strategy map.

    Uses the default stage pipeline (load/search/validate/transform/drop/
    rename/pipe), so any of those stage names are valid in requests.
    """
    from suze.core.source import DataSource

    def _make(source_id="test", strategies=None, cache_backend=None, rate_limiter=None):
        ds = DataSource(
            source_id=source_id,
            cache=cache_backend if cache_backend is not None else FakeCache(),
            rate_limiter=rate_limiter,
        )
        for stage, fn in (strategies or {}).items():
            ds.register_strategy(stage, fn, "default")
        return ds

    return _make


def make_request(ds, stages=None, deps=None, request_id="r"):
    """Build a DataRequest bound to *ds* with StageStub stages."""
    from suze.core.request import DataRequest

    return DataRequest(
        source=ds,
        request_id=request_id,
        stages={
            k: StageStub(**v) if isinstance(v, dict) else v
            for k, v in (stages or {}).items()
        },
        dependency_requirements=list(deps or []),
    )
