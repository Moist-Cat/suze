"""Shared fixtures for management-layer tests."""

import asyncio
import importlib
import socket
from pathlib import Path

import pytest

from suze.core.cache import MemCache
from suze.core.request import DataRequest
from suze.management.manage import PipelineManager
from suze.meta.observe import get_observer


# ---------------------------------------------------------------------------
# Tiny fake source — just enough for DataRequest.fetch() to fire observer
# events. No stage machinery.
# ---------------------------------------------------------------------------


class TinySource:
    """Minimal DataSource double: no stages, no rate limiting.

    DataRequest.__hash__ needs ``source_id``; PipelineManager._analyze_cache
    needs ``cache``. fetch() fires observer lifecycle so PipelineObserver
    state machines work.
    """

    def __init__(self, source_id="tiny", result="ok"):
        self.source_id = source_id
        self.result = result
        self.stages = []
        self.regs = {}
        self.cache = MemCache()
        self.fetch_count = 0

    async def fetch(self, req):
        self.fetch_count += 1
        obs = get_observer()
        if obs is not None:
            await obs.before_node(req)
            obs.node_started(req)
        # tiny yield so single-flight dedup tests behave
        await asyncio.sleep(0)
        if obs is not None:
            obs.node_completed(req, self.result)
        return self.result


def make_req(source, request_id=None, deps=None, cache_key=None):
    """Build a DataRequest with a TinySource attached."""
    if cache_key is not None:
        return DataRequest(
            source=source,
            request_id=request_id or "r",
            stages={},
            dependency_requirements=list(deps or []),
            cache_key=cache_key,
        )
    return DataRequest(
        source=source,
        request_id=request_id or "r",
        stages={},
        dependency_requirements=list(deps or []),
    )


@pytest.fixture
def tiny_source():
    return TinySource()


@pytest.fixture
def fake_scheduler(monkeypatch):
    """A Scheduler whose start_pipeline returns a controllable task."""
    # Placeholder — real fake lives in test_scheduler.py
    yield


# ---------------------------------------------------------------------------
# Real Unix-socket end-to-end helper
# ---------------------------------------------------------------------------


@pytest.fixture
def unix_socket_path(tmp_path):
    return tmp_path / "test.sock"


async def _roundtrip(socket_path: Path, msg: dict) -> dict:
    """Send one envelope over a Unix socket and read one reply."""
    from suze.management.protocol import encode, decode

    reader, writer = await asyncio.open_unix_connection(str(socket_path))
    try:
        writer.write(encode(msg))
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout=2.0)
        return decode(line)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


@pytest.fixture
def roundtrip():
    return _roundtrip


# ---------------------------------------------------------------------------
# Test module with DataRequest instances for load_config
# ---------------------------------------------------------------------------

# A dedicated module is importable by `_resolve`. We stash instances here so
# TOML configs can reference them as `tests.management.conftest:TEST_REQ_*`.

_TEST_SRC = TinySource(source_id="cfg-src")
TEST_REQ_A = DataRequest(source=_TEST_SRC, request_id="cfg-a", stages={})
TEST_REQ_B = DataRequest(source=_TEST_SRC, request_id="cfg-b", stages={})


@pytest.fixture
def sample_pipeline_module():
    """Expose module-level DataRequest instances under a stable import path."""
    return "tests.management.conftest"
