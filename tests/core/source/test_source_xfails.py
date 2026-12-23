"""Known-bug tests for source.py, all strict xfail.

Each test documents a concrete defect and will XPASS (failing the suite)
when the bug is fixed -- forcing review.
"""

import asyncio
from pathlib import Path

import pytest

from suze.core.request import DataRequest
from suze.core.source import (
    DataSource,
    FileDataSource,
    Demultiplexer,
)

from conftest import FakeCache, StageStub, make_request
