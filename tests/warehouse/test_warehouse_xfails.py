"""Known-bug tests for suze.warehouse — strict xfail.

When a bug is fixed, the test XPASSes and strict mode forces a review.
"""

import asyncio

import pytest
from pydantic import BaseModel

from suze.warehouse.app import Application
from suze.warehouse.core import CoreItem
from suze.warehouse.construct import columns_for_model
from suze.warehouse.health import Level, check_satellite
from suze.warehouse.migrate import plan
from suze.warehouse.reconstruct import model_for_columns
from suze.warehouse.sink import LazySink, SatelliteSink
from suze.warehouse.utils import add_metadata

from conftest import (
    Address,
    AppSchema,
    ColumnarSat,
    FakeWarehouse,
    SimpleSat,
    make_type_map,
)


# bug
# ---------------------------------------------------------------------------
# W-2: check inheritance broken
# ---------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="W-2: CoreItem.__init_subclass__ reads cls.__dict__ only, so "
    "checks defined on a parent class are lost in subclasses.",
)
def test_subclass_inherits_parent_checks():
    from suze.quality.types import Severity
    from suze.quality.checks import Check, Disposition

    def make_check(code="P1"):
        class _D:
            __check__ = Check(
                code=code,
                message=f"failed {code}",
                severity=Severity.WARNING,
                disposition=Disposition.WARN,
                predicate=lambda self: False,
            )

        return _D()

    class Parent(CoreItem):
        @make_check("P1")
        def _c(self):
            return False

    class Child(Parent):
        pass

    item = Child(id="1")
    assert any(w.code == "P1" for w in item.warnings)


# not a bug
# ---------------------------------------------------------------------------
# W-3: user-set quarantined flag overwritten
# ---------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="W-3: CoreItem._run_checks sets `self.quarantined = quarantine` "
    "unconditionally, wiping any `quarantined=True` the caller "
    "supplied even when no check fires.",
)
def test_user_set_quarantined_preserved():
    item = CoreItem(id="1", quarantined=True)
    assert item.quarantined is True


# a bug
# ---------------------------------------------------------------------------
# W-4: migrate.plan doesn't detect type changes
# ---------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="W-4: migrate.plan() docstring says 'dropped columns and type "
    "changes are reported as errors', but the loop only compares "
    "column names — a BIGINT column widened to TEXT passes silently.",
)
def test_plan_reports_type_change():
    app = Application("testapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)

    wh = FakeWarehouse()
    wh.seed_hub()
    tm = wh.type_map()
    desired = add_metadata(columns_for_model(spec.model, type_map=tm), tm)
    # Change `count` from BIGINT to TEXT in DB (simulating drift)
    actual = dict(desired)
    actual["count"] = "TEXT NOT NULL"
    wh.seed_table(spec.table, actual)

    _, errors = plan(wh)
    # Should report type mismatch
    assert any("count" in e for e in errors)


# ---------------------------------------------------------------------------
# W-5: health.check_satellite doesn't detect type drift
# ---------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="W-5: check_satellite compares only column name sets, not "
    "types. Type drift (BIGINT -> TEXT) reports zero issues.",
)
def test_check_satellite_detects_type_drift():
    app = Application("testapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)

    wh = FakeWarehouse()
    tm = wh.type_map()
    desired = add_metadata(columns_for_model(spec.model, type_map=tm), tm)
    actual = dict(desired)
    actual["count"] = "TEXT NOT NULL"
    wh.seed_table(spec.table, actual)

    issues = check_satellite(wh, app, spec)
    assert any(i.level == Level.WARN and "count" in i.message for i in issues)


# bug
# ---------------------------------------------------------------------------
# W-6: LazySink.write drops kwargs
# ---------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="W-6: LazySink.write(data) does not forward "
    "extra kwargs to the underlying SatelliteSink.write. Callers "
    "cannot pass `on_overlap=` or other options.",
)
def test_lazy_sink_forwards_kwargs():
    captured = {}

    class RecordingSink:
        async def write(self, data, **kwargs):
            captured.update(kwargs)
            return data

    lazy = LazySink(lambda: RecordingSink())
    asyncio.run(lazy.write([{"id": "1"}], dry_run=True))
    assert captured.get("dry_run") is True


# bug
@pytest.mark.xfail(
    strict=True,
    reason="W-9: columns_for_model(Optional[Address], columnar_fields="
    "{'address'}) produces address_street TEXT NOT NULL. The "
    "parent is Optional (address=None should be allowed), but "
    "the sub-column NOT NULL prevents inserting NULL.",
)
def test_optional_nested_columnar_allows_null():
    from typing import Optional

    class M(CoreItem):
        address: Optional[Address] = None

    tm = make_type_map()
    out = columns_for_model(M, type_map=tm, columnar_fields={"address"})
    # The parent is Optional → sub-columns should be nullable too
    assert "NOT NULL" not in out["address_street"]


# ---------------------------------------------------------------------------
# W-10: empty write skips health check
# ---------------------------------------------------------------------------


# not a bug
@pytest.mark.xfail(
    strict=True,
    reason="W-10: SatelliteSink.write() returns early for empty data "
    "BEFORE calling _check_health_once. A schema-drift issue "
    "goes unnoticed on an empty write.",
)
def test_empty_write_still_checks_health():
    app = Application("testapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)

    wh = FakeWarehouse()
    # Don't seed the table — health check should fail
    sink = SatelliteSink(wh, spec)
    with pytest.raises(Exception):
        asyncio.run(sink.write([]))
