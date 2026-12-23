"""Tests for SatelliteSink, BackfillSink, LazySink, dump."""

import asyncio

import pytest
from pydantic import BaseModel

from suze.warehouse.app import Application
from suze.warehouse.sink import (
    BackfillSink,
    LazySink,
    SatelliteSink,
    dump,
)
from suze.warehouse.utils import add_metadata
from suze.warehouse.construct import columns_for_model

from conftest import AppSchema, FakeWarehouse, SimpleSat, make_type_map


@pytest.fixture
def app_with_sat():
    app = Application("testapp", schema=AppSchema)
    spec = app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    return app, spec


def _seed_table(wh, spec):
    tm = wh.type_map()
    cols = add_metadata(columns_for_model(spec.model, type_map=tm), tm)
    wh.seed_table(spec.table, cols)


# ---------------------------------------------------------------------------
# SatelliteSink._normalize
# ---------------------------------------------------------------------------


def test_normalize_dict_row(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    d = sink._normalize({"id": "1", "count": 5, "label": "hi"})
    assert d["entity_id"] == "1"
    assert d["count"] == 5
    assert d["label"] == "hi"


def test_normalize_pydantic_row(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    row = SimpleSat(id="1", count=5, label="hi")
    d = sink._normalize(row)
    assert d["entity_id"] == "1"


def test_normalize_missing_id_raises(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    with pytest.raises(ValueError, match="Field required"):
        sink._normalize({"count": 5, "label": "hi"})


def test_normalize_wrong_type_raises(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    with pytest.raises(TypeError, match="cannot write"):
        sink._normalize("not a row")


# ---------------------------------------------------------------------------
# SatelliteSink.write — happy path & dedupe
# ---------------------------------------------------------------------------


def test_write_empty_returns_data(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    assert asyncio.run(sink.write([])) == []


def test_write_normalizes_non_list(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    out = asyncio.run(sink.write({"id": "1", "count": 5, "label": "hi"}))
    assert isinstance(out, list)
    assert len(out) == 1


def test_write_detects_duplicate_ids(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    rows = [
        {"id": "1", "count": 5, "label": "hi"},
        {"id": "1", "count": 5, "label": "hi"},
    ]
    with pytest.raises(ValueError, match="duplicate ids"):
        asyncio.run(sink.write(rows))


# ---------------------------------------------------------------------------
# SatelliteSink.write — diff logic
# ---------------------------------------------------------------------------


def test_write_new_row_writes_to_hub_and_satellite(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)

    rows = [{"id": "1", "count": 5, "label": "hi"}]
    asyncio.run(sink.write(rows))

    assert ("entities", "id", ["1"]) in wh._hub_calls
    assert len(wh._upsert_calls) == 1
    assert wh._upsert_calls[0][0] == spec.table


def test_write_unchanged_row_does_not_upsert(app_with_sat):
    """Second write of identical data must be a no-op."""
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)

    rows = [{"id": "1", "count": 5, "label": "hi"}]
    asyncio.run(sink.write(rows))
    wh._upsert_calls.clear()

    asyncio.run(sink.write(rows))
    assert wh._upsert_calls == []


def test_write_changed_row_updates(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)

    asyncio.run(sink.write([{"id": "1", "count": 5, "label": "hi"}]))
    wh._upsert_calls.clear()
    wh._hub_calls.clear()

    asyncio.run(sink.write([{"id": "1", "count": 9, "label": "hi"}]))
    assert len(wh._upsert_calls) == 1
    # hub called only for the changed entity
    assert ("entities", "id", ["1"]) in wh._hub_calls


def test_write_only_changed_entities_get_hub_rows(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)

    rows = [
        {"id": "1", "count": 5, "label": "hi"},
        {"id": "2", "count": 7, "label": "hi"},
    ]
    asyncio.run(sink.write(rows))
    wh._hub_calls.clear()

    # change only #2
    rows[1]["count"] = 99
    asyncio.run(sink.write(rows))
    assert wh._hub_calls == [("entities", "id", ["2"])]


def test_write_returns_original_data(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = SatelliteSink(wh, spec)
    rows = [{"id": "1", "count": 5, "label": "hi"}]
    out = asyncio.run(sink.write(rows))
    assert out is rows


# ---------------------------------------------------------------------------
# BackfillSink
# ---------------------------------------------------------------------------


def test_backfill_prepare_missing_valid_from(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec)
    with pytest.raises(ValueError, match="valid_from"):
        sink._prepare({"id": "1", "count": 1, "label": "x"})


def test_backfill_prepare_missing_valid_to(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec)
    with pytest.raises(ValueError, match="valid_to"):
        sink._prepare({"id": "1", "count": 1, "label": "x", "valid_from": "t0"})


def test_backfill_prepare_strips_period(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec)
    d = sink._prepare(
        {
            "id": "1",
            "count": 1,
            "label": "x",
            "valid_from": "t0",
            "valid_to": "t1",
        }
    )
    assert d["valid_from"] == "t0"
    assert d["valid_to"] == "t1"
    assert d["entity_id"] == "1"


def test_backfill_empty_rows_returns_zero(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec)
    result = asyncio.run(sink.write([]))
    assert result == {"written": 0, "skipped": [], "overlaps": []}


def test_backfill_dry_run_does_not_write(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec)
    rows = [
        {
            "id": "1",
            "count": 1,
            "label": "x",
            "valid_from": "t0",
            "valid_to": "t1",
        }
    ]
    result = asyncio.run(sink.write(rows, dry_run=True))
    assert result["written"] == 0
    assert not wh._rows.get(spec.table)


def test_backfill_commit_hub_adds_entities(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec, commit_hub=True)
    rows = [
        {"id": "1", "count": 1, "label": "x", "valid_from": "t0", "valid_to": "t1"},
        {"id": "2", "count": 2, "label": "y", "valid_from": "t0", "valid_to": "t1"},
    ]
    asyncio.run(sink.write(rows))
    assert set(wh._hub) == {"1", "2"}


def test_backfill_commit_hub_skips_dry_run(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    sink = BackfillSink(wh, spec, commit_hub=True)
    rows = [
        {
            "id": "1",
            "count": 1,
            "label": "x",
            "valid_from": "t0",
            "valid_to": "t1",
        }
    ]
    asyncio.run(sink.write(rows, dry_run=True))
    assert wh._hub == set()


# ---------------------------------------------------------------------------
# LazySink
# ---------------------------------------------------------------------------


def test_lazy_sink_factory_called_once(app_with_sat):
    _, spec = app_with_sat
    wh = FakeWarehouse()
    _seed_table(wh, spec)
    calls = []

    def factory():
        calls.append(1)
        return SatelliteSink(wh, spec)

    lazy = LazySink(factory)
    rows = [{"id": "1", "count": 5, "label": "hi"}]
    asyncio.run(lazy.write(rows))
    asyncio.run(lazy.write(rows))
    assert len(calls) == 1


def test_lazy_sink_str():
    lazy = LazySink(lambda: None)
    assert str(lazy) == "LazySink"


# ---------------------------------------------------------------------------
# dump
# ---------------------------------------------------------------------------


def test_dump_returns_lazy_sink():
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    s = dump("testapp", "s1")
    assert isinstance(s, LazySink)


def test_dump_wrong_pipeline_raises_on_write():
    """Error is deferred to first write (documented)."""
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    from suze.warehouse import configure

    configure(warehouse=FakeWarehouse())
    s = dump("testapp", "nope")
    with pytest.raises(KeyError, match="not registered"):
        asyncio.run(s.write([]))


def test_dump_wrong_model_raises_on_write():
    app = Application("testapp", schema=AppSchema)
    app.register_pipeline("s1", model=SimpleSat, retention_days=None)
    from suze.warehouse import configure

    configure(warehouse=FakeWarehouse())
    s = dump("testapp", "s1", model=SimpleSat.__class__)  # wrong model class
    with pytest.raises(ValueError, match="Schema mismatch"):
        asyncio.run(s.write([]))
