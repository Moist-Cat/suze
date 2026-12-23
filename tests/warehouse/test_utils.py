"""Tests for utils — add_metadata, strip_metadata, diff_models."""

import pytest

from suze.warehouse.utils import (
    METADATA_COLUMNS,
    add_metadata,
    diff_models,
    strip_metadata,
    temporal_columns,
)

from conftest import make_type_map


# ---------------------------------------------------------------------------
# temporal_columns
# ---------------------------------------------------------------------------


def test_temporal_columns_shape():
    tm = make_type_map()
    tc = temporal_columns(tm)
    assert set(tc) == set(METADATA_COLUMNS)
    assert "NOT NULL" in tc["valid_from"]
    assert "NOT NULL" in tc["_ingested_at"]
    assert "NOT NULL" not in tc["valid_to"]


# ---------------------------------------------------------------------------
# add_metadata
# ---------------------------------------------------------------------------


def test_add_metadata_renames_id():
    tm = make_type_map()
    out = add_metadata({"id": "TEXT NOT NULL", "x": "BIGINT NOT NULL"}, tm)
    assert "entity_id" in out
    assert "id" not in out
    assert out["entity_id"] == "TEXT NOT NULL"


def test_add_metadata_preserves_not_null_on_entity_id():
    tm = make_type_map()
    out = add_metadata({"id": "TEXT NOT NULL"}, tm)
    assert "NOT NULL" in out["entity_id"]


def test_add_metadata_creates_entity_id_when_id_absent():
    tm = make_type_map()
    out = add_metadata({"x": "BIGINT NOT NULL"}, tm)
    assert out["entity_id"] == f"{tm.text} NOT NULL"


def test_add_metadata_appends_temporal():
    tm = make_type_map()
    out = add_metadata({"id": "TEXT NOT NULL"}, tm)
    for col in METADATA_COLUMNS:
        assert col in out


def test_add_metadata_does_not_mutate_input():
    tm = make_type_map()
    src = {"id": "TEXT NOT NULL"}
    add_metadata(src, tm)
    assert src == {"id": "TEXT NOT NULL"}


# ---------------------------------------------------------------------------
# strip_metadata
# ---------------------------------------------------------------------------


def test_strip_metadata_renames_entity_id():
    out = strip_metadata({"entity_id": "1", "x": 42})
    assert out == {"id": "1", "x": 42}


def test_strip_metadata_removes_temporal_columns():
    out = strip_metadata(
        {
            "entity_id": "1",
            "valid_from": "t",
            "valid_to": "t",
            "_ingested_at": "t",
            "x": 42,
        }
    )
    assert out == {"id": "1", "x": 42}


def test_strip_metadata_preserves_other_fields():
    out = strip_metadata({"entity_id": "1", "quarantined": False, "warnings": []})
    assert out == {"id": "1", "quarantined": False, "warnings": []}


def test_strip_metadata_none_returns_none():
    assert strip_metadata(None) is None


def test_strip_metadata_does_not_mutate_input():
    src = {"entity_id": "1", "valid_from": "t"}
    strip_metadata(src)
    assert "entity_id" in src


def test_add_strip_roundtrip():
    tm = make_type_map()
    orig_row = {"id": "1", "x": 42, "quarantined": False}
    added = add_metadata({k: "TEXT" for k in orig_row}, tm)
    # simulate row with metadata values set
    db_row = {
        "entity_id": "1",
        "x": 42,
        "quarantined": False,
        "valid_from": "t0",
        "valid_to": "t1",
        "_ingested_at": "t2",
    }
    assert strip_metadata(db_row) == orig_row


# ---------------------------------------------------------------------------
# diff_models
# ---------------------------------------------------------------------------


class _M:
    def __init__(self, d):
        self._d = d

    def model_dump(self):
        return self._d


def test_diff_models_no_changes():
    assert diff_models(_M({"a": 1}), _M({"a": 1})) == []


def test_diff_models_detects_changes():
    lines = diff_models(_M({"a": 1}), _M({"a": 2}))
    assert any("a" in line and "1" in line and "2" in line for line in lines)


def test_diff_models_detects_added_field():
    lines = diff_models(_M({"a": 1}), _M({"a": 1, "b": 2}))
    assert any("b" in line for line in lines)


def test_diff_models_detects_removed_field():
    lines = diff_models(_M({"a": 1, "b": 2}), _M({"a": 1}))
    assert any("b" in line for line in lines)


def test_diff_models_exclude():
    lines = diff_models(_M({"a": 1, "b": 1}), _M({"a": 2, "b": 1}), exclude=("a",))
    assert lines == []


def test_diff_models_max_fields():
    old = _M({f"f{i}": 0 for i in range(30)})
    new = _M({f"f{i}": 1 for i in range(30)})
    lines = diff_models(old, new, max_fields=5)
    assert len(lines) == 6  # 5 + "... N more"


def test_diff_models_clips_long_values():
    old = _M({"a": "x" * 200})
    new = _M({"a": "y" * 200})
    lines = diff_models(old, new, max_value_len=20)
    assert any("..." in line for line in lines)


def test_diff_models_works_on_plain_dict():
    """_to_dict falls through to dict(model) for plain dicts."""
    lines = diff_models({"a": 1}, {"a": 2})
    assert len(lines) == 1
