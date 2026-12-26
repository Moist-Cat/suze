"""enforce.py — pydantic row schemas + validate_stage."""

import pytest
from pydantic import BaseModel, RootModel, TypeAdapter

from suze.builtins.enforce import (
    BatchReport, SchemaError, enforce_rows, validate_stage,
)


class Row(BaseModel):
    id: int
    name: str


class RowList(RootModel):
    root: list[Row]


class TestEnforceRows:
    def test_all_valid(self):
        good, report = enforce_rows(
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], Row
        )
        assert len(good) == 2
        assert report.ok is True

    def test_some_invalid(self):
        good, report = enforce_rows(
            [{"id": 1, "name": "a"}, {"id": "not_int", "name": "b"}], Row
        )
        assert len(good) == 1
        assert report.bad_rows == 1
        assert report.ok is False

    def test_empty_input(self):
        good, report = enforce_rows([], Row)
        assert good == []
        assert report.ok is True
        assert report.total_rows == 0


class TestBatchReport:
    def test_str_ok(self):
        r = BatchReport(total_rows=5, bad_rows=0, groups=[])
        assert "OK" in str(r)

    def test_str_bad(self):
        from suze.builtins.enforce import ErrorGroup
        g = ErrorGroup(loc=("field",), type="int", msg="not int")
        g.add(0)
        r = BatchReport(total_rows=5, bad_rows=1, groups=[g])
        s = str(r)
        assert "1/5" in s
        assert "field" in s


class TestValidateStage:
    def test_no_model_passthrough(self):
        data = [{"x": 1}]
        assert validate_stage(data, None) == data

    def test_valid_rows_pass(self):
        result = validate_stage(
            [{"id": 1, "name": "a"}], None, model=Row, on_error="raise"
        )
        assert result == [{"id": 1, "name": "a"}]

    def test_invalid_raises_on_raise(self):
        with pytest.raises(SchemaError):
            validate_stage(
                [{"id": "bad", "name": "a"}], None, model=Row, on_error="raise"
            )

    def test_collect_returns_good_rows(self):
        result = validate_stage(
            [{"id": 1, "name": "a"}, {"id": "bad", "name": "b"}],
            None, model=Row, on_error="collect",
        )
        assert result == [{"id": 1, "name": "a"}]

    def test_root_model_batch_mode_valid(self):
        result = validate_stage(
            [{"id": 1, "name": "a"}], None, model=RowList, on_error="raise"
        )
        assert result == [{"id": 1, "name": "a"}]

    def test_root_model_batch_mode_invalid_raises(self):
        with pytest.raises(SchemaError):
            validate_stage(
                [{"id": "bad", "name": "a"}],
                None, model=RowList, on_error="raise",
            )

    @pytest.mark.xfail(
        reason="BUG: validate_stage with an unknown on_error value silently "
               "drops invalid rows (falls through both branches) instead of "
               "raising a config error",
        strict=True,
    )
    def test_unknown_on_error_rejected(self):
        with pytest.raises(ValueError, match="on_error"):
            validate_stage(
                [{"id": "bad", "name": "a"}],
                None, model=Row, on_error="bogus",
            )

    @pytest.mark.xfail(
        reason="BUG: validate_stage doesn't handle pydantic TypeAdapter — "
               "_is_batch_model returns False, then enforce_rows tries "
               "adapter(**row) which TypeAdapter doesn't support",
        strict=True,
    )
    def test_type_adapter_model_supported(self):
        adapter = TypeAdapter(list[Row])
        result = validate_stage(
            [{"id": 1, "name": "a"}], None, model=adapter, on_error="raise"
        )
        assert result is not None
