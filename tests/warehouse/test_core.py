"""Tests for CoreItem — the base model with checks."""

import pytest
from pydantic import ValidationError

from suze.quality.types import QualityWarning, Severity
from suze.quality.checks import Check, Disposition

from suze.warehouse.core import CoreItem


# ---- helpers ----


def make_warning(code="W1", message="msg", severity=Severity.WARNING):
    return QualityWarning(code=code, message=message, severity=severity)


def make_check(
    code="C1",
    predicate=lambda self: False,
    severity=Severity.WARNING,
    disposition=Disposition.KEEP,
):
    """Build a Check descriptor (decorator-produced object)."""

    def _decorator(fn):
        # emulate the decorator that sets __check__
        class _CheckDescriptor:
            __check__ = Check(
                code=code,
                message=f"failed {code}",
                severity=severity,
                disposition=disposition,
                predicate=lambda self, fn=fn: fn(self),
            )

        return _CheckDescriptor()

    return _decorator


# ---------------------------------------------------------------------------
# Base fields
# ---------------------------------------------------------------------------


def test_core_item_has_id():
    item = CoreItem(id="x")
    assert item.id == "x"


def test_core_item_quarantined_default_false():
    item = CoreItem(id="x")
    assert item.quarantined is False


def test_core_item_warnings_default_empty():
    item = CoreItem(id="x")
    assert item.warnings == []


def test_core_item_forbids_extra_fields():
    with pytest.raises(ValidationError):
        CoreItem(id="x", extra_field=1)


def test_core_item_requires_id():
    with pytest.raises(ValidationError):
        CoreItem()


# ---------------------------------------------------------------------------
# Check execution
# ---------------------------------------------------------------------------


def test_check_runs_and_appends_warning():
    class WithCheck(CoreItem):
        @make_check(
            code="E1",
            predicate=lambda self: False,
            severity=Severity.WARNING,
            disposition=Disposition.KEEP,
        )
        def _c(self):
            return False

    item = WithCheck(id="1")
    assert any(w.code == "E1" for w in item.warnings)


def test_error_severity_raises():
    class WithErrorCheck(CoreItem):
        @make_check(
            code="E1",
            predicate=lambda self: False,
            severity=Severity.ERROR,
            disposition=Disposition.KEEP,
        )
        def _c(self):
            return False

    with pytest.raises(ValueError, match="E1"):
        WithErrorCheck(id="1")


def test_check_passing_does_not_append_warning():
    class WithPassingCheck(CoreItem):
        @make_check(
            code="E1",
            predicate=lambda self: True,
            severity=Severity.WARNING,
            disposition=Disposition.KEEP,
        )
        def _c(self):
            return True

    item = WithPassingCheck(id="1")
    assert item.warnings == []


def test_quarantine_disposition_sets_flag():
    class WithQuarantine(CoreItem):
        @make_check(
            code="Q1",
            predicate=lambda self: False,
            severity=Severity.WARNING,
            disposition=Disposition.QUARANTINE,
        )
        def _c(self):
            return False

    item = WithQuarantine(id="1")
    assert item.quarantined is True


def test_warning_codes_deduplicated():
    class TwoChecksSameCode(CoreItem):
        @make_check(
            code="DUP",
            predicate=lambda self: False,
            severity=Severity.WARNING,
            disposition=Disposition.KEEP,
        )
        def _c1(self):
            return False

        @make_check(
            code="DUP",
            predicate=lambda self: False,
            severity=Severity.WARNING,
            disposition=Disposition.KEEP,
        )
        def _c2(self):
            return False

    item = TwoChecksSameCode(id="1")
    codes = [w.code for w in item.warnings]
    assert codes.count("DUP") == 1


def test_subclass_with_no_checks_has_empty_checks():
    class Plain(CoreItem):
        pass

    assert Plain.__checks__ == () or Plain.__checks__ == []
