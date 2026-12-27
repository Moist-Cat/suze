"""Data quality: pydantic row schemas + optional pandera enforcement.

Used by the `validate` stage. `validate_stage` is the default strategy and
is chosen because it takes the request's `ValidateParams` directly. Users
who need more (cross-field checks, DataFrame-level constraints) register a
custom `validate` strategy with their own `params_model`.
"""

from typing import Any, Optional, Type, get_origin
from collections import defaultdict
from collections.abc import Sequence as AbcSequence
from dataclasses import dataclass, field

from pydantic import BaseModel, ValidationError, RootModel, TypeAdapter

from suze.meta.log import get_logger
from suze.meta.deps import requires

logger = get_logger("enforce")

MAX_SAMPLE_ROWS = 5
MAX_GROUPS = 25

_BATCH_ORIGINS = (list, tuple, set, frozenset, AbcSequence)


@dataclass
class ErrorGroup:
    loc: tuple[Any, ...]
    type: str
    msg: str
    count: int = 0
    sample_rows: list[int] = field(default_factory=list)

    def add(self, row: int) -> None:
        self.count += 1
        if len(self.sample_rows) < self._sample_cap:
            self.sample_rows.append(row)

    _sample_cap: int = MAX_SAMPLE_ROWS


@dataclass
class BatchReport:
    total_rows: int
    bad_rows: int
    groups: list[ErrorGroup]
    hidden_groups: int = 0

    @property
    def ok(self) -> bool:
        return self.bad_rows == 0

    def __str__(self) -> str:
        if self.ok:
            return f"{self.total_rows} row(s) OK"
        lines = [f"{self.bad_rows}/{self.total_rows} row(s) failed validation"]
        for g in self.groups:
            loc = ".".join(map(str, g.loc)) or "<root>"
            sample = ", ".join(map(str, g.sample_rows))
            tail = (
                f" (+{g.count - len(g.sample_rows)})"
                if g.count > len(g.sample_rows)
                else ""
            )
            lines.append(
                f"  {loc} [{g.type}] {g.msg}: {g.count} row(s) [{sample}{tail}]"
            )
        if self.hidden_groups:
            lines.append(f"  ... and {self.hidden_groups} more distinct error kind(s)")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_rows": self.total_rows,
            "bad_rows": self.bad_rows,
            "hidden_groups": self.hidden_groups,
            "groups": [
                {
                    "loc": list(g.loc),
                    "type": g.type,
                    "msg": g.msg,
                    "count": g.count,
                    "sample_rows": g.sample_rows,
                }
                for g in self.groups
            ],
        }


class SchemaError(ValueError):
    def __init__(self, report: BatchReport):
        self.report = report
        super().__init__(str(report))


def _aggregate(
    row_errors: list[tuple[int, list[dict]]],
    *,
    total_rows: int,
) -> BatchReport:
    sample_cap = total_rows if total_rows <= MAX_SAMPLE_ROWS * 5 else MAX_SAMPLE_ROWS
    by_key: dict[tuple, ErrorGroup] = {}
    bad_rows = 0
    for row_idx, errs in row_errors:
        bad_rows += 1
        for e in errs:
            key = (tuple(e["loc"]), e["type"], e["msg"])
            g = by_key.get(key)
            if g is None:
                g = ErrorGroup(loc=key[0], type=e["type"], msg=e["msg"])
                g._sample_cap = sample_cap
                by_key[key] = g
            g.add(row_idx)
    groups = sorted(by_key.values(), key=lambda g: g.count, reverse=True)
    hidden = max(0, len(groups) - MAX_GROUPS)
    return BatchReport(
        total_rows=total_rows,
        bad_rows=bad_rows,
        groups=groups[:MAX_GROUPS],
        hidden_groups=hidden,
    )


def _aggregate_pydantic(err: ValidationError, *, total_rows: int) -> BatchReport:
    sample_cap = total_rows if total_rows <= MAX_SAMPLE_ROWS * 5 else MAX_SAMPLE_ROWS
    by_key: dict[tuple, ErrorGroup] = {}
    bad_row_idxs: set[int] = set()
    batch_level = False

    for e in err.errors(include_url=False, include_context=False, include_input=False):
        loc = tuple(e["loc"])
        if loc and isinstance(loc[0], int):
            row_idx, field_loc = loc[0], loc[1:]
            bad_row_idxs.add(row_idx)
        else:
            row_idx, field_loc = -1, loc
            batch_level = True
        key = (field_loc, e["type"], e["msg"])
        g = by_key.get(key)
        if g is None:
            g = ErrorGroup(loc=field_loc, type=e["type"], msg=e["msg"])
            g._sample_cap = sample_cap
            by_key[key] = g
        g.add(row_idx)

    groups = sorted(by_key.values(), key=lambda g: g.count, reverse=True)
    hidden = max(0, len(groups) - MAX_GROUPS)
    bad_rows = total_rows if batch_level else len(bad_row_idxs)
    return BatchReport(
        total_rows=total_rows,
        bad_rows=bad_rows,
        groups=groups[:MAX_GROUPS],
        hidden_groups=hidden,
    )


def enforce_rows(
    data: list[dict],
    model: Type[BaseModel],
    *,
    on_error: str = "raise",
) -> tuple[list[dict], BatchReport]:
    good: list[dict] = []
    row_errors: list[tuple[int, list[dict]]] = []
    for i, row in enumerate(data):
        try:
            good.append(model(**row).model_dump())
        except ValidationError as e:
            row_errors.append(
                (
                    i,
                    e.errors(
                        include_url=False,
                        include_context=False,
                        include_input=False,
                    ),
                )
            )

    report = _aggregate(row_errors, total_rows=len(data))
    return good, report


def _is_batch_model(model: Any) -> bool:
    if isinstance(model, type) and issubclass(model, RootModel):
        root_ann = model.model_fields["root"].annotation
        return get_origin(root_ann) in _BATCH_ORIGINS
    return get_origin(model) in _BATCH_ORIGINS


def _validate_batch(data, model, *, on_error: str):
    adapter = TypeAdapter(model)
    try:
        adapter.validate_python(data)
        return data
    except ValidationError as e:
        report = _aggregate_pydantic(e, total_rows=len(data))
        if on_error == "raise":
            raise SchemaError(report)
        logger.warning(str(report))
        # batch semantics: validation is atomic — drop the whole batch
        return []


def validate_stage(data, dependencies, *, model=None, on_error="raise", **kwargs):
    del dependencies, kwargs
    if model is None:
        return data
    if _is_batch_model(model):
        return _validate_batch(data, model, on_error=on_error)
    good, report = enforce_rows(data, model, on_error=on_error)
    if not report.ok:
        if on_error == "raise":
            raise SchemaError(report)
        elif on_error == "collect":
            logger.warning(str(report))
        else:
            if on_error != "skip":
                raise ValueError("`on_error` should be one of raise|collect|skip")
    return good
