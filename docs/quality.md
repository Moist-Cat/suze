# Quality

Quality is enforced at the model level. Every `CoreItem` can declare checks
that run after construction, and the audit CLI surfaces issues across tables.

## Checks

```python
from suze.quality.checks import check, Check, Disposition
from suze.quality.types import Severity

class Item(CoreItem):
    price: float

    @check(
        code="myapp.price_pipeline.no_negative_price",
        message="price must be non-negative",
        severity=Severity.WARNING,
        disposition=Disposition.QUARANTINE # sets quarantined = True; never appears in generated views
    )
    def no_negative_price(self):
        return self.price >= 0
```

`Check` has:

- `predicate`: callable taking the instance, returning truthy if valid (the `check` decorator fills this field for you).
- `code`: stable identifier used for dedup and grouping.
- `message`: human-readable description.
- `severity`: `ERROR`, `WARNING`, or `INFO`.
- `disposition`: `QUARANTINE`, or 'KEEP'.

`CoreItem.__init_subclass__` collects every class attribute with `__check__`
into `__checks__`. The `model_validator(mode="after")` then:

1. Builds a set of already-present warning codes (so re-validation is
   idempotent).
2. Runs every check. Failed checks with `severity == ERROR` raise `ValueError`.
   Failed checks with `WARNING`/`INFO` append a `QualityWarning` if the code is
   new.
3. If any check has `Disposition.QUARANTINE`, sets `self.quarantined = True`.

## Audit

```bash
suze warehouse audit my_app.config --sample 1000 --format text
```

The audit command:

1. Samples up to `--sample` rows per table where
   `valid_to IS NULL AND quarantined IS FALSE`.
2. Reconstructs each row into its model via `model_for_columns`. Decoding errors
   become findings.
3. Collects every `warning` from every reconstructed instance as a finding.
4. Optionally profiles columns (`--metrics`): null rate, distinct count, numeric
   stats (min/max/mean/p50/p95/p99), top values.

Output formats: `text` (human) or `json` (machine). `--strict` exits non-zero
on warnings; without it, only errors do. `--verbose` includes `INFO` findings;
`--show-all` disables the per-scope display limit.

## Column profiling

```python
@dataclass
class ColumnProfile:
    rows: int
    nulls: int
    non_null: int
    distinct: int
    is_numeric: bool
    min, max, mean, p50, p95, p99: float | None
    top: list[tuple[str, int]]
```

Numeric stats use a nearest-rank percentile (`_nearest_rank`). Values are
classified as numeric if they are `int`, `float`, or `Decimal` (and not `bool`).

## Health checks

`suze warehouse check` runs `check_all(warehouse)` and reports schema drift
(missing tables, missing columns, etc.). `--strict` treats warnings as errors.
