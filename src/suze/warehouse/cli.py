import math
import json
from decimal import Decimal
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
import typer

from suze.warehouse import configure, get_warehouse
from suze.quality.types import Severity
from suze.warehouse.migrate import plan
from suze.warehouse.registry import get_app, iter_apps, iter_satellites
from suze.warehouse.views import build_view_sql, sync_views
from suze.warehouse.health import check_all, Level

app = typer.Typer(help="Warehouse operations")


@dataclass
class AuditFinding:
    level: Level
    scope: str  # "app/pipeline"
    target: str  # physical table
    message: str
    code: str | None = None
    row: int | None = None


_NUMERIC_TYPES = (int, float, Decimal)


def _is_numeric(v: Any) -> bool:
    return isinstance(v, _NUMERIC_TYPES) and not isinstance(v, bool)


def _value_key(v: Any) -> Any:
    """Hashable key for distinct/top-value counting; falls back to repr()."""
    try:
        hash(v)
        return v
    except TypeError:
        return repr(v)


def _nearest_rank(sorted_vals: list[float], q: float) -> float:
    """Nearest-rank percentile -- standard for ops stats, no numpy needed."""
    k = max(1, math.ceil(q * len(sorted_vals)))
    return sorted_vals[k - 1]


@dataclass
class ColumnProfile:
    rows: int = 0
    nulls: int = 0
    non_null: int = 0
    distinct: int = 0
    is_numeric: bool = False
    # numeric-only
    min: float | None = None
    max: float | None = None
    mean: float | None = None
    p50: float | None = None
    p95: float | None = None
    p99: float | None = None
    # non-numeric, low-cardinality
    top: list[tuple[str, int]] = field(default_factory=list)

    # private accumulators
    _all_numeric: bool = field(default=True, repr=False)
    _values: list[float] = field(default_factory=list, repr=False)
    _seen: set = field(default_factory=set, repr=False)
    _counter: Counter = field(default_factory=Counter, repr=False)

    def add(self, v: Any) -> None:
        self.rows += 1
        if v is None:
            self.nulls += 1
            return
        self.non_null += 1
        key = _value_key(v)
        self._seen.add(key)
        self._counter[key] += 1
        if _is_numeric(v):
            self._values.append(float(v))
        else:
            self._all_numeric = False

    def finalize(self) -> None:
        self.distinct = len(self._seen)
        if self._all_numeric and self.non_null:
            self.is_numeric = True
            vs = sorted(self._values)
            self.min = vs[0]
            self.max = vs[-1]
            self.mean = sum(vs) / len(vs)
            self.p50 = _nearest_rank(vs, 0.50)
            self.p95 = _nearest_rank(vs, 0.95)
            self.p99 = _nearest_rank(vs, 0.99)
        if not self.is_numeric:
            self.top = [(str(v), c) for v, c in self._counter.most_common(3)]


@dataclass
class AuditReport:
    findings: list[AuditFinding] = field(default_factory=list)
    metrics: dict[str, dict[str, ColumnProfile]] = field(default_factory=dict)
    rows_scanned: int = 0
    tables_scanned: int = 0
    sample_per_table: int = 0


_SEVERITY_TO_LEVEL = {
    Severity.ERROR: Level.ERROR,
    Severity.WARNING: Level.WARN,
    Severity.INFO: Level.INFO,
}

_LEVEL_LABEL = {
    Level.ERROR: ("ERROR", "red"),
    Level.WARN: ("WARN ", "yellow"),
    Level.INFO: ("INFO ", "cyan"),
    Level.OK: ("OK   ", "green"),
}

_LEVEL_RANK = {Level.ERROR: 0, Level.WARN: 1, Level.INFO: 2, Level.OK: 3}


def _bootstrap(entry: str) -> None:
    import importlib

    importlib.import_module(entry)


@app.command("plan")
def cmd_plan(entry: str):
    _bootstrap(entry)
    wh = get_warehouse()
    actions, errors = plan(wh)
    for a in actions:
        typer.echo(a)
    for e in errors:
        typer.secho(f"ERROR: {e}", fg="red")
    if not actions and not errors:
        typer.echo("no changes")
    raise typer.Exit(1 if errors else 0)


@app.command("apply")
def cmd_apply(entry: str):
    _bootstrap(entry)
    wh = get_warehouse()
    actions, errors = plan(wh)
    if errors:
        for e in errors:
            typer.secho(f"ERROR: {e}", fg="red")
        raise typer.Exit(1)
    for a in actions:
        typer.echo(a)
        wh.execute(a)  # DDL executes through the same engine
    typer.echo(f"applied {len(actions)} statement(s)")


@app.command("apps")
def cmd_apps(entry: str):
    _bootstrap(entry)
    for app in iter_apps():
        typer.echo(f"{app.name}  core={app.schema.__name__}")
        for name, spec in app.satellites.items():
            typer.echo(
                f"  satellite  {name:<20} -> {spec.table}  ({spec.model.__name__})"
            )
        for name, view in app.views.items():
            typer.echo(f"  view       {name:<20} deps={view.depends_on}")


@app.command("view")
def cmd_view(entry: str, app_name: str, view_name: str):
    _bootstrap(entry)
    app = get_app(app_name)
    view = app.views[view_name]
    typer.echo(build_view_sql(app, view))


@app.command("sync")
def cmd_sync(entry: str, dry_run: bool = False):
    _bootstrap(entry)
    wh = get_warehouse()
    statements = sync_views(wh, dry_run=dry_run)
    for s in statements:
        typer.echo(s)
    typer.echo(f"{'would sync' if dry_run else 'synced'} {len(statements)} view(s)")


@app.command("prune")
def cmd_prune(entry: str, dry_run: bool = False):
    _bootstrap(entry)
    wh = get_warehouse()
    total = 0
    for app, pipe_name in iter_satellites():
        spec = app.satellites[pipe_name]
        # no current-only mode
        # requires backend changes and it destroys data
        if spec.retention_days is None:
            continue
        n = wh.prune(spec.table, spec.retention_days, dry_run)
        prefix = " would have " if dry_run else " "
        typer.echo(f"{spec.table}:{prefix}pruned {n} old versions")
        total += n
    typer.echo(f"total: {total}")


@app.command("check")
def cmd_check(entry: str, strict: bool = False):
    _bootstrap(entry)

    issues = check_all(get_warehouse())
    if not issues:
        typer.secho("OK: no schema drift detected", fg="green")
        return
    has_errors = False
    for issue in issues:
        color = "red" if issue.level == Level.ERROR else "yellow"
        typer.secho(
            f"[{issue.level.value.upper()}] {issue.scope}.{issue.target}: "
            f"{issue.message}",
            fg=color,
        )
        has_errors = has_errors or issue.level == Level.ERROR
    if has_errors or (strict and any(i.level == Level.WARN for i in issues)):
        raise typer.Exit(1)


def _collect_audit_findings(
    warehouse, sample: int, *, with_metrics: bool = False
) -> AuditReport:
    """Sample current rows per satellite and reconstruct each through the model."""
    from suze.warehouse.reconstruct import model_for_columns, ColumnDecodingError
    from suze.warehouse.registry import iter_satellites

    report = AuditReport(sample_per_table=sample)

    for app, pipe_name in iter_satellites():
        spec = app.satellites[pipe_name]
        report.tables_scanned += 1

        table_profiles: dict[str, ColumnProfile] | None = None
        if with_metrics:
            table_profiles = report.metrics.setdefault(spec.table, {})

        rows = warehouse.query(
            f"SELECT * FROM {spec.table} WHERE valid_to IS NULL AND quarantined is false LIMIT {int(sample)}"
        )
        report.rows_scanned += len(rows)

        for i, row in enumerate(rows):
            stripped = warehouse.strip_metadata(row)

            if table_profiles is not None:
                for col, val in stripped.items():
                    prof = table_profiles.get(col)
                    if prof is None:
                        prof = table_profiles[col] = ColumnProfile()
                    prof.add(val)

            try:
                record = model_for_columns(
                    spec.model,
                    warehouse.strip_metadata(row),
                    columnar_fields=spec.columnar_fields,
                )
            except ColumnDecodingError as e:
                report.findings.append(
                    AuditFinding(
                        level=Level.ERROR,
                        scope=f"{app.name}/{pipe_name}",
                        target=spec.table,
                        message=f"row {i}: decoding failed: {e}",
                        row=i,
                    )
                )
                continue

            for w in record.warnings:
                report.findings.append(
                    AuditFinding(
                        level=_SEVERITY_TO_LEVEL.get(w.severity, Level.WARN),
                        scope=f"{app.name}/{pipe_name}",
                        target=spec.table,
                        message=f"row {i}: {w.message}",
                        code=w.code,
                        row=i,
                    )
                )
        if table_profiles is not None:
            for prof in table_profiles.values():
                prof.finalize()

    return report

# ---- formatting ----------------------------------------------------------

def _fmt_num(v: float | None) -> str:
    if v is None:
        return "-"
    if v == int(v) and abs(v) < 1e15:
        return str(int(v))
    return f"{v:.4g}"


def _fmt_pct(n: int, total: int) -> str:
    return f"{(100.0 * n / total):.1f}%" if total else "0.0%"


def _emit_metrics_text(report: AuditReport) -> None:
    if not report.metrics:
        return
    typer.echo()
    typer.secho(
        "Metrics (sampled) — sample estimates, not population",
        bold=True,
    )
    for table in sorted(report.metrics):
        profiles = report.metrics[table]
        if not profiles:
            continue
        typer.echo()
        typer.secho(f"  {table}", bold=True)
        for col, p in profiles.items():
            parts = [
                f"rows={p.rows}",
                f"nulls={_fmt_pct(p.nulls, p.rows)}",
            ]
            if p.is_numeric:
                parts += [
                    f"mean={_fmt_num(p.mean)}",
                    f"p50={_fmt_num(p.p50)}",
                    f"p95={_fmt_num(p.p95)}",
                    f"p99={_fmt_num(p.p99)}",
                    f"min={_fmt_num(p.min)}",
                    f"max={_fmt_num(p.max)}",
                ]
            else:
                parts.append(f"distinct={p.distinct}")
                # top values only add signal for genuinely categorical columns
                if p.top and 1 < p.distinct <= 10:
                    top_str = ", ".join(f"{v}={c}" for v, c in p.top)
                    parts.append(f"top: {top_str}")
            typer.echo(f"    {col:<18}  " + "  ".join(parts))


def _emit_audit_text(
    report: AuditReport,
    findings: list[AuditFinding],
    *,
    show_all: bool,
    per_scope: int = 10,
) -> None:
    typer.echo(
        f"Audited {report.tables_scanned} table(s), "
        f"{report.rows_scanned} row(s) "
        f"(max {report.sample_per_table}/table)"
    )

    if findings:
        by_scope: dict[str, list[AuditFinding]] = defaultdict(list)
        for f in findings:
            by_scope[f.scope].append(f)

        for scope in sorted(by_scope):
            group = sorted(
                by_scope[scope], key=lambda f: (_LEVEL_RANK[f.level], f.row or 0)
            )
            typer.echo()
            typer.secho(f"{scope}  [{group[0].target}]", bold=True)
            visible = group if show_all else group[:per_scope]
            for f in visible:
                label, color = _LEVEL_LABEL[f.level]
                suffix = f"  ({f.code})" if f.code else ""
                typer.secho(f"  {label}  {f.message}{suffix}", fg=color)
            if not show_all and len(group) > per_scope:
                typer.secho(
                    f"  ... {len(group) - per_scope} more " f"(rerun with --show-all)",
                    dim=True,
                )
    else:
        typer.echo()
        typer.secho("OK: no audit issues", fg="green")

    _emit_metrics_text(report)

    n_err = sum(1 for f in findings if f.level == Level.ERROR)
    n_warn = sum(1 for f in findings if f.level == Level.WARN)
    n_info = sum(1 for f in findings if f.level == Level.INFO)

    typer.echo()
    typer.echo("Summary")
    if n_err + n_warn == 0:
        typer.secho("  OK: no errors or warnings", fg="green")
    else:
        if n_err:
            typer.secho(f"  {n_err} error(s)", fg="red")
        if n_warn:
            typer.secho(f"  {n_warn} warning(s)", fg="yellow")
    if n_info:
        typer.secho(f"  {n_info} info", fg="cyan")

    codes = Counter(f.code for f in findings if f.code)
    if codes:
        typer.echo("  most common codes:")
        for code, n in codes.most_common(5):
            typer.echo(f"    {n:>6}  {code}")

def _profile_to_json(p: ColumnProfile) -> dict[str, Any]:
    return {
        "rows":     p.rows,
        "non_null": p.non_null,
        "nulls":    p.nulls,
        "null_rate": (p.nulls / p.rows) if p.rows else 0.0,
        "distinct": p.distinct,
        "numeric":  p.is_numeric,
        "min":  p.min,
        "max":  p.max,
        "mean": p.mean,
        "p50":  p.p50,
        "p95":  p.p95,
        "p99":  p.p99,
        "top": [{"value": v, "count": c} for v, c in p.top],
    }

def _emit_audit_json(report: AuditReport, findings: list[AuditFinding]) -> None:
    codes = Counter(f.code for f in findings if f.code)
    typer.echo(
        json.dumps(
            {
                "summary": {
                    "tables_scanned": report.tables_scanned,
                    "rows_scanned": report.rows_scanned,
                    "sample_per_table": report.sample_per_table,
                    "errors": sum(1 for f in findings if f.level == Level.ERROR),
                    "warnings": sum(1 for f in findings if f.level == Level.WARN),
                    "infos": sum(1 for f in findings if f.level == Level.INFO),
                    "top_codes": [
                        {"code": c, "count": n} for c, n in codes.most_common()
                    ],
                },
                "findings": [
                    {
                        "level": f.level.value,
                        "scope": f.scope,
                        "target": f.target,
                        "row": f.row,
                        "code": f.code,
                        "message": f.message,
                    }
                    for f in findings
                ],
                "metrics": {
                    table: {col: _profile_to_json(p) for col, p in profiles.items()}
                    for table, profiles in report.metrics.items()
                },
            },
            indent=2,
        )
    )


@app.command("audit")
def cmd_audit(
    entry: str,
    sample: int = typer.Option(1000, help="Max rows sampled per table"),
    fmt: str = typer.Option(
        "text",
        "--format",
        "-f",
        help="Output format: 'text' (default) or 'json'",
    ),
    strict: bool = typer.Option(False, help="Exit 1 on warnings, not just errors"),
    verbose: bool = typer.Option(False, help="Include INFO-severity findings"),
    show_all: bool = typer.Option(
        False, "--show-all", help="Do not truncate the per-table issue list"
    ),
    metrics: bool = typer.Option(
        False, "--metrics",
        help="Profile the sampled columns: row count, null rate, and "
             "(numeric) min/max/mean/p50/p95/p99, or (categorical) distinct "
             "+ top-3 values. Stats are sample estimates, not population.",
    ),
):
    """Sample rows and reconstruct each through `model_for_columns`.

    Catches stale JSONB -- the migration check that column-diff can't see.
    A much stronger check but requires an active DB connection and access to real data.

    Exit codes: 0 = OK, 1 = errors found (or warnings with --strict),
                2 = invalid arguments.
    """
    _bootstrap(entry)
    warehouse = get_warehouse()
    report = _collect_audit_findings(warehouse, sample=sample, with_metrics=metrics)

    findings = (
        report.findings
        if verbose
        else [f for f in report.findings if f.level != Level.INFO]
    )

    if fmt == "text":
        _emit_audit_text(report, findings, show_all=show_all)
    elif fmt == "json":
        _emit_audit_json(report, findings)
    else:
        typer.secho(
            f"unknown --format {fmt!r} (expected 'text' or 'json')", fg="red", err=True
        )
        raise typer.Exit(2)

    if any(f.level == Level.ERROR for f in findings):
        raise typer.Exit(1)
    if strict and any(f.level == Level.WARN for f in findings):
        raise typer.Exit(1)


@app.command("backfill")
def cmd_backfill(
    entry: str,
    app_name: str,
    pipeline: str,
    source: str,
    on_overlap: str = "fail",
    dry_run: bool = False,
    commit_hub: bool = False,
):
    _bootstrap(entry)
    import asyncio
    from suze.warehouse.sink import BackfillSink
    from suze.warehouse.registry import get_app

    app = get_app(app_name)
    spec = app.satellites[pipeline]
    sink = BackfillSink(get_warehouse(), spec, commit_hub=commit_hub)

    import importlib

    mod, fn = source.split(":")
    batch = asyncio.run(getattr(importlib.import_module(mod), fn)().fetch())

    total = {"written": 0, "skipped": 0, "overlaps": 0}

    res = await_ = asyncio.run(
        sink.write(batch, on_overlap=on_overlap, dry_run=dry_run)
    )
    total["written"] += res["written"]
    total["skipped"] += len(res["skipped"])
    total["overlaps"] += len(res["overlaps"])
    typer.echo(
        f"batch: {res['written']} written, "
        f"{len(res['skipped'])} skipped, {len(res['overlaps'])} overlaps"
    )

    typer.echo(f"total: {total}")
