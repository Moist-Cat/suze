"""Databricks / Delta Lake backend for suze.warehouse.

Requires:  pip install databricks-sql-connector

Differences from Postgres (see ``postgres.py`` for the full list):
  - No JSONB. ``json="STRING"``: JSON is stored as text and parsed back
    by ``model_for_columns`` (``_maybe_json_decode``).
  - No UUID type. ``UUID -> STRING``.
  - ``DECIMAL(38, 18)`` — no silent truncation.
  - ``ARRAY<STRING>`` for primitive lists.
  - No ``tstzrange``: overlap detection uses explicit range comparison.
  - No ``pg_advisory_xact_lock``: concurrent backfills can race. Use a
    single-writer discipline or a lock table.
  - ``MERGE INTO`` handles SCD2 close and backfill upsert.

Performance:
  - No table reflection to cache (uses SHOW TABLES / DESCRIBE directly).
  - ``upsert`` SCD2 close is one ``MERGE`` over all PKs (already bulk).
  - ``backfill_upsert`` chunks overlap detection at ``_MAX_VALUES_ROWS``
    rows per ``VALUES`` clause; ``on_overlap='replace'`` uses batched
    ``DELETE … WHERE EXISTS (VALUES …)`` instead of per-pair deletes.
  - ``fetch_current`` chunks the ``IN (...)`` list at ``_MAX_IN_CHUNK``.
  - Structured timing logs mirror Postgres.

Correctness:
  - ``_format`` is type-aware: ``CAST('…' AS TIMESTAMP_LTZ)`` for datetimes,
    ``X'…'`` for bytes, JSON-encoded for dict/list (unless the column type
    says ``ARRAY<…>``), otherwise a single-quoted, escaped literal.
"""

from __future__ import annotations

import json
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Sequence
from uuid import UUID

try:
    from databricks import sql as _db_sql
except ImportError:
    _db_sql = None

from pydantic import AwareDatetime

from suze.meta.log import get_logger
from suze.warehouse.base import Action, AddColumn, CreateTable, DropColumn
from suze.warehouse.types import TypeMap

logger = get_logger("suze.warehouse.databricks")

# Bound VALUES / IN clause size. Databricks SQL has no hard bind-param
# ceiling like Postgres's 65535, but the practical statement size limit
# means a chunk every ~10k rows keeps individual queries in the tens of
# MB range and well under any server-side limit.
_MAX_IN_CHUNK = 10_000
_MAX_VALUES_ROWS = 10_000


def _databricks_type_map() -> TypeMap:
    def array_of(sql_type: str) -> str:
        return f"ARRAY<{sql_type}>"

    return TypeMap(
        {
            str: "STRING",
            int: "BIGINT",
            float: "DOUBLE",
            bool: "BOOLEAN",
            date: "DATE",
            AwareDatetime: "TIMESTAMP_LTZ",
            Decimal: "DECIMAL(38, 18)",
            UUID: "STRING",
            bytes: "BINARY",
        },
        json="STRING",
        text="STRING",
        timestamp_tz="TIMESTAMP_LTZ",
        array_of=array_of,
    )


class DatabricksWarehouse:
    """Databricks SQL warehouse backed by Delta Lake.

    Example:
        >>> wh = DatabricksWarehouse(
        ...     server_hostname="dbc-xxxx.cloud.databricks.com",
        ...     http_path="/sql/1.0/warehouses/...",
        ...     access_token="dapi...",
        ...     catalog="main",
        ...     schema="analytics",
        ... )
    """

    def __init__(
        self,
        server_hostname: str,
        http_path: str,
        access_token: str,
        *,
        catalog: str | None = None,
        schema: str | None = None,
    ):
        if _db_sql is None:
            raise ImportError(
                "pip install databricks-sql-connector # for "
                "suze.warehouse.backends.databricks"
            )
        self._server_hostname = server_hostname
        self._http_path = http_path
        self._access_token = access_token
        self._catalog = catalog
        self._schema = schema
        self._tm = _databricks_type_map()
        self._conn = None

    @classmethod
    def from_uri(cls, uri: str) -> "DatabricksWarehouse":
        """Parse a ``databricks://`` URI.

        Format::

            databricks://token:<access_token>@<server_hostname>
                ?http_path=<http_path>
                [&catalog=<catalog>]
                [&schema=<schema>]

        Examples::

            databricks://token:dapi...@dbc-abc.cloud.databricks.com
                ?http_path=/sql/1.0/warehouses/xyz&catalog=main&schema=analytics

            databricks://token:dapi...@adb-123.azuredatabricks.net
                ?http_path=/sql/1.0/warehouses/abc

        ``http_path`` is mandatory because the Databricks SQL connector
        has no sensible default — each warehouse has its own path. The
        ``token:`` prefix in the userinfo is a convention shared with
        dbt-databricks and the Databricks CLI; only the ``token``
        username is accepted (a bare password is a misconfiguration).
        """
        from urllib.parse import urlparse, parse_qs

        parsed = urlparse(uri)
        if parsed.scheme != "databricks":
            raise ValueError(
                f"expected databricks:// scheme, got {parsed.scheme!r}"
            )
        if parsed.username != "token":
            raise ValueError(
                "databricks URI must use userinfo of the form "
                "'token:<access_token>@<host>'"
            )
        if not parsed.password:
            raise ValueError("missing access_token in databricks URI")
        if not parsed.hostname:
            raise ValueError("missing server hostname in databricks URI")

        qs = parse_qs(parsed.query, keep_blank_values=False)
        http_path = (qs.get("http_path") or [None])[0]
        if not http_path:
            raise ValueError(
                "databricks URI requires ?http_path=/sql/... "
                "(the warehouse's connection path)"
            )

        return cls(
            server_hostname=parsed.hostname,
            http_path=http_path,
            access_token=parsed.password,
            catalog=(qs.get("catalog") or [None])[0],
            schema=(qs.get("schema") or [None])[0],
        )

    def type_map(self) -> TypeMap:
        return self._tm

    # ---- connection ----

    def _connection(self):
        if self._conn is None:
            kwargs = {
                "server_hostname": self._server_hostname,
                "http_path": self._http_path,
                "access_token": self._access_token,
            }
            if self._catalog:
                kwargs["catalog"] = self._catalog
            if self._schema:
                kwargs["schema"] = self._schema
            self._conn = _db_sql.connect(**kwargs)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _cursor(self):
        return self._connection().cursor()

    @staticmethod
    def _chunk(seq, size):
        for i in range(0, len(seq), size):
            yield seq[i : i + size]

    # ---- rendering ----

    def render(self, action: Action) -> list[str]:
        if isinstance(action, CreateTable):
            cols = ",\n  ".join(
                f"{n} {t}" for n, t in action.columns.items()
            )
            pk = ", ".join(action.primary_key)
            pk_name = action.table.replace(".", "_")
            return [
                f"CREATE TABLE {action.table} (\n"
                f"  {cols},\n"
                f"  CONSTRAINT pk_{pk_name} PRIMARY KEY ({pk})\n"
                f") USING DELTA;"
            ]
        if isinstance(action, AddColumn):
            return [
                f"ALTER TABLE {action.table} "
                f"ADD COLUMNS ({action.name} {action.type_});"
            ]
        if isinstance(action, DropColumn):
            return [
                f"ALTER TABLE {action.table} DROP COLUMN {action.name};"
            ]
        raise TypeError(f"Unknown action: {action!r}")

    # ---- execution ----

    def execute(self, sql: str) -> None:
        with self._cursor() as cur:
            cur.execute(sql)

    # ---- introspection ----

    def table_exists(self, table: str) -> bool:
        with self._cursor() as cur:
            cur.execute("SHOW TABLES")
            rows = cur.fetchall()
        return any(
            (row[1] or "").lower() == table.lower() for row in rows
        )

    def table_columns(self, table: str) -> dict[str, str]:
        with self._cursor() as cur:
            cur.execute(f"DESCRIBE TABLE {table}")
            rows = cur.fetchall()
        result: dict[str, str] = {}
        for row in rows:
            if len(row) >= 2 and row[0] and row[1]:
                name = row[0]
                if not name.startswith("#"):
                    result[name] = row[1]
        return result

    def view_exists(self, name: str) -> bool:
        with self._cursor() as cur:
            cur.execute("SHOW VIEWS")
            rows = cur.fetchall()
        return any(
            (row[1] or "").lower() == name.lower() for row in rows
        )

    def create_or_replace_view(self, name: str, sql: str) -> None:
        self.execute(sql)

    # ---- query ----

    def query(self, sql: str) -> list[dict]:
        with self._cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in (cur.description or ())]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    # ---- hub ----

    def ensure_hub_rows(
        self, table: str, key: str, ids: Sequence[str]
    ) -> None:
        if not ids:
            logger.debug(
                "ensure_hub_rows table=%s skipped (empty)", table,
                extra={"op": "ensure_hub", "table": table, "input": 0},
            )
            return
        t_start = time.perf_counter()
        unique = list(set(ids))
        chunks = 0

        for chunk in self._chunk(unique, _MAX_VALUES_ROWS):
            values = self._values_clause(
                [(i,) for i in chunk],
                column_types={key: self._tm.text},
                columns=[key],
            )
            self.execute(f"""
                MERGE INTO {table} t
                USING (SELECT * FROM VALUES {values} AS v({key})) as s
                ON t.{key} = s.{key}
                WHEN NOT MATCHED THEN INSERT ({key}) VALUES (s.{key})
            """)
            chunks += 1

        total_s = time.perf_counter() - t_start
        logger.info(
            "ensure_hub_rows table=%s input=%d unique=%d chunks=%d total_s=%.2f",
            table, len(ids), len(unique), chunks, total_s,
            extra={
                "op": "ensure_hub", "table": table, "input": len(ids),
                "unique": len(unique), "chunks": chunks,
                "total_s": total_s,
            },
        )

    # ---- satellite upsert (SCD2) ----

    def upsert(
        self,
        table: str,
        primary_key: list[str],
        rows: list[dict],
        *,
        column_types: dict[str, str] | None = None,
    ) -> None:
        if not rows:
            logger.debug(
                "upsert table=%s skipped (empty)", table,
                extra={"op": "upsert", "table": table, "rows": 0},
            )
            return
        t_start = time.perf_counter()
        now = datetime.now(timezone.utc)

        t = time.perf_counter()
        to_insert: list[dict] = []
        for row in rows:
            r = dict(row)
            r.setdefault("valid_from", now)
            r.setdefault("valid_to", None)
            r["_ingested_at"] = now
            to_insert.append(r)
        prep_s = time.perf_counter() - t

        columns = list(to_insert[0].keys())
        n_rows = len(to_insert)
        close_chunks = 0
        insert_chunks = 0

        # ---- 1. Bulk close previous versions ----
        # Single MERGE over all PKs in the batch, chunked at _MAX_VALUES_ROWS.
        t = time.perf_counter()
        for chunk in self._chunk(to_insert, _MAX_VALUES_ROWS):
            pk_values = self._values_clause(
                [tuple(r[c] for c in primary_key) for r in chunk],
                column_types=column_types,
                columns=primary_key,
            )
            close_sql = f"""
                MERGE INTO {table} t
                USING (SELECT * FROM VALUES {pk_values} AS v({', '.join(primary_key)})) as s
                ON {' AND '.join(f't.{c} = s.{c}' for c in primary_key)}
                   AND t.valid_to IS NULL
                WHEN MATCHED THEN UPDATE SET valid_to = {self._format(now, None)}
            """
            self.execute(close_sql)
            close_chunks += 1
        close_s = time.perf_counter() - t

        # ---- 2. Multi-VALUES INSERT ----
        t = time.perf_counter()
        for chunk in self._chunk(to_insert, _MAX_VALUES_ROWS):
            values = self._values_clause(
                [tuple(r[c] for c in columns) for r in chunk],
                column_types=column_types,
                columns=columns,
            )
            insert_sql = f"""
                INSERT INTO {table} ({', '.join(columns)})
                SELECT * FROM VALUES {values} AS s({', '.join(columns)})
            """
            self.execute(insert_sql)
            insert_chunks += 1
        insert_s = time.perf_counter() - t

        total_s = time.perf_counter() - t_start
        rate = n_rows / total_s if total_s > 0 else 0.0
        logger.info(
            "upsert table=%s rows=%d close_chunks=%d insert_chunks=%d "
            "prep_s=%.2f close_s=%.2f insert_s=%.2f total_s=%.2f rows/s=%.0f",
            table, n_rows, close_chunks, insert_chunks,
            prep_s, close_s, insert_s, total_s, rate,
            extra={
                "op": "upsert", "table": table, "rows": n_rows,
                "close_chunks": close_chunks, "insert_chunks": insert_chunks,
                "prep_s": prep_s, "close_s": close_s, "insert_s": insert_s,
                "total_s": total_s, "rows_per_s": rate,
            },
        )

    # ---- backfill ----

    def backfill_upsert(
        self,
        table: str,
        columns: dict[str, str],
        rows: list[dict],
        *,
        on_overlap: str = "fail",
        dry_run: bool = False,
    ) -> dict:
        if on_overlap not in ("fail", "replace", "skip"):
            raise ValueError(
                f"on_overlap must be fail|replace|skip, got {on_overlap!r}"
            )
        if not rows:
            logger.debug(
                "backfill_upsert table=%s skipped (empty)", table,
                extra={"op": "backfill", "table": table, "rows": 0},
            )
            return {"written": 0, "skipped": [], "overlaps": []}

        t_start = time.perf_counter()
        n_in = len(rows)
        column_types = columns
        overlap_chunks = 0
        delete_statements = 0
        insert_chunks = 0

        # ---- 1. Chunked overlap detection ----
        # Explicit range comparison — no tstzrange in Databricks.
        t = time.perf_counter()
        overlaps = []
        sentinel = "CAST('9999-12-31 23:59:59' AS TIMESTAMP_LTZ)"
        for chunk in self._chunk(rows, _MAX_VALUES_ROWS // 3):
            incoming_values = self._values_clause(
                [
                    (r["entity_id"], r["valid_from"], r["valid_to"])
                    for r in chunk
                ],
                column_types={
                    "entity_id": column_types.get("entity_id", self._tm.text),
                    "vf": "TIMESTAMP_LTZ",
                    "vt": "TIMESTAMP_LTZ",
                },
                columns=["entity_id", "vf", "vt"],
            )
            overlap_sql = f"""
                SELECT i.entity_id,
                       i.vf AS new_from, i.vt AS new_to,
                       f.valid_from AS old_from, f.valid_to AS old_to
                FROM (VALUES {incoming_values}) AS i(entity_id, vf, vt)
                JOIN {table} f
                  ON f.entity_id = i.entity_id
                 AND f.valid_from < COALESCE(i.vt, {sentinel})
                 AND COALESCE(f.valid_to, {sentinel}) > i.vf
            """
            overlaps.extend(self.query(overlap_sql))
            overlap_chunks += 1
        overlap_s = time.perf_counter() - t

        if overlaps and on_overlap == "fail":
            logger.error(
                "backfill_upsert table=%s overlaps=%d on_overlap=fail",
                table, len(overlaps),
                extra={
                    "op": "backfill", "table": table,
                    "overlaps": len(overlaps), "on_overlap": on_overlap,
                },
            )
            raise RuntimeError(
                f"{len(overlaps)} overlap(s) in {table}; "
                f"first 5: {overlaps[:5]}"
            )

        if dry_run:
            total_s = time.perf_counter() - t_start
            logger.info(
                "backfill_upsert table=%s DRY-RUN rows=%d overlaps=%d "
                "overlap_s=%.2f total_s=%.2f",
                table, n_in, len(overlaps), overlap_s, total_s,
                extra={
                    "op": "backfill", "table": table, "dry_run": True,
                    "rows": n_in, "overlaps": len(overlaps),
                    "overlap_chunks": overlap_chunks,
                    "overlap_s": overlap_s, "total_s": total_s,
                },
            )
            return {
                "written": len(rows), "skipped": [],
                "overlaps": overlaps, "dry_run": True,
            }

        skipped: list[str] = []
        if overlaps and on_overlap == "skip":
            pairs = {(o["entity_id"], o["new_from"]) for o in overlaps}
            skipped = [
                r["entity_id"] for r in rows
                if (r["entity_id"], r["valid_from"]) in pairs
            ]
            rows = [
                r for r in rows
                if (r["entity_id"], r["valid_from"]) not in pairs
            ]

        # ---- 2. Batched DELETE for replace ----
        # One DELETE per chunk of overlap pairs. EXISTS (VALUES ...) is the
        # portable Databricks form — `WHERE (a, b) IN (SELECT ...)` is not
        # reliably supported on Delta.
        t = time.perf_counter()
        if overlaps and on_overlap == "replace":
            pairs = [(o["entity_id"], o["old_from"]) for o in overlaps]
            for chunk in self._chunk(pairs, _MAX_VALUES_ROWS // 2):
                values = self._values_clause(
                    chunk,
                    column_types={
                        "id": column_types.get("entity_id", self._tm.text),
                        "vf": "TIMESTAMP_LTZ",
                    },
                    columns=["id", "vf"],
                )
                self.execute(f"""
                    DELETE FROM {table}
                    WHERE EXISTS (
                        SELECT 1 FROM (VALUES {values}) AS v(id, vf)
                        WHERE {table}.entity_id = v.id
                          AND {table}.valid_from = v.vf
                    )
                """)
                delete_statements += 1
        delete_s = time.perf_counter() - t

        if not rows:
            total_s = time.perf_counter() - t_start
            logger.info(
                "backfill_upsert table=%s nothing-to-write skipped=%d "
                "overlaps=%d total_s=%.2f",
                table, len(skipped), len(overlaps), total_s,
                extra={
                    "op": "backfill", "table": table,
                    "rows": 0, "skipped": len(skipped),
                    "overlaps": len(overlaps),
                    "delete_statements": delete_statements,
                    "delete_s": delete_s, "total_s": total_s,
                },
            )
            return {"written": 0, "skipped": skipped, "overlaps": overlaps}

        # ---- 3. MERGE INTO ----
        t = time.perf_counter()
        now = datetime.now(timezone.utc)
        to_insert = [{**r, "_ingested_at": now} for r in rows]
        insert_cols = list(to_insert[0].keys())
        update_cols = [
            c for c in insert_cols if c not in ("entity_id", "valid_from")
        ]
        set_clause = ", ".join(f"{c} = s.{c}" for c in update_cols)
        insert_vals = ", ".join(f"s.{c}" for c in insert_cols)

        for chunk in self._chunk(to_insert, _MAX_VALUES_ROWS):
            values = self._values_clause(
                [tuple(r[c] for c in insert_cols) for r in chunk],
                column_types=column_types,
                columns=insert_cols,
            )
            merge_sql = f"""
                MERGE INTO {table} t
                USING (SELECT * FRM VALUES {values} AS v({', '.join(insert_cols)})) as s
                ON t.entity_id = s.entity_id AND t.valid_from = s.valid_from
                WHEN MATCHED THEN UPDATE SET {set_clause}
                WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)})
                     VALUES ({insert_vals})
            """
            self.execute(merge_sql)
            insert_chunks += 1
        insert_s = time.perf_counter() - t

        total_s = time.perf_counter() - t_start
        n_written = len(rows)
        rate = n_written / total_s if total_s > 0 else 0.0
        logger.info(
            "backfill_upsert table=%s input=%d written=%d skipped=%d "
            "overlaps=%d overlap_chunks=%d delete_stmt=%d insert_chunks=%d "
            "overlap_s=%.2f delete_s=%.2f insert_s=%.2f total_s=%.2f rows/s=%.0f",
            table, n_in, n_written, len(skipped), len(overlaps),
            overlap_chunks, delete_statements, insert_chunks,
            overlap_s, delete_s, insert_s, total_s, rate,
            extra={
                "op": "backfill", "table": table, "input": n_in,
                "written": n_written, "skipped": len(skipped),
                "overlaps": len(overlaps),
                "overlap_chunks": overlap_chunks,
                "delete_statements": delete_statements,
                "insert_chunks": insert_chunks,
                "overlap_s": overlap_s,
                "delete_s": delete_s, "insert_s": insert_s,
                "total_s": total_s, "rows_per_s": rate,
                "on_overlap": on_overlap,
            },
        )
        return {"written": n_written, "skipped": skipped, "overlaps": overlaps}

    # ---- read ----

    def fetch_current(
        self,
        table: str,
        key: str,
        ids: Sequence[str],
        *,
        chunk_size: int = _MAX_IN_CHUNK,
    ) -> dict[str, dict]:
        if not ids:
            logger.debug(
                "fetch_current table=%s skipped (empty)", table,
                extra={"op": "fetch_current", "table": table, "input": 0},
            )
            return {}
        t_start = time.perf_counter()
        out: dict[str, dict] = {}
        unique = list(set(ids))
        chunks = 0
        key_type = self._tm.text

        for chunk in self._chunk(unique, chunk_size):
            escaped = ", ".join(
                self._format(i, key_type) for i in chunk
            )
            sql = (
                f"SELECT * FROM {table} "
                f"WHERE {key} IN ({escaped}) AND valid_to IS NULL"
            )
            for row in self.query(sql):
                out[row[key]] = row
            chunks += 1

        total_s = time.perf_counter() - t_start
        logger.info(
            "fetch_current table=%s input=%d unique=%d fetched=%d chunks=%d "
            "total_s=%.2f rows/s=%.0f",
            table, len(ids), len(unique), len(out), chunks, total_s,
            len(out) / total_s if total_s > 0 else 0,
            extra={
                "op": "fetch_current", "table": table,
                "input": len(ids), "unique": len(unique),
                "fetched": len(out), "chunks": chunks,
                "total_s": total_s,
                "rows_per_s": len(out) / total_s if total_s > 0 else 0,
            },
        )
        return out

    def prune(
        self, table: str, retention_days: int | None, dry: bool = False
    ) -> int:
        if retention_days is None:
            return 0
        where = (
            "valid_to IS NOT NULL AND "
            f"valid_to < current_timestamp() - INTERVAL {retention_days} DAYS"
        )
        if dry:
            rows = self.query(
                f"SELECT count(*) AS n FROM {table} WHERE {where}"
            )
            return int(rows[0]["n"])
        self.execute(f"DELETE FROM {table} WHERE {where}")
        # Databricks doesn't surface DELETE row counts on the cursor; callers
        # get 0 (informational). Use `dry=True` for the count.
        return 0

    # ---- helpers ----

    @staticmethod
    def _escape_str(v: str) -> str:
        return str(v).replace("'", "''")

    @classmethod
    def _format(cls, v, sql_type: str | None) -> str:
        """Format a Python value as a SQL literal, type-aware."""
        if v is None:
            return "NULL"
        if isinstance(v, bool):
            return "TRUE" if v else "FALSE"
        if isinstance(v, (int, float)):
            return str(v)
        if isinstance(v, Decimal):
            return str(v)
        if isinstance(v, datetime):
            return f"CAST('{v.isoformat()}' AS TIMESTAMP_LTZ)"
        if isinstance(v, date):
            return f"CAST('{v.isoformat()}' AS DATE)"
        if isinstance(v, (bytes, bytearray)):
            return f"X'{v.hex()}'"
        if isinstance(v, list):
            if sql_type and sql_type.upper().startswith("ARRAY<"):
                return "array(" + ", ".join(
                    cls._format(x, None) for x in v
                ) + ")"
            # JSON-as-STRING (JSONB analogue). Encode as JSON text.
            s = json.dumps(v, default=str)
            return "'" + cls._escape_str(s) + "'"
        if isinstance(v, dict):
            s = json.dumps(v, default=str)
            return "'" + cls._escape_str(s) + "'"
        return "'" + cls._escape_str(str(v)) + "'"

    @classmethod
    def _values_clause(
        cls,
        rows: list[tuple],
        *,
        column_types: dict[str, str] | None = None,
        columns: list[str] | None = None,
    ) -> str:
        """Render ``(v1, v2), (v3, v4), ...`` for a VALUES clause."""
        out = []
        for row in rows:
            vals = []
            for i, v in enumerate(row):
                col = columns[i] if columns else None
                sql_type = (
                    column_types.get(col) if column_types and col else None
                )
                vals.append(cls._format(v, sql_type))
            out.append("(" + ", ".join(vals) + ")")
        return ", ".join(out)
