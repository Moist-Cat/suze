import time
from datetime import datetime, timezone
from typing import Sequence

try:
    import sqlalchemy as sa
except ImportError:
    sa = None

from suze.meta.log import get_logger

logger = get_logger("suze.warehouse.postgres")

_MAX_PARAMS = 60_000


class PostgresWarehouse:
    EXTRA_FIELDS = {
        "valid_from": "TIMESTAMPTZ NOT NULL",
        "valid_to": "TIMESTAMPTZ",
        "_ingested_at": "TIMESTAMPTZ NOT NULL",
    }
    ENTITY_ID = "entity_id"
    ID_TYPE = "TEXT"
    MAX_PARAMS = _MAX_PARAMS

    def __init__(self, uri: str):
        if sa is None:
            raise ImportError(
                "pip install sqlalchemy # for suze.warehouse.PostgresWarehouse"
            )
        self.engine = sa.create_engine(
            uri,
            future=True,
            connect_args={
                "options": "-c statement_timeout=300000 -c work_mem=64MB",
            },
        )
        self._tables: dict[str, sa.Table] = {}

    def _get_table(self, table_name: str) -> sa.Table:
        tbl = self._tables.get(table_name)
        if tbl is None:
            t = time.perf_counter()
            tbl = sa.Table(table_name, sa.MetaData(), autoload_with=self.engine)
            self._tables[table_name] = tbl
            logger.debug(
                "reflected table=%s columns=%d reflect_s=%.3f",
                table_name, len(tbl.columns), time.perf_counter() - t,
                extra={"op": "reflect", "table": table_name,
                       "columns": len(tbl.columns),
                       "reflect_s": time.perf_counter() - t},
            )
        return tbl

    @staticmethod
    def _chunk(seq, size):
        for i in range(0, len(seq), size):
            yield seq[i : i + size]

    def add_metadata(self, columns: dict):
        columns = dict(columns)
        if "id" in columns:
            columns[self.ENTITY_ID] = columns.pop("id")
        return {
            self.ENTITY_ID: self.ID_TYPE,
            **{k: v for k, v in columns.items() if k != self.ENTITY_ID},
            **self.EXTRA_FIELDS,
        }

    def strip_metadata(self, row: dict | None):
        if row is None:
            return row
        row = row.copy()
        for column in self.EXTRA_FIELDS:
            if column in row:
                del row[column]
        if self.ENTITY_ID in row:
            row["id"] = row[self.ENTITY_ID]
            del row[self.ENTITY_ID]
        return row

    # ---- hub ----

    def ensure_hub_rows(self, table: str, key: str, ids: Sequence[str]) -> None:
        if not ids:
            logger.debug("ensure_hub_rows table=%s skipped (empty)", table,
                         extra={"op": "ensure_hub", "table": table, "input": 0})
            return
        t_start = time.perf_counter()
        unique = list(set(ids))
        tbl = self._get_table(table)
        chunks = 0
        with self.engine.begin() as conn:
            for chunk in self._chunk(unique, self.MAX_PARAMS):
                stmt = sa.dialects.postgresql.insert(tbl).values(
                    [{key: i} for i in chunk]
                )
                stmt = stmt.on_conflict_do_nothing(index_elements=[key])
                conn.execute(stmt)
                chunks += 1
        total_s = time.perf_counter() - t_start
        logger.info(
            "ensure_hub_rows table=%s input=%d unique=%d chunks=%d total_s=%.2f",
            table, len(ids), len(unique), chunks, total_s,
            extra={"op": "ensure_hub", "table": table, "input": len(ids),
                   "unique": len(unique), "chunks": chunks,
                   "total_s": total_s},
        )

    # ---- satellite upsert ----

    def upsert(self, table, primary_key, rows):
        if not rows:
            logger.debug("upsert table=%s skipped (empty)", table,
                         extra={"op": "upsert", "table": table, "rows": 0})
            return
        t_start = time.perf_counter()
        now = datetime.now(timezone.utc)
        tbl = self._get_table(table)

        t = time.perf_counter()
        to_insert = []
        for row in rows:
            r = dict(row)
            r.setdefault("valid_from", now)
            r.setdefault("valid_to", None)
            r["_ingested_at"] = now
            to_insert.append(r)
        prep_s = time.perf_counter() - t

        batch = max(1, self.MAX_PARAMS // max(1, len(tbl.columns)))
        n_rows = len(rows)
        close_chunks = 0
        insert_chunks = 0

        with self.engine.begin() as conn:
            # ---- 1. Bulk close previous versions ----
            t = time.perf_counter()
            if len(primary_key) == 1:
                key_col = primary_key[0]
                ids = list({row[key_col] for row in rows})
                for chunk in self._chunk(ids, self.MAX_PARAMS):
                    conn.execute(
                        tbl.update()
                        .where(tbl.c[key_col].in_(chunk))
                        .where(tbl.c["valid_to"].is_(None))
                        .values(valid_to=now)
                    )
                    close_chunks += 1
            else:
                for row in rows:
                    pred = sa.and_(
                        *[tbl.c[k] == row[k] for k in primary_key],
                        tbl.c["valid_to"].is_(None),
                    )
                    conn.execute(tbl.update().where(pred).values(valid_to=now))
                    close_chunks += 1
            close_s = time.perf_counter() - t

            # ---- 2. Multi-VALUES INSERT ----
            t = time.perf_counter()
            for chunk in self._chunk(to_insert, batch):
                conn.execute(tbl.insert(), chunk)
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
                "insert_batch_size": batch,
            },
        )

    # ---- backfill ----

    def backfill_upsert(
        self, table, columns, rows, *, on_overlap="fail", dry_run=False
    ):
        if on_overlap not in ("fail", "replace", "skip"):
            raise ValueError(
                f"on_overlap must be fail|replace|skip, got {on_overlap!r}"
            )
        if not rows:
            logger.debug("backfill_upsert table=%s skipped (empty)", table,
                         extra={"op": "backfill", "table": table, "rows": 0})
            return {"written": 0, "skipped": [], "overlaps": []}

        t_start = time.perf_counter()
        n_in = len(rows)
        overlap_chunks = 0
        delete_statements = 0
        insert_chunks = 0

        with self.engine.begin() as conn:
            t = time.perf_counter()
            conn.execute(
                sa.text("SELECT pg_advisory_xact_lock(:k)"),
                {"k": hash(table) & 0x7FFFFFFFFFFFFFFF},
            )
            lock_s = time.perf_counter() - t

            # ---- 1. Chunked overlap detection ----
            t = time.perf_counter()
            overlaps = []
            for chunk in self._chunk(rows, self.MAX_PARAMS // 3):
                overlap_sql = sa.text(
                    f"""
                    WITH incoming(entity_id, vf, vt) AS (
                        SELECT * FROM unnest(
                            :ids ::text[], :froms ::timestamptz[],
                            :tos ::timestamptz[]
                        )
                    )
                    SELECT i.entity_id,
                           i.vf AS new_from, i.vt AS new_to,
                           f.valid_from AS old_from, f.valid_to AS old_to
                    FROM incoming i
                    JOIN {table} f ON f.entity_id = i.entity_id
                      AND tstzrange(f.valid_from,
                                    COALESCE(f.valid_to, 'infinity'::timestamptz))
                          && tstzrange(i.vf, i.vt)
                    """
                )
                overlaps.extend(
                    dict(row._mapping)
                    for row in conn.execute(
                        overlap_sql,
                        {
                            "ids": [r["entity_id"] for r in chunk],
                            "froms": [r["valid_from"] for r in chunk],
                            "tos": [r["valid_to"] for r in chunk],
                        },
                    )
                )
                overlap_chunks += 1
            overlap_s = time.perf_counter() - t

            if overlaps and on_overlap == "fail":
                logger.error(
                    "backfill_upsert table=%s overlaps=%d on_overlap=fail",
                    table, len(overlaps),
                    extra={"op": "backfill", "table": table,
                           "overlaps": len(overlaps), "on_overlap": on_overlap},
                )
                raise RuntimeError(
                    f"{len(overlaps)} overlap(s) in {table}; "
                    f"first 5: {overlaps[:5]}"
                )

            if dry_run:
                total_s = time.perf_counter() - t_start
                logger.info(
                    "backfill_upsert table=%s DRY-RUN rows=%d overlaps=%d "
                    "lock_s=%.2f overlap_s=%.2f total_s=%.2f",
                    table, n_in, len(overlaps), lock_s, overlap_s, total_s,
                    extra={"op": "backfill", "table": table, "dry_run": True,
                           "rows": n_in, "overlaps": len(overlaps),
                           "overlap_chunks": overlap_chunks,
                           "lock_s": lock_s, "overlap_s": overlap_s,
                           "total_s": total_s},
                )
                return {
                    "written": len(rows), "skipped": [],
                    "overlaps": overlaps, "dry_run": True,
                }

            skipped = []
            if overlaps and on_overlap == "skip":
                pairs = {(o["entity_id"], o["new_from"]) for o in overlaps}
                skipped = [
                    r["entity_id"]
                    for r in rows
                    if (r["entity_id"], r["valid_from"]) in pairs
                ]
                rows = [
                    r
                    for r in rows
                    if (r["entity_id"], r["valid_from"]) not in pairs
                ]

            # ---- 2. Batch DELETE for replace ----
            t = time.perf_counter()
            if overlaps and on_overlap == "replace":
                pairs = [(o["entity_id"], o["old_from"]) for o in overlaps]
                for chunk in self._chunk(pairs, self.MAX_PARAMS // 2):
                    conn.execute(
                        sa.text(
                            f"""
                            DELETE FROM {table}
                            WHERE (entity_id, valid_from) IN (
                                SELECT * FROM unnest(
                                    :ids ::text[], :froms ::timestamptz[]
                                )
                            )
                            """
                        ),
                        {
                            "ids": [p[0] for p in chunk],
                            "froms": [p[1] for p in chunk],
                        },
                    )
                    delete_statements += 1
            delete_s = time.perf_counter() - t

            if not rows:
                total_s = time.perf_counter() - t_start
                logger.info(
                    "backfill_upsert table=%s nothing-to-write skipped=%d "
                    "overlaps=%d total_s=%.2f",
                    table, len(skipped), len(overlaps), total_s,
                    extra={"op": "backfill", "table": table,
                           "rows": 0, "skipped": len(skipped),
                           "overlaps": len(overlaps),
                           "delete_statements": delete_statements,
                           "delete_s": delete_s, "total_s": total_s},
                )
                return {"written": 0, "skipped": skipped, "overlaps": overlaps}

            # ---- 3. INSERT ... ON CONFLICT ----
            t = time.perf_counter()
            now = datetime.now(timezone.utc)
            to_insert = [{**r, "_ingested_at": now} for r in rows]
            tbl = self._get_table(table)
            batch = max(1, self.MAX_PARAMS // max(1, len(tbl.columns)))
            for chunk in self._chunk(to_insert, batch):
                stmt = sa.dialects.postgresql.insert(tbl).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["entity_id", "valid_from"],
                    set_={
                        **{
                            c: stmt.excluded[c]
                            for c in columns
                            if c not in ("entity_id", "valid_from")
                        },
                        "_ingested_at": now,
                    },
                )
                conn.execute(stmt)
                insert_chunks += 1
            insert_s = time.perf_counter() - t

        total_s = time.perf_counter() - t_start
        n_written = len(rows)
        rate = n_written / total_s if total_s > 0 else 0.0
        logger.info(
            "backfill_upsert table=%s input=%d written=%d skipped=%d overlaps=%d "
            "overlap_chunks=%d delete_stmt=%d insert_chunks=%d "
            "lock_s=%.2f overlap_s=%.2f delete_s=%.2f insert_s=%.2f "
            "total_s=%.2f rows/s=%.0f",
            table, n_in, n_written, len(skipped), len(overlaps),
            overlap_chunks, delete_statements, insert_chunks,
            lock_s, overlap_s, delete_s, insert_s, total_s, rate,
            extra={
                "op": "backfill", "table": table, "input": n_in,
                "written": n_written, "skipped": len(skipped),
                "overlaps": len(overlaps),
                "overlap_chunks": overlap_chunks,
                "delete_statements": delete_statements,
                "insert_chunks": insert_chunks,
                "lock_s": lock_s, "overlap_s": overlap_s,
                "delete_s": delete_s, "insert_s": insert_s,
                "total_s": total_s, "rows_per_s": rate,
                "insert_batch_size": batch,
                "on_overlap": on_overlap,
            },
        )
        return {"written": n_written, "skipped": skipped, "overlaps": overlaps}

    # ---- read ----

    def query(self, sql):
        with self.engine.begin() as conn:
            result = conn.execute(sa.text(sql))
            return [dict(row._mapping) for row in result]

    def execute(self, sql):
        with self.engine.begin() as conn:
            result = conn.execute(sa.text(sql))
        return result

    # ---- DDL ----

    def table_exists(self, table):
        with self.engine.begin() as conn:
            return sa.inspect(conn).has_table(table)

    def table_columns(self, table):
        with self.engine.begin() as conn:
            cols = sa.inspect(conn).get_columns(table)
            return {c["name"]: str(c["type"]) for c in cols}

    def create_table(self, table, columns, primary_key):
        cols = ",\n  ".join(f"{n} {t}" for n, t in columns.items())
        pk = ", ".join(primary_key)
        with self.engine.begin() as conn:
            conn.execute(
                sa.text(f"CREATE TABLE {table} (\n  {cols},\n  PRIMARY KEY ({pk})\n)")
            )

    def add_column(self, table, name, type_):
        with self.engine.begin() as conn:
            conn.execute(sa.text(f"ALTER TABLE {table} ADD COLUMN {name} {type_}"))

    def create_or_replace_view(self, name, sql):
        with self.engine.begin() as conn:
            conn.execute(sa.text(sql))

    def fetch_current(
        self, table: str, key: str, ids: Sequence[str], *, chunk_size: int = 10_000
    ) -> dict[str, dict]:
        if not ids:
            logger.debug("fetch_current table=%s skipped (empty)", table,
                         extra={"op": "fetch_current", "table": table, "input": 0})
            return {}
        t_start = time.perf_counter()
        sql = sa.text(
            f"SELECT * FROM {table} WHERE {key} = ANY(:ids) AND valid_to IS NULL"
        )
        out: dict[str, dict] = {}
        unique = list(set(ids))
        chunks = 0
        with self.engine.begin() as conn:
            for chunk in self._chunk(unique, chunk_size):
                for row in conn.execute(sql, {"ids": chunk}):
                    out[row._mapping[key]] = dict(row._mapping)
                chunks += 1
        total_s = time.perf_counter() - t_start
        logger.info(
            "fetch_current table=%s input=%d unique=%d fetched=%d chunks=%d "
            "total_s=%.2f rows/s=%.0f",
            table, len(ids), len(unique), len(out), chunks, total_s,
            len(out) / total_s if total_s > 0 else 0,
            extra={"op": "fetch_current", "table": table,
                   "input": len(ids), "unique": len(unique),
                   "fetched": len(out), "chunks": chunks,
                   "total_s": total_s,
                   "rows_per_s": len(out) / total_s if total_s > 0 else 0},
        )
        return out

    def prune(self, table: str, retention_days: int | None, dry: bool = False) -> int:
        if retention_days is None:
            return 0
        where = "valid_to IS NOT NULL " "AND valid_to < now() - INTERVAL '1 day'* :days"
        if dry:
            sql = f"SELECT count(*) FROM {table} WHERE {where}"
        else:
            sql = f"DELETE FROM {table} WHERE {where}"
        with self.engine.begin() as conn:
            result = conn.execute(sa.text(sql), {"days": retention_days})
            return result.scalar_one() if dry else result.rowcount

    def view_exists(self, name):
        with self.engine.begin() as conn:
            return sa.inspect(conn).has_table(name)
