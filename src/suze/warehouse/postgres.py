from datetime import datetime, timezone
from typing import Sequence

try:
    import sqlalchemy as sa
except ImportError:
    sa = None

from suze.meta.log import get_logger

logger = get_logger("suze.warehouse.postgres")

# PostgreSQL bind-parameter ceiling is 65535 (int16). Keep a small margin.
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
        self.engine = sa.create_engine(uri, future=True)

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
        """
        Drop extra columns and reset index.
        Also removes private fields.
        """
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
            return
        stmt = sa.text(
            f"INSERT INTO {table} ({key}) VALUES (:v) "
            f"ON CONFLICT ({key}) DO NOTHING"
        )
        unique = list(set(ids))  # ON CONFLICT DO NOTHING => idempotent per chunk
        # 1 bind param per row.
        with self.engine.begin() as conn:
            for chunk in self._chunk(unique, self.MAX_PARAMS):
                conn.execute(stmt, [{"v": i} for i in chunk])

    # ---- satellite upsert (row-level history) ----
    def upsert(self, table, primary_key, rows):
        if not rows:
            return
        now = datetime.now(timezone.utc)
        tbl = sa.Table(table, sa.MetaData(), autoload_with=self.engine)

        to_insert = []
        for row in rows:
            r = dict(row)
            r.setdefault("valid_from", now)
            r.setdefault("valid_to", None)
            r["_ingested_at"] = now
            to_insert.append(r)

        # len(tbl.columns) bind params per row; chunk the VALUES list.
        batch = max(1, self.MAX_PARAMS // max(1, len(tbl.columns)))

        with self.engine.begin() as conn:
            # 1. Close previous versions. Idempotent (valid_to IS NULL guard).
            for row in rows:
                pred = sa.and_(
                    *[tbl.c[k] == row[k] for k in primary_key],
                    tbl.c["valid_to"].is_(None),
                )
                conn.execute(tbl.update().where(pred).values(valid_to=now))

            # 2. Insert new versions in chunks.
            for chunk in self._chunk(to_insert, batch):
                conn.execute(tbl.insert(), chunk)

    def backfill_upsert(
        self, table, columns, rows, *, on_overlap="fail", dry_run=False
    ):
        if on_overlap not in ("fail", "replace", "skip"):
            raise ValueError(
                f"on_overlap must be fail|replace|skip, got {on_overlap!r}"
            )

        with self.engine.begin() as conn:
            conn.execute(
                sa.text("SELECT pg_advisory_xact_lock(:k)"),
                {"k": hash(table) & 0x7FFFFFFFFFFFFFFF},
            )

            # 1. Overlap detection (single statement, 3 params via unnest).
            ids = [r["entity_id"] for r in rows]
            froms = [r["valid_from"] for r in rows]
            tos = [r["valid_to"] for r in rows]
            # sqlalchemy parser does not support :ids::text[] (no spaces)
            overlap_sql = sa.text(
                f"""
                WITH incoming(entity_id, vf, vt) AS (
                    SELECT * FROM unnest(
                        :ids ::text[], :froms ::timestamptz[], :tos ::timestamptz[]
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
            overlaps = [
                dict(row._mapping)
                for row in conn.execute(
                    overlap_sql, {"ids": ids, "froms": froms, "tos": tos}
                )
            ]

            if overlaps and on_overlap == "fail":
                sample = overlaps[:5]
                raise RuntimeError(
                    f"{len(overlaps)} overlap(s) in {table}; first 5: {sample}. "
                    f"Pass on_overlap='replace' or 'skip' to resolve."
                )

            if dry_run:
                return {
                    "written": len(rows),
                    "skipped": [],
                    "overlaps": overlaps,
                    "dry_run": True,
                }

            skipped = []
            if overlaps and on_overlap == "skip":
                overlap_pairs = {(o["entity_id"], o["new_from"]) for o in overlaps}
                # NOTE: capture skipped *before* filtering rows.
                skipped = [
                    r["entity_id"]
                    for r in rows
                    if (r["entity_id"], r["valid_from"]) in overlap_pairs
                ]
                rows = [
                    r
                    for r in rows
                    if (r["entity_id"], r["valid_from"]) not in overlap_pairs
                ]

            if overlaps and on_overlap == "replace":
                for o in overlaps:
                    conn.execute(
                        sa.text(
                            f"DELETE FROM {table} "
                            f"WHERE entity_id = :id AND valid_from = :vf"
                        ),
                        {"id": o["entity_id"], "vf": o["old_from"]},
                    )

            if not rows:
                return {"written": 0, "skipped": skipped, "overlaps": overlaps}

            # 2. Upsert in chunks. Idempotent on (entity_id, valid_from),
            #    so a partial batch that rolls back is safe to retry.
            now = datetime.now(timezone.utc)
            to_insert = [{**r, "_ingested_at": now} for r in rows]
            tbl = sa.Table(table, sa.MetaData(), autoload_with=self.engine)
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

        return {"written": len(rows), "skipped": skipped, "overlaps": overlaps}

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
        self, table: str, key: str, ids: Sequence[str]
    ) -> dict[str, dict]:
        if not ids:
            return {}
        sql = f"SELECT * FROM {table} WHERE {key} = ANY(:ids) AND valid_to IS NULL"
        with self.engine.begin() as conn:
            return {
                row._mapping[key]: dict(row._mapping)
                for row in conn.execute(sa.text(sql), {"ids": list(ids)})
            }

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
        # does this even work?
        with self.engine.begin() as conn:
            return sa.inspect(conn).has_table(name, schema=None, kind="view")
