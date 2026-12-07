"""Silver run log + watermark: table ops.silver_runs in the source Postgres.

Same idea as ops.ingest_runs for ingestion: each run records the newest landing
`updated_at` it processed, and the next run starts from there.
"""
from ..ingestion.ops import _conn


def ensure_table():
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE SCHEMA IF NOT EXISTS ops;
                CREATE TABLE IF NOT EXISTS ops.silver_runs (
                    run_pk          BIGSERIAL PRIMARY KEY,
                    entity          TEXT NOT NULL,
                    run_id          TEXT NOT NULL,
                    status          TEXT NOT NULL,        -- SUCCESS | FAILED
                    mode            TEXT,                 -- merge | full_refresh
                    rows_read       BIGINT,               -- landing rows in this batch
                    rows_inserted   BIGINT,
                    rows_updated    BIGINT,
                    watermark_value TIMESTAMP,            -- max landing updated_at processed
                    error           TEXT,
                    finished_at     TIMESTAMP DEFAULT now()
                );
                -- Delta version of the landing table this run saw. If landing has
                -- no new commit since, there is nothing to do and the run skips it.
                ALTER TABLE ops.silver_runs ADD COLUMN IF NOT EXISTS landing_version BIGINT;
                """
            )
        conn.commit()
    finally:
        conn.close()


def get_state(entity):
    """(watermark, landing_version) from previous SUCCESSFUL runs, or (None, None)."""
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT (SELECT MAX(watermark_value) FROM ops.silver_runs
                        WHERE entity = %(e)s AND status = 'SUCCESS'),
                       (SELECT landing_version FROM ops.silver_runs
                        WHERE entity = %(e)s AND status = 'SUCCESS'
                        ORDER BY run_pk DESC LIMIT 1)
                """,
                {"e": entity},
            )
            return cur.fetchone()
    finally:
        conn.close()


def record(entity, run_id, status, mode=None, rows_read=None, inserted=None,
           updated=None, watermark=None, landing_version=None, error=None):
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.silver_runs (entity, run_id, status, mode, rows_read,
                    rows_inserted, rows_updated, watermark_value, landing_version, error)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (entity, run_id, status, mode, rows_read, inserted, updated, watermark,
                 landing_version, error),
            )
        conn.commit()
    finally:
        conn.close()
