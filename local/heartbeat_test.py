"""Does the slot advance when only tables outside the publication change? (no heartbeat, #719)

Published table `pub_t` gets no changes; unpublished table `busy` gets ~200 MB of WAL. After each
`replication_resource` run, prints the slot's confirmed position and the WAL the slot holds back.
Changes are confirmed at the start of the next run, so the effect shows after the second run.

Run from benchmark/:  .venv/bin/python local/heartbeat_test.py
"""

import os
import shutil
import time
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
os.chdir(HERE)

PG = "postgresql://loader:loader@localhost:5432/cdc_src"
os.environ["SOURCES__PG_REPLICATION__CREDENTIALS"] = PG

import dlt
import psycopg2

from pg_replication import init_replication, replication_resource

SLOT, PUB = "slot_heartbeat", "pub_heartbeat"
PIPELINES_DIR = os.path.join(tempfile.gettempdir(), "dlt_heartbeat_test")


def pg(sql: str, fetch: bool = False):
    conn = psycopg2.connect(PG)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall() if fetch else None
    finally:
        conn.close()


def slot_state(label: str) -> None:
    row = pg(
        "SELECT confirmed_flush_lsn, restart_lsn, pg_current_wal_lsn(),"
        " pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))"
        f" FROM pg_replication_slots WHERE slot_name = '{SLOT}'",
        fetch=True,
    )[0]
    print(f"{label:<38} confirmed={row[0]}  restart={row[1]}  server={row[2]}  WAL held back={row[3]}")


def main() -> None:
    pg(
        f"SELECT pg_drop_replication_slot('{SLOT}') FROM pg_replication_slots WHERE slot_name='{SLOT}';"
        f"DROP PUBLICATION IF EXISTS {PUB}; DROP TABLE IF EXISTS pub_t; DROP TABLE IF EXISTS busy;"
        "CREATE TABLE pub_t (id int PRIMARY KEY, v text); INSERT INTO pub_t VALUES (1, 'x');"
        "CREATE TABLE busy (id bigserial PRIMARY KEY, payload text);"
    )
    shutil.rmtree(PIPELINES_DIR, ignore_errors=True)
    pipeline = dlt.pipeline(
        pipeline_name="heartbeat_test", destination="duckdb",
        dataset_name="hb", pipelines_dir=PIPELINES_DIR,
    )
    pipeline.run(init_replication(
        slot_name=SLOT, pub_name=PUB, schema_name="public", table_names=["pub_t"],
        credentials=PG, initial_snapshot="direct", reset=True,
    ))
    slot_state("after snapshot")

    for i in range(1, 4):
        # ~200 MB of WAL in a table outside the publication
        pg("INSERT INTO busy (payload) SELECT repeat('x', 1000) FROM generate_series(1, 150000)")
        slot_state(f"run {i}: after busy writes")
        pg("CHECKPOINT"); time.sleep(20)  # Postgres logs running transactions every 15 s
        pipeline.run(replication_resource(SLOT, PUB, credentials=PG))
        rows = pipeline.last_trace.last_normalize_info.row_counts if pipeline.last_trace.last_normalize_info else {}
        slot_state(f"run {i}: after replication run ({sum(v for k, v in rows.items() if not k.startswith('_dlt'))} rows)")

    pg(f"SELECT pg_drop_replication_slot('{SLOT}'); DROP PUBLICATION {PUB}; DROP TABLE busy; DROP TABLE pub_t;")


if __name__ == "__main__":
    main()
