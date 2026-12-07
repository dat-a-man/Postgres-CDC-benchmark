"""What pg_replication does when a replicated Postgres table changes its schema (SQL Server destination).

Runs against the local Docker databases of docker-compose.yml with setup c (pyarrow + ADBC parquet):
snapshot, then one schema change per step, each followed by a `replication_resource` run, printing
the SQL Server columns and rows after each step.

Run from benchmark/:  .venv/bin/python local/schema_change_test.py
"""

import os
import shutil
import sys
import tempfile
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
os.chdir(HERE)  # no .dlt config of the benchmark (Cloud SQL credentials) is picked up

import dlt
import psycopg2
import pyodbc

from pg_replication import init_replication, replication_resource

PG = "postgresql://loader:loader@localhost:5432/cdc_src"
# pg_replication 1.0.2: `get_pg_version(cur)` resolves credentials from config even when given a
# cursor, so explicit `credentials=` alone fails. Provide them through config as well.
os.environ["SOURCES__PG_REPLICATION__CREDENTIALS"] = PG
MSSQL = "mssql://sa:Local_Test_Pass1@localhost:1433/cdc_dst?TrustServerCertificate=yes"
ODBC = (
    "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost,1433;DATABASE=cdc_dst;"
    "UID=sa;PWD=Local_Test_Pass1;TrustServerCertificate=yes"
)
SLOT, PUB, DATASET, TABLE = "slot_schema_test", "pub_schema_test", "schema_test", "t"
BACKEND, FORMAT = "pyarrow", "parquet"
PIPELINES_DIR = os.path.join(tempfile.gettempdir(), "dlt_schema_change_test")


def pg(sql: str) -> None:
    with psycopg2.connect(PG) as conn, conn.cursor() as cur:
        cur.execute(sql)
    conn.close()


def ms(sql: str, fetch: bool = False):
    conn = pyodbc.connect(ODBC, autocommit=True)
    try:
        cur = conn.execute(sql)
        return cur.fetchall() if fetch else None
    finally:
        conn.close()


def show(title: str) -> None:
    cols = ms(
        "SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale"
        f" FROM information_schema.columns WHERE table_schema='{DATASET}' AND table_name='{TABLE}'"
        " ORDER BY ordinal_position",
        fetch=True,
    )
    names = [c[0] for c in cols if not c[0].startswith("_dlt")]
    fmt = []
    for c in cols:
        if c[0].startswith("_dlt"):
            continue
        t = c[1]
        if c[2] is not None:
            t += f"({'max' if c[2] == -1 else c[2]})"
        elif c[1] in ("decimal", "numeric"):
            t += f"({c[3]},{c[4]})"
        fmt.append(f"{c[0]} {t}")
    print(f"\n=== {title}")
    print("SQL Server columns:", ", ".join(fmt))
    rows = ms(f"SELECT {', '.join(names)} FROM {DATASET}.{TABLE} ORDER BY id", fetch=True)
    for r in rows:
        print("  ", dict(zip(names, r)))


def run(pipeline, **kwargs):
    data = replication_resource(SLOT, PUB, credentials=PG, backend=BACKEND, **kwargs)
    info = pipeline.run(data, loader_file_format=FORMAT)
    counts = {k: v for k, v in pipeline.last_trace.last_normalize_info.row_counts.items() if not k.startswith("_dlt")}
    print("rows normalized:", counts)
    return info


def step(pipeline, title: str, sql: str, **kwargs) -> bool:
    print(f"\n----- {title}\nPostgres: {sql}")
    pg(sql)
    try:
        run(pipeline, **kwargs)
    except Exception as e:
        cause = e
        while cause.__cause__ is not None or cause.__context__ is not None:
            cause = cause.__cause__ or cause.__context__
        print(f"RUN FAILED: {type(cause).__name__}: {cause}")
        show(f"{title} (after the failed run)")
        return False
    show(title)
    return True


def main() -> None:
    # fresh start: Postgres table, slot, publication, SQL Server schemas, local pipeline state
    pg(
        f"SELECT pg_drop_replication_slot('{SLOT}') FROM pg_replication_slots WHERE slot_name='{SLOT}';"
        f"DROP PUBLICATION IF EXISTS {PUB}; DROP TABLE IF EXISTS {TABLE};"
        f"CREATE TABLE {TABLE} (id int PRIMARY KEY, name varchar(5), qty int, note text, flag boolean);"
        f"INSERT INTO {TABLE} VALUES (1,'a',10,'n1',true),(2,'b',20,'n2',false),(3,'c',30,'n3',true),(4,'d',40,'n4',false);"
    )
    for schema in (f"{DATASET}_staging", DATASET):
        tables = ms(f"SELECT table_name FROM information_schema.tables WHERE table_schema='{schema}'", fetch=True)
        for (t,) in tables:
            ms(f"DROP TABLE [{schema}].[{t}]")
        ms(f"IF SCHEMA_ID('{schema}') IS NOT NULL EXEC('DROP SCHEMA [{schema}]')")
    shutil.rmtree(PIPELINES_DIR, ignore_errors=True)

    pipeline = dlt.pipeline(
        pipeline_name="schema_change_test",
        destination=dlt.destinations.mssql(credentials=MSSQL),
        dataset_name=DATASET,
        pipelines_dir=PIPELINES_DIR,
    )

    snapshot = init_replication(
        slot_name=SLOT, pub_name=PUB, schema_name="public", table_names=[TABLE],
        credentials=PG, backend=BACKEND, initial_snapshot="direct", reset=True,
    )
    pipeline.run(snapshot, loader_file_format=FORMAT)
    show("0. snapshot")

    step(pipeline, "1. ADD COLUMN with a DEFAULT, then update row 1",
         f"ALTER TABLE {TABLE} ADD COLUMN status text DEFAULT 'new'; UPDATE {TABLE} SET qty = 11 WHERE id = 1;")

    step(pipeline, "2. widen varchar(5) to varchar(50), insert a long name",
         f"ALTER TABLE {TABLE} ALTER COLUMN name TYPE varchar(50); INSERT INTO {TABLE} (id, name, qty) VALUES (5, 'a much longer name', 50);")

    step(pipeline, "3. RENAME COLUMN note to remark, update row 2",
         f"ALTER TABLE {TABLE} RENAME COLUMN note TO remark; UPDATE {TABLE} SET remark = 'r2' WHERE id = 2;")

    step(pipeline, "4. DROP COLUMN flag, update row 3",
         f"ALTER TABLE {TABLE} DROP COLUMN flag; UPDATE {TABLE} SET qty = 33 WHERE id = 3;")

    step(pipeline, "5. schema change inside one transaction (update, ADD COLUMN, update, insert)",
         f"BEGIN; UPDATE {TABLE} SET qty = 34 WHERE id = 3; ALTER TABLE {TABLE} ADD COLUMN extra int;"
         f" UPDATE {TABLE} SET extra = 5 WHERE id = 3; INSERT INTO {TABLE} (id, name, qty, extra) VALUES (6, 'f', 60, 6); COMMIT;")

    ok = step(pipeline, "6. int to numeric(10,2), update row 4 to 4.5",
              f"ALTER TABLE {TABLE} ALTER COLUMN qty TYPE numeric(10,2); UPDATE {TABLE} SET qty = 4.5 WHERE id = 4;")

    if not ok:
        print("\n----- 7. the fix from the error message: alter the destination column, drop the staging table,"
              " pass `columns`")
        ms(f"ALTER TABLE {DATASET}.{TABLE} ALTER COLUMN qty decimal(10,2)")
        ms(f"IF OBJECT_ID('{DATASET}_staging.{TABLE}') IS NOT NULL DROP TABLE {DATASET}_staging.{TABLE}")
        try:
            run(pipeline, columns={TABLE: {"qty": {"data_type": "decimal", "precision": 10, "scale": 2}}})
            show("7. after the fix")
        except Exception:
            traceback.print_exc()
            show("7. fix failed")


if __name__ == "__main__":
    main()
