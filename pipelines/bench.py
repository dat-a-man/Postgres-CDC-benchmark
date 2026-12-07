"""Fresh start for every benchmark run, from the recorded workload in the bucket.

The bucket holds, under `gs://<bucket>/<prefix>/`:
- `schema.json`: CREATE TABLE statements, and the primary keys and indexes to add after loading
- `start/<table>.csv.gz`: the starting data of every TPC-C table
- `changes.sql.gz`: the recorded committed changes, one BEGIN ... COMMIT block per transaction
- `receipt.json`: committed changes per table, and the fingerprints before and after the changes

`bench_reset` (start of every run):
1. drops the benchmark's replication slots and publications in Postgres
2. drops every benchmark schema (`cdc_*`, including `*_staging`) in SQL Server
3. drops the `tpcc` database and creates it new, creates the tables, bulk-loads the CSVs (COPY),
   adds primary keys and indexes, runs ANALYZE
4. checks that Postgres matches the receipt's start fingerprint

`bench_replay` (after the snapshot): applies `changes.sql.gz` to Postgres and checks that Postgres
matches the receipt's end fingerprint.

Both print one JSON line (`BENCH_RESET` / `BENCH_REPLAY`). A failed check fails the job.
"""

import gzip
import json
import os
import time
from typing import Any, Dict, List

import dlt
import psycopg2
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.destinations.impl.mssql.configuration import MsSqlCredentials
from dlt.hub import run

from pipelines.cleanup import drop_benchmark_slots
from pipelines.gcp import Gcp
from pipelines.verify import pg_fingerprint

TPCC_ALL_TABLES = [
    "warehouse", "district", "customer", "history", "new_order", "orders", "order_line", "item", "stock",
]
WORK_DIR = "/tmp/bench"
REPLAY_TRANSACTIONS_PER_ROUND_TRIP = 200
REQUIRE = {"static_egress_ips": True}


def bench_location() -> Dict[str, str]:
    return {
        "bucket": dlt.config.get("bench.bucket", str),
        "prefix": dlt.config.get("bench.prefix", str),
    }


def pg_connect(dbname: str = None):
    creds = dlt.secrets.get("sources.pg_replication.credentials", ConnectionStringCredentials)
    return psycopg2.connect(
        host=creds.host, port=creds.port or 5432, dbname=dbname or creds.database, user=creds.username,
        password=creds.password, connect_timeout=20, **dict(creds.query or {}),
    ), creds


# ---- writing the starting data (used once by tpcc_record) ----

def table_schema(cur, schema: str, table: str) -> Dict[str, Any]:
    """CREATE TABLE without constraints, plus the statements that add the primary key and indexes."""
    cur.execute(
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull"
        " FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
        (schema, table),
    )
    cols = [f'"{name}" {typ}{" NOT NULL" if notnull else ""}' for name, typ, notnull in cur.fetchall()]
    create = f'CREATE TABLE "{schema}"."{table}" (\n  ' + ",\n  ".join(cols) + "\n)"
    cur.execute(
        "SELECT conname, pg_get_constraintdef(k.oid) FROM pg_constraint k"
        " JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = %s AND c.relname = %s AND k.contype IN ('p', 'u') ORDER BY k.contype",
        (schema, table),
    )
    constraints = cur.fetchall()
    post = [f'ALTER TABLE "{schema}"."{table}" ADD CONSTRAINT "{name}" {d}' for name, d in constraints]
    cur.execute(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = %s"
        " AND indexname NOT IN (SELECT conname FROM pg_constraint WHERE contype IN ('p', 'u'))",
        (schema, table),
    )
    post += [r[0] for r in cur.fetchall()]
    return {"create": create, "post_load": post}


def export_start(conn, gcp: Gcp, loc: Dict[str, str]) -> Dict[str, Any]:
    """Write schema.json and start/<table>.csv.gz for every TPC-C table to the bucket."""
    os.makedirs(WORK_DIR, exist_ok=True)
    report: Dict[str, Any] = {"tables": {}}
    schema = {}
    with conn.cursor() as cur:
        for table in TPCC_ALL_TABLES:
            schema[table] = table_schema(cur, "public", table)
            path = os.path.join(WORK_DIR, f"{table}.csv.gz")
            with gzip.open(path, "wb") as f:
                cur.copy_expert(f'COPY "public"."{table}" TO STDOUT WITH (FORMAT csv)', f)
            gcp.upload_file(loc["bucket"], f"{loc['prefix']}/start/{table}.csv.gz", path, "application/gzip")
            report["tables"][table] = os.path.getsize(path)
            os.remove(path)
    schema_path = os.path.join(WORK_DIR, "schema.json")
    with open(schema_path, "w") as f:
        json.dump(schema, f, indent=1)
    gcp.upload_file(loc["bucket"], f"{loc['prefix']}/schema.json", schema_path, "application/json")
    return report


# ---- fresh start of every run ----

def _drop_benchmark_schemas_mssql() -> List[str]:
    """Drop every table and view in the `cdc_*` schemas, then the schemas themselves."""
    import pyodbc

    ms = dlt.secrets.get("destination.mssql.credentials", MsSqlCredentials)
    conn = pyodbc.connect(ms.to_odbc_dsn(), autocommit=True, timeout=30)
    cur = conn.cursor()
    cur.execute("SELECT name FROM sys.schemas WHERE name LIKE 'cdc[_]%'")
    schemas = [r[0] for r in cur.fetchall()]
    for schema in schemas:
        cur.execute(
            "SELECT o.name, o.type FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id"
            " WHERE s.name = ? AND o.type IN ('U', 'V')",
            schema,
        )
        for name, typ in cur.fetchall():
            kind = "VIEW" if typ.strip() == "V" else "TABLE"
            cur.execute(f"DROP {kind} [{schema}].[{name}]")
        cur.execute(f"DROP SCHEMA [{schema}]")
    conn.close()
    return schemas


def _recreate_database(creds) -> None:
    admin, _ = pg_connect("postgres")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{creds.database}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{creds.database}"')
    admin.close()


def _download(gcp: Gcp, loc: Dict[str, str], name: str, path: str) -> str:
    return gcp.download_file(loc["bucket"], f"{loc['prefix']}/{name}", path)


def _receipt(gcp: Gcp, loc: Dict[str, str]) -> Dict[str, Any]:
    return json.loads(gcp.download_text(loc["bucket"], f"{loc['prefix']}/receipt.json"))


def _compare(current: Dict[str, Any], expected: Dict[str, Any]) -> Dict[str, Any]:
    diffs = {}
    for table, values in expected.items():
        got = current.get(table, {})
        d = {k: {"expected": v, "current": got.get(k)} for k, v in values.items() if got.get(k) != v}
        if d:
            diffs[table] = d
    return diffs


@run.job(expose={"tags": ["bench"]}, require=REQUIRE)
def bench_reset() -> None:
    """Fresh start: drop slots, SQL Server benchmark schemas and the tpcc database, then reload."""
    loc = bench_location()
    gcp = Gcp()
    os.makedirs(WORK_DIR, exist_ok=True)
    report: Dict[str, Any] = {"location": f"gs://{loc['bucket']}/{loc['prefix']}"}
    started = time.perf_counter()

    conn, creds = pg_connect()
    conn.autocommit = True
    report["slots_dropped"] = drop_benchmark_slots(conn)
    conn.close()
    report["mssql_schemas_dropped"] = _drop_benchmark_schemas_mssql()
    _recreate_database(creds)

    schema = json.loads(gcp.download_text(loc["bucket"], f"{loc['prefix']}/schema.json"))
    conn, _ = pg_connect()
    conn.autocommit = True
    with conn.cursor() as cur:
        for table in TPCC_ALL_TABLES:
            cur.execute(schema[table]["create"])
        for table in TPCC_ALL_TABLES:
            path = _download(gcp, loc, f"start/{table}.csv.gz", os.path.join(WORK_DIR, f"{table}.csv.gz"))
            with gzip.open(path, "rb") as f:
                cur.copy_expert(f'COPY "public"."{table}" FROM STDIN WITH (FORMAT csv)', f)
            os.remove(path)
        for table in TPCC_ALL_TABLES:
            for stmt in schema[table]["post_load"]:
                cur.execute(stmt)
        cur.execute("ANALYZE")
        cur.execute("SELECT pg_stat_reset()")
        current = pg_fingerprint(cur, "public", TPCC_ALL_TABLES)
    conn.close()

    diffs = _compare(current, _receipt(gcp, loc)["fingerprint_start"])
    report["reset_s"] = round(time.perf_counter() - started, 1)
    report["rows"] = {t: v["rows"] for t, v in current.items()}
    report["matches_start_fingerprint"] = not diffs
    print("BENCH_RESET " + json.dumps(report, sort_keys=True), flush=True)
    if diffs:
        raise RuntimeError(f"Postgres does not match the start fingerprint: {json.dumps(diffs)[:1000]}")


@run.job(expose={"tags": ["bench"]}, require=REQUIRE)
def bench_replay() -> None:
    """Apply the recorded changes to Postgres, keeping every recorded transaction as one transaction."""
    loc = bench_location()
    gcp = Gcp()
    os.makedirs(WORK_DIR, exist_ok=True)
    path = _download(gcp, loc, "changes.sql.gz", os.path.join(WORK_DIR, "changes.sql.gz"))

    conn, _ = pg_connect()
    conn.autocommit = True  # each BEGIN ... COMMIT block in the file is its own transaction
    started = time.perf_counter()
    transactions = 0
    batch: List[str] = []
    in_batch = 0
    with conn.cursor() as cur, gzip.open(path, "rt") as f:
        for line in f:
            batch.append(line)
            if line.startswith("COMMIT;"):
                transactions += 1
                in_batch += 1
                if in_batch >= REPLAY_TRANSACTIONS_PER_ROUND_TRIP:
                    cur.execute("".join(batch))
                    batch, in_batch = [], 0
        if batch:
            cur.execute("".join(batch))
        replay_s = time.perf_counter() - started
        cur.execute("SELECT pg_current_wal_lsn()")
        lsn_after = cur.fetchone()[0]
        current = pg_fingerprint(cur, "public", TPCC_ALL_TABLES)
    conn.close()

    diffs = _compare(current, _receipt(gcp, loc)["fingerprint_after"])
    report = {
        "transactions": transactions,
        "replay_s": round(replay_s, 1),
        "lsn_after": lsn_after,
        "matches_end_fingerprint": not diffs,
    }
    print("BENCH_REPLAY " + json.dumps(report, sort_keys=True), flush=True)
    if diffs:
        raise RuntimeError(f"Postgres does not match the end fingerprint: {json.dumps(diffs)[:1000]}")
