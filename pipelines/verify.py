"""Compare the replicated tables in SQL Server with the source tables in Postgres.

For every table: row count, and the sum of every numeric column (integers and decimals), computed
exactly in both databases. A missed, repeated or wrongly merged change shows up as a difference.
dlt's own columns (`_dlt_*`) are ignored.
"""

from decimal import Decimal
from typing import Any, Dict, List, Sequence

import dlt
import psycopg2
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.destinations.impl.mssql.configuration import MsSqlCredentials

NUMERIC_TYPES = ("smallint", "integer", "bigint", "numeric", "decimal")
QUANT = Decimal("0.0001")


def _pg_columns(cur, schema: str, table: str) -> List[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s AND data_type = ANY(%s) ORDER BY ordinal_position",
        (schema, table, list(NUMERIC_TYPES)),
    )
    return [r[0] for r in cur.fetchall()]


def pg_fingerprint(cur, schema: str, table_names: Sequence[str]) -> Dict[str, Dict[str, Any]]:
    """Row count and exact sum of every numeric column, per table, as strings (JSON-safe)."""
    out: Dict[str, Dict[str, Any]] = {}
    for table in table_names:
        cols = _pg_columns(cur, schema, table)
        sql = "SELECT count(*)" + "".join(f', COALESCE(SUM("{c}"::numeric), 0)' for c in cols)
        cur.execute(f'{sql} FROM "{schema}"."{table}"')
        vals = cur.fetchone()
        out[table] = {"rows": int(vals[0]), **{c: str(Decimal(v).quantize(QUANT)) for c, v in zip(cols, vals[1:])}}
    return out


def snapshot_loaded(dataset: str, table_names: Sequence[str]) -> bool:
    """True when every replicated table exists in the dataset's schema in SQL Server."""
    import pyodbc

    ms = dlt.secrets.get("destination.mssql.credentials", MsSqlCredentials)
    conn = pyodbc.connect(ms.to_odbc_dsn(), timeout=30)
    try:
        cur = conn.cursor()
        cur.execute("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ?", dataset)
        existing = {r[0] for r in cur.fetchall()}
    finally:
        conn.close()
    return set(table_names) <= existing


def verify_dataset(dataset: str, schema_name: str, table_names: Sequence[str]) -> Dict[str, Any]:
    import pyodbc

    pg = dlt.secrets.get("sources.pg_replication.credentials", ConnectionStringCredentials)
    ms = dlt.secrets.get("destination.mssql.credentials", MsSqlCredentials)

    pg_conn = psycopg2.connect(
        host=pg.host, port=pg.port or 5432, dbname=pg.database, user=pg.username,
        password=pg.password, connect_timeout=20, **dict(pg.query or {}),
    )
    ms_conn = pyodbc.connect(ms.to_odbc_dsn(), timeout=30)
    tables: Dict[str, Any] = {}
    try:
        pg_cur = pg_conn.cursor()
        ms_cur = ms_conn.cursor()
        for table in table_names:
            cols = _pg_columns(pg_cur, schema_name, table)
            pg_sql = "SELECT count(*)" + "".join(f', COALESCE(SUM("{c}"::numeric), 0)' for c in cols)
            pg_cur.execute(f'{pg_sql} FROM "{schema_name}"."{table}"')
            pg_vals = pg_cur.fetchone()

            ms_sql = "SELECT COUNT_BIG(*)" + "".join(
                f", COALESCE(SUM(CAST([{c}] AS decimal(38, 4))), 0)" for c in cols
            )
            try:
                ms_cur.execute(f"{ms_sql} FROM [{dataset}].[{table}]")
                ms_vals = ms_cur.fetchone()
            except pyodbc.Error as ex:
                tables[table] = {"match": False, "error": str(ex)[:200]}
                continue

            diffs = {}
            if int(pg_vals[0]) != int(ms_vals[0]):
                diffs["rows"] = {"postgres": int(pg_vals[0]), "mssql": int(ms_vals[0])}
            for i, col in enumerate(cols, start=1):
                a = Decimal(pg_vals[i]).quantize(QUANT)
                b = Decimal(ms_vals[i]).quantize(QUANT)
                if a != b:
                    diffs[col] = {"postgres": str(a), "mssql": str(b)}
            tables[table] = {"rows": int(pg_vals[0]), "match": not diffs, **({"diff": diffs} if diffs else {})}
    finally:
        pg_conn.close()
        ms_conn.close()

    return {"all_match": all(t["match"] for t in tables.values()), "tables": tables}
