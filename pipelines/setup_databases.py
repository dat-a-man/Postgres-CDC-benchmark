"""Create the benchmark databases and check that Postgres is ready for CDC.

Uses the credentials in `[sources.pg_replication.credentials]` and `[destination.mssql.credentials]`:
- Postgres: connects to the `postgres` maintenance database and creates the database named in the
  credentials (e.g. `tpcc`) if it does not exist.
- SQL Server: connects to `master` and creates the database named in the credentials
  (e.g. `cdc_bench`) if it does not exist.

Then reports what CDC needs from Postgres: the server version, `wal_level` (must be `logical`, set
with the Cloud SQL flag `cloudsql.logical_decoding`), slot and WAL sender limits, and whether the
user has the REPLICATION attribute (granted to the connecting user if missing). Nothing else is
changed besides creating the two databases. Passwords are never printed.

Runs on dltHub, through the workspace's static egress IPs that Cloud SQL allows:
    uv run dlthub --non-interactive job run setup_databases -f
"""

import json

import dlt
import psycopg2
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.destinations.impl.mssql.configuration import MsSqlCredentials
from dlt.hub import run


def _setup_postgres() -> dict:
    creds = dlt.secrets.get("sources.pg_replication.credentials", ConnectionStringCredentials)
    target_db = creds.database
    report: dict = {"host": creds.host, "database": target_db}

    query = dict(creds.query or {})
    conn = psycopg2.connect(
        host=creds.host,
        port=creds.port or 5432,
        dbname="postgres",
        user=creds.username,
        password=creds.password,
        connect_timeout=20,
        **query,
    )
    # CREATE DATABASE can't run inside a transaction. `with conn:` would open one even in
    # autocommit mode (psycopg2 >= 2.9), so only the cursor is used as a context manager.
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
        if cur.fetchone():
            report["database_action"] = "already existed"
        else:
            cur.execute(f'CREATE DATABASE "{target_db}"')
            report["database_action"] = "created"

        cur.execute("SHOW server_version")
        report["server_version"] = cur.fetchone()[0]
        for setting in ("wal_level", "max_replication_slots", "max_wal_senders", "max_slot_wal_keep_size"):
            try:
                cur.execute(f"SHOW {setting}")
                report[setting] = cur.fetchone()[0]
            except psycopg2.Error as ex:
                report[setting] = f"unavailable: {ex.pgcode}"
        cur.execute(
            "SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = current_user"
        )
        replication, superuser = cur.fetchone()
        if not replication:
            # CDC needs the REPLICATION attribute to create and read replication slots.
            try:
                cur.execute("ALTER ROLE CURRENT_USER WITH REPLICATION")
                cur.execute("SELECT rolreplication FROM pg_roles WHERE rolname = current_user")
                replication = cur.fetchone()[0]
                report["replication_action"] = "granted" if replication else "grant had no effect"
            except psycopg2.Error as ex:
                report["replication_action"] = f"grant failed: {str(ex).strip()[:300]}"
        report["user_has_replication"] = replication
        report["user_is_superuser"] = superuser
    conn.close()

    report["ready_for_cdc"] = report.get("wal_level") == "logical" and report["user_has_replication"]
    return report


def _setup_mssql() -> dict:
    import pyodbc

    creds = dlt.secrets.get("destination.mssql.credentials", MsSqlCredentials)
    target_db = creds.database
    report: dict = {"host": creds.host, "database": target_db}

    master = MsSqlCredentials()
    for field in ("host", "port", "username", "password", "driver", "query", "connect_timeout"):
        setattr(master, field, getattr(creds, field))
    master.database = "master"

    conn = pyodbc.connect(master.to_odbc_dsn(), autocommit=True, timeout=30)
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM sys.databases WHERE name = ?", target_db)
    if cur.fetchone():
        report["database_action"] = "already existed"
    else:
        cur.execute(f"CREATE DATABASE [{target_db}]")
        report["database_action"] = "created"
    cur.execute("SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(64)), CAST(SERVERPROPERTY('Edition') AS nvarchar(128))")
    version, edition = cur.fetchone()
    report["server_version"] = version
    report["edition"] = edition
    conn.close()
    return report


def _safe(fn) -> dict:
    try:
        return fn()
    except Exception as ex:  # report the failure without credentials
        return {"error": f"{type(ex).__name__}: {str(ex)[:400]}"}


@run.job(expose={"tags": ["setup"]}, require={"static_egress_ips": True})
def setup_databases() -> None:
    """Create the Postgres and SQL Server databases and report CDC readiness."""
    result = {"postgres": _safe(_setup_postgres), "mssql": _safe(_setup_mssql)}
    print("SETUP_DATABASES " + json.dumps(result, sort_keys=True, default=str), flush=True)
