"""TPC-C workload jobs: load the starting data and generate traffic in Postgres with go-tpc.

The workload is derived from TPC-C (it is not an audited TPC-C result). go-tpc is downloaded from
its GitHub release at a pinned version and checked against the release checksums.

Settings in `[tpcc]` of config.toml:
- `warehouses`: size of the data. 1 warehouse is about 570k rows without `history`.
- `threads`: concurrent go-tpc clients.
- `run_count`: transactions per `tpcc_run`. About 17 row changes per transaction on average.

Jobs (run on dltHub, through the static egress IPs that Cloud SQL allows):
    uv run dlthub --non-interactive job run tpcc_prepare -f
    uv run dlthub --non-interactive job run tpcc_run -f

Both print one JSON line (`TPCC_PREPARE` / `TPCC_RUN`) with what Postgres reports, never passwords.
"""

import hashlib
import json
import os
import subprocess
import tarfile
import time
import urllib.request
from typing import Dict, List

import dlt
import psycopg2
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.hub import run

GO_TPC_VERSION = "1.0.12"
GO_TPC_BASE = f"https://github.com/pingcap/go-tpc/releases/download/v{GO_TPC_VERSION}"
GO_TPC_TARBALL = f"go-tpc_{GO_TPC_VERSION}_linux_amd64.tar.gz"
WORK_DIR = "/tmp/go-tpc"

REQUIRE = {"static_egress_ips": True}


def _pg_creds() -> ConnectionStringCredentials:
    return dlt.secrets.get("sources.pg_replication.credentials", ConnectionStringCredentials)


def _pg_connect(creds: ConnectionStringCredentials):
    return psycopg2.connect(
        host=creds.host,
        port=creds.port or 5432,
        dbname=creds.database,
        user=creds.username,
        password=creds.password,
        connect_timeout=20,
        **dict(creds.query or {}),
    )


def _go_tpc() -> str:
    """Download and verify go-tpc, return the path of the binary."""
    os.makedirs(WORK_DIR, exist_ok=True)
    binary = os.path.join(WORK_DIR, "go-tpc")
    if os.path.exists(binary):
        return binary
    tarball = os.path.join(WORK_DIR, GO_TPC_TARBALL)
    urllib.request.urlretrieve(f"{GO_TPC_BASE}/{GO_TPC_TARBALL}", tarball)
    checksums = urllib.request.urlopen(f"{GO_TPC_BASE}/checksums.txt", timeout=30).read().decode()
    expected = next(line.split()[0] for line in checksums.splitlines() if line.endswith(GO_TPC_TARBALL))
    actual = hashlib.sha256(open(tarball, "rb").read()).hexdigest()
    if actual != expected:
        raise RuntimeError(f"go-tpc checksum mismatch: {actual} != {expected}")
    with tarfile.open(tarball) as tar:
        tar.extract("go-tpc", WORK_DIR)
    os.chmod(binary, 0o755)
    return binary


def _go_tpc_args(creds: ConnectionStringCredentials) -> List[str]:
    sslmode = (creds.query or {}).get("sslmode", "require")
    return [
        "-d", "postgres",
        "-H", creds.host,
        "-P", str(creds.port or 5432),
        "-U", creds.username,
        "-p", creds.password,
        "-D", creds.database,
        "--conn-params", f"sslmode={sslmode}",
    ]


def _run_go_tpc(args: List[str], creds: ConnectionStringCredentials) -> float:
    """Run go-tpc and stream its progress lines as they come, never the command line (it holds
    the password)."""
    cmd = [_go_tpc()] + args + _go_tpc_args(creds)
    started = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    for line in proc.stdout:
        print(line.rstrip().replace(creds.password, "***"), flush=True)
    returncode = proc.wait()
    elapsed = time.perf_counter() - started
    if returncode != 0:
        raise RuntimeError(f"go-tpc {args[:2]} failed with exit code {returncode}")
    return elapsed


def _table_stats(cur) -> Dict[str, Dict[str, int]]:
    cur.execute(
        "SELECT relname, n_tup_ins, n_tup_upd, n_tup_del, n_live_tup"
        " FROM pg_stat_user_tables WHERE schemaname = 'public' ORDER BY relname"
    )
    return {r[0]: {"ins": r[1], "upd": r[2], "del": r[3], "live": r[4]} for r in cur.fetchall()}


@run.job(expose={"tags": ["tpcc"]}, require=REQUIRE)
def tpcc_prepare() -> None:
    """Drop and load the TPC-C tables with go-tpc, then report rows and primary keys per table."""
    creds = _pg_creds()
    warehouses = int(dlt.config.get("tpcc.warehouses", int) or 1)
    threads = int(dlt.config.get("tpcc.threads", int) or 4)

    elapsed = _run_go_tpc(
        ["tpcc", "prepare", "--warehouses", str(warehouses), "-T", str(threads), "--dropdata"], creds
    )

    conn = _pg_connect(creds)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(
            "SELECT c.relname, c.reltuples::bigint,"
            " EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p')"
            " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname"
        )
        tables = {}
        for name, _, has_pk in cur.fetchall():
            cur.execute(f'SELECT count(*) FROM public."{name}"')
            tables[name] = {"rows": cur.fetchone()[0], "primary_key": has_pk}
        cur.execute("SELECT pg_size_pretty(pg_database_size(current_database()))")
        db_size = cur.fetchone()[0]
    conn.close()

    print(
        "TPCC_PREPARE "
        + json.dumps(
            {"warehouses": warehouses, "threads": threads, "elapsed_s": round(elapsed, 1),
             "database_size": db_size, "tables": tables},
            sort_keys=True,
        ),
        flush=True,
    )


@run.job(expose={"tags": ["tpcc"]}, require=REQUIRE)
def tpcc_run() -> None:
    """Run a fixed number of TPC-C transactions and report the changes Postgres recorded."""
    creds = _pg_creds()
    warehouses = int(dlt.config.get("tpcc.warehouses", int) or 1)
    threads = int(dlt.config.get("tpcc.threads", int) or 4)
    count = int(dlt.config.get("tpcc.run_count", int) or 6000)

    conn = _pg_connect(creds)
    conn.autocommit = True
    with conn.cursor() as cur:
        before = _table_stats(cur)
        cur.execute("SELECT pg_current_wal_lsn()")
        lsn_before = cur.fetchone()[0]

    elapsed = _run_go_tpc(
        ["tpcc", "run", "--warehouses", str(warehouses), "-T", str(threads), "--count", str(count),
         "--interval", "30s"],
        creds,
    )
    time.sleep(3)  # let backends flush their table statistics

    with conn.cursor() as cur:
        after = _table_stats(cur)
        cur.execute("SELECT pg_current_wal_lsn(), pg_wal_lsn_diff(pg_current_wal_lsn(), %s)", (lsn_before,))
        lsn_after, wal_bytes = cur.fetchone()
    conn.close()

    changes = {}
    for table, a in after.items():
        b = before.get(table, {"ins": 0, "upd": 0, "del": 0})
        d = {k: a[k] - b[k] for k in ("ins", "upd", "del")}
        if any(d.values()):
            changes[table] = d
    totals = {k: sum(c[k] for c in changes.values()) for k in ("ins", "upd", "del")}
    print(
        "TPCC_RUN "
        + json.dumps(
            {"warehouses": warehouses, "threads": threads, "transactions": count,
             "elapsed_s": round(elapsed, 1), "wal_bytes": int(wal_bytes),
             "lsn_before": lsn_before, "lsn_after": lsn_after,
             "changes_total": totals, "changes_per_table": changes},
            sort_keys=True,
        ),
        flush=True,
    )
