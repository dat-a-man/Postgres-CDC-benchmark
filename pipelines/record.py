"""Record the benchmark workload once, so every run replays exactly the same data and changes.

`tpcc_record` (run once, after `tpcc_prepare`), writes to `gs://<bucket>/<prefix>/`:
1. creates a recording slot (`wal2json`) at the current end of the WAL;
2. `schema.json` and `start/<table>.csv.gz`: the starting data, read with COPY;
3. runs `[tpcc] run_count` go-tpc transactions;
4. `changes.sql.gz`: every committed change read from the slot, as SQL, one BEGIN ... COMMIT block
   per recorded transaction;
5. `receipt.json`: committed changes per table and action, and the fingerprints (row count and
   numeric sums per table) of the database before and after the changes;
6. drops the recording slot.

Rolled-back transactions never reach the slot, so the receipt counts committed changes only.
Every run then starts with `bench_reset` (load the start) and applies the changes with `bench_replay`.
"""

import gzip
import json
import os
import time
from decimal import Decimal
from typing import Any, Dict, List

import dlt
from dlt.hub import run

from pipelines.bench import TPCC_ALL_TABLES, bench_location, export_start
from pipelines.gcp import Gcp
from pipelines.tpcc import _pg_connect, _pg_creds, _run_go_tpc
from pipelines.verify import pg_fingerprint

RECORD_SLOT = "tpcc_record"
WORK_DIR = "/tmp/tpcc_record"


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _lit(value: Any, type_name: str) -> str:
    """A value as a typed SQL literal: the text form cast to the column's own type."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, (dict, list)):
        text = json.dumps(value)
    else:
        text = str(value)
    return "'" + text.replace("'", "''") + "'::" + type_name


def _where(identity: List[Dict[str, Any]]) -> str:
    return " AND ".join(f"{_ident(c['name'])} = {_lit(c['value'], c['type'])}" for c in identity)


def _to_sql(change: Dict[str, Any]) -> str:
    table = f"{_ident(change['schema'])}.{_ident(change['table'])}"
    action = change["action"]
    if action == "I":
        cols = change["columns"]
        names = ", ".join(_ident(c["name"]) for c in cols)
        values = ", ".join(_lit(c["value"], c["type"]) for c in cols)
        return f"INSERT INTO {table} ({names}) VALUES ({values});"
    if action == "U":
        sets = ", ".join(f"{_ident(c['name'])} = {_lit(c['value'], c['type'])}" for c in change["columns"])
        return f"UPDATE {table} SET {sets} WHERE {_where(change['identity'])};"
    if action == "D":
        return f"DELETE FROM {table} WHERE {_where(change['identity'])};"
    raise ValueError(f"unexpected wal2json action {action}")


def _drop_record_slot(cur) -> None:
    cur.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (RECORD_SLOT,))
    if cur.fetchone():
        cur.execute("SELECT pg_drop_replication_slot(%s)", (RECORD_SLOT,))


@run.job(expose={"tags": ["tpcc"]}, require={"static_egress_ips": True})
def tpcc_record() -> None:
    """Save the starting data, run the traffic once, and save the changes as replayable SQL."""
    loc = bench_location()
    creds = _pg_creds()
    gcp = Gcp()
    warehouses = int(dlt.config.get("tpcc.warehouses", int) or 1)
    count = int(dlt.config.get("tpcc.run_count", int) or 1000)
    threads = int(dlt.config.get("tpcc.threads", int) or 8)
    report: Dict[str, Any] = {
        "location": f"gs://{loc['bucket']}/{loc['prefix']}",
        "warehouses": warehouses, "transactions_requested": count, "threads": threads,
    }

    conn = _pg_connect(creds)
    conn.autocommit = True
    cur = conn.cursor()
    _drop_record_slot(cur)
    cur.execute("SELECT lsn FROM pg_create_logical_replication_slot(%s, 'wal2json')", (RECORD_SLOT,))
    report["slot_start_lsn"] = cur.fetchone()[0]
    try:
        # 1. starting data and its fingerprint (no traffic runs yet, so this is the slot's start)
        started = time.perf_counter()
        report["fingerprint_start"] = pg_fingerprint(cur, "public", TPCC_ALL_TABLES)
        report["start_csv_gz_bytes"] = export_start(conn, gcp, loc)["tables"]
        report["export_s"] = round(time.perf_counter() - started, 1)
        print(f"saved the starting data in {report['export_s']} s", flush=True)

        # 2. traffic
        report["traffic_s"] = round(
            _run_go_tpc(
                ["tpcc", "run", "--warehouses", str(warehouses), "-T", str(threads),
                 "--count", str(count), "--interval", "30s"],
                creds,
            ),
            1,
        )

        # 3. committed changes -> SQL
        os.makedirs(WORK_DIR, exist_ok=True)
        changes_path = os.path.join(WORK_DIR, "changes.sql.gz")
        counts: Dict[str, Dict[str, int]] = {}
        transactions = 0
        started = time.perf_counter()
        read_conn = _pg_connect(creds)  # named cursors need a transaction
        with read_conn, read_conn.cursor(name="wal2json") as rcur, gzip.open(changes_path, "wt") as out:
            rcur.itersize = 10000
            rcur.execute(
                "SELECT data FROM pg_logical_slot_peek_changes(%s, NULL, NULL,"
                " 'format-version', '2', 'include-transaction', 'true', 'include-typmod', 'true')",
                (RECORD_SLOT,),
            )
            for (data,) in rcur:
                change = json.loads(data, parse_float=Decimal)
                action = change["action"]
                if action == "B":
                    out.write("BEGIN;\n")
                elif action == "C":
                    out.write("COMMIT;\n")
                    transactions += 1
                elif action in ("I", "U", "D"):
                    out.write(_to_sql(change) + "\n")
                    per_table = counts.setdefault(change["table"], {"I": 0, "U": 0, "D": 0})
                    per_table[action] += 1
                # "M" (logical messages) and "T" (truncate) don't occur in this workload
        read_conn.close()
        report["convert_s"] = round(time.perf_counter() - started, 1)
        report["transactions_committed"] = transactions
        report["changes_per_table"] = counts
        replicated = {t: c for t, c in counts.items() if t != "history"}
        report["changes_replicated"] = {a: sum(c[a] for c in replicated.values()) for a in ("I", "U", "D")}
        report["changes_sql_gz_bytes"] = os.path.getsize(changes_path)

        # 4. receipt with the fingerprint after the changes
        report["fingerprint_after"] = pg_fingerprint(cur, "public", TPCC_ALL_TABLES)
        receipt_path = os.path.join(WORK_DIR, "receipt.json")
        with open(receipt_path, "w") as f:
            json.dump(report, f, indent=1, sort_keys=True)
        gcp.upload_file(loc["bucket"], f"{loc['prefix']}/changes.sql.gz", changes_path, "application/gzip")
        gcp.upload_file(loc["bucket"], f"{loc['prefix']}/receipt.json", receipt_path, "application/json")
    finally:
        _drop_record_slot(cur)
        conn.close()

    summary = {k: v for k, v in report.items() if not k.startswith("fingerprint")}
    print("TPCC_RECORD " + json.dumps(summary, sort_keys=True, default=str), flush=True)
