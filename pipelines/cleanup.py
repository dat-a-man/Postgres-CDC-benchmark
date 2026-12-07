"""Drop the benchmark's replication slots and publications in Postgres.

A slot keeps every WAL segment after its position until it is dropped, so a slot left behind after a
run makes the WAL grow until the disk is full. This job drops the slots `slot_<setup><repeat>` (and
the recording slot `tpcc_record`) and the publications `pub_<setup><repeat>` that exist. A slot in
use by a running job is not dropped and is reported instead. SQL Server is not touched.

    uv run dlthub --non-interactive job run cdc_cleanup -f
"""

import json
from typing import Any, Dict

import dlt
import psycopg2
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.hub import run

SLOTS = [f"slot_{s}{r}" for r in (1, 2, 3) for s in "abc"] + ["tpcc_record"]
PUBS = [f"pub_{s}{r}" for r in (1, 2, 3) for s in "abc"]


def drop_benchmark_slots(conn) -> Dict[str, Any]:
    """Drop the benchmark's inactive slots and its publications; `conn` must be in autocommit."""
    result: Dict[str, Any] = {"slots": {}, "publications": {}}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT slot_name, active,"
            " pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))"
            " FROM pg_replication_slots WHERE slot_name = ANY(%s)",
            (SLOTS,),
        )
        for slot, active, held in cur.fetchall():
            if active:
                result["slots"][slot] = f"in use, not dropped (holding {held} of WAL)"
                continue
            cur.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
            result["slots"][slot] = f"dropped (was holding {held} of WAL)"

        cur.execute("SELECT pubname FROM pg_publication WHERE pubname = ANY(%s)", (PUBS,))
        for (pub,) in cur.fetchall():
            cur.execute(f'DROP PUBLICATION "{pub}"')
            result["publications"][pub] = "dropped"

        cur.execute("SELECT slot_name FROM pg_replication_slots ORDER BY slot_name")
        result["remaining_slots"] = [r[0] for r in cur.fetchall()]
    return result


@run.job(expose={"tags": ["cleanup"]}, require={"static_egress_ips": True})
def cdc_cleanup() -> None:
    """Drop the benchmark's inactive replication slots and its publications."""
    creds = dlt.secrets.get("sources.pg_replication.credentials", ConnectionStringCredentials)
    conn = psycopg2.connect(
        host=creds.host, port=creds.port or 5432, dbname=creds.database, user=creds.username,
        password=creds.password, connect_timeout=20, **dict(creds.query or {}),
    )
    conn.autocommit = True
    result = drop_benchmark_slots(conn)
    conn.close()
    print("CDC_CLEANUP " + json.dumps(result, sort_keys=True), flush=True)
