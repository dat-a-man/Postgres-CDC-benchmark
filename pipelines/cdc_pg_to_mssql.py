"""Postgres CDC to SQL Server with dlt `pg_replication`: three setups, nine independent runs.

Setups differ only in how changes are read from Postgres and how they are loaded into SQL Server:

    setup  backend   load into SQL Server
    a      python    INSERT statements (insert_values)
    b      pyarrow   INSERT statements (insert_values)
    c      pyarrow   parquet files through the ADBC mssql driver

Each setup runs three times as its own pipeline, job, replication slot, publication and SQL Server
schema, so no run shares state with another:

    run   job      pipeline / SQL Server schema   slot      publication
    1     cdc_a1   cdc_<run_tag>_a1               slot_a1   pub_a1
    2     cdc_b1   cdc_<run_tag>_b1               slot_b1   pub_b1
    ...
    9     cdc_c3   cdc_<run_tag>_c3               slot_c3   pub_c3

`[bench] run_tag` gives every benchmark round pipeline and schema names never used before.

Every job runs twice per benchmark run:

1. No slot yet -> snapshot: `init_replication` creates the slot and publication and the job copies
   the tables as they were when the slot was created (`initial_snapshot="direct"`).
2. Slot exists -> catch-up: after `bench_replay` applied the recorded TPC-C changes to Postgres,
   the job reads every change after its slot and merges it into SQL Server (`replication_resource`).

Each run prints one `BENCHMARK {...}` JSON line with the phase, the extract / normalize / load
times, rows per table and the load file formats, and one `VERIFY {...}` line, so the runner can
collect the results from the job logs. The fresh start of every run (slots, SQL Server schemas,
the Postgres database) is done by `bench_reset`, not by these jobs.

Credentials: `[sources.pg_replication.credentials]` (Postgres, user with REPLICATION) and
`[destination.mssql.credentials]` (SQL Server).

Run locally from the workspace root:
    uv run dlthub local run cdc_a1
"""

import json
import os
import shutil
import subprocess
import sys
import time

import dlt
from dlt.hub import run

from pg_replication import init_replication, replication_resource
from pg_replication.helpers import replication_slot_exists
from pipelines.verify import snapshot_loaded, verify_dataset

# TPC-C tables as created by go-tpc. `history` is left out: it has no primary key, and a
# publication of updates and deletes requires one (NoPrimaryKeyException).
TPCC_TABLES = [
    "warehouse",
    "district",
    "customer",
    "stock",
    "item",
    "orders",
    "order_line",
    "new_order",
]

SETUPS = {
    "a": {"backend": "python", "loader_file_format": "insert_values", "label": "python + INSERT"},
    "b": {"backend": "pyarrow", "loader_file_format": "insert_values", "label": "pyarrow + INSERT"},
    "c": {"backend": "pyarrow", "loader_file_format": "parquet", "label": "pyarrow + ADBC parquet"},
}

# Same for every setup, so only the backend and the load method differ between runs.
# 1000 is the source's default; the run reads whole transactions, so batches can be larger.
TARGET_BATCH_SIZE = 1000

# Cloud SQL only allows the dltHub EU static egress IPs (authorized networks). Instance `medium`
# (4 vCPU / 8 GiB, 2x run-time budget) is used for every CDC job.
REQUIRE = {"static_egress_ips": True, "instance": {"size": "medium"}}


# Every benchmark round gets pipeline and SQL Server schema names that were never used before:
# `cdc_<run_tag>_<setup><repeat>`. Change `[bench] run_tag` to start a new round.
RUN_TAG = dlt.config.get("bench.run_tag", str) or "dev"


def run_names(setup: str, repeat: int) -> dict:
    tag = f"{setup}{repeat}"
    name = f"cdc_{RUN_TAG}_{tag}"
    return {"pipeline": name, "dataset": name, "slot": f"slot_{tag}", "pub": f"pub_{tag}"}


def ensure_adbc_mssql_driver() -> None:
    """Install the ADBC mssql driver into this environment if it is missing (setup c only).

    dlt loads parquet into SQL Server only when the driver is found. Without it, dlt drops
    parquet from the supported formats and the run fails, so setup c can't silently fall back
    to INSERT statements.
    """
    from dlt.destinations._adbc_jobs import has_adbc_driver

    found, _ = has_adbc_driver("mssql")
    if found:
        return
    dbc = shutil.which("dbc") or os.path.join(os.path.dirname(sys.executable), "dbc")
    subprocess.run([dbc, "install", "mssql"], check=True)
    found, err = has_adbc_driver("mssql")
    if not found:
        raise RuntimeError(f"ADBC mssql driver not available after install: {err}")


def runner_hardware() -> dict:
    """CPUs and memory this job actually got (cgroup limits when present, else the machine's)."""
    cpus = os.cpu_count()
    try:
        quota, period = open("/sys/fs/cgroup/cpu.max").read().split()
        if quota != "max":
            cpus = round(int(quota) / int(period), 2)
    except (OSError, ValueError):
        pass
    mem_gib = None
    try:
        limit = open("/sys/fs/cgroup/memory.max").read().strip()
        if limit != "max":
            mem_gib = round(int(limit) / 2**30, 1)
    except (OSError, ValueError):
        pass
    if mem_gib is None:
        try:
            kb = next(int(line.split()[1]) for line in open("/proc/meminfo") if line.startswith("MemTotal"))
            mem_gib = round(kb / 2**20, 1)
        except (OSError, StopIteration):
            pass
    return {"cpus": cpus, "memory_gib": mem_gib}


def report(pipeline: dlt.Pipeline, setup: str, repeat: int, phase: str, load_info, wall_s: float) -> None:
    trace = pipeline.last_trace
    stages = {
        s.step: round((s.finished_at - s.started_at).total_seconds(), 3)
        for s in trace.steps
        if s.step in ("extract", "normalize", "load") and s.finished_at
    }
    normalize_info = trace.last_normalize_info
    rows = {
        table: count
        for table, count in (normalize_info.row_counts if normalize_info else {}).items()
        if not table.startswith("_dlt")
    }
    formats = sorted(
        {
            job.job_file_info.file_format
            for package in load_info.load_packages
            for job in package.jobs.get("completed_jobs", [])
            if not job.job_file_info.table_name.startswith("_dlt")
        }
    )
    total_rows = sum(rows.values())
    line = {
        "pipeline": pipeline.pipeline_name,
        "setup": setup,
        "setup_label": SETUPS[setup]["label"],
        "repeat": repeat,
        "phase": phase,
        "wall_s": round(wall_s, 3),
        "stages_s": stages,
        "rows": total_rows,
        "rows_per_s": round(total_rows / wall_s, 1) if wall_s else None,
        "rows_per_table": rows,
        "load_file_formats": formats,
        "target_batch_size": TARGET_BATCH_SIZE,
        "runner": runner_hardware(),
    }
    print("BENCHMARK " + json.dumps(line, sort_keys=True), flush=True)


def run_cdc(setup: str, repeat: int) -> None:
    cfg = SETUPS[setup]
    names = run_names(setup, repeat)
    schema_name = dlt.config.get("cdc_bench.schema_name", str) or "public"
    table_names = dlt.config.get("cdc_bench.table_names", list) or TPCC_TABLES

    if cfg["loader_file_format"] == "parquet":
        ensure_adbc_mssql_driver()

    pipeline = dlt.pipeline(
        pipeline_name=names["pipeline"],
        destination="mssql",
        dataset_name=names["dataset"],
    )

    # Catch up only when the slot exists AND the snapshot reached SQL Server. A run that failed
    # after creating the slot leaves a slot without tables: redo the snapshot (reset=True
    # recreates the slot, so the snapshot and the slot start at the same position again).
    if not (replication_slot_exists(names["slot"]) and snapshot_loaded(names["dataset"], table_names)):
        phase = "snapshot"
        # Start without any local pipeline state, so no replication position from an earlier run
        # can carry over (the state in SQL Server is gone with the schema).
        pipeline = pipeline.drop()
        data = init_replication(
            slot_name=names["slot"],
            pub_name=names["pub"],
            schema_name=schema_name,
            table_names=table_names,
            backend=cfg["backend"],
            initial_snapshot="direct",
            reset=True,
        )
    else:
        phase = "catchup"
        data = replication_resource(
            names["slot"],
            names["pub"],
            backend=cfg["backend"],
            target_batch_size=TARGET_BATCH_SIZE,
        )

    started = time.perf_counter()
    load_info = pipeline.run(data, loader_file_format=cfg["loader_file_format"])
    wall_s = time.perf_counter() - started
    print(load_info)
    report(pipeline, setup, repeat, phase, load_info, wall_s)

    # Not timed: SQL Server must now match Postgres (no traffic runs during a job).
    check = verify_dataset(names["dataset"], schema_name, table_names)
    print("VERIFY " + json.dumps({"pipeline": names["pipeline"], "phase": phase, **check}, sort_keys=True), flush=True)
    if not check["all_match"]:
        raise RuntimeError(f"{names['pipeline']} {phase}: SQL Server does not match Postgres, see VERIFY")


# Nine jobs, one per run, all with the same REQUIRE (static egress IPs, medium instance).


@run.pipeline(run_names("a", 1)["pipeline"], expose={"tags": ["cdc", "setup-a"]}, require=REQUIRE)
def cdc_a1() -> None:
    """Run 1: setup a (python + INSERT), repeat 1."""
    run_cdc("a", 1)


@run.pipeline(run_names("b", 1)["pipeline"], expose={"tags": ["cdc", "setup-b"]}, require=REQUIRE)
def cdc_b1() -> None:
    """Run 2: setup b (pyarrow + INSERT), repeat 1."""
    run_cdc("b", 1)


@run.pipeline(run_names("c", 1)["pipeline"], expose={"tags": ["cdc", "setup-c"]}, require=REQUIRE)
def cdc_c1() -> None:
    """Run 3: setup c (pyarrow + ADBC parquet), repeat 1."""
    run_cdc("c", 1)


@run.pipeline(run_names("a", 2)["pipeline"], expose={"tags": ["cdc", "setup-a"]}, require=REQUIRE)
def cdc_a2() -> None:
    """Run 4: setup a (python + INSERT), repeat 2."""
    run_cdc("a", 2)


@run.pipeline(run_names("b", 2)["pipeline"], expose={"tags": ["cdc", "setup-b"]}, require=REQUIRE)
def cdc_b2() -> None:
    """Run 5: setup b (pyarrow + INSERT), repeat 2."""
    run_cdc("b", 2)


@run.pipeline(run_names("c", 2)["pipeline"], expose={"tags": ["cdc", "setup-c"]}, require=REQUIRE)
def cdc_c2() -> None:
    """Run 6: setup c (pyarrow + ADBC parquet), repeat 2."""
    run_cdc("c", 2)


@run.pipeline(run_names("a", 3)["pipeline"], expose={"tags": ["cdc", "setup-a"]}, require=REQUIRE)
def cdc_a3() -> None:
    """Run 7: setup a (python + INSERT), repeat 3."""
    run_cdc("a", 3)


@run.pipeline(run_names("b", 3)["pipeline"], expose={"tags": ["cdc", "setup-b"]}, require=REQUIRE)
def cdc_b3() -> None:
    """Run 8: setup b (pyarrow + INSERT), repeat 3."""
    run_cdc("b", 3)


@run.pipeline(run_names("c", 3)["pipeline"], expose={"tags": ["cdc", "setup-c"]}, require=REQUIRE)
def cdc_c3() -> None:
    """Run 9: setup c (pyarrow + ADBC parquet), repeat 3."""
    run_cdc("c", 3)
