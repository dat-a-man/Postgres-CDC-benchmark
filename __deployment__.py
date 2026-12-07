"""Postgres CDC to SQL Server benchmark: nine jobs, three setups × three repeats."""

from pipelines.cdc_pg_to_mssql import (
    cdc_a1,
    cdc_a2,
    cdc_a3,
    cdc_b1,
    cdc_b2,
    cdc_b3,
    cdc_c1,
    cdc_c2,
    cdc_c3,
)
from pipelines.driver_check import driver_check
from pipelines.cleanup import cdc_cleanup
from pipelines.setup_databases import setup_databases
from pipelines.bench import bench_replay, bench_reset
from pipelines.record import tpcc_record
from pipelines.tpcc import tpcc_prepare, tpcc_run

__all__ = [
    "driver_check",
    "setup_databases",
    "cdc_cleanup",
    "tpcc_prepare",
    "tpcc_run",
    "tpcc_record",
    "bench_reset",
    "bench_replay",
    "cdc_a1",
    "cdc_b1",
    "cdc_c1",
    "cdc_a2",
    "cdc_b2",
    "cdc_c2",
    "cdc_a3",
    "cdc_b3",
    "cdc_c3",
]
