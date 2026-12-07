# Postgres CDC to SQL Server with dlt: benchmark

This benchmark measures how fast dlt's [`pg_replication`](https://dlthub.com/docs/dlt-ecosystem/verified-sources/pg_replication)
source moves Postgres changes into SQL Server. It compares three setups on the same recorded workload.

| Setup | Reads changes with | Loads into SQL Server with |
|---|---|---|
| A | Python backend | INSERT statements |
| B | Arrow backend (`pyarrow`) | INSERT statements |
| C | Arrow backend (`pyarrow`) | ADBC (the mssql driver loads Parquet files) |

Only the backend and the load method differ between setups. Everything else, including
`target_batch_size = 1000`, is the same.

The workload is derived from TPC-C. It is not an audited TPC-C result.

The write-up of the setup and results is in [article.md](article.md).

## Results

Each setup ran 3 times, each time from a fresh start. Times are wall-clock seconds for the whole
dlt run (extract, normalize, load).

Round `v1`, all three setups:

| Setup | Phase | Rows | Median (s) | Range (s) | Median rows/s |
|---|---|---|---|---|---|
| A: Python + INSERT | snapshot | 1,506,285 | 1205.7 | 679.8–1279.7 | 1,249 |
| B: Arrow + INSERT | snapshot | 1,506,285 | 601.8 | 537.4–679.9 | 2,503 |
| C: Arrow + ADBC | snapshot | 1,506,285 | 55.6 | 47.7–55.9 | 27,094 |
| A: Python + INSERT | catch-up | 334,698 | 244.3 | 235.3–244.8 | 1,370 |
| B: Arrow + INSERT | catch-up | 334,698 | 210.4 | 206.3–295.1 | 1,591 |
| C: Arrow + ADBC | catch-up | 334,698 | 27.7 | 27.3–28.7 | 12,070 |

Round `v2` repeated setups A and B. Full tables, including the extract / normalize / load split,
are in [results/v1/summary.md](results/v1/summary.md) and [results/v2/summary.md](results/v2/summary.md).
Every job run is one line in `results/<round>/results.jsonl`.

Every run is checked: after each phase, the row count and the sum of every numeric column of every
table in SQL Server must match Postgres. All runs in both rounds matched.

## Workload

- 3 TPC-C warehouses generated with [go-tpc](https://github.com/pingcap/go-tpc): 1,506,285 rows in
  8 tables. `history` is left out because it has no primary key, and `pg_replication` needs one for
  updates and deletes.
- 20,000 TPC-C transactions, recorded once. That gives 334,698 committed row changes:
  105,938 inserts, 220,590 updates and 8,170 deletes.

The workload is recorded once (`tpcc_record`) and stored in a GCS bucket: the starting data as CSV,
and the changes as SQL, one `BEGIN ... COMMIT` block per transaction. Every run replays exactly the
same data and changes.

## How one run works

Each step is a job on [dltHub](https://dlthub.com):

1. `bench_reset`: drops old replication slots and SQL Server schemas, recreates the Postgres
   database from the bucket, and checks it against the recorded starting fingerprint.
2. `cdc_<setup><n>`, **snapshot**: creates the replication slot and copies all tables to SQL Server.
3. `bench_replay`: applies the recorded changes to Postgres and checks the end fingerprint.
4. `cdc_<setup><n>`, **catch-up**: reads every change since the slot was created and merges it
   into SQL Server.
5. `cdc_cleanup`: drops the slot and publication, even if an earlier step failed.

Runs alternate between setups (A1, B1, C1, A2, …, C3), and each run has its own pipeline, slot,
publication and SQL Server schema, so no run shares state with another.

## Hardware

| Part | Size |
|---|---|
| Postgres | Cloud SQL for PostgreSQL 17, 4 vCPU, 16 GB RAM, 100 GB SSD, `europe-west4` |
| SQL Server | Cloud SQL for SQL Server 2022 Standard, 4 vCPU, 16 GB RAM, 100 GB SSD, `europe-west4` |
| CDC jobs | dltHub `medium` instance: 4 vCPU, 8 GiB, EU data plane (`europe-west4`) |

Both databases run in a single zone with backups and point-in-time recovery off.

## Reproduce it

You need:

- A Postgres instance with logical decoding on (Cloud SQL flag `cloudsql.logical_decoding`) and a
  user with the `REPLICATION` attribute.
- A SQL Server instance.
- A GCS bucket, and a service account with Storage Object Admin on it.
- A dltHub workspace. Cloud SQL here only accepts dltHub's static egress IPs, so the jobs use
  `require={"static_egress_ips": True}`.
- [uv](https://docs.astral.sh/uv/).

1. Put your credentials in `.dlt/secrets.toml`. This file is gitignored.

   ```toml
   [runtime]
   workspace_id = "<your dltHub workspace id>"
   organization_id = "<your dltHub organization id>"

   [bench]
   bucket = "<your-bucket>"

   [sources.pg_replication.credentials]
   drivername = "postgresql"
   database = "tpcc"
   username = "<user>"
   password = "<password>"
   host = "<host>"
   port = 5432

   [destination.mssql.credentials]
   database = "cdc_bench"
   username = "<user>"
   password = "<password>"
   host = "<host>"
   port = 1433
   driver = "ODBC Driver 18 for SQL Server"
   query = { encrypt = "yes", trustservercertificate = "yes" }

   [gcp.credentials]
   project_id = "<project>"
   client_email = "<service account email>"
   private_key = "<private key>"
   ```

2. Install dependencies and deploy the jobs:

   ```sh
   uv sync
   uv run dlthub --non-interactive deploy
   ```

3. Create the databases and record the workload once:

   ```sh
   uv run dlthub --non-interactive job run setup_databases -f
   uv run dlthub --non-interactive job run tpcc_prepare -f
   uv run dlthub --non-interactive job run tpcc_record -f
   ```

4. Run the benchmark. The runner triggers the jobs from your machine; no data passes through it.

   ```sh
   uv run python scripts/run_benchmark.py              # all nine runs
   uv run python scripts/run_benchmark.py --runs c1    # only some runs
   ```

   Results go to `results/<run_tag>/`. Set a new `[bench] run_tag` in `.dlt/config.toml` for each
   round so pipeline and schema names are never reused.

## Repository layout

| Path | What it is |
|---|---|
| `pipelines/cdc_pg_to_mssql.py` | The nine CDC jobs (3 setups × 3 repeats) |
| `pipelines/record.py` | `tpcc_record`: records the workload into the bucket |
| `pipelines/bench.py` | `bench_reset` and `bench_replay` |
| `pipelines/tpcc.py` | `tpcc_prepare` and `tpcc_run` (go-tpc) |
| `pipelines/verify.py` | Compares SQL Server with Postgres after each phase |
| `pipelines/cleanup.py` | Drops replication slots and publications |
| `pipelines/setup_databases.py`, `pipelines/driver_check.py` | One-time setup checks |
| `scripts/run_benchmark.py` | Runs the benchmark and writes the results |
| `pg_replication/` | dlt's `pg_replication` verified source |
| `local/` | Docker Compose for local Postgres + SQL Server, used for edge-case tests |
| `results/` | Results of rounds `v1` and `v2` |

## License

Apache 2.0, see [LICENSE](LICENSE). `pg_replication/` is copied from dlt's
[verified sources](https://github.com/dlt-hub/verified-sources) (commit `77333016`), also
Apache 2.0.
