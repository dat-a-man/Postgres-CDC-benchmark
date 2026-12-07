# Postgres CDC to SQL Server with dlt

This benchmark compares three ways to replicate Postgres changes into SQL Server with dlt's
[`pg_replication`](https://dlthub.com/docs/dlt-ecosystem/verified-sources/pg_replication) source.

| Setup | Reads with | Loads with |
|---|---|---|
| A | Python | INSERT statements |
| B | Arrow | INSERT statements |
| C | Arrow | ADBC (Parquet) |

Everything else is the same in all three setups.

The data is derived from TPC-C. It is not an audited TPC-C result.

Read the full write-up in [article.md](article.md).

## Results

Median of 3 runs, in seconds:

| Setup | Phase | Rows | Time (s) | Rows/s |
|---|---|---|---|---|
| A: Python + INSERT | First load | 1,506,285 | 1,206 | 1,249 |
| B: Arrow + INSERT | First load | 1,506,285 | 602 | 2,503 |
| C: Arrow + ADBC | First load | 1,506,285 | 56 | 27,094 |
| A: Python + INSERT | Changes | 334,698 | 244 | 1,370 |
| B: Arrow + INSERT | Changes | 334,698 | 210 | 1,591 |
| C: Arrow + ADBC | Changes | 334,698 | 28 | 12,070 |

After every run, row counts and column sums in SQL Server matched Postgres for every table.

More detail is in [results/v1/summary.md](results/v1/summary.md). [results/v2](results/v2/summary.md)
is a second run of setups A and B.

## Data

- **First load:** 3 TPC-C warehouses from [go-tpc](https://github.com/pingcap/go-tpc), 1,506,285 rows
  in 8 tables. The `history` table is left out because it has no primary key.
- **Changes:** 20,000 TPC-C transactions, giving 334,698 changes: 105,938 inserts, 220,590 updates
  and 8,170 deletes.

The data and changes were recorded once, so every run uses exactly the same input.

## How a run works

Each step is a job on [dltHub](https://dlthub.com):

1. `bench_reset` reloads Postgres from the recorded data.
2. `cdc_<setup><n>` does the first load into SQL Server.
3. `bench_replay` applies the recorded changes to Postgres.
4. `cdc_<setup><n>` loads the changes into SQL Server.
5. `cdc_cleanup` drops the replication slot.

Each run has its own pipeline, replication slot and SQL Server schema.

## Hardware

| | |
|---|---|
| Postgres | Cloud SQL, PostgreSQL 17, 4 vCPU, 16 GB |
| SQL Server | Cloud SQL, SQL Server 2022 Standard, 4 vCPU, 16 GB |
| dlt jobs | dltHub `medium`: 4 vCPU, 8 GiB |

All in `europe-west4`.

## Run it yourself

You need:

- Postgres with logical decoding on, and a user with the `REPLICATION` role
- SQL Server
- A GCS bucket and a service account that can write to it
- A dltHub workspace
- [uv](https://docs.astral.sh/uv/)

1. Add your credentials to `.dlt/secrets.toml`:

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

2. Deploy the jobs:

   ```sh
   uv sync
   uv run dlthub --non-interactive deploy
   ```

3. Create the databases and record the data:

   ```sh
   uv run dlthub --non-interactive job run setup_databases -f
   uv run dlthub --non-interactive job run tpcc_prepare -f
   uv run dlthub --non-interactive job run tpcc_record -f
   ```

4. Run the benchmark:

   ```sh
   uv run python scripts/run_benchmark.py              # all nine runs
   uv run python scripts/run_benchmark.py --runs c1    # one run
   ```

   Results are written to `results/<run_tag>/`. Change `[bench] run_tag` in `.dlt/config.toml`
   before each new round.

## Files

| Path | Contents |
|---|---|
| `pipelines/cdc_pg_to_mssql.py` | The nine CDC jobs (3 setups × 3 runs) |
| `pipelines/record.py` | Records the data and changes |
| `pipelines/bench.py` | Reloads Postgres and replays the changes |
| `pipelines/verify.py` | Compares SQL Server with Postgres |
| `scripts/run_benchmark.py` | Runs the benchmark |
| `pg_replication/` | dlt's `pg_replication` source |
| `results/` | Results |

## License

Apache 2.0, see [LICENSE](LICENSE). `pg_replication/` comes from dlt's
[verified sources](https://github.com/dlt-hub/verified-sources), also Apache 2.0.
