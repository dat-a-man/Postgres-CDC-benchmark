# Postgres CDC to SQL Server using dltHub

Most companies that use CDC to move data into a warehouse for analysis don't need it in real time. They need it on time.

Let's assume a scenario of a company that needs a replica of their Postgres data for analysis. For their data engineer it means setting up Kafka + Debezium on an always-on machine and streaming the changes to the destination, in this case SQL Server. But if their use case is not one that needs data to be updated every second, they can do it periodically in batches using dltHub.

TL;DR: I set up Postgres CDC to SQL Server using dltHub, then compared three setups: Python + INSERT, Arrow + INSERT, and Arrow + ADBC. The data is derived from TPC-C: a first load of 1.5M rows, then 335k changes (inserts, updates and deletes). Arrow + ADBC is about 11× faster than Arrow + INSERT on the first load and 7.5× faster on the changes.

## CDC pipeline setup

- Source: Postgres 17
(With logical decoding, and a user with REPLICATION role.)

- Destination: SQL Server 2022

Both hosted on Cloud SQL, 4 vCPU and 16 GB, in EU region.

Next, I set up the CDC pipeline using the dltHub AI harness:

```prompt
Create a pipeline to replicate Postgres tables to SQL Server, then load the inserts, updates and deletes every hour.
```

That was quite fast and easy. Once that is done, I set up the Postgres and SQL Server credentials, and then deployed it to dltHub using:

```prompt
Deploy the pipeline to dltHub. Run it on a medium instance with static egress IPs.
```
Note: Static egress IPs are needed here because Cloud SQL only accepts connections from known addresses.


The pipeline created uses dlt's `pg_replication` source. The first run calls `init_replication`, which creates a replication slot, a publication, and a snapshot of the tables at the slot's position. Later runs call `replication_resource`, which reads the WAL from the slot and merges the changes into SQL Server. The changes are merged by primary key.

### The benchmark

The three setups compared: 
- Python + INSERT statements 
- Arrow + INSERT statements
- Arrow + ADBC

The dataset is derived from TPC-C.

The data:

| | |
|---|---|
| Scale | 3 warehouses |
| Tables replicated | 8  |
| First load | 1,506,285 rows |
| Changes | 334,698 changes from 20,000 transactions |
| – Inserts | 105,938 |
| – Updates | 220,590 |
| – Deletes | 8,170 |

The jobs ran on dltHub `medium` (4 vCPUs and 8 GiB) instances in the EU region. 

### Results


![Extract, normalize and load time per setup](images/stage-times-card.png)
Median of three runs.
Details:

| Setup | Phase | Extract | Normalize | Load | Total |
|---|---|---|---|---|---|
| A: Python + INSERT | First load | 51 s | 73 s | 1,080 s | 1,206 s |
| B: Arrow + INSERT | First load | 14 s | 26 s | 561 s | 602 s |
| C: Arrow + ADBC | First load | 11 s | <1 s | 44 s | 56 s |
| A: Python + INSERT | Changes | 13 s | 11 s | 219 s | 244 s |
| B: Arrow + INSERT | Changes | 9 s | 7 s | 194 s | 210 s |
| C: Arrow + ADBC | Changes | 12 s | <1 s | 14 s | 28 s |

With INSERT statements, about 90% of every run is the load. Arrow halves the first load (1,206 s → 602 s) but saves little on the changes (244 s → 210 s). ADBC shrinks the load itself: from 561 s to 44 s on the first load and from 194 s to 14 s on the changes.

In total, Arrow + ADBC is about 11× faster than Arrow + INSERT on the first load and 7.5× on the changes. That makes Arrow + ADBC the fastest.

### Running the pipeline in production

1. You should pick the backend before the first load. Switching it later breaks loads into existing tables.

2. Postgres keeps all WAL (write ahead log) on the disk until the next run, so if the pipeline stops running, the WAL grows until the disk is full.

3. Reload a table after you add, rename or drop its columns. dlt adds the new column in SQL Server but never removes the old one, and fills values only for rows that change after that. Old rows keep NULLs or stale values, and nothing fails to warn you.

The [pg_replication docs](https://dlthub.com/docs/dlt-ecosystem/verified-sources/pg_replication) cover these and the other edge cases. 


### Pipeline details in dltHub

Workspace Explorer shows each pipeline's runs, rows and step times:
![Lineage](images/Lineage.png)
And the pipeline details:
![pipeline_details](images/pipeline_details_edited.png)

### Try it yourself

The code is on GitHub: [Postgres CDC to SQL Server](https://github.com/dat-a-man/Postgres-CDC-benchmark).

Set `backend="pyarrow"` in `init_replication` and `replication_resource`, and install the ADBC driver with `dbc install mssql`. dlt then loads Parquet files into SQL Server instead of INSERT statements.

**Resources:**

- [pg_replication docs](https://dlthub.com/docs/dlt-ecosystem/verified-sources/pg_replication)
- [Loading using ADBC into SQL Server](https://dlthub.com/docs/dlt-ecosystem/destinations/mssql#fast-loading-with-parquet)
