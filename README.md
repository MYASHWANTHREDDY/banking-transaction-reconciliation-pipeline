# Banking Transaction Processing and Reconciliation Pipeline

A medallion-architecture (Bronze/Silver/Gold) pipeline that loads daily banking transaction
extracts from SQL Server into Delta Lake, cleans and validates them, upserts changes with Delta
`MERGE`, builds reporting KPIs, and reconciles record counts and money totals between layers.
I built it to show the core of what I do day to day in banking data engineering: getting
messy source extracts into trustworthy reporting tables, and proving that nothing was lost or
changed on the way.

All data is synthetic. `src/generate_data.py` creates realistic-looking extracts with a fixed
seed and deliberately injects about 4% bad rows, so the pipeline has something to catch.

## Architecture

```
SQL Server extracts (CSV) -> BRONZE (raw Delta) -> SILVER (clean Delta, MERGE) -> GOLD (KPI tables)
                                 |                      |                            |
                                 +-- audit columns      +-> quarantine_transactions  +-> reconciliation_results
                                 +-- processed_files

                     run_log: every stage writes start/end, status and row counts
```

- **Bronze**: raw strings with an explicit schema, append-only, with `_source_file`,
  `_ingested_at` and `_batch_id`. A `processed_files` table makes reruns idempotent.
- **Silver**:
  - Trims and uppercases categorical fields, casts amounts to `decimal(18,2)` and parses
    timestamps.
  - Dedupes on `txn_id` with a window function, keeping the latest `last_updated_ts`.
  - Applies ten named validation rules. Failing rows go to `quarantine_transactions` with the
    list of rules they broke.
  - Valid rows are `MERGE`d on `txn_id`, updating only when the incoming row is newer.
- **Gold**:
  - `fact_transactions` is `MERGE`d from the rows that changed in this batch.
  - `daily_account_summary` and `kpi_daily` (28 KPIs) are rebuilt for the affected dates only.
  - `dim_account` and `dim_date` are fully refreshed.
- **Reconciliation**:
  - Bronze vs Silver + quarantine, on record counts and amounts by transaction type and by day.
  - Silver vs Gold, on counts and totals.
  - Any failed check fails the run.
- **Orchestration**: a Databricks Workflows job with four dependent tasks, retries, a daily
  schedule and a failure alert.

More detail: [docs/architecture.md](docs/architecture.md).

## Tech stack

Python 3.10+, PySpark 3.5, Delta Lake 3.2 (`delta-spark`), Spark SQL, pytest, Azure Databricks
(Unity Catalog, Workflows). Formatting with black, linting with ruff.

## Run it locally

You need Python 3.10+ and Java 17 or 21 on your PATH (Spark runs on the JVM). The first run
downloads the Delta Lake jars from Maven Central, so it needs internet access once.

```bash
git clone <repo-url> banking-txn-reconciliation-pipeline
cd banking-txn-reconciliation-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 1. Write the synthetic extracts to data/landing/
python -m src.generate_data

# 2. Initial load: the seven daily files for 2024-03-01 .. 2024-03-07
python -m src.run_pipeline --run-date 2024-03-07

# 3. Next day: a file with 1,500 corrections to earlier transactions plus 3,000 new ones
python -m src.run_pipeline --run-date 2024-03-08

# 4. Run it again: nothing new to load, nothing changes
python -m src.run_pipeline --run-date 2024-03-08

# Tests
pytest
```

Each pipeline run takes about 1 to 1.5 minutes on a laptop. The test suite takes a few minutes,
because most tests run real Spark jobs.

Tables are stored under `data/warehouse/`, registered in a local metastore in `data/`. To
start over, delete `data/` and run step 1 again.

## Run it on Databricks

The same code runs on Azure Databricks (Runtime 15.4 LTS). Only `config/config.py` changes,
and it switches when `PIPELINE_ENV=databricks`.

1. Create the Unity Catalog objects:
   ```sql
   CREATE CATALOG IF NOT EXISTS banking;
   CREATE SCHEMA IF NOT EXISTS banking.txn_recon;
   CREATE VOLUME IF NOT EXISTS banking.txn_recon.landing;
   ```
2. Put the repo in the workspace, either as a Git folder or by importing it to
   `/Workspace/Users/<you>/banking-txn-reconciliation-pipeline`.
3. Run `notebooks/00_generate_data` once to write the extracts into the volume. In a real
   setup, the SQL Server export job would drop files there instead.
4. Replace `<workspace-user>` and the alert email in `workflows/daily_pipeline_job.json`,
   then create the job:
   ```bash
   databricks jobs create --json @workflows/daily_pipeline_job.json
   ```
5. The job runs daily at 06:00 UTC. Each run passes `run_date` (the job start date) and
   `run_id` (`{{job.run_id}}`) to all four tasks, so every task works on the same batch.

## Project structure

```
config/config.py            paths, table names, allowed values, thresholds, generator settings
src/generate_data.py        synthetic SQL Server style extracts with injected dirt
src/spark_session.py        local Delta-enabled Spark session (Databricks uses its own)
src/bronze.py               raw ingest, audit columns, processed_files tracking
src/validation.py           named validation rules
src/silver.py               standardize, dedupe, quarantine, MERGE into Silver
src/gold.py                 fact MERGE, dimensions, daily summary, KPI table
src/reconciliation.py       runs the checks, writes reconciliation_results, fails on FAIL
src/logger.py               logging format and the run_log table
src/delta_utils.py          MERGE metrics from Delta history
src/sql_loader.py           reads named queries out of .sql files
src/run_pipeline.py         local entry point, runs all stages with one run id
sql/gold_kpis.sql           the 28 daily KPIs
sql/reconciliation_checks.sql  source vs target checks
notebooks/                  Databricks notebooks, one per Workflow task
workflows/                  Databricks Workflows job definition
tests/                      pytest suite (runs on a local Spark session)
docs/                       architecture, data dictionary, KPI definitions, design decisions
```

## Sample output

From a clean local run of the steps above.

**What the generator injected and where it ended up.** 110,303 rows across 8 files; 4,320
dirty rows (3.9%).

| Injected issue | Rows | Caught by |
|---|---|---|
| Null or negative amount | 819 | `amount_positive` |
| Malformed or future timestamp | 772 | `txn_ts_valid` |
| Unknown or malformed account id | 754 | `account_id_exists` (and `account_id_format` for the 383 malformed) |
| Missing txn_id | 392 | `txn_id_not_null` |
| Unknown currency | 369 | `currency_allowed` |
| Exact duplicate or newer re-sent version | 803 | removed by the dedupe (latest version kept) |
| Messy casing and whitespace | 411 | fixed by standardization, then loaded as valid |

**Final row counts.**

| Table | Rows |
|---|---|
| bronze_transactions | 110,303 |
| silver_transactions | 104,894 |
| quarantine_transactions | 3,106 |
| fact_transactions | 104,894 |
| daily_account_summary | 34,102 |
| kpi_daily | 8 |

`110,303 = 104,894 valid + 3,106 quarantined + 803 duplicates removed`, so every raw row is
accounted for.

**run_log** for the three runs:

| run | stage | status | rows_in | rows_out | rows_quarantined |
|---|---|---|---|---|---|
| initial (03-07) | bronze_ingest | SUCCESS | 105,782 | 105,782 | 0 |
| | silver_transform | SUCCESS | 105,782 | 101,977 | 3,023 |
| | gold_build | SUCCESS | 101,977 | 101,977 | 0 |
| | reconcile | SUCCESS | 25 | 25 | 0 |
| day 2 (03-08) | bronze_ingest | SUCCESS | 4,521 | 4,521 | 0 |
| | silver_transform | SUCCESS | 4,521 | 4,417 | 83 |
| | gold_build | SUCCESS | 4,417 | 4,417 | 0 |
| | reconcile | SUCCESS | 15 | 15 | 0 |
| rerun (03-08) | bronze_ingest | SUCCESS | 0 | 0 | 0 |
| | silver_transform | SUCCESS | 0 | 0 | 0 |
| | gold_build | SUCCESS | 0 | 0 | 0 |
| | reconcile | SUCCESS | 6 | 6 | 0 |

On day 2, the Silver MERGE updated exactly the 1,500 corrected transactions and inserted
2,917 new ones.

**reconciliation_results** for the day-2 run (all PASS):

| check_name | source | target | diff |
|---|---|---|---|
| record_count_bronze_vs_silver_plus_quarantine | 4,500 | 4,500 | 0 |
| amount_by_txn_type:CREDIT | 996,401.18 | 996,401.18 | 0.00 |
| amount_by_txn_type:DEBIT | 165,085.48 | 165,085.48 | 0.00 |
| amount_by_txn_type:TRANSFER | 550,927.34 | 550,927.34 | 0.00 |
| amount_by_txn_type:FEE | 5,665.00 | 5,665.00 | 0.00 |
| amount_by_day:2024-03-08 | 1,113,127.14 | 1,113,127.14 | 0.00 |
| silver_vs_fact_row_count | 104,894 | 104,894 | 0 |
| silver_vs_fact_total_amount | 38,887,032.36 | 38,887,032.36 | 0.00 |
| silver_vs_summary_net_amount | 7,028,195.72 | 7,028,195.72 | 0.00 |
| summary_vs_kpi_posted_value | 33,678,550.68 | 33,678,550.68 | 0.00 |

The tests also tamper with the data on purpose and check that reconciliation catches it:

- An amount changed in Silver fails `amount_by_txn_type` and `silver_vs_fact_total_amount`.
- A row deleted from Silver fails the record count.
- Doubled amounts in the fact table fail the next pipeline run, and `run_log` records the
  `reconcile` stage as `FAILED`.

## Key design decisions

The full list with alternatives is in [docs/design_decisions.md](docs/design_decisions.md).
The main ones:

- **Bronze keeps raw strings.** Bad values are never lost at ingest; Silver decides what is
  valid, and quarantine shows exactly what arrived.
- **Dedupe before MERGE, with deterministic tie-breakers.** MERGE fails if two source rows
  match one target row, and the same input must always produce the same result.
- **MERGE only when the source is newer.** A re-sent or late older version never overwrites
  current data.
- **A null validation result is a failure.** Without this, a null comparison lets bad rows
  through without anyone noticing.
- **Reconciliation recomputes the source from Bronze in its own SQL.** Reusing the
  transform's DataFrames would make a transform bug invisible.
- **One run id per run, used as `_batch_id`.** Every stage is idempotent for a given run id,
  which makes Workflow task retries safe.
- **Amounts are `decimal(18,2)`**, so totals reconcile to the cent.

## Possible improvements

- Use Auto Loader for ingestion on Databricks instead of the `processed_files` table. Bronze's
  data append and file-tracking append are two separate commits today.
- Make `dim_account` SCD Type 2 to keep account history (status changes, branch moves).
- Add FX conversion to a reporting currency. KPIs currently sum amounts in their original
  currency.
- Express the validation rules as Delta Lake constraints or with a data quality library such as
  Great Expectations, and publish quality metrics over time.
- Partition Silver and Gold by `txn_date` and enable deletion vectors once volumes are
  realistic.
- Recompute the previous date too when a correction moves a transaction to a different day.
- Package the job as a Databricks Asset Bundle with dev and prod targets and a CI run of the
  tests.
