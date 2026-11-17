# Architecture

```
 SQL Server extracts (CSV)
 data/landing/ or /Volumes/banking/txn_recon/landing
   transactions_YYYYMMDD.csv, accounts.csv
            |
            v
 +---------------------+     processed_files (which files are already loaded)
 | BRONZE              |
 | bronze_transactions |  raw strings, append-only
 | bronze_accounts     |  + _source_file, _ingested_at, _batch_id
 +---------------------+
            |  rows where _batch_id = this run
            v
 +---------------------+
 | SILVER              |  standardize -> dedupe (window) -> validate (named rules)
 | silver_transactions |  valid rows: MERGE on txn_id, update only if newer
 +---------------------+
            |                       \
            |                        +--> quarantine_transactions
            v                             (raw values + failed_rules array)
 +-------------------------+
 | GOLD                    |  fact_transactions: MERGE of rows changed this batch
 | fact_transactions       |  daily_account_summary, kpi_daily: rebuilt for affected dates
 | dim_account, dim_date   |  dimensions: full refresh
 | daily_account_summary   |
 | kpi_daily (28 KPIs)     |
 +-------------------------+
            |
            v
 +-------------------------+
 | RECONCILE               |  Bronze vs Silver + quarantine (counts, amounts by type and day)
 | reconciliation_results  |  Silver vs Gold (counts, totals); any FAIL raises
 +-------------------------+

 run_log: every stage writes run_id, stage, start/end, status, rows in/out/quarantined
```

## How a run flows

1. **Bronze** lists the landing folder and picks transaction files dated on or before the
   `run_date` parameter, plus the account master. Files already in `processed_files` are
   skipped. New files are read with an explicit all-string schema and appended with audit
   columns. `_batch_id` is the run id, which ties every downstream step to this load.
2. **Silver** reads only this batch from Bronze. It trims and uppercases categorical fields,
   casts amounts to `decimal(18,2)` and parses timestamps. It then keeps the latest version of
   each `txn_id` and applies the validation rules. Failing rows are written to quarantine with
   the names of the rules they broke. Valid rows are merged into `silver_transactions`.
3. **Gold** takes the Silver rows stamped with this batch id and merges them into
   `fact_transactions`. It recomputes `daily_account_summary` and `kpi_daily` for the dates
   those rows touch, then refreshes the two dimensions.
4. **Reconcile** recomputes the source side straight from Bronze in SQL and compares it with
   what was persisted in Silver, quarantine and Gold. Results go to `reconciliation_results`,
   and any FAIL raises an exception so the run (or Workflow task) fails.

## Local vs Databricks

The code is the same in both places; only `config/config.py` changes, driven by `PIPELINE_ENV`.

| | Local | Databricks |
|---|---|---|
| Spark | `local[*]` with `delta-spark` | Databricks Runtime 15.4 LTS (Spark 3.5) |
| Landing files | `data/landing/` | Unity Catalog volume `/Volumes/banking/txn_recon/landing` |
| Table names | `txn_recon.<table>` in a local Hive metastore | `banking.txn_recon.<table>` in Unity Catalog |
| Entry point | `python -m src.run_pipeline --run-date ...` | `notebooks/01..04`, run by the Workflows job |
| Run id | timestamp based | `{{job.run_id}}` shared by all four tasks |

## Orchestration

`workflows/daily_pipeline_job.json` defines four notebook tasks:
`bronze_ingest -> silver_transform -> gold_build -> reconcile`.

- **Schedule and concurrency:** the job runs daily at 06:00 UTC, with `max_concurrent_runs = 1`
  so two runs never merge into the same tables at once.
- **Retries:** the first three tasks retry twice, 5 minutes apart. They are safe to retry
  because each one is idempotent for a given run id. `reconcile` has no retries, because a
  failed reconciliation is a data problem and running it again would not change the result.
- **Alerts:** failure emails go to the address in `email_notifications`, which is a
  placeholder to replace.
