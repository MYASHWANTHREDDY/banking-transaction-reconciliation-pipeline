# Design decisions

Each entry says what I chose, why, and the alternative I considered.

## Ingestion and Bronze

**Bronze stores every column as a string with an explicit schema.**
Extract files are where dirty data shows up. If Bronze applied types, a value like `N/A` in
`amount` would turn into null at ingest and the original value would be lost. Keeping strings
means Silver decides what is valid and quarantine can show exactly what arrived.
*Alternative:* typed Bronze schema with `_corrupt_record`. Rejected because it hides the
original value.

**A `processed_files` table makes reruns idempotent.**
Before loading, Bronze subtracts already-processed file names from the landing listing.
*Alternative:* Auto Loader (`cloudFiles`) with checkpoints, which is what I would use on
Databricks alone. I kept a plain table so the identical code runs locally.
*Known gap:* the Bronze append and the `processed_files` append are two commits. If the job
dies between them, a rerun would load that file again and Bronze would hold the rows twice.
Silver's MERGE would skip them because they are not newer, so the record-count
reconciliation would fail for that batch. The problem would be caught, not silently absorbed.

**`run_date` selects files by the date in the file name.**
The daily job loads files dated on or before `run_date` that are not processed yet, so a late
file still gets picked up the next day.

**Locally, tables live in a Hive metastore (Derby) rather than at raw paths.**
This lets the code use `schema.table` names everywhere, the same as Unity Catalog on
Databricks. Only the schema prefix changes between environments.
*Alternative:* path-based Delta tables locally, which would need a second code path for
Databricks.

## Silver

**Dedupe before validation, and the latest version wins even if it is invalid.**
If the newest version of a transaction is broken, it goes to quarantine. An older valid
version from the same batch does not quietly replace it, because the source system's current
state is the broken one, and that is what someone needs to investigate.

**Dedupe uses `row_number()` with deterministic tie-breakers.**
The order is `last_updated_ts desc`, then `_source_file desc`, then a hash of the raw row.
MERGE fails if two source rows match the same target row, and without tie-breakers two runs
over the same data could keep different rows.

**A validation rule that evaluates to null counts as a failure.**
`amount > 0` is null when `amount` is null, and `filter(null)` drops the row instead of
flagging it. Every rule is wrapped in `coalesce(rule, false)`, so no row can fall through
silently.

**Every rule has a name, and the failed names are stored as an array.**
A row can break several rules at once (a malformed account id fails both `account_id_format`
and `account_id_exists`). The array keeps all of them, so quarantine counts can be grouped by
rule.

**Quarantine for a batch is replaced, not appended.**
Quarantine is written with `replaceWhere _batch_id = '<run_id>'`. A retried Silver task
therefore rewrites that batch's quarantine rows instead of duplicating them.

**MERGE updates only when the source is strictly newer.**
`whenMatchedUpdateAll(condition = "s.last_updated_ts > t.last_updated_ts")`. A re-sent
identical row, or an older version arriving late, never overwrites newer data. The first run
creates an empty table and then goes through the same MERGE, so there is one code path, and
the table is never overwritten.

**Merge counts come from Delta history, compared against the version before the MERGE.**
A MERGE with an empty source commits no new version. Reading `history(1)` blindly then
reported the previous run's numbers. I found this in a no-op rerun and fixed it by comparing
versions.

**"Unchanged rows are not rewritten" is a logical guarantee.**
Rows the MERGE does not match keep their values, `_batch_id` and `_silver_updated_at`, and
the test checks exactly that. Physically, Delta still rewrites any data file that contains a
matched row (copy-on-write). Deletion vectors would avoid that, but the table is small enough
that it does not matter here.

**Amounts are `decimal(18,2)`, never float.**
Money has to add up to the cent for reconciliation, and floating point does not guarantee
that.

**Casts and timestamp parsing use `try_cast` / `try_to_timestamp` behind a format regex.**
Databricks runs with ANSI mode on, where a bad cast throws and kills the job. The `try_`
functions return null, and validation then quarantines the row. The regex stops lenient
parsing from accepting odd formats.

## Gold

**`fact_transactions` is MERGE-upserted from the Silver rows this batch changed.**
Silver stamps `_batch_id` on every row it inserts or updates. Gold reads only those rows, so
it never rescans the full Silver table.

**Daily summaries and KPIs are recomputed for affected dates with `replaceWhere`, not MERGE.**
An aggregate for a date depends on every transaction on that date, not just the changed ones.
Recomputing those dates from the fact table and replacing them is simpler than merging
partial aggregates, and it is safe to rerun.
*Known gap:* if an update moved a transaction to a different date, the old date would not be
recomputed. The source never changes `txn_ts`, so this has not come up.

**The dimensions are fully refreshed.**
`dim_account` (5,000 rows) and `dim_date` are tiny, so a full refresh is cheaper to reason
about than incremental logic.
*Alternative:* SCD Type 2 on `dim_account` to keep account history. It is listed under
possible improvements.

**KPI logic is in `sql/gold_kpis.sql`.**
Analysts can read and review it without knowing PySpark. The SQL reads from a temp view
(`fact_scope`) that holds only the affected dates, so the file needs no schema names or
parameters.

## Reconciliation

**The source side is recomputed from Bronze in SQL, independently of the Silver code.**
If reconciliation reused Silver's DataFrames, a bug in the transform would be on both sides
and the check would still pass. `sql/reconciliation_checks.sql` has its own dedupe and
parsing, and compares against what was actually persisted.

**What is compared:**

| Check | Source | Target | Tolerance |
|---|---|---|---|
| Record count | distinct `txn_id`s in the batch, plus rows with no id | Silver rows + quarantine rows for the batch | 0 |
| Amount by `txn_type` | latest version of each Bronze row | Silver + quarantine | 0.01 |
| Amount by day | same | same | 0.01 |
| Silver vs fact | row count, total amount | `fact_transactions` | 0 / 0.01 |
| Silver vs summary | posted count, net amount | `daily_account_summary` | 0 / 0.01 |
| Summary vs KPI | posted value | `kpi_daily` | 0.01 |

Bronze raw rows minus the record-count source equals the duplicates the dedupe removed, so
every raw row is accounted for (valid, quarantined, or a removed duplicate).

**The amount tolerance is 0.01**, one cent. Both sides are summed as `decimal(18,2)`, so the
real difference should be exactly 0. The cent allows for rounding if a source total is ever
supplied from outside the pipeline.

**A late-arriving older version fails reconciliation on purpose.**
If an extract re-sends a version of a transaction that Silver already holds in the same or a
newer form, the MERGE skips it. The batch then has one fewer Silver row than Bronze expects, and the
count check fails. I want that to stop the run and be looked at, not pass silently.

**Any FAIL raises `ReconciliationError`.**
The local runner exits non-zero and the Workflow task fails. The failure is also written to
`run_log`.

## Orchestration and config

**One run id flows through all four tasks.**
On Databricks it is `{{job.run_id}}`, passed as a job parameter. Bronze tags rows with it,
and Silver, Gold and reconciliation all filter on it. Each task is therefore idempotent for a
given run id, which is what makes task-level retries safe.

**`reconcile` has no retries.** A failed reconciliation is a data problem, and retrying would
produce the same result.

**The environment is chosen by `PIPELINE_ENV`, read once in `config/config.py`.**
Notebooks set it from the `env` widget before importing anything. I kept plain module
constants rather than a settings class, because the project only has two environments.

**No partitioning.** About 110k rows fit in a handful of files. Partitioning by `txn_date`
would make sense at real volumes; it is listed under possible improvements.

**The data generator uses only the standard library** (`random`, `csv`), with a fixed seed.
That avoids another dependency, such as Faker, and keeps runs reproducible.
