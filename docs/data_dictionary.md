# Data dictionary

All tables are Delta tables in schema `txn_recon` (local) or `banking.txn_recon` (Databricks).

## Landing files

### `transactions_YYYYMMDD.csv`
Daily extract from the core banking SQL Server `transactions` table. Every value arrives as text.

| Column | Example | Notes |
|---|---|---|
| `txn_id` | `TXN0000012345` | Business key. Re-sent with a newer `last_updated_ts` when a transaction changes |
| `account_id` | `ACC00001234` | Must match `^ACC[0-9]{8}$` and exist in `accounts.csv` |
| `txn_type` | `DEBIT` | DEBIT, CREDIT, TRANSFER, FEE. Casing and whitespace vary in the raw data |
| `amount` | `125.40` | Always positive; direction comes from `txn_type` |
| `currency` | `USD` | USD, EUR, GBP, CAD |
| `txn_ts` | `2024-03-01 14:22:05` | When the transaction happened, `yyyy-MM-dd HH:mm:ss` |
| `merchant` | `CORNER GROCERY` | Merchant or description text |
| `channel` | `MOBILE` | ATM, BRANCH, ONLINE, MOBILE, POS |
| `status` | `POSTED` | POSTED, PENDING, FAILED, REVERSED |
| `last_updated_ts` | `2024-03-01 14:30:00` | When the source row last changed; drives dedupe and MERGE |

### `accounts.csv`
Account master: `account_id, customer_id, account_type, branch_code, currency, open_date,
account_status`.

## Bronze

### `bronze_transactions`
The ten raw transaction columns as strings, plus:

| Column | Type | Notes |
|---|---|---|
| `_source_file` | string | File name the row came from |
| `_ingested_at` | timestamp | When the row was loaded |
| `_batch_id` | string | Run id of the load |

### `bronze_accounts`
The seven raw account columns as strings plus the same audit columns.

### `processed_files`
| Column | Type | Notes |
|---|---|---|
| `file_name` | string | Landing file name; a file listed here is never loaded again |
| `file_type` | string | `transactions` or `accounts` |
| `row_count` | long | Rows loaded from the file |
| `batch_id` | string | Run id that loaded it |
| `processed_at` | timestamp | |

## Silver

### `silver_transactions`
One row per `txn_id`, the latest valid version.

| Column | Type | Notes |
|---|---|---|
| `txn_id` | string | Primary key, MERGE key |
| `account_id` | string | Uppercased |
| `txn_type`, `currency`, `channel`, `status` | string | Trimmed, uppercased, validated |
| `amount` | decimal(18,2) | > 0 |
| `txn_ts` | timestamp | Not in the future |
| `txn_date` | date | `to_date(txn_ts)` |
| `merchant` | string | Trimmed |
| `last_updated_ts` | timestamp | Row only replaced by a strictly newer version |
| `_source_file`, `_batch_id` | string | File and run that last wrote the row |
| `_silver_updated_at` | timestamp | When the row was last written |

### `quarantine_transactions`
Every row that failed validation, with its original values.

| Column | Type | Notes |
|---|---|---|
| the ten raw columns | string | Exactly as they arrived in Bronze |
| `failed_rules` | array<string> | Names of every rule the row broke |
| `_source_file`, `_batch_id` | string | |
| `quarantined_at` | timestamp | |

Validation rules (`src/validation.py`): `txn_id_not_null`, `amount_positive`, `txn_ts_valid`,
`last_updated_ts_valid`, `account_id_format`, `account_id_exists`, `currency_allowed`,
`txn_type_allowed`, `channel_allowed`, `status_allowed`.

## Gold

### `fact_transactions`
Silver columns used for reporting, plus `date_key` (int `yyyyMMdd`), `is_high_value`
(`amount >= 10,000`) and `_gold_updated_at`.

### `dim_account`
Latest account master row per `account_id`: `customer_id, account_type, branch_code, currency,
open_date (date), account_status`.

### `dim_date`
One row per calendar date between the first and last transaction date: `date_key,
calendar_date, year, quarter, month, month_name, day_of_month, day_name, is_weekend`.

### `daily_account_summary`
Grain: `txn_date, account_id`, POSTED transactions only.

| Column | Notes |
|---|---|
| `date_key` | |
| `txn_count` | Posted transactions |
| `total_debits` | DEBIT + TRANSFER + FEE |
| `total_credits` | CREDIT |
| `net_amount` | `total_credits - total_debits` |

### `kpi_daily`
Grain: `txn_date`. 28 KPIs, see [kpi_definitions.md](kpi_definitions.md).

## Control tables

### `reconciliation_results`
| Column | Type | Notes |
|---|---|---|
| `check_name` | string | e.g. `amount_by_txn_type:DEBIT` |
| `source_value` | decimal(20,2) | |
| `target_value` | decimal(20,2) | |
| `difference` | decimal(20,2) | `target - source` |
| `status` | string | PASS or FAIL |
| `run_id` | string | |
| `checked_at` | timestamp | |

### `run_log`
| Column | Type | Notes |
|---|---|---|
| `run_id` | string | |
| `stage` | string | bronze_ingest, silver_transform, gold_build, reconcile |
| `started_at`, `ended_at` | timestamp | |
| `status` | string | SUCCESS or FAILED |
| `rows_in`, `rows_out`, `rows_quarantined` | long | |
| `error_message` | string | Exception type and message when FAILED |
