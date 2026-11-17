-- Source vs target reconciliation for one batch. Python registers these temp views first:
--   bronze_batch, silver_batch, quarantine_batch  (rows for the current _batch_id)
--   silver_current, fact_current, summary_current, kpi_current  (full tables)
-- Queries named view_* build helper views; every check_* query returns
-- (check_name, check_type, source_value, target_value), check_type being 'count' or 'amount'.

-- name: view_bronze_latest
-- Recomputed here instead of reusing Silver code, so a bug in the transform shows up as a diff.
CREATE OR REPLACE TEMP VIEW bronze_latest AS
WITH ranked AS (
    SELECT
        NULLIF(TRIM(txn_id), '') AS txn_id,
        UPPER(NULLIF(TRIM(txn_type), '')) AS txn_type,
        TRY_CAST(TRIM(amount) AS DECIMAL(18, 2)) AS amount,
        TO_DATE(
            CASE
                WHEN TRIM(txn_ts) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$'
                THEN TRY_TO_TIMESTAMP(TRIM(txn_ts), 'yyyy-MM-dd HH:mm:ss')
            END
        ) AS txn_date,
        ROW_NUMBER() OVER (
            PARTITION BY NULLIF(TRIM(txn_id), '')
            ORDER BY TRIM(last_updated_ts) DESC NULLS LAST
        ) AS rn
    FROM bronze_batch
)
SELECT txn_id, txn_type, amount, txn_date
FROM ranked
WHERE txn_id IS NULL OR rn = 1;

-- name: view_target_rows
CREATE OR REPLACE TEMP VIEW target_rows AS
SELECT txn_type, amount, txn_date
FROM silver_batch
UNION ALL
SELECT
    UPPER(NULLIF(TRIM(txn_type), '')) AS txn_type,
    TRY_CAST(TRIM(amount) AS DECIMAL(18, 2)) AS amount,
    TO_DATE(
        CASE
            WHEN TRIM(txn_ts) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$'
            THEN TRY_TO_TIMESTAMP(TRIM(txn_ts), 'yyyy-MM-dd HH:mm:ss')
        END
    ) AS txn_date
FROM quarantine_batch;

-- name: check_record_counts
-- Each distinct txn_id (plus every row with no txn_id) must land in exactly one of
-- Silver or quarantine. Duplicate rows removed by the dedupe are the difference between
-- raw Bronze rows and this source value.
SELECT
    'record_count_bronze_vs_silver_plus_quarantine' AS check_name,
    'count' AS check_type,
    (SELECT COUNT(*) FROM bronze_latest) AS source_value,
    (SELECT COUNT(*) FROM silver_batch) + (SELECT COUNT(*) FROM quarantine_batch) AS target_value;

-- name: check_amount_by_txn_type
WITH source AS (
    SELECT txn_type, SUM(amount) AS total FROM bronze_latest GROUP BY txn_type
),
target AS (
    SELECT txn_type, SUM(amount) AS total FROM target_rows GROUP BY txn_type
)
SELECT
    CONCAT('amount_by_txn_type:', COALESCE(s.txn_type, t.txn_type, 'NULL')) AS check_name,
    'amount' AS check_type,
    COALESCE(s.total, 0) AS source_value,
    COALESCE(t.total, 0) AS target_value
FROM source AS s
FULL OUTER JOIN target AS t ON s.txn_type <=> t.txn_type;

-- name: check_amount_by_day
WITH source AS (
    SELECT txn_date, SUM(amount) AS total FROM bronze_latest GROUP BY txn_date
),
target AS (
    SELECT txn_date, SUM(amount) AS total FROM target_rows GROUP BY txn_date
)
SELECT
    CONCAT('amount_by_day:', COALESCE(CAST(COALESCE(s.txn_date, t.txn_date) AS STRING), 'NULL'))
        AS check_name,
    'amount' AS check_type,
    COALESCE(s.total, 0) AS source_value,
    COALESCE(t.total, 0) AS target_value
FROM source AS s
FULL OUTER JOIN target AS t ON s.txn_date <=> t.txn_date;

-- name: check_silver_vs_gold
SELECT
    'silver_vs_fact_row_count' AS check_name,
    'count' AS check_type,
    (SELECT COUNT(*) FROM silver_current) AS source_value,
    (SELECT COUNT(*) FROM fact_current) AS target_value
UNION ALL
SELECT
    'silver_vs_fact_total_amount',
    'amount',
    (SELECT COALESCE(SUM(amount), 0) FROM silver_current),
    (SELECT COALESCE(SUM(amount), 0) FROM fact_current)
UNION ALL
SELECT
    'silver_vs_summary_posted_count',
    'count',
    (SELECT COUNT(*) FROM silver_current WHERE status = 'POSTED'),
    (SELECT COALESCE(SUM(txn_count), 0) FROM summary_current)
UNION ALL
SELECT
    'silver_vs_summary_net_amount',
    'amount',
    (
        SELECT COALESCE(SUM(CASE WHEN txn_type = 'CREDIT' THEN amount ELSE -amount END), 0)
        FROM silver_current
        WHERE status = 'POSTED'
    ),
    (SELECT COALESCE(SUM(net_amount), 0) FROM summary_current)
UNION ALL
SELECT
    'summary_vs_kpi_posted_value',
    'amount',
    (SELECT COALESCE(SUM(total_debits + total_credits), 0) FROM summary_current),
    (SELECT COALESCE(SUM(total_posted_value), 0) FROM kpi_current);
