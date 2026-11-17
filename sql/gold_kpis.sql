-- Daily KPIs over fact_scope, a temp view holding fact_transactions rows for the dates touched
-- by the current batch. Value KPIs use POSTED transactions only; volume and rate KPIs use all
-- statuses so failures and reversals stay visible. Definitions: docs/kpi_definitions.md

-- name: kpi_daily
WITH channel_counts AS (
    SELECT
        txn_date,
        channel,
        COUNT(*) AS channel_txn_count,
        ROW_NUMBER() OVER (PARTITION BY txn_date ORDER BY COUNT(*) DESC, channel) AS channel_rank
    FROM fact_scope
    GROUP BY txn_date, channel
),

top_channel AS (
    SELECT txn_date, channel AS top_channel, channel_txn_count AS top_channel_txn_count
    FROM channel_counts
    WHERE channel_rank = 1
),

daily AS (
    SELECT
        txn_date,
        MIN(date_key) AS date_key,
        COUNT(*) AS txn_count,
        COUNT_IF(status = 'POSTED') AS posted_txn_count,
        COUNT_IF(status = 'PENDING') AS pending_txn_count,
        COUNT_IF(status = 'FAILED') AS failed_txn_count,
        COUNT_IF(status = 'REVERSED') AS reversed_txn_count,
        SUM(CASE WHEN status = 'POSTED' THEN amount ELSE 0 END) AS total_posted_value,
        AVG(CASE WHEN status = 'POSTED' THEN amount END) AS avg_posted_value,
        PERCENTILE_APPROX(CASE WHEN status = 'POSTED' THEN amount END, 0.5) AS median_posted_value,
        MAX(CASE WHEN status = 'POSTED' THEN amount END) AS max_posted_value,
        SUM(CASE WHEN status = 'POSTED' AND txn_type IN ('DEBIT', 'TRANSFER', 'FEE')
                 THEN amount ELSE 0 END) AS total_debit_value,
        SUM(CASE WHEN status = 'POSTED' AND txn_type = 'CREDIT'
                 THEN amount ELSE 0 END) AS total_credit_value,
        SUM(CASE WHEN status = 'POSTED' AND txn_type = 'FEE' THEN amount ELSE 0 END) AS fee_revenue,
        COUNT_IF(status = 'POSTED' AND txn_type = 'FEE') AS fee_txn_count,
        SUM(CASE WHEN status = 'POSTED' AND txn_type = 'TRANSFER'
                 THEN amount ELSE 0 END) AS transfer_value,
        COUNT(DISTINCT CASE WHEN status = 'POSTED' THEN account_id END) AS active_accounts,
        COUNT_IF(status = 'POSTED' AND is_high_value) AS high_value_txn_count,
        SUM(CASE WHEN status = 'POSTED' AND is_high_value
                 THEN amount ELSE 0 END) AS high_value_txn_value,
        COUNT_IF(channel IN ('ONLINE', 'MOBILE')) AS digital_txn_count,
        COUNT_IF(status = 'POSTED' AND channel = 'ATM' AND txn_type = 'DEBIT') AS atm_withdrawal_count,
        COUNT_IF(currency <> 'USD') AS non_usd_txn_count,
        COUNT(DISTINCT merchant) AS distinct_merchants
    FROM fact_scope
    GROUP BY txn_date
)

SELECT
    d.txn_date,
    d.date_key,
    d.txn_count,
    d.posted_txn_count,
    d.pending_txn_count,
    d.failed_txn_count,
    d.reversed_txn_count,
    ROUND(d.failed_txn_count / d.txn_count, 4) AS failed_txn_rate,
    ROUND(d.reversed_txn_count / d.txn_count, 4) AS reversal_rate,
    d.total_posted_value,
    ROUND(d.avg_posted_value, 2) AS avg_posted_value,
    d.median_posted_value,
    d.max_posted_value,
    d.total_debit_value,
    d.total_credit_value,
    d.total_credit_value - d.total_debit_value AS net_flow,
    ROUND(d.total_debit_value / NULLIF(d.total_credit_value, 0), 4) AS debit_credit_ratio,
    d.fee_revenue,
    d.fee_txn_count,
    d.transfer_value,
    d.active_accounts,
    ROUND(d.posted_txn_count / NULLIF(d.active_accounts, 0), 2) AS avg_txns_per_active_account,
    d.high_value_txn_count,
    ROUND(d.high_value_txn_value / NULLIF(d.total_posted_value, 0), 4) AS high_value_value_share,
    t.top_channel,
    ROUND(t.top_channel_txn_count / d.txn_count, 4) AS top_channel_share,
    ROUND(d.digital_txn_count / d.txn_count, 4) AS digital_channel_share,
    d.atm_withdrawal_count,
    ROUND(d.non_usd_txn_count / d.txn_count, 4) AS non_usd_txn_share,
    d.distinct_merchants,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM daily AS d
INNER JOIN top_channel AS t ON d.txn_date = t.txn_date;
