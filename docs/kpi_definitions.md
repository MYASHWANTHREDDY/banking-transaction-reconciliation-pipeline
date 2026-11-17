# KPI definitions

All KPIs live in `kpi_daily`, one row per `txn_date`, computed by `sql/gold_kpis.sql` from
`fact_transactions`.

Two conventions apply throughout:

- **Value KPIs use POSTED transactions only.** Pending, failed and reversed transactions have not
  moved money, so including them would overstate value.
- **Volume and rate KPIs use all statuses**, so failures and reversals stay visible.

Debits are `DEBIT`, `TRANSFER` and `FEE` (money leaving the account). Credits are `CREDIT`.
Transfers in these extracts are outbound only.

| # | KPI | Definition | Statuses |
|---|---|---|---|
| 1 | `txn_count` | Number of transactions on the day | All |
| 2 | `posted_txn_count` | Transactions with status POSTED | POSTED |
| 3 | `pending_txn_count` | Transactions still PENDING | PENDING |
| 4 | `failed_txn_count` | Transactions with status FAILED | FAILED |
| 5 | `reversed_txn_count` | Transactions with status REVERSED | REVERSED |
| 6 | `failed_txn_rate` | `failed_txn_count / txn_count` | All |
| 7 | `reversal_rate` | `reversed_txn_count / txn_count` | All |
| 8 | `total_posted_value` | Sum of `amount` | POSTED |
| 9 | `avg_posted_value` | Average `amount` | POSTED |
| 10 | `median_posted_value` | Approximate median `amount` (`percentile_approx`) | POSTED |
| 11 | `max_posted_value` | Largest single `amount` | POSTED |
| 12 | `total_debit_value` | Sum of `amount` for DEBIT, TRANSFER and FEE | POSTED |
| 13 | `total_credit_value` | Sum of `amount` for CREDIT | POSTED |
| 14 | `net_flow` | `total_credit_value - total_debit_value` | POSTED |
| 15 | `debit_credit_ratio` | `total_debit_value / total_credit_value` (null when no credits) | POSTED |
| 16 | `fee_revenue` | Sum of `amount` for FEE transactions | POSTED |
| 17 | `fee_txn_count` | Number of FEE transactions | POSTED |
| 18 | `transfer_value` | Sum of `amount` for TRANSFER transactions | POSTED |
| 19 | `active_accounts` | Distinct accounts with at least one posted transaction | POSTED |
| 20 | `avg_txns_per_active_account` | `posted_txn_count / active_accounts` | POSTED |
| 21 | `high_value_txn_count` | Transactions with `amount >= HIGH_VALUE_TXN_THRESHOLD` (10,000) | POSTED |
| 22 | `high_value_value_share` | High-value amount / `total_posted_value` | POSTED |
| 23 | `top_channel` | Channel with the most transactions (ties broken alphabetically) | All |
| 24 | `top_channel_share` | Transactions in `top_channel` / `txn_count` | All |
| 25 | `digital_channel_share` | ONLINE + MOBILE transactions / `txn_count` | All |
| 26 | `atm_withdrawal_count` | DEBIT transactions through the ATM channel | POSTED |
| 27 | `non_usd_txn_share` | Transactions not in USD / `txn_count` | All |
| 28 | `distinct_merchants` | Distinct merchant descriptions seen on the day | All |

Rates and shares are rounded to 4 decimals, averages to 2. Amounts are summed in the original
transaction currency; there is no FX conversion (see "Possible improvements" in the README).

## Example: 2024-03-05 from a local run

| KPI | Value |
|---|---|
| txn_count | 14,567 |
| posted_txn_count | 12,341 |
| failed_txn_rate | 0.0527 |
| total_posted_value | 4,469,913.35 |
| avg_posted_value | 362.20 |
| median_posted_value | 69.93 |
| net_flow | 998,727.15 |
| debit_credit_ratio | 0.6347 |
| fee_revenue | 17,372.50 |
| active_accounts | 4,554 |
| top_channel / share | ONLINE / 0.2802 |
| digital_channel_share | 0.5497 |
