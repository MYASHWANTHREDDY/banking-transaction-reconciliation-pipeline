from datetime import date
from decimal import Decimal

import pytest

from config import config
from src.generate_data import generate
from src.reconciliation import ReconciliationError, evaluate, reconcile, run_checks
from src.run_pipeline import run_pipeline


@pytest.fixture
def landing(tmp_path):
    generate(
        landing_path=str(tmp_path),
        num_accounts=100,
        num_days=2,
        rows_per_day=600,
        update_count=30,
        new_row_count=150,
        seed=5,
    )
    return str(tmp_path)


def statuses(results: list[tuple]) -> dict[str, str]:
    return {r[0]: r[4] for r in results}


def test_evaluate_applies_tolerance():
    assert evaluate("a", "amount", Decimal("100.00"), Decimal("100.01"))[4] == "PASS"
    assert evaluate("a", "amount", Decimal("100.00"), Decimal("100.02"))[4] == "FAIL"
    assert evaluate("c", "count", 10, 10)[4] == "PASS"
    assert evaluate("c", "count", 10, 9)[4] == "FAIL"


def test_clean_runs_pass_including_day2_updates(spark, landing, reset_tables):
    run_pipeline(spark, date(2024, 3, 2), "run_1", landing)
    run_pipeline(spark, date(2024, 3, 3), "run_2", landing)

    for run_id in ["run_1", "run_2"]:
        results = spark.table(config.table(config.RECON_RESULTS_TABLE)).where(
            f"run_id = '{run_id}'"
        )
        assert results.count() > 5
        assert results.where("status = 'FAIL'").count() == 0


def test_rerun_with_no_new_files_adds_no_rows(spark, landing, reset_tables):
    run_pipeline(spark, date(2024, 3, 3), "run_1", landing)
    counts = {
        t: spark.table(config.table(t)).count()
        for t in [config.BRONZE_TXN_TABLE, config.SILVER_TXN_TABLE, config.FACT_TXN_TABLE]
    }

    run_pipeline(spark, date(2024, 3, 3), "run_2", landing)

    for t, count in counts.items():
        assert spark.table(config.table(t)).count() == count


def test_tampered_silver_amount_fails_reconciliation(spark, landing, reset_tables):
    run_pipeline(spark, date(2024, 3, 2), "run_1", landing)
    silver = config.table(config.SILVER_TXN_TABLE)
    txn_id = spark.table(silver).where("txn_type = 'DEBIT'").first().txn_id
    spark.sql(f"UPDATE {silver} SET amount = amount + 500 WHERE txn_id = '{txn_id}'")

    results = statuses(run_checks(spark, "run_1"))
    assert results["amount_by_txn_type:DEBIT"] == "FAIL"
    assert results["silver_vs_fact_total_amount"] == "FAIL"
    assert results["record_count_bronze_vs_silver_plus_quarantine"] == "PASS"
    with pytest.raises(ReconciliationError):
        reconcile(spark, "run_1")


def test_dropped_silver_row_fails_record_count(spark, landing, reset_tables):
    run_pipeline(spark, date(2024, 3, 2), "run_1", landing)
    silver = config.table(config.SILVER_TXN_TABLE)
    txn_id = spark.table(silver).first().txn_id
    spark.sql(f"DELETE FROM {silver} WHERE txn_id = '{txn_id}'")

    results = statuses(run_checks(spark, "run_1"))
    assert results["record_count_bronze_vs_silver_plus_quarantine"] == "FAIL"
    assert results["silver_vs_fact_row_count"] == "FAIL"


def test_failed_reconciliation_fails_the_pipeline_run(spark, landing, reset_tables):
    run_pipeline(spark, date(2024, 3, 2), "run_1", landing)
    fact = config.table(config.FACT_TXN_TABLE)
    spark.sql(f"UPDATE {fact} SET amount = amount * 2 WHERE txn_date = '2024-03-01'")

    with pytest.raises(ReconciliationError):
        run_pipeline(spark, date(2024, 3, 3), "run_2", landing)

    run_log = spark.table(config.table(config.RUN_LOG_TABLE)).where("run_id = 'run_2'")
    assert run_log.where("stage = 'reconcile' AND status = 'FAILED'").count() == 1
