from datetime import date

import pytest
from pyspark.sql import functions as F

from config import config
from src.bronze import ingest_bronze
from src.generate_data import generate
from src.silver import dedupe_latest, standardize, transform_silver

UPDATE_COUNT = 40


@pytest.fixture
def landing(tmp_path):
    generate(
        landing_path=str(tmp_path),
        num_accounts=100,
        num_days=3,
        rows_per_day=800,
        update_count=UPDATE_COUNT,
        new_row_count=200,
        seed=21,
    )
    return str(tmp_path)


def silver_snapshot(spark) -> dict:
    rows = spark.table(config.table(config.SILVER_TXN_TABLE)).collect()
    return {r.txn_id: r for r in rows}


def run_batch(spark, run_id: str, run_date: date, landing: str) -> dict:
    ingest_bronze(spark, run_id, run_date, landing)
    return transform_silver(spark, run_id)


def test_dedupe_keeps_latest_version(spark):
    rows = [
        ("TXN1", "ACC00000001", "DEBIT", "10.00", "USD", "2024-03-01 09:00:00", "M", "POS",
         "PENDING", "2024-03-01 09:00:00", "f1.csv", "b1"),
        ("TXN1", "ACC00000001", "DEBIT", "10.00", "USD", "2024-03-01 09:00:00", "M", "POS",
         "POSTED", "2024-03-01 11:00:00", "f1.csv", "b1"),
        (None, "ACC00000001", "DEBIT", "5.00", "USD", "2024-03-01 09:00:00", "M", "POS",
         "POSTED", "2024-03-01 09:00:00", "f1.csv", "b1"),
        (None, "ACC00000001", "DEBIT", "6.00", "USD", "2024-03-01 09:00:00", "M", "POS",
         "POSTED", "2024-03-01 09:00:00", "f1.csv", "b1"),
    ]  # fmt: skip
    columns = (
        "txn_id string, account_id string, txn_type string, amount string, currency string, "
        "txn_ts string, merchant string, channel string, status string, "
        "last_updated_ts string, _source_file string, _batch_id string"
    )
    deduped = dedupe_latest(standardize(spark.createDataFrame(rows, columns)))

    assert deduped.where("txn_id = 'TXN1'").first().status == "POSTED"
    assert deduped.where("txn_id IS NULL").count() == 2


def test_day2_updates_are_upserted_and_unchanged_rows_are_not_touched(spark, landing, reset_tables):
    first = run_batch(spark, "run_1", date(2024, 3, 3), landing)
    before = silver_snapshot(spark)

    second = run_batch(spark, "run_2", date(2024, 3, 4), landing)
    after = silver_snapshot(spark)

    assert first["updated"] == 0
    assert first["inserted"] == first["valid"] == len(before)
    assert second["updated"] == UPDATE_COUNT
    assert len(after) == len(before) + second["inserted"]

    changed_ids = {k for k in before if after[k]._batch_id == "run_2"}
    assert len(changed_ids) == UPDATE_COUNT
    for txn_id in changed_ids:
        assert after[txn_id].last_updated_ts > before[txn_id].last_updated_ts
    for txn_id in before.keys() - changed_ids:
        assert after[txn_id] == before[txn_id]


def test_every_bronze_row_is_valid_quarantined_or_a_removed_duplicate(spark, landing, reset_tables):
    result = run_batch(spark, "run_1", date(2024, 3, 3), landing)
    quarantine = spark.table(config.table(config.QUARANTINE_TABLE))

    assert (
        result["rows_in"] == result["valid"] + result["quarantined"] + result["duplicates_removed"]
    )
    assert result["duplicates_removed"] > 0
    assert quarantine.count() == result["quarantined"]
    assert quarantine.where(F.size("failed_rules") == 0).count() == 0


def test_rerunning_silver_for_same_batch_is_idempotent(spark, landing, reset_tables):
    run_batch(spark, "run_1", date(2024, 3, 3), landing)
    silver_count = spark.table(config.table(config.SILVER_TXN_TABLE)).count()
    quarantine_count = spark.table(config.table(config.QUARANTINE_TABLE)).count()

    rerun = transform_silver(spark, "run_1")

    assert rerun["inserted"] == 0
    assert rerun["updated"] == 0
    assert spark.table(config.table(config.SILVER_TXN_TABLE)).count() == silver_count
    assert spark.table(config.table(config.QUARANTINE_TABLE)).count() == quarantine_count


def test_empty_batch_reports_zero_merge_counts(spark, landing, reset_tables):
    run_batch(spark, "run_1", date(2024, 3, 3), landing)

    empty = run_batch(spark, "run_2", date(2024, 3, 3), landing)

    assert empty["rows_in"] == 0
    assert empty["inserted"] == 0
    assert empty["updated"] == 0
