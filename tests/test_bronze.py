from datetime import date

import pytest

from config import config
from src.bronze import ingest_bronze, txn_file_date
from src.generate_data import generate


@pytest.fixture
def landing(tmp_path):
    generate(
        landing_path=str(tmp_path),
        num_accounts=50,
        num_days=2,
        rows_per_day=300,
        update_count=20,
        new_row_count=50,
        seed=11,
    )
    return str(tmp_path)


@pytest.fixture
def clean_bronze(spark):
    for name in [config.BRONZE_TXN_TABLE, config.BRONZE_ACCT_TABLE, config.PROCESSED_FILES_TABLE]:
        spark.sql(f"DROP TABLE IF EXISTS {config.table(name)}")


def test_txn_file_date_parses_only_daily_extracts():
    assert txn_file_date("transactions_20240301.csv") == date(2024, 3, 1)
    assert txn_file_date("accounts.csv") is None
    assert txn_file_date("transactions_latest.csv") is None


def test_rerun_does_not_reload_processed_files(spark, landing, clean_bronze):
    first = ingest_bronze(spark, "run_1", date(2024, 3, 2), landing)
    second = ingest_bronze(spark, "run_2", date(2024, 3, 2), landing)

    bronze = spark.table(config.table(config.BRONZE_TXN_TABLE))
    assert first["files"] == 3
    assert second == {"files": 0, "txn_rows": 0, "acct_rows": 0}
    assert bronze.count() == first["txn_rows"]
    assert {r._batch_id for r in bronze.select("_batch_id").distinct().collect()} == {"run_1"}


def test_run_date_controls_which_files_load(spark, landing, clean_bronze):
    ingest_bronze(spark, "run_1", date(2024, 3, 2), landing)
    later = ingest_bronze(spark, "run_2", date(2024, 3, 3), landing)

    files = spark.table(config.table(config.PROCESSED_FILES_TABLE))
    assert later["files"] == 1
    assert files.where("batch_id = 'run_2'").first().file_name == "transactions_20240303.csv"


def test_audit_columns_are_populated(spark, landing, clean_bronze):
    ingest_bronze(spark, "run_1", date(2024, 3, 1), landing)
    row = spark.table(config.table(config.BRONZE_TXN_TABLE)).first()
    assert row._source_file == "transactions_20240301.csv"
    assert row._batch_id == "run_1"
    assert row._ingested_at is not None
