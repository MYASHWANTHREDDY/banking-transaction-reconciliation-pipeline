import argparse
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession

from config import config
from src.bronze import ingest_bronze
from src.gold import build_gold
from src.logger import get_logger, track_stage
from src.reconciliation import reconcile
from src.silver import transform_silver
from src.spark_session import ensure_schema, get_spark

logger = get_logger("run_pipeline")

STAGES = ["bronze_ingest", "silver_transform", "gold_build", "reconcile"]


def new_run_id(run_date: date) -> str:
    return f"{run_date:%Y%m%d}_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}"


def run_stage(
    spark: SparkSession, run_id: str, stage: str, run_date: date, landing_path: str
) -> dict:
    with track_stage(spark, run_id, stage) as metrics:
        if stage == "bronze_ingest":
            result = ingest_bronze(spark, run_id, run_date, landing_path)
            metrics.rows_in = metrics.rows_out = result["txn_rows"]
        elif stage == "silver_transform":
            result = transform_silver(spark, run_id)
            metrics.rows_in = result["rows_in"]
            metrics.rows_out = result["valid"]
            metrics.rows_quarantined = result["quarantined"]
        elif stage == "gold_build":
            result = build_gold(spark, run_id)
            metrics.rows_in = result["rows_in"]
            metrics.rows_out = result["inserted"] + result["updated"]
        elif stage == "reconcile":
            result = reconcile(spark, run_id)
            metrics.rows_in = result["checks"]
            metrics.rows_out = result["passed"]
        else:
            raise ValueError(f"unknown stage {stage}")
    return result


def run_pipeline(
    spark: SparkSession,
    run_date: date,
    run_id: str | None = None,
    landing_path: str = config.LANDING_PATH,
) -> str:
    run_id = run_id or new_run_id(run_date)
    ensure_schema(spark)
    for stage in STAGES:
        run_stage(spark, run_id, stage, run_date, landing_path)
    return run_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Run all pipeline stages for one run date.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=date.today())
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    logger.info("env=%s schema=%s run_date=%s", config.ENV, config.SCHEMA, args.run_date)
    run_id = run_pipeline(get_spark(), args.run_date, args.run_id)
    logger.info("run_id=%s pipeline finished", run_id)


if __name__ == "__main__":
    main()
