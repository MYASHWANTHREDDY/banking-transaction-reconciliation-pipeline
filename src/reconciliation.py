from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

from config import config
from src.logger import get_logger
from src.sql_loader import load_queries

logger = get_logger(__name__)

RECON_SCHEMA = StructType(
    [
        StructField("check_name", StringType(), False),
        StructField("source_value", DecimalType(20, 2), True),
        StructField("target_value", DecimalType(20, 2), True),
        StructField("difference", DecimalType(20, 2), True),
        StructField("status", StringType(), False),
        StructField("run_id", StringType(), False),
        StructField("checked_at", TimestampType(), False),
    ]
)
TOLERANCE = {
    "count": Decimal(config.RECON_COUNT_TOLERANCE),
    "amount": Decimal(str(config.RECON_AMOUNT_TOLERANCE)),
}


class ReconciliationError(Exception):
    pass


def register_views(spark: SparkSession, run_id: str) -> None:
    in_batch = F.col("_batch_id") == run_id
    batch_tables = {
        "bronze_batch": config.BRONZE_TXN_TABLE,
        "silver_batch": config.SILVER_TXN_TABLE,
        "quarantine_batch": config.QUARANTINE_TABLE,
    }
    for view, table_name in batch_tables.items():
        spark.table(config.table(table_name)).where(in_batch).createOrReplaceTempView(view)

    current_tables = {
        "silver_current": config.SILVER_TXN_TABLE,
        "fact_current": config.FACT_TXN_TABLE,
        "summary_current": config.DAILY_ACCT_SUMMARY_TABLE,
        "kpi_current": config.KPI_DAILY_TABLE,
    }
    for view, table_name in current_tables.items():
        spark.table(config.table(table_name)).createOrReplaceTempView(view)


def evaluate(check_name: str, check_type: str, source, target) -> tuple:
    source_value = Decimal(str(source)).quantize(Decimal("0.01"))
    target_value = Decimal(str(target)).quantize(Decimal("0.01"))
    difference = target_value - source_value
    status = "PASS" if abs(difference) <= TOLERANCE[check_type] else "FAIL"
    return check_name, source_value, target_value, difference, status


def run_checks(spark: SparkSession, run_id: str) -> list[tuple]:
    register_views(spark, run_id)
    checked_at = datetime.now(timezone.utc)
    results = []
    for name, sql in load_queries("reconciliation_checks.sql").items():
        if name.startswith("view_"):
            spark.sql(sql)
            continue
        for row in spark.sql(sql).collect():
            check = evaluate(row.check_name, row.check_type, row.source_value, row.target_value)
            results.append((*check, run_id, checked_at))
    return results


def reconcile(spark: SparkSession, run_id: str) -> dict:
    results = run_checks(spark, run_id)
    spark.createDataFrame(results, RECON_SCHEMA).write.format("delta").mode("append").saveAsTable(
        config.table(config.RECON_RESULTS_TABLE)
    )

    failed = [r for r in results if r[4] == "FAIL"]
    for check_name, source_value, target_value, difference, status, *_ in results:
        logger.info(
            "run_id=%s recon %-45s source=%s target=%s diff=%s %s",
            run_id,
            check_name,
            source_value,
            target_value,
            difference,
            status,
        )
    if failed:
        names = ", ".join(r[0] for r in failed)
        raise ReconciliationError(f"{len(failed)} of {len(results)} checks failed: {names}")
    return {"checks": len(results), "passed": len(results) - len(failed)}
