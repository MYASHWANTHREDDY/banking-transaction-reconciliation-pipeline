from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import config
from src.logger import get_logger
from src.sql_loader import load_queries

logger = get_logger(__name__)

DEBIT_TYPES = ["DEBIT", "TRANSFER", "FEE"]


def changed_silver_rows(spark: SparkSession, run_id: str) -> DataFrame:
    return spark.table(config.table(config.SILVER_TXN_TABLE)).where(F.col("_batch_id") == run_id)


def to_fact(silver_df: DataFrame) -> DataFrame:
    return silver_df.select(
        "txn_id",
        F.date_format("txn_date", "yyyyMMdd").cast("int").alias("date_key"),
        "txn_date",
        "account_id",
        "txn_type",
        "amount",
        "currency",
        "channel",
        "merchant",
        "status",
        "txn_ts",
        "last_updated_ts",
        (F.col("amount") >= config.HIGH_VALUE_TXN_THRESHOLD).alias("is_high_value"),
        "_batch_id",
        F.current_timestamp().alias("_gold_updated_at"),
    )


def merge_fact(spark: SparkSession, fact_df: DataFrame) -> dict:
    name = config.table(config.FACT_TXN_TABLE)
    if not spark.catalog.tableExists(name):
        fact_df.limit(0).write.format("delta").saveAsTable(name)
    target = DeltaTable.forName(spark, name)
    (
        target.alias("t")
        .merge(fact_df.alias("s"), "t.txn_id = s.txn_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = target.history(1).select("operationMetrics").first()[0]
    return {
        "inserted": int(metrics.get("numTargetRowsInserted", 0)),
        "updated": int(metrics.get("numTargetRowsUpdated", 0)),
    }


def build_dim_account(spark: SparkSession) -> None:
    latest_first = Window.partitionBy("account_id").orderBy(F.col("_ingested_at").desc())
    accounts = (
        spark.table(config.table(config.BRONZE_ACCT_TABLE))
        .withColumn("account_id", F.upper(F.trim("account_id")))
        .withColumn("_rn", F.row_number().over(latest_first))
        .where("_rn = 1")
        .select(
            "account_id",
            "customer_id",
            "account_type",
            "branch_code",
            "currency",
            F.to_date("open_date").alias("open_date"),
            "account_status",
        )
    )
    accounts.write.format("delta").mode("overwrite").saveAsTable(
        config.table(config.DIM_ACCOUNT_TABLE)
    )


def build_dim_date(spark: SparkSession) -> None:
    bounds = spark.table(config.table(config.FACT_TXN_TABLE)).agg(
        F.min("txn_date").alias("start"), F.max("txn_date").alias("end")
    )
    dates = bounds.select(F.explode(F.sequence("start", "end")).alias("calendar_date")).select(
        F.date_format("calendar_date", "yyyyMMdd").cast("int").alias("date_key"),
        "calendar_date",
        F.year("calendar_date").alias("year"),
        F.quarter("calendar_date").alias("quarter"),
        F.month("calendar_date").alias("month"),
        F.date_format("calendar_date", "MMMM").alias("month_name"),
        F.dayofmonth("calendar_date").alias("day_of_month"),
        F.date_format("calendar_date", "EEEE").alias("day_name"),
        F.dayofweek("calendar_date").isin(1, 7).alias("is_weekend"),
    )
    dates.write.format("delta").mode("overwrite").saveAsTable(config.table(config.DIM_DATE_TABLE))


def replace_dates(spark: SparkSession, df: DataFrame, table_name: str, dates: list[date]) -> None:
    name = config.table(table_name)
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(name):
        date_list = ", ".join(f"'{d.isoformat()}'" for d in dates)
        writer = writer.option("replaceWhere", f"txn_date IN ({date_list})")
    writer.saveAsTable(name)


def daily_account_summary(fact_scope: DataFrame) -> DataFrame:
    posted = fact_scope.where(F.col("status") == "POSTED")
    is_debit = F.col("txn_type").isin(DEBIT_TYPES)
    is_credit = F.col("txn_type") == "CREDIT"
    return (
        posted.groupBy("txn_date", "date_key", "account_id")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum(F.when(is_debit, F.col("amount")).otherwise(0)).alias("total_debits"),
            F.sum(F.when(is_credit, F.col("amount")).otherwise(0)).alias("total_credits"),
        )
        .withColumn("net_amount", F.col("total_credits") - F.col("total_debits"))
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_gold(spark: SparkSession, run_id: str) -> dict:
    changed = changed_silver_rows(spark, run_id)
    rows_in = changed.count()
    fact_result = merge_fact(spark, to_fact(changed))

    affected_dates = sorted(row.txn_date for row in changed.select("txn_date").distinct().collect())
    if affected_dates:
        fact_scope = spark.table(config.table(config.FACT_TXN_TABLE)).where(
            F.col("txn_date").isin(affected_dates)
        )
        fact_scope.createOrReplaceTempView("fact_scope")
        replace_dates(
            spark,
            daily_account_summary(fact_scope),
            config.DAILY_ACCT_SUMMARY_TABLE,
            affected_dates,
        )
        kpis = spark.sql(load_queries("gold_kpis.sql")["kpi_daily"])
        replace_dates(spark, kpis, config.KPI_DAILY_TABLE, affected_dates)

    build_dim_account(spark)
    build_dim_date(spark)

    result = {"rows_in": rows_in, "affected_dates": len(affected_dates), **fact_result}
    logger.info("run_id=%s gold result %s", run_id, result)
    return result
