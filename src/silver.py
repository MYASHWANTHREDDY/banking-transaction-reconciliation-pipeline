from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import config
from src.logger import get_logger
from src.validation import add_failed_rules, flag_known_accounts, split_valid_invalid

logger = get_logger(__name__)

RAW_COLUMNS = [
    "txn_id",
    "account_id",
    "txn_type",
    "amount",
    "currency",
    "txn_ts",
    "merchant",
    "channel",
    "status",
    "last_updated_ts",
]
SILVER_COLUMNS = [
    "txn_id",
    "account_id",
    "txn_type",
    "amount",
    "currency",
    "txn_ts",
    "txn_date",
    "merchant",
    "channel",
    "status",
    "last_updated_ts",
    "_source_file",
    "_batch_id",
]


def clean_str(name: str) -> Column:
    return F.nullif(F.trim(F.col(name)), F.lit(""))


def parse_ts(name: str) -> Column:
    # Only parse strings already in the extract format, so odd values become null instead of
    # raising parser errors when ANSI mode is on (the Databricks default).
    value = clean_str(name)
    return F.when(
        value.rlike(config.TIMESTAMP_PATTERN),
        F.try_to_timestamp(value, F.lit(config.TIMESTAMP_FORMAT)),
    )


def standardize(bronze_df: DataFrame) -> DataFrame:
    return bronze_df.select(
        clean_str("txn_id").alias("txn_id"),
        F.upper(clean_str("account_id")).alias("account_id"),
        F.upper(clean_str("txn_type")).alias("txn_type"),
        F.expr(f"try_cast(trim(amount) AS {config.AMOUNT_TYPE})").alias("amount"),
        F.upper(clean_str("currency")).alias("currency"),
        parse_ts("txn_ts").alias("txn_ts"),
        clean_str("merchant").alias("merchant"),
        F.upper(clean_str("channel")).alias("channel"),
        F.upper(clean_str("status")).alias("status"),
        parse_ts("last_updated_ts").alias("last_updated_ts"),
        *[F.col(c).alias(f"raw_{c}") for c in RAW_COLUMNS],
        F.sha2(F.concat_ws("||", *RAW_COLUMNS), 256).alias("_record_hash"),
        "_source_file",
        "_batch_id",
    ).withColumn("txn_date", F.to_date("txn_ts"))


def dedupe_latest(df: DataFrame) -> DataFrame:
    # Tie-breakers make the pick deterministic, which MERGE needs: one source row per key.
    latest_first = Window.partitionBy("txn_id").orderBy(
        F.col("last_updated_ts").desc_nulls_last(),
        F.col("_source_file").desc(),
        F.col("_record_hash").desc(),
    )
    ranked = df.withColumn("_rn", F.row_number().over(latest_first))
    # Rows without a txn_id cannot be deduped; keep them all so validation quarantines them.
    return ranked.where(F.col("txn_id").isNull() | (F.col("_rn") == 1)).drop("_rn")


def load_accounts(spark: SparkSession) -> DataFrame:
    return spark.table(config.table(config.BRONZE_ACCT_TABLE)).select(
        F.upper(clean_str("account_id")).alias("account_id")
    )


def to_quarantine(invalid_df: DataFrame) -> DataFrame:
    return invalid_df.select(
        *[F.col(f"raw_{c}").alias(c) for c in RAW_COLUMNS],
        "failed_rules",
        "_source_file",
        "_batch_id",
        F.current_timestamp().alias("quarantined_at"),
    )


def replace_batch(spark: SparkSession, df: DataFrame, table_name: str, run_id: str) -> None:
    """Overwrite only this batch's rows so a retried run does not duplicate them."""
    name = config.table(table_name)
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(name):
        writer = writer.option("replaceWhere", f"_batch_id = '{run_id}'")
    writer.saveAsTable(name)


def merge_into_silver(spark: SparkSession, valid_df: DataFrame) -> dict:
    name = config.table(config.SILVER_TXN_TABLE)
    source = valid_df.select(*SILVER_COLUMNS).withColumn(
        "_silver_updated_at", F.current_timestamp()
    )
    if not spark.catalog.tableExists(name):
        source.limit(0).write.format("delta").saveAsTable(name)

    target = DeltaTable.forName(spark, name)
    (
        target.alias("t")
        .merge(source.alias("s"), "t.txn_id = s.txn_id")
        .whenMatchedUpdateAll(condition="s.last_updated_ts > t.last_updated_ts")
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = target.history(1).select("operationMetrics").first()[0]
    return {
        "inserted": int(metrics.get("numTargetRowsInserted", 0)),
        "updated": int(metrics.get("numTargetRowsUpdated", 0)),
    }


def transform_silver(spark: SparkSession, run_id: str) -> dict:
    bronze = spark.table(config.table(config.BRONZE_TXN_TABLE)).where(F.col("_batch_id") == run_id)
    rows_in = bronze.count()

    deduped = dedupe_latest(standardize(bronze))
    flagged = add_failed_rules(flag_known_accounts(deduped, load_accounts(spark))).cache()
    valid, invalid = split_valid_invalid(flagged)

    replace_batch(spark, to_quarantine(invalid), config.QUARANTINE_TABLE, run_id)
    merge_result = merge_into_silver(spark, valid)

    result = {
        "rows_in": rows_in,
        "duplicates_removed": rows_in - flagged.count(),
        "valid": valid.count(),
        "quarantined": invalid.count(),
        **merge_result,
    }
    flagged.unpersist()
    logger.info("run_id=%s silver result %s", run_id, result)
    return result
