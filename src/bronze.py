from datetime import date, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from config import config
from src.logger import get_logger

logger = get_logger(__name__)

TXN_RAW_SCHEMA = StructType(
    [
        StructField(name, StringType(), True)
        for name in [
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
    ]
)
ACCT_RAW_SCHEMA = StructType(
    [
        StructField(name, StringType(), True)
        for name in [
            "account_id",
            "customer_id",
            "account_type",
            "branch_code",
            "currency",
            "open_date",
            "account_status",
        ]
    ]
)


def txn_file_date(file_name: str) -> date | None:
    if not (file_name.startswith(config.TXN_FILE_PREFIX) and file_name.endswith(".csv")):
        return None
    stamp = file_name[len(config.TXN_FILE_PREFIX) : -len(".csv")]
    try:
        return datetime.strptime(stamp, config.TXN_FILE_DATE_FORMAT).date()
    except ValueError:
        return None


def list_landing_files(landing_path: str, run_date: date) -> tuple[list[str], list[str]]:
    """Return (transaction file names due by run_date, account master file names)."""
    names = sorted(p.name for p in Path(landing_path).iterdir() if p.is_file())
    txn_files = [n for n in names if (d := txn_file_date(n)) is not None and d <= run_date]
    acct_files = [n for n in names if n == config.ACCOUNTS_FILE]
    return txn_files, acct_files


def get_processed_files(spark: SparkSession) -> set[str]:
    name = config.table(config.PROCESSED_FILES_TABLE)
    if not spark.catalog.tableExists(name):
        return set()
    return {row.file_name for row in spark.table(name).select("file_name").collect()}


def read_landing_csv(
    spark: SparkSession, landing_path: str, file_names: list[str], schema: StructType, run_id: str
) -> DataFrame:
    paths = [str(Path(landing_path) / n) for n in file_names]
    return (
        spark.read.option("header", True)
        .schema(schema)
        .csv(paths)
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(run_id))
    )


def append_to_bronze(
    spark: SparkSession, df: DataFrame, table_name: str, file_type: str, run_id: str
) -> int:
    df.write.format("delta").mode("append").saveAsTable(config.table(table_name))
    file_counts = (
        spark.table(config.table(table_name))
        .where(F.col("_batch_id") == run_id)
        .groupBy("_source_file")
        .count()
        .select(
            F.col("_source_file").alias("file_name"),
            F.lit(file_type).alias("file_type"),
            F.col("count").alias("row_count"),
            F.lit(run_id).alias("batch_id"),
            F.current_timestamp().alias("processed_at"),
        )
    )
    file_counts.write.format("delta").mode("append").saveAsTable(
        config.table(config.PROCESSED_FILES_TABLE)
    )
    return sum(row.row_count for row in file_counts.collect())


def ingest_bronze(
    spark: SparkSession, run_id: str, run_date: date, landing_path: str = config.LANDING_PATH
) -> dict:
    txn_files, acct_files = list_landing_files(landing_path, run_date)
    processed = get_processed_files(spark)
    new_txn_files = [f for f in txn_files if f not in processed]
    new_acct_files = [f for f in acct_files if f not in processed]
    logger.info(
        "run_id=%s new txn files=%s new account files=%s", run_id, new_txn_files, new_acct_files
    )

    result = {"files": len(new_txn_files) + len(new_acct_files), "txn_rows": 0, "acct_rows": 0}
    if new_acct_files:
        acct_df = read_landing_csv(spark, landing_path, new_acct_files, ACCT_RAW_SCHEMA, run_id)
        result["acct_rows"] = append_to_bronze(
            spark, acct_df, config.BRONZE_ACCT_TABLE, "accounts", run_id
        )
    if new_txn_files:
        txn_df = read_landing_csv(spark, landing_path, new_txn_files, TXN_RAW_SCHEMA, run_id)
        result["txn_rows"] = append_to_bronze(
            spark, txn_df, config.BRONZE_TXN_TABLE, "transactions", run_id
        )
    return result
