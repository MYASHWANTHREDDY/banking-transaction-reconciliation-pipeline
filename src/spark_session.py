import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from config import config


def get_spark(
    app_name: str = "banking-txn-recon",
    warehouse_path: str | None = None,
    metastore_path: str | None = None,
) -> SparkSession:
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()

    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    warehouse_path = warehouse_path or config.WAREHOUSE_PATH
    metastore_path = metastore_path or config.METASTORE_PATH
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", warehouse_path)
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore_path};create=true",
        )
        .config("spark.sql.session.timeZone", "UTC")
        # A laptop has a handful of cores; the default 200 shuffle partitions just adds overhead.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ensure_schema(spark: SparkSession) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.SCHEMA}")
