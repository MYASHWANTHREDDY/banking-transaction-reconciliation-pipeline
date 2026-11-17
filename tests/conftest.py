import pytest
from pyspark.sql import SparkSession

from config import config
from src.spark_session import ensure_schema, get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> SparkSession:
    base = tmp_path_factory.mktemp("spark")
    session = get_spark(
        app_name="banking-txn-recon-tests",
        warehouse_path=str(base / "warehouse"),
        metastore_path=str(base / "metastore_db"),
    )
    # Test datasets are tiny, so one shuffle partition is much faster than the local default.
    session.conf.set("spark.sql.shuffle.partitions", "1")
    ensure_schema(session)
    yield session
    session.stop()


@pytest.fixture
def reset_tables(spark) -> None:
    for row in spark.sql(f"SHOW TABLES IN {config.SCHEMA}").collect():
        spark.sql(f"DROP TABLE IF EXISTS {config.SCHEMA}.{row.tableName}")
