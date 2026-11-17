import pytest
from pyspark.sql import SparkSession

from src.spark_session import ensure_schema, get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> SparkSession:
    base = tmp_path_factory.mktemp("spark")
    session = get_spark(
        app_name="banking-txn-recon-tests",
        warehouse_path=str(base / "warehouse"),
        metastore_path=str(base / "metastore_db"),
    )
    ensure_schema(session)
    yield session
    session.stop()
