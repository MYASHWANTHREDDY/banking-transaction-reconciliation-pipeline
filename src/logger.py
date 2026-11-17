import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from config import config

LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
ERROR_MESSAGE_MAX_LEN = 2000

RUN_LOG_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("stage", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("ended_at", TimestampType(), False),
        StructField("status", StringType(), False),
        StructField("rows_in", LongType(), True),
        StructField("rows_out", LongType(), True),
        StructField("rows_quarantined", LongType(), True),
        StructField("error_message", StringType(), True),
    ]
)


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    return logging.getLogger(name)


logger = get_logger(__name__)


@dataclass
class StageMetrics:
    rows_in: int = 0
    rows_out: int = 0
    rows_quarantined: int = 0


def write_run_log(
    spark: SparkSession,
    run_id: str,
    stage: str,
    started_at: datetime,
    status: str,
    metrics: StageMetrics,
    error_message: str | None = None,
) -> None:
    row = (
        run_id,
        stage,
        started_at,
        datetime.now(timezone.utc),
        status,
        metrics.rows_in,
        metrics.rows_out,
        metrics.rows_quarantined,
        error_message,
    )
    (
        spark.createDataFrame([row], RUN_LOG_SCHEMA)
        .write.format("delta")
        .mode("append")
        .saveAsTable(config.table(config.RUN_LOG_TABLE))
    )


@contextmanager
def track_stage(spark: SparkSession, run_id: str, stage: str) -> Iterator[StageMetrics]:
    metrics = StageMetrics()
    started_at = datetime.now(timezone.utc)
    logger.info("run_id=%s stage=%s started", run_id, stage)
    try:
        yield metrics
    except Exception as exc:
        logger.exception("run_id=%s stage=%s failed", run_id, stage)
        error = f"{type(exc).__name__}: {exc}"[:ERROR_MESSAGE_MAX_LEN]
        write_run_log(spark, run_id, stage, started_at, "FAILED", metrics, error)
        raise
    write_run_log(spark, run_id, stage, started_at, "SUCCESS", metrics)
    logger.info(
        "run_id=%s stage=%s succeeded rows_in=%d rows_out=%d rows_quarantined=%d",
        run_id,
        stage,
        metrics.rows_in,
        metrics.rows_out,
        metrics.rows_quarantined,
    )
