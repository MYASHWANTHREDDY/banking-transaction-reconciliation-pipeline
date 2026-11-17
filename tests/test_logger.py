import pytest

from config import config
from src.logger import track_stage


def test_track_stage_logs_success_and_failure(spark):
    with track_stage(spark, "run_ok", "bronze_ingest") as metrics:
        metrics.rows_in = 10
        metrics.rows_out = 9

    with pytest.raises(ValueError, match="bad file"):
        with track_stage(spark, "run_bad", "bronze_ingest"):
            raise ValueError("bad file")

    rows = {
        r["run_id"]: r
        for r in spark.table(config.table(config.RUN_LOG_TABLE))
        .where("run_id IN ('run_ok', 'run_bad')")
        .collect()
    }
    assert rows["run_ok"]["status"] == "SUCCESS"
    assert rows["run_ok"]["rows_out"] == 9
    assert rows["run_bad"]["status"] == "FAILED"
    assert rows["run_bad"]["error_message"] == "ValueError: bad file"
