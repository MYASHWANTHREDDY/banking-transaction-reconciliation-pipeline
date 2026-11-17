from delta.tables import DeltaTable


def current_version(target: DeltaTable) -> int:
    return target.history(1).first().version


def merge_counts(target: DeltaTable, version_before: int) -> dict:
    latest = target.history(1).first()
    # A MERGE with nothing to change commits no new version, so older metrics must not be reused.
    if latest.version == version_before:
        return {"inserted": 0, "updated": 0}
    return {
        "inserted": int(latest.operationMetrics.get("numTargetRowsInserted", 0)),
        "updated": int(latest.operationMetrics.get("numTargetRowsUpdated", 0)),
    }
