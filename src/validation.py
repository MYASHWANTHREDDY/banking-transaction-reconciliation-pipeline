from collections.abc import Callable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from config import config


def rule_txn_id_not_null() -> Column:
    return F.col("txn_id").isNotNull()


def rule_amount_positive() -> Column:
    return F.col("amount").isNotNull() & (F.col("amount") > 0)


def rule_txn_ts_valid() -> Column:
    return F.col("txn_ts").isNotNull() & (F.col("txn_ts") <= F.current_timestamp())


def rule_last_updated_ts_valid() -> Column:
    return F.col("last_updated_ts").isNotNull()


def rule_account_id_format() -> Column:
    return F.col("account_id").rlike(config.ACCOUNT_ID_PATTERN)


def rule_account_id_exists() -> Column:
    return F.col("_account_exists")


def rule_currency_allowed() -> Column:
    return F.col("currency").isin(config.ALLOWED_CURRENCIES)


def rule_txn_type_allowed() -> Column:
    return F.col("txn_type").isin(config.ALLOWED_TXN_TYPES)


def rule_channel_allowed() -> Column:
    return F.col("channel").isin(config.ALLOWED_CHANNELS)


def rule_status_allowed() -> Column:
    return F.col("status").isin(config.ALLOWED_STATUSES)


VALIDATION_RULES: dict[str, Callable[[], Column]] = {
    "txn_id_not_null": rule_txn_id_not_null,
    "amount_positive": rule_amount_positive,
    "txn_ts_valid": rule_txn_ts_valid,
    "last_updated_ts_valid": rule_last_updated_ts_valid,
    "account_id_format": rule_account_id_format,
    "account_id_exists": rule_account_id_exists,
    "currency_allowed": rule_currency_allowed,
    "txn_type_allowed": rule_txn_type_allowed,
    "channel_allowed": rule_channel_allowed,
    "status_allowed": rule_status_allowed,
}


def flag_known_accounts(txn_df: DataFrame, accounts_df: DataFrame) -> DataFrame:
    known = accounts_df.select("account_id").distinct().withColumn("_account_exists", F.lit(True))
    return txn_df.join(F.broadcast(known), on="account_id", how="left").fillna(
        False, subset=["_account_exists"]
    )


def add_failed_rules(df: DataFrame) -> DataFrame:
    # A rule that evaluates to null (e.g. comparing a null amount) must count as a failure.
    checks = [
        F.when(~F.coalesce(rule(), F.lit(False)), F.lit(name))
        for name, rule in VALIDATION_RULES.items()
    ]
    return df.withColumn("failed_rules", F.array_compact(F.array(*checks)))


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    passed = F.size("failed_rules") == 0
    return df.where(passed), df.where(~passed)
