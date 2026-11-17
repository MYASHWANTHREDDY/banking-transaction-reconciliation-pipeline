from datetime import datetime
from decimal import Decimal

import pytest

from src import validation

COLUMNS = [
    "txn_id",
    "account_id",
    "txn_type",
    "amount",
    "currency",
    "txn_ts",
    "channel",
    "status",
    "last_updated_ts",
]
GOOD = {
    "txn_id": "TXN0000000001",
    "account_id": "ACC00000001",
    "txn_type": "DEBIT",
    "amount": Decimal("25.00"),
    "currency": "USD",
    "txn_ts": datetime(2024, 3, 1, 10, 0, 0),
    "channel": "ONLINE",
    "status": "POSTED",
    "last_updated_ts": datetime(2024, 3, 1, 10, 5, 0),
}
SCHEMA = (
    "txn_id string, account_id string, txn_type string, amount decimal(18,2), currency string, "
    "txn_ts timestamp, channel string, status string, last_updated_ts timestamp"
)


@pytest.fixture
def accounts(spark):
    return spark.createDataFrame([("ACC00000001",), ("ACC00000002",)], "account_id string")


def failed_rules_for(spark, accounts, **overrides) -> list[str]:
    row = {**GOOD, **overrides}
    df = spark.createDataFrame([tuple(row[c] for c in COLUMNS)], SCHEMA)
    df = validation.add_failed_rules(validation.flag_known_accounts(df, accounts))
    return df.first().failed_rules


def test_good_row_passes_every_rule(spark, accounts):
    assert failed_rules_for(spark, accounts) == []


@pytest.mark.parametrize(
    "overrides, expected_rule",
    [
        ({"txn_id": None}, "txn_id_not_null"),
        ({"amount": None}, "amount_positive"),
        ({"amount": Decimal("-10.00")}, "amount_positive"),
        ({"amount": Decimal("0.00")}, "amount_positive"),
        ({"txn_ts": None}, "txn_ts_valid"),
        ({"txn_ts": datetime(2031, 1, 1)}, "txn_ts_valid"),
        ({"last_updated_ts": None}, "last_updated_ts_valid"),
        ({"currency": "XYZ"}, "currency_allowed"),
        ({"currency": None}, "currency_allowed"),
        ({"txn_type": "WITHDRAWAL"}, "txn_type_allowed"),
        ({"channel": "FAX"}, "channel_allowed"),
        ({"status": "UNKNOWN"}, "status_allowed"),
    ],
)
def test_each_rule_catches_its_own_failure(spark, accounts, overrides, expected_rule):
    assert failed_rules_for(spark, accounts, **overrides) == [expected_rule]


def test_unknown_account_fails_exists_but_not_format(spark, accounts):
    assert failed_rules_for(spark, accounts, account_id="ACC99999999") == ["account_id_exists"]


def test_malformed_account_fails_format_and_exists(spark, accounts):
    assert failed_rules_for(spark, accounts, account_id="AC-00000001") == [
        "account_id_format",
        "account_id_exists",
    ]


def test_multiple_failures_are_all_recorded(spark, accounts):
    rules = failed_rules_for(spark, accounts, amount=None, currency="XYZ")
    assert rules == ["amount_positive", "currency_allowed"]


def test_split_valid_invalid(spark, accounts):
    rows = [tuple(GOOD[c] for c in COLUMNS), tuple({**GOOD, "amount": None}[c] for c in COLUMNS)]
    df = spark.createDataFrame(rows, SCHEMA)
    flagged = validation.add_failed_rules(validation.flag_known_accounts(df, accounts))
    valid, invalid = validation.split_valid_invalid(flagged)
    assert valid.count() == 1
    assert invalid.count() == 1
