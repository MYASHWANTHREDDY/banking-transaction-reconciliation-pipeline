import csv
from pathlib import Path

import pytest

from src.generate_data import TXN_COLUMNS, generate

SMALL = dict(
    num_accounts=200,
    num_days=3,
    rows_per_day=2000,
    start_date="2024-03-01",
    dirt_rate=0.04,
    update_count=100,
    new_row_count=300,
    seed=7,
)


def read_rows(path: Path) -> list[dict]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


@pytest.fixture(scope="module")
def landing(tmp_path_factory) -> tuple[Path, dict]:
    out = tmp_path_factory.mktemp("landing")
    summary = generate(landing_path=str(out), **SMALL)
    return out, summary


def test_writes_daily_files_accounts_and_update_file(landing):
    out, summary = landing
    names = sorted(p.name for p in out.iterdir())
    assert names == [
        "accounts.csv",
        "transactions_20240301.csv",
        "transactions_20240302.csv",
        "transactions_20240303.csv",
        "transactions_20240304.csv",
    ]
    assert summary["txn_files"] == 4


def test_txn_file_has_expected_columns(landing):
    out, _ = landing
    with (out / "transactions_20240301.csv").open() as f:
        header = f.readline().strip().split(",")
    assert header == TXN_COLUMNS


def test_dirt_rate_is_within_three_to_five_percent(landing):
    _, summary = landing
    dirt_share = summary["dirty_rows"] / summary["txn_rows"]
    assert 0.03 <= dirt_share <= 0.05


def test_duplicate_txn_ids_are_present(landing):
    out, _ = landing
    ids = [r["txn_id"] for r in read_rows(out / "transactions_20240301.csv") if r["txn_id"]]
    assert len(ids) > len(set(ids))


def test_update_file_contains_newer_versions_of_earlier_txns(landing):
    out, _ = landing
    earlier = {}
    for day in ["20240301", "20240302", "20240303"]:
        for row in read_rows(out / f"transactions_{day}.csv"):
            earlier[row["txn_id"]] = row
    update_rows = read_rows(out / "transactions_20240304.csv")
    updates = [r for r in update_rows if r["txn_id"] and r["txn_id"] in earlier]

    assert len(updates) == SMALL["update_count"]
    for row in updates:
        original = earlier[row["txn_id"]]
        assert row["last_updated_ts"] > original["last_updated_ts"]
        assert (row["status"], row["amount"]) != (original["status"], original["amount"])


def test_same_seed_produces_identical_files(tmp_path, landing):
    out, _ = landing
    generate(landing_path=str(tmp_path), **SMALL)
    for name in ["accounts.csv", "transactions_20240302.csv", "transactions_20240304.csv"]:
        assert (tmp_path / name).read_text() == (out / name).read_text()
