import argparse
import csv
import random
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

from config import config
from src.logger import get_logger

logger = get_logger(__name__)

TXN_COLUMNS = [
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
ACCT_COLUMNS = [
    "account_id",
    "customer_id",
    "account_type",
    "branch_code",
    "currency",
    "open_date",
    "account_status",
]

TXN_TYPE_WEIGHTS = {"DEBIT": 55, "CREDIT": 25, "TRANSFER": 12, "FEE": 8}
CHANNEL_WEIGHTS = {"ONLINE": 30, "MOBILE": 30, "POS": 20, "ATM": 10, "BRANCH": 10}
STATUS_WEIGHTS = {"POSTED": 85, "PENDING": 8, "FAILED": 5, "REVERSED": 2}
CURRENCY_WEIGHTS = {"USD": 90, "EUR": 4, "GBP": 3, "CAD": 3}
ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "BUSINESS"]
MERCHANTS = {
    "DEBIT": [
        "CORNER GROCERY",
        "CITY FUEL STATION",
        "MAIN ST PHARMACY",
        "ONLINE RETAILER",
        "COFFEE HOUSE",
        "ELECTRIC UTILITY",
        "STREAMING SERVICE",
        "HARDWARE STORE",
        "RESTAURANT",
        "CASH WITHDRAWAL",
    ],
    "CREDIT": ["PAYROLL DEPOSIT", "CASH DEPOSIT", "REFUND", "INTEREST PAYMENT", "CHECK DEPOSIT"],
    "TRANSFER": ["INTERNAL TRANSFER", "ACH TRANSFER", "WIRE TRANSFER"],
    "FEE": ["MONTHLY SERVICE FEE", "OVERDRAFT FEE", "ATM FEE", "WIRE FEE"],
}
FEE_AMOUNTS = [2.50, 5.00, 15.00, 25.00, 35.00]
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

DIRT_TYPES = [
    "duplicate_exact",
    "duplicate_newer_version",
    "null_txn_id",
    "null_amount",
    "negative_amount",
    "malformed_ts",
    "future_ts",
    "unknown_account",
    "malformed_account",
    "unknown_currency",
    "messy_casing",
]


def weighted_choice(rng: random.Random, weights: dict[str, int]) -> str:
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def make_accounts(rng: random.Random, num_accounts: int) -> list[dict]:
    accounts = []
    for i in range(1, num_accounts + 1):
        open_date = date(2015, 1, 1) + timedelta(days=rng.randint(0, 3000))
        accounts.append(
            {
                "account_id": f"ACC{i:08d}",
                "customer_id": f"CUST{rng.randint(1, num_accounts):07d}",
                "account_type": rng.choice(ACCOUNT_TYPES),
                "branch_code": f"BR{rng.randint(1, 40):03d}",
                "currency": weighted_choice(rng, CURRENCY_WEIGHTS),
                "open_date": open_date.isoformat(),
                "account_status": "ACTIVE" if rng.random() < 0.95 else "CLOSED",
            }
        )
    return accounts


def make_amount(rng: random.Random, txn_type: str) -> float:
    if txn_type == "FEE":
        return rng.choice(FEE_AMOUNTS)
    # Log-normal gives the long right tail real transaction amounts have.
    mu, sigma = {"DEBIT": (3.6, 1.1), "CREDIT": (6.3, 1.0), "TRANSFER": (5.8, 1.4)}[txn_type]
    return round(min(rng.lognormvariate(mu, sigma), 250000.0), 2) or 0.01


def make_txn(rng: random.Random, txn_seq: int, account: dict, txn_day: date) -> dict:
    txn_type = weighted_choice(rng, TXN_TYPE_WEIGHTS)
    txn_ts = datetime.combine(txn_day, datetime.min.time()) + timedelta(
        seconds=rng.randint(0, 86399)
    )
    last_updated_ts = txn_ts + timedelta(minutes=rng.randint(0, 30))
    return {
        "txn_id": f"TXN{txn_seq:010d}",
        "account_id": account["account_id"],
        "txn_type": txn_type,
        "amount": f"{make_amount(rng, txn_type):.2f}",
        "currency": account["currency"],
        "txn_ts": txn_ts.strftime(TS_FORMAT),
        "merchant": rng.choice(MERCHANTS[txn_type]),
        "channel": "BRANCH" if txn_type == "FEE" else weighted_choice(rng, CHANNEL_WEIGHTS),
        "status": weighted_choice(rng, STATUS_WEIGHTS),
        "last_updated_ts": last_updated_ts.strftime(TS_FORMAT),
    }


def apply_dirt(rng: random.Random, row: dict, dirt_type: str) -> dict | None:
    """Mutate row in place, or return an extra row for the duplicate types."""
    if dirt_type == "duplicate_exact":
        return dict(row)
    if dirt_type == "duplicate_newer_version":
        newer = dict(row)
        newer_ts = datetime.strptime(row["last_updated_ts"], TS_FORMAT) + timedelta(hours=2)
        newer["last_updated_ts"] = newer_ts.strftime(TS_FORMAT)
        newer["status"] = "POSTED"
        return newer
    if dirt_type == "null_txn_id":
        row["txn_id"] = ""
    elif dirt_type == "null_amount":
        row["amount"] = ""
    elif dirt_type == "negative_amount":
        row["amount"] = f"-{row['amount']}"
    elif dirt_type == "malformed_ts":
        parsed = datetime.strptime(row["txn_ts"], TS_FORMAT)
        row["txn_ts"] = rng.choice(
            [parsed.strftime("%m/%d/%Y %H:%M"), parsed.strftime("%Y-%m-%dT%H:%M"), "N/A", ""]
        )
    elif dirt_type == "future_ts":
        row["txn_ts"] = row["txn_ts"].replace(row["txn_ts"][:4], "2031", 1)
    elif dirt_type == "unknown_account":
        row["account_id"] = f"ACC9{rng.randint(0, 9999999):07d}"
    elif dirt_type == "malformed_account":
        digits = row["account_id"][3:]
        row["account_id"] = rng.choice([digits, f"AC-{digits}", f"ACC{digits[:5]}"])
    elif dirt_type == "unknown_currency":
        row["currency"] = rng.choice(["XYZ", "US$", "DOLLAR", ""])
    elif dirt_type == "messy_casing":
        row["txn_type"] = rng.choice([f" {row['txn_type'].lower()}", row["txn_type"].title() + " "])
        row["channel"] = rng.choice([row["channel"].lower(), f"  {row['channel'].title()}"])
    return None


def make_daily_rows(
    rng: random.Random,
    accounts: list[dict],
    txn_day: date,
    num_rows: int,
    first_seq: int,
    dirt_rate: float,
    dirt_counts: Counter,
) -> tuple[list[dict], list[dict]]:
    """Return (all rows written to the file, clean rows safe to update later)."""
    rows = [make_txn(rng, first_seq + i, rng.choice(accounts), txn_day) for i in range(num_rows)]
    dirty_idx = set(rng.sample(range(num_rows), round(num_rows * dirt_rate)))
    extra_rows = []
    for idx in sorted(dirty_idx):
        dirt_type = rng.choice(DIRT_TYPES)
        dirt_counts[dirt_type] += 1
        extra = apply_dirt(rng, rows[idx], dirt_type)
        if extra is not None:
            extra_rows.append(extra)
    clean_rows = [row for i, row in enumerate(rows) if i not in dirty_idx]
    all_rows = rows + extra_rows
    rng.shuffle(all_rows)
    return all_rows, clean_rows


def make_update(rng: random.Random, original: dict, update_day: date) -> dict:
    updated = dict(original)
    if original["status"] == "PENDING":
        updated["status"] = "POSTED"
    elif rng.random() < 0.5:
        updated["status"] = "REVERSED"
    else:
        corrected = float(original["amount"]) * rng.uniform(0.9, 1.1)
        updated["amount"] = f"{max(corrected, 0.01):.2f}"
    update_ts = datetime.combine(update_day, datetime.min.time()) + timedelta(
        seconds=rng.randint(0, 86399)
    )
    updated["last_updated_ts"] = update_ts.strftime(TS_FORMAT)
    return updated


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def txn_file_name(txn_day: date) -> str:
    return f"{config.TXN_FILE_PREFIX}{txn_day.strftime(config.TXN_FILE_DATE_FORMAT)}.csv"


def generate(
    landing_path: str = config.LANDING_PATH,
    num_accounts: int = config.NUM_ACCOUNTS,
    num_days: int = config.NUM_DAILY_FILES,
    rows_per_day: int = config.ROWS_PER_DAILY_FILE,
    start_date: str = config.DATA_START_DATE,
    dirt_rate: float = config.DIRT_RATE,
    update_count: int = config.DAY2_UPDATE_COUNT,
    new_row_count: int = config.DAY2_NEW_ROW_COUNT,
    seed: int = config.DATA_SEED,
) -> dict:
    rng = random.Random(seed)
    out_dir = Path(landing_path)
    out_dir.mkdir(parents=True, exist_ok=True)

    accounts = make_accounts(rng, num_accounts)
    write_csv(out_dir / config.ACCOUNTS_FILE, ACCT_COLUMNS, accounts)

    first_day = date.fromisoformat(start_date)
    dirt_counts: Counter = Counter()
    clean_pool: list[dict] = []
    rows_written = 0
    next_seq = 1
    for offset in range(num_days):
        txn_day = first_day + timedelta(days=offset)
        rows, clean = make_daily_rows(
            rng, accounts, txn_day, rows_per_day, next_seq, dirt_rate, dirt_counts
        )
        write_csv(out_dir / txn_file_name(txn_day), TXN_COLUMNS, rows)
        clean_pool.extend(clean)
        rows_written += len(rows)
        next_seq += rows_per_day

    # The follow-up file mimics a later extract: corrections to earlier txns plus new activity.
    update_day = first_day + timedelta(days=num_days)
    pending_first = sorted(clean_pool, key=lambda r: r["status"] != "PENDING")
    updates = [make_update(rng, row, update_day) for row in pending_first[:update_count]]
    new_rows, _ = make_daily_rows(
        rng, accounts, update_day, new_row_count, next_seq, dirt_rate, dirt_counts
    )
    update_file_rows = updates + new_rows
    rng.shuffle(update_file_rows)
    write_csv(out_dir / txn_file_name(update_day), TXN_COLUMNS, update_file_rows)
    rows_written += len(update_file_rows)

    summary = {
        "accounts": len(accounts),
        "txn_files": num_days + 1,
        "txn_rows": rows_written,
        "updated_txns": len(updates),
        "dirty_rows": sum(dirt_counts.values()),
        "dirt_by_type": dict(sorted(dirt_counts.items())),
    }
    logger.info("generated landing files in %s: %s", out_dir, summary)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Write synthetic SQL Server style extracts.")
    parser.add_argument("--landing-path", default=config.LANDING_PATH)
    parser.add_argument("--seed", type=int, default=config.DATA_SEED)
    args = parser.parse_args()
    generate(landing_path=args.landing_path, seed=args.seed)


if __name__ == "__main__":
    main()
