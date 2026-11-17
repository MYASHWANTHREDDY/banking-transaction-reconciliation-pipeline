import os
from pathlib import Path

ENV = os.getenv("PIPELINE_ENV", "local")

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if ENV == "databricks":
    LANDING_PATH = "/Volumes/banking/raw/landing"
    DELTA_ROOT = "/Volumes/banking/raw/delta"
    CATALOG = "banking"
    SCHEMA = "txn_recon"
else:
    LANDING_PATH = str(PROJECT_ROOT / "data" / "landing")
    DELTA_ROOT = str(PROJECT_ROOT / "data" / "delta")
    CATALOG = None
    SCHEMA = None

TABLES = {
    "bronze_transactions": "bronze_transactions",
    "bronze_accounts": "bronze_accounts",
    "processed_files": "processed_files",
    "silver_transactions": "silver_transactions",
    "quarantine_transactions": "quarantine_transactions",
    "fact_transactions": "fact_transactions",
    "dim_account": "dim_account",
    "dim_date": "dim_date",
    "daily_account_summary": "daily_account_summary",
    "kpi_daily": "kpi_daily",
    "reconciliation_results": "reconciliation_results",
    "run_log": "run_log",
}

TXN_FILE_PREFIX = "transactions_"
ACCOUNTS_FILE = "accounts.csv"
TXN_FILE_DATE_FORMAT = "%Y%m%d"

ALLOWED_TXN_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE"]
ALLOWED_CHANNELS = ["ATM", "BRANCH", "ONLINE", "MOBILE", "POS"]
ALLOWED_CURRENCIES = ["USD", "EUR", "GBP", "CAD"]
ALLOWED_STATUSES = ["POSTED", "PENDING", "FAILED", "REVERSED"]

ACCOUNT_ID_PATTERN = r"^ACC[0-9]{8}$"
TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"

HIGH_VALUE_TXN_THRESHOLD = 10000.00
RECON_AMOUNT_TOLERANCE = 0.01

DATA_SEED = 42
NUM_ACCOUNTS = 5000
NUM_DAILY_FILES = 7
ROWS_PER_DAILY_FILE = 15000
DATA_START_DATE = "2024-03-01"
DIRT_RATE = 0.04
DAY2_UPDATE_COUNT = 1500
DAY2_NEW_ROW_COUNT = 3000
