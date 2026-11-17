import os
from pathlib import Path

ENV = os.getenv("PIPELINE_ENV", "local")

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if ENV == "databricks":
    LANDING_PATH = "/Volumes/banking/txn_recon/landing"
    SCHEMA = "banking.txn_recon"
    WAREHOUSE_PATH = None
    METASTORE_PATH = None
else:
    LANDING_PATH = str(PROJECT_ROOT / "data" / "landing")
    SCHEMA = "txn_recon"
    WAREHOUSE_PATH = str(PROJECT_ROOT / "data" / "warehouse")
    METASTORE_PATH = str(PROJECT_ROOT / "data" / "metastore_db")

BRONZE_TXN_TABLE = "bronze_transactions"
BRONZE_ACCT_TABLE = "bronze_accounts"
PROCESSED_FILES_TABLE = "processed_files"
SILVER_TXN_TABLE = "silver_transactions"
QUARANTINE_TABLE = "quarantine_transactions"
FACT_TXN_TABLE = "fact_transactions"
DIM_ACCOUNT_TABLE = "dim_account"
DIM_DATE_TABLE = "dim_date"
DAILY_ACCT_SUMMARY_TABLE = "daily_account_summary"
KPI_DAILY_TABLE = "kpi_daily"
RECON_RESULTS_TABLE = "reconciliation_results"
RUN_LOG_TABLE = "run_log"

SQL_DIR = PROJECT_ROOT / "sql"

TXN_FILE_PREFIX = "transactions_"
TXN_FILE_DATE_FORMAT = "%Y%m%d"
ACCOUNTS_FILE = "accounts.csv"

ALLOWED_TXN_TYPES = ["DEBIT", "CREDIT", "TRANSFER", "FEE"]
ALLOWED_CHANNELS = ["ATM", "BRANCH", "ONLINE", "MOBILE", "POS"]
ALLOWED_CURRENCIES = ["USD", "EUR", "GBP", "CAD"]
ALLOWED_STATUSES = ["POSTED", "PENDING", "FAILED", "REVERSED"]

ACCOUNT_ID_PATTERN = r"^ACC[0-9]{8}$"
TIMESTAMP_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$"
TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"
AMOUNT_TYPE = "decimal(18,2)"

HIGH_VALUE_TXN_THRESHOLD = 10000
RECON_COUNT_TOLERANCE = 0
RECON_AMOUNT_TOLERANCE = 0.01

DATA_SEED = 42
NUM_ACCOUNTS = 5000
NUM_DAILY_FILES = 7
ROWS_PER_DAILY_FILE = 15000
DATA_START_DATE = "2024-03-01"
DIRT_RATE = 0.04
DAY2_UPDATE_COUNT = 1500
DAY2_NEW_ROW_COUNT = 3000


def table(name: str) -> str:
    return f"{SCHEMA}.{name}"
