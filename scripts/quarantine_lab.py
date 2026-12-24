"""
quarantine_lab.py  ·  Week 10 Day 2
Orders: check every row, move bad rows to a quarantine table with a reason,
load the good rows. Nothing may vanish: loaded + quarantined = rows in the file.

Run:  python quarantine_lab.py [path/to/olist_orders_dataset.csv]
"""
import os
import sys
from uuid import uuid4
from pathlib import Path

from dotenv import load_dotenv
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
print("BASE_DIR:", BASE_DIR)
print("DATA_DIR:", DATA_DIR)
print("DATA_DIR from env:", os.getenv("DATA_DIR"))
ORDERS_FILE = DATA_DIR / "olist_orders_dataset.csv"
MAX_BAD_SHARE = 0.01  


COLUMNS = [
    "order_id", "customer_id", "order_status",
    "order_purchase_timestamp", "order_approved_at",
    "order_delivered_carrier_date", "order_delivered_customer_date",
    "order_estimated_delivery_date",
]
DATE_COLS = COLUMNS[3:]
VALID_STATUSES = {
    "created", "approved", "invoiced", "processing",
    "shipped", "delivered", "canceled", "unavailable",
}


class DataQualityError(Exception):
    """The data is wrong (not the code)."""


def get_conn():
    """Same .env keys as the Week 8-9 scripts: DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD."""
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
    )


# =====================================================================
# 1. Read the raw file  (Gate 1 · raw: problems with the FILE -> fail fast)
# =====================================================================
def read_raw(path):
    try:
        raw = pd.read_csv(path, dtype=str)        # text: keep values exactly as they came
    except FileNotFoundError:
        raise DataQualityError(f"freshness: file not found: {path}")

    if raw.empty:
        raise DataQualityError("not_empty: the file has 0 rows")

    missing = [c for c in COLUMNS if c not in raw.columns]
    if missing:
        raise DataQualityError(f"schema: missing columns {missing}")

    return raw[COLUMNS]


# =====================================================================
# 2. Transform: clean text, parse dates (a bad date becomes NaT)
# =====================================================================
def transform(raw):
    df = raw.copy()
    for c in ["order_id", "customer_id", "order_status"]:
        df[c] = df[c].str.strip()
    df["order_status"] = df["order_status"].str.lower()
    for c in DATE_COLS:
        df[c] = pd.to_datetime(df[c], errors="coerce")
    return df


# =====================================================================
# 3a. Key checks: a broken KEY means the delivery is wrong -> fail fast
# =====================================================================
def check_keys(df):
    n = int(df["order_id"].isna().sum())
    if n > 0:
        raise DataQualityError(f"not_null(order_id): {n} rows")

    n = int(df["order_id"].duplicated(keep=False).sum())
    if n > 0:
        raise DataQualityError(f"unique(order_id): {n} rows")


# =====================================================================
# 3b. Row checks: a few bad rows -> quarantine them, keep the rest
# =====================================================================
def split_bad_rows(raw, df):
    reason = pd.Series("", index=df.index)

    def flag(mask, why):                      # one row can collect several reasons
        reason.loc[mask] += why + ";"

    flag(df["customer_id"].isna(), "missing customer_id")
    flag(~df["order_status"].isin(VALID_STATUSES), "unknown order_status")
    flag(raw["order_purchase_timestamp"].isna(), "missing purchase date")
    flag(raw["order_purchase_timestamp"].notna() & df["order_purchase_timestamp"].isna(),
         "invalid purchase date")
    flag(raw["order_approved_at"].notna() & df["order_approved_at"].isna(),
         "invalid approved date")
    flag(df["order_approved_at"] < df["order_purchase_timestamp"],
         "approved before purchase")

    bad = reason != ""
    good = df[~bad]
    quarantined = raw[bad].assign(dq_reason=reason[bad])   # original text, not the parsed value
    return good, quarantined


# =====================================================================
# 4. Database
# =====================================================================
CREATE_QUARANTINE = """
CREATE TABLE IF NOT EXISTS staging.orders_quarantine (
    order_id                       TEXT,
    customer_id                    TEXT,
    order_status                   TEXT,
    order_purchase_timestamp       TEXT,
    order_approved_at              TEXT,
    order_delivered_carrier_date   TEXT,
    order_delivered_customer_date  TEXT,
    order_estimated_delivery_date  TEXT,
    dq_reason      TEXT NOT NULL,
    run_id         UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);"""

CREATE_TARGET = """
CREATE TABLE IF NOT EXISTS staging.orders_lab (
    order_id                       TEXT PRIMARY KEY,
    customer_id                    TEXT NOT NULL,
    order_status                   TEXT NOT NULL,
    order_purchase_timestamp       TIMESTAMP NOT NULL,
    order_approved_at              TIMESTAMP,
    order_delivered_carrier_date   TIMESTAMP,
    order_delivered_customer_date  TIMESTAMP,
    order_estimated_delivery_date  TIMESTAMP
);"""


def to_rows(df):
    """DataFrame -> list of tuples, with NaN/NaT turned into None (SQL NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))


def save_quarantine(conn, quarantined, run_id):
    """Own transaction: the evidence survives even if the load fails later."""
    if quarantined.empty:
        return
    cols = COLUMNS + ["dq_reason", "run_id"]
    rows = to_rows(quarantined.assign(run_id=run_id)[cols])
    with conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_QUARANTINE)
            execute_values(
                cur,
                f"INSERT INTO staging.orders_quarantine ({', '.join(cols)}) VALUES %s",
                rows,
            )


def load_good(conn, good):
    """Upsert, so a re-run does not create duplicates (Week 9: idempotent)."""
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[1:])
    with conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TARGET)
            execute_values(
                cur,
                f"INSERT INTO staging.orders_lab ({', '.join(COLUMNS)}) VALUES %s "
                f"ON CONFLICT (order_id) DO UPDATE SET {updates}",
                to_rows(good[COLUMNS]),
            )


# =====================================================================
# 5. Main
# =====================================================================
def main(path):
    run_id = str(uuid4())
    conn = None
    try:
        raw = read_raw(path)                                  # Gate 1 · raw
        df = transform(raw)
        check_keys(df)                                        # Gate 2 · staging: keys -> stop
        good, quarantined = split_bad_rows(raw, df)           # Gate 2 · staging: rows -> quarantine

        # reconciliation: nothing may vanish
        assert len(good) + len(quarantined) == len(raw), "rows lost in split"

        print(f"rows in file  : {len(raw):>8,}")
        print(f"good          : {len(good):>8,}")
        print(f"quarantined   : {len(quarantined):>8,}")
        if not quarantined.empty:
            print("\nreasons:")
            print(quarantined["dq_reason"].value_counts().to_string())

        conn = get_conn()
        save_quarantine(conn, quarantined, run_id)            # keep evidence first

        if len(quarantined) > MAX_BAD_SHARE * len(raw):       # quarantine -> fail fast
            raise DataQualityError(
                f"{len(quarantined):,} bad rows > {MAX_BAD_SHARE:.0%} of {len(raw):,}")

        load_good(conn, good)
        print(f"\nSUCCESS  run_id={run_id}")

    except DataQualityError as e:
        print(f"\nFAILED  DataQualityError: {e}")
        sys.exit(1)                                           # scheduler marks the task red
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else ORDERS_FILE)