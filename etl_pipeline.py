"""
etl_pipeline.py · Capstone ETL in pure Python (pandas)
=====================================================================
Extract the Olist CSV files, transform and check them with pandas, and load
staging + the star schema (dims + fact) incrementally.

    EXTRACT    read 6 CSV files
    GATE 1     raw       each FILE: exists, not empty, schema               -> fail fast
    LAND RAW   raw.*     an exact copy of the 6 files (new rows only, one transaction)
    TRANSFORM            rename, strip, lower, dates, delivery_days, is_late
    INCREMENT            only orders purchased after the watermark (etl_control)
    GATE 2     staging   the ROWS: keys -> stop · bad rows -> quarantine
                         items of a quarantined order too · > 1% bad -> stop
    LOAD                 staging.orders, staging.order_items
                         dw.dim_customer / dim_product / dim_seller  (new ids get a key)
                         dw.fact_order_items  (pandas merge to find every key, -1 = Unknown)
    GATE 3     dw        the FACT before the insert: row count, SUM(price), -1 keys
                         after the insert, before commit: rows really inserted -> rollback
    WATERMARK            moves only when everything above succeeded

SQL is used only to READ the dims / watermark and to WRITE rows.
Every lookup, check and calculation happens in pandas.

One transaction for staging + dims + fact + watermark: all or nothing.
etl_log, dq_results and quarantine use a second connection (autocommit),
so they are kept even when the load rolls back.

Run (from the project root):
    python scripts/etl_pipeline.py
    python scripts/etl_pipeline.py --items data/corrupted/five_bad_prices.csv
Exit code 0 = success, 1 = failed (Airflow marks the task red).
Re-running is safe: rows already in the fact are skipped.
"""
import argparse
import logging
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import pandas as pd
import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values

# =====================================================================
# Config
# =====================================================================
BASE_DIR = Path(__file__).resolve().parent.parent           # scripts/ -> project root
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")

FILES = {
    "orders":      DATA_DIR / "olist_orders_dataset.csv",
    "items":       DATA_DIR / "olist_order_items_dataset.csv",
    "customers":   DATA_DIR / "olist_customers_dataset.csv",
    "products":    DATA_DIR / "olist_products_dataset.csv",
    "sellers":     DATA_DIR / "olist_sellers_dataset.csv",
    "categories":  DATA_DIR / "product_category_name_translation.csv",
}

# columns each raw file must have (Gate 1) and the numeric ones
REQUIRED = {
    "orders":     ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                   "order_approved_at", "order_delivered_carrier_date",
                   "order_delivered_customer_date", "order_estimated_delivery_date"],
    "items":      ["order_id", "order_item_id", "product_id", "seller_id",
                   "shipping_limit_date", "price", "freight_value"],
    "customers":  ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                   "customer_city", "customer_state"],
    "products":   ["product_id", "product_category_name", "product_weight_g",
                   "product_photos_qty"],
    "sellers":    ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "categories": ["product_category_name", "product_category_name_english"],
}
NUMERIC = {"items": ["order_item_id", "price", "freight_value"]}

STEP_NAME = "etl_pipeline"
CONTROL_KEY = os.getenv("CONTROL_KEY", "etl_pipeline")       # row in staging.etl_control
MAX_BAD_SHARE = 0.01                                          # > 1% bad rows -> stop
PRICE_RANGE = (0.01, 10_000)
VALID_STATUSES = {"created", "approved", "invoiced", "processing",
                  "shipped", "delivered", "canceled", "unavailable"}
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"                             # 2017-10-02 10:56:33

# ---------- Logging (Week 5) ----------
(BASE_DIR / "logs").mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler(BASE_DIR / "logs" / "etl_pipeline.log"),
              logging.StreamHandler()],
)
log = logging.getLogger("etl_pipeline")


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


@dataclass
class CheckResult:
    name: str
    severity: str        # "error" = stop the run · "warn" = quarantine / record and continue
    bad_rows: int        # 0 = pass


# =====================================================================
# Database helpers (plumbing)
# =====================================================================
def get_conn():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
    )


SETUP_SQL = """
CREATE TABLE IF NOT EXISTS staging.dq_results (
    dq_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id     UUID,
    check_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    severity   TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
    bad_rows   BIGINT NOT NULL,
    passed     BOOLEAN GENERATED ALWAYS AS (bad_rows = 0) STORED,
    checked_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.orders_quarantine (
    order_id TEXT, customer_id TEXT, order_status TEXT,
    order_purchase_timestamp TEXT, order_approved_at TEXT,
    order_delivered_carrier_date TEXT, order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS staging.order_items_quarantine (
    order_id TEXT, order_item_id TEXT, product_id TEXT, seller_id TEXT,
    price TEXT, freight_value TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
ALTER TABLE staging.order_items_quarantine
    ADD COLUMN IF NOT EXISTS shipping_limit_date TEXT;
"""


def to_rows(df):
    """DataFrame -> list of tuples, NaN/NaT/NA -> None (SQL NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))


def insert_df(cur, table, df, suffix=""):
    """Insert a whole DataFrame. Returns how many rows Postgres really inserted."""
    if df.empty:
        return 0
    cols = ", ".join(df.columns)
    sql = f"INSERT INTO {table} ({cols}) VALUES %s {suffix} RETURNING 1"
    return len(execute_values(cur, sql, to_rows(df), page_size=10_000, fetch=True))


def read_sql(cur, sql, params=None):
    """Run a SELECT and return a DataFrame."""
    cur.execute(sql, params)
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


# =====================================================================
# Check results: show -> store -> decide (Week 10)
# =====================================================================
def show(results, gate):
    for r in results:
        mark = "PASS" if r.bad_rows == 0 else ("WARN" if r.severity == "warn" else "FAIL")
        log.info(f"  {gate:<17} {r.name:<46} {r.severity:<6} {r.bad_rows:>8,}  {mark}")


def save_results(log_conn, run_id, table_name, results):
    with log_conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO staging.dq_results (run_id, check_name, table_name, severity, bad_rows)
            VALUES %s""", [(run_id, r.name, table_name, r.severity, r.bad_rows) for r in results])


def stop_on_errors(results, gate):
    failed = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "error" and r.bad_rows > 0]
    if failed:
        raise DataQualityError(f"{gate}: " + "; ".join(failed))


def check(log_conn, run_id, gate, table_name, results):
    show(results, gate)
    save_results(log_conn, run_id, table_name, results)
    stop_on_errors(results, gate)


def save_quarantine(log_conn, run_id, table, bad_raw):
    if bad_raw.empty:
        return
    with log_conn.cursor() as cur:
        insert_df(cur, table, bad_raw.astype("string").assign(run_id=run_id))


def log_run(log_conn, run_id, started, status, rows_read, rows_loaded, rows_rejected,
            wm_from, wm_to, message):
    with log_conn.cursor() as cur:
        cur.execute("""
            INSERT INTO staging.etl_log
                (run_id, step_name, started_at, finished_at, status,
                 rows_read, rows_loaded, rows_rejected, watermark_from, watermark_to, message)
            VALUES (%s, %s, %s, now(), %s, %s, %s, %s, %s, %s, %s)""",
            (run_id, STEP_NAME, started, status, rows_read, rows_loaded, rows_rejected,
             wm_from, wm_to, message[:1000] if message else None))


# =====================================================================
# EXTRACT + GATE 1 · raw — is each FILE usable at all?        -> fail fast
# =====================================================================
def gate1_raw(log_conn, run_id, name, path):
    gate = "GATE 1 · raw"
    fname = Path(path).name
    if not Path(path).exists():                                   # upstream outage
        raise DataQualityError(f"{gate}: file not found: {path}")

    df = pd.read_csv(path)
    required, numeric = REQUIRED[name], NUMERIC.get(name, [])
    missing = [c for c in required if c not in df.columns]
    not_num = [c for c in numeric if len(df) and c in df.columns
               and not pd.api.types.is_numeric_dtype(df[c])]

    results = [
        CheckResult(f"{fname}: not_empty",              "error", 1 if len(df) == 0 else 0),
        CheckResult(f"{fname}: schema missing columns", "error", len(missing)),
        CheckResult(f"{fname}: schema not numeric",     "error", len(not_num)),
    ]
    show(results, gate)
    save_results(log_conn, run_id, fname, results)
    if missing or not_num:
        raise DataQualityError(f"{gate}: {fname} schema missing={missing} not_numeric={not_num}")
    stop_on_errors(results, gate)
    return df[required]                                           # raw values, raw names


def extract(log_conn, run_id, paths):
    log.info("EXTRACT + GATE 1")
    return {name: gate1_raw(log_conn, run_id, name, path) for name, path in paths.items()}


# =====================================================================
# LAND RAW — keep an exact copy of what arrived (Week 7: replaces the \copy script)
# =====================================================================
# Same tables as sql/00_create_and_load_source_tables.sql. Every value is read as
# text, as in the file. Parents load before children because of the foreign keys.
# ON CONFLICT DO NOTHING keeps re-runs safe and never touches
# raw.order_payments / order_reviews / geolocation.
RAW_LOAD_ORDER = [                      # (file, table, primary key)
    ("customers",  "raw.customers",            ["customer_id"]),
    ("sellers",    "raw.sellers",              ["seller_id"]),
    ("categories", "raw.category_translation", ["product_category_name"]),
    ("products",   "raw.products",             ["product_id"]),
    ("orders",     "raw.orders",               ["order_id"]),
    ("items",      "raw.order_items",          ["order_id", "order_item_id"]),
]
RAW_CUSTOMER_COLS = ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                     "customer_city", "customer_state"]
RAW_SELLER_COLS = ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"]
RAW_CATEGORY_COLS = ["product_category_name", "product_category_name_english"]
RAW_PRODUCT_COLS = ["product_id", "product_category_name", "product_name_length",
                    "product_description_length", "product_photos_qty", "product_weight_g",
                    "product_length_cm", "product_height_cm", "product_width_cm"]
RAW_ORDER_COLS = ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                  "order_approved_at", "order_delivered_carrier_date",
                  "order_delivered_customer_date", "order_estimated_delivery_date"]
RAW_ITEM_COLS = ["order_id", "order_item_id", "product_id", "seller_id",
                 "shipping_limit_date", "price", "freight_value"]
RAW_COLS = {"customers": RAW_CUSTOMER_COLS, "sellers": RAW_SELLER_COLS,
            "categories": RAW_CATEGORY_COLS, "products": RAW_PRODUCT_COLS,
            "orders": RAW_ORDER_COLS, "items": RAW_ITEM_COLS}
# the Kaggle products file spells "length" as "lenght"; the raw table does not
RAW_RENAME = {"product_name_lenght": "product_name_length",
              "product_description_lenght": "product_description_length"}


def land_raw(paths):
    """All six files or none: its own connection and transaction, committed before
    the staging/dw load, so raw keeps what arrived even when Gate 2 or 3 fails."""
    log.info("LAND RAW")
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                for name, table, pk in RAW_LOAD_ORDER:
                    # text, as in the file: keeps zip codes like 01037, no 500.0 for ints
                    df = pd.read_csv(paths[name], dtype=str,
                                     keep_default_na=False, na_values=[""])
                    df = df.rename(columns=RAW_RENAME)
                    cols = RAW_COLS[name]
                    missing = [c for c in cols if c not in df.columns]
                    if missing:
                        raise DataQualityError(
                            f"LAND RAW: {Path(paths[name]).name} missing columns {missing}")
                    n = insert_df(cur, table, df[cols],
                                  f"ON CONFLICT ({', '.join(pk)}) DO NOTHING")
                    log.info(f"  {table:<26} {len(df):>8,} rows in file  {n:>8,} new")
        # leaving the block = COMMIT
    finally:
        conn.close()


# =====================================================================
# TRANSFORM — fix what can be fixed. Never raises: Gate 2 catches the rest.
# =====================================================================
def strip_text(df, cols):
    for c in cols:
        df[c] = df[c].astype("string").str.strip()
    return df


def to_ts(s):
    return pd.to_datetime(s, format=DATE_FORMAT, errors="coerce")  # bad date -> NaT


def transform_orders(raw):
    df = raw.rename(columns={
        "order_purchase_timestamp": "purchase_ts",
        "order_approved_at": "approved_ts",
        "order_delivered_carrier_date": "delivered_carrier_ts",
        "order_delivered_customer_date": "delivered_customer_ts",
        "order_estimated_delivery_date": "estimated_delivery_ts",
    })
    df = strip_text(df, ["order_id", "customer_id", "order_status"])
    df["order_status"] = df["order_status"].str.lower()
    for c in ["purchase_ts", "approved_ts", "delivered_carrier_ts",
              "delivered_customer_ts", "estimated_delivery_ts"]:
        df[c] = to_ts(df[c])
    # new columns (Week 5)
    df["delivery_days"] = (df["delivered_customer_ts"] - df["purchase_ts"]).dt.days.astype("Int64")
    is_late = (df["delivered_customer_ts"] > df["estimated_delivery_ts"]).astype("boolean")
    is_late[df["delivered_customer_ts"].isna()] = pd.NA            # not delivered = unknown
    df["is_late"] = is_late
    return df


def transform_items(raw):
    df = raw.rename(columns={"shipping_limit_date": "shipping_limit_ts"})
    df = strip_text(df, ["order_id", "product_id", "seller_id"])
    df["shipping_limit_ts"] = to_ts(df["shipping_limit_ts"])
    df["total_amount"] = df["price"] + df["freight_value"]
    return df


def transform_customers(raw):
    df = raw.rename(columns={"customer_zip_code_prefix": "zip_code_prefix",
                             "customer_city": "city", "customer_state": "state"})
    df["zip_code_prefix"] = df["zip_code_prefix"].astype("string").str.zfill(5)
    return strip_text(df, ["customer_id", "customer_unique_id", "city", "state"])


def transform_sellers(raw):
    df = raw.rename(columns={"seller_zip_code_prefix": "zip_code_prefix",
                             "seller_city": "city", "seller_state": "state"})
    df["zip_code_prefix"] = df["zip_code_prefix"].astype("string").str.zfill(5)
    return strip_text(df, ["seller_id", "city", "state"])


def transform_products(raw, categories):
    df = raw.rename(columns={"product_category_name": "category_pt",
                             "product_weight_g": "weight_g",
                             "product_photos_qty": "photos_qty"})
    df = strip_text(df, ["product_id", "category_pt"])
    cat = categories.rename(columns={"product_category_name": "category_pt",
                                     "product_category_name_english": "category_en"})
    df = df.merge(strip_text(cat, ["category_pt", "category_en"]), on="category_pt", how="left")
    df["weight_g"] = pd.to_numeric(df["weight_g"], errors="coerce").round().astype("Int64")
    df["photos_qty"] = pd.to_numeric(df["photos_qty"], errors="coerce").round().astype("Int64")
    return df


# =====================================================================
# INCREMENT — only orders purchased after the watermark (Week 9)
# =====================================================================
def read_watermark(cur):
    cur.execute("SELECT last_loaded_ts FROM staging.etl_control WHERE table_name = %s",
                (CONTROL_KEY,))
    row = cur.fetchone()
    return row[0] if row else None                     # first run: None -> load everything


def new_rows(orders, items, wm_from):
    if wm_from is None:
        new_orders = orders
    else:
        new_orders = orders[orders["purchase_ts"] > pd.Timestamp(wm_from)]
    # items of the new orders; items whose order is not in the file wait for a later run
    new_items = items[items["order_id"].isin(new_orders["order_id"])]
    orphans = int((~items["order_id"].isin(orders["order_id"])).sum())
    return new_orders, new_items, orphans


# =====================================================================
# GATE 2 · staging — are the ROWS good enough?
# =====================================================================
def apply_rules(df, rules):
    """rules = [(name, mask), ...] -> is_bad, reason, one warn CheckResult per rule."""
    reason = pd.Series("", index=df.index)
    results = []
    for name, mask in rules:
        mask = mask.fillna(False).astype(bool)
        reason.loc[mask] += name + ";"
        results.append(CheckResult(name, "warn", int(mask.sum())))
    return reason != "", reason, results


def limit(gate, label, n_bad, n_total):
    if n_bad > MAX_BAD_SHARE * n_total:             # not a few typos
        raise DataQualityError(
            f"{gate}: {label} {n_bad:,} bad rows ({n_bad / n_total:.1%}) > {MAX_BAD_SHARE:.0%}")


def gate2_staging(log_conn, run_id, orders_raw, items_raw, orders, items, dims, orphans):
    gate = "GATE 2 · staging"
    customers, products, sellers = dims

    # ---- dimension sources: the natural key must be clean --------
    check(log_conn, run_id, gate, "dimension files", [
        CheckResult("customers: unique(customer_id)", "error",
                    int(customers["customer_id"].duplicated(keep=False).sum())),
        CheckResult("products: unique(product_id)", "error",
                    int(products["product_id"].duplicated(keep=False).sum())),
        CheckResult("sellers: unique(seller_id)", "error",
                    int(sellers["seller_id"].duplicated(keep=False).sum())),
    ])

    # ---- orders ----------------------------------------------------
    keys = [
        CheckResult("orders: not_null(order_id)", "error", int(orders["order_id"].isna().sum())),
        CheckResult("orders: unique(order_id)", "error",
                    int(orders["order_id"].duplicated(keep=False).sum())),
    ]
    raw = orders_raw.loc[orders.index]
    o_bad, o_reason, o_rules = apply_rules(orders, [
        ("missing customer_id",      orders["customer_id"].isna()),
        ("unknown customer_id",      ~orders["customer_id"].isin(customers["customer_id"])),
        ("unknown order_status",     ~orders["order_status"].isin(VALID_STATUSES)),
        ("missing purchase date",    raw["order_purchase_timestamp"].isna()),
        ("invalid purchase date",    raw["order_purchase_timestamp"].notna()
                                     & orders["purchase_ts"].isna()),
        ("invalid approved date",    raw["order_approved_at"].notna()
                                     & orders["approved_ts"].isna()),
        ("approved before purchase", orders["approved_ts"] < orders["purchase_ts"]),
    ])
    check(log_conn, run_id, gate, "staging.orders", keys + o_rules)
    limit(gate, "orders", int(o_bad.sum()), len(orders))

    # ---- order_items -----------------------------------------------
    quarantined_orders = set(orders.loc[o_bad, "order_id"])
    keys = [
        CheckResult("items: not_null(order_id)", "error", int(items["order_id"].isna().sum())),
        CheckResult("items: unique(order_id,order_item_id)", "error",
                    int(items.duplicated(subset=["order_id", "order_item_id"], keep=False).sum())),
        # warn: an item can arrive before its order; it loads in a later run
        CheckResult("items without an order (in the file)", "warn", orphans),
    ]
    i_bad, i_reason, i_rules = apply_rules(items, [
        ("bad_price",          ~items["price"].between(*PRICE_RANGE)),
        ("bad_freight",        items["freight_value"] < 0),
        ("unknown product_id", ~items["product_id"].isin(products["product_id"])),
        ("unknown seller_id",  ~items["seller_id"].isin(sellers["seller_id"])),
        ("order quarantined",  items["order_id"].isin(quarantined_orders)),     # cascade
    ])
    check(log_conn, run_id, gate, "staging.order_items", keys + i_rules)
    limit(gate, "items", int(i_bad.sum()), len(items))

    # ---- keep the evidence, return the good rows -------------------
    save_quarantine(log_conn, run_id, "staging.orders_quarantine",
                    orders_raw.loc[o_bad[o_bad].index].assign(dq_reason=o_reason[o_bad]))
    save_quarantine(log_conn, run_id, "staging.order_items_quarantine",
                    items_raw.loc[i_bad[i_bad].index].assign(dq_reason=i_reason[i_bad]))

    good_orders, good_items = orders[~o_bad], items[~i_bad]
    if len(good_orders) + int(o_bad.sum()) != len(orders):        # raise, not assert
        raise RuntimeError("orders vanished in gate 2")
    if len(good_items) + int(i_bad.sum()) != len(items):
        raise RuntimeError("items vanished in gate 2")
    n_bad = int(o_bad.sum()) + int(i_bad.sum())
    log.info(f"  quarantined: {int(o_bad.sum()):,} orders, {int(i_bad.sum()):,} items")
    return good_orders, good_items, n_bad


# =====================================================================
# LOAD — staging (replace this batch's rows)
# =====================================================================
STG_ORDER_COLS = ["order_id", "customer_id", "order_status", "purchase_ts", "approved_ts",
                  "delivered_carrier_ts", "delivered_customer_ts", "estimated_delivery_ts",
                  "delivery_days", "is_late"]
STG_ITEM_COLS = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_ts",
                 "price", "freight_value", "total_amount"]


def load_staging(cur, good_orders, good_items):
    """Delete this batch's orders and their items, insert them again: re-run safe."""
    ids = list(good_orders["order_id"])
    cur.execute("DELETE FROM staging.order_items WHERE order_id = ANY(%s)", (ids,))
    cur.execute("DELETE FROM staging.orders WHERE order_id = ANY(%s)", (ids,))
    insert_df(cur, "staging.orders", good_orders[STG_ORDER_COLS])
    insert_df(cur, "staging.order_items", good_items[STG_ITEM_COLS])


# =====================================================================
# LOAD — dimensions: ids we have not seen yet get a new surrogate key
# =====================================================================
def key_has_default(cur, table, key):
    """True if Postgres fills the key itself (SERIAL / IDENTITY)."""
    schema, name = table.split(".")
    cur.execute("""SELECT column_default IS NOT NULL OR is_identity = 'YES'
                   FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s AND column_name = %s""",
                (schema, name, key))
    return bool(cur.fetchone()[0])


def upsert_dim(cur, table, key, natural_key, source):
    """Insert the source rows whose natural key is not in the dim yet.
    Returns the lookup DataFrame [natural_key, key] for the whole dim."""
    existing = read_sql(cur, f"SELECT {natural_key}, {key} FROM {table}")
    new = source[~source[natural_key].isin(existing[natural_key])]
    if not new.empty:
        if key_has_default(cur, table, key):
            insert_df(cur, table, new)                           # Postgres gives the key
        else:
            start = max(int(existing[key].max()) if len(existing) else 0, 0) + 1
            insert_df(cur, table, new.assign(**{key: range(start, start + len(new))}))
    log.info(f"  {table}: {len(new):,} new rows")
    return read_sql(cur, f"SELECT {natural_key}, {key} FROM {table}")


def load_dims(cur, dims, good_orders, good_items):
    customers, products, sellers = dims
    # only the dimension rows this batch needs
    used_c = customers[customers["customer_id"].isin(good_orders["customer_id"])]
    used_p = products[products["product_id"].isin(good_items["product_id"])]
    used_s = sellers[sellers["seller_id"].isin(good_items["seller_id"])]
    return {
        "customer": upsert_dim(cur, "dw.dim_customer", "customer_key", "customer_id",
                               used_c[["customer_id", "customer_unique_id",
                                       "zip_code_prefix", "city", "state"]]),
        "product":  upsert_dim(cur, "dw.dim_product", "product_key", "product_id",
                               used_p[["product_id", "category_pt", "category_en",
                                       "weight_g", "photos_qty"]]),
        "seller":   upsert_dim(cur, "dw.dim_seller", "seller_key", "seller_id",
                               used_s[["seller_id", "zip_code_prefix", "city", "state"]]),
        "date":     read_sql(cur, "SELECT full_date, date_key FROM dw.dim_date"),
    }


# =====================================================================
# TRANSFORM — the fact table, built with pandas merge
# =====================================================================
def date_key(fact, lookup, ts_col, out_col):
    d = lookup.assign(full_date=pd.to_datetime(lookup["full_date"]))
    day = fact[ts_col].dt.normalize().rename("full_date")
    keys = day.to_frame().merge(d, on="full_date", how="left")["date_key"]
    fact[out_col] = keys.fillna(-1).astype(int).values
    return fact


def build_fact(good_orders, good_items, lookups):
    fact = good_items.merge(good_orders, on="order_id", how="inner",
                            suffixes=("", "_order"))
    fact = (fact.merge(lookups["customer"], on="customer_id", how="left")
                .merge(lookups["product"], on="product_id", how="left")
                .merge(lookups["seller"], on="seller_id", how="left"))
    for k in ["customer_key", "product_key", "seller_key"]:
        fact[k] = fact[k].fillna(-1).astype(int)                   # lookup failed -> Unknown
    fact = date_key(fact, lookups["date"], "purchase_ts", "purchase_date_key")
    fact = date_key(fact, lookups["date"], "delivered_customer_ts", "delivered_date_key")
    fact = date_key(fact, lookups["date"], "estimated_delivery_ts", "estimated_date_key")
    return fact[["order_id", "order_item_id", "customer_key", "product_key", "seller_key",
                 "purchase_date_key", "delivered_date_key", "estimated_date_key",
                 "order_status", "price", "freight_value"]]


# =====================================================================
# GATE 3 · dw — is the FACT right? (before and after the insert, before commit)
# =====================================================================
def gate3_dw(log_conn, run_id, fact, good_items):
    """Before the insert: is the fact DataFrame right?"""
    gate = "GATE 3 · dw"
    check(log_conn, run_id, gate, "dw.fact_order_items", [
        CheckResult("row count: fact = good items",  "error", abs(len(fact) - len(good_items))),
        CheckResult("SUM(price): fact = good items", "error",
                    0 if round(fact["price"].sum(), 2) == round(good_items["price"].sum(), 2) else 1),
        CheckResult("customer_key = -1",             "error", int((fact["customer_key"] == -1).sum())),
        CheckResult("product_key = -1",              "error", int((fact["product_key"] == -1).sum())),
        CheckResult("seller_key = -1",               "error", int((fact["seller_key"] == -1).sum())),
        CheckResult("purchase_date_key = -1",        "error",
                    int((fact["purchase_date_key"] == -1).sum())),
        # delivered_date_key = -1 is allowed: not delivered yet
    ])


def gate3_reconcile(log_conn, run_id, fact, already, inserted):
    """After the insert, before commit: did Postgres insert what we expected?"""
    check(log_conn, run_id, "GATE 3 · dw", "dw.fact_order_items", [
        CheckResult("inserted = fact rows - already in dw", "error",
                    abs(inserted - (len(fact) - already))),
    ])


def load_fact(cur, fact):
    """Insert new fact rows; rows already in dw are skipped (re-run safe)."""
    existing = read_sql(cur, """SELECT order_id, order_item_id FROM dw.fact_order_items
                                WHERE order_id = ANY(%s)""", (list(fact["order_id"].unique()),))
    already = len(fact.merge(existing, on=["order_id", "order_item_id"]))
    inserted = insert_df(cur, "dw.fact_order_items", fact,
                         "ON CONFLICT (order_id, order_item_id) DO NOTHING")
    return already, inserted


def update_watermark(cur, wm_to):
    cur.execute("UPDATE staging.etl_control SET last_loaded_ts = %s WHERE table_name = %s",
                (wm_to, CONTROL_KEY))
    if cur.rowcount == 0:                                          # first run
        cur.execute("INSERT INTO staging.etl_control (table_name, last_loaded_ts) VALUES (%s, %s)",
                    (CONTROL_KEY, wm_to))


# =====================================================================
# main
# =====================================================================
def main(paths):
    run_id, started = str(uuid4()), datetime.now()
    rows_read, wm_from, wm_to = 0, None, None
    log.info(f"===== ETL pipeline started (run {run_id[:8]}…) =====")

    log_conn = get_conn()
    log_conn.autocommit = True                                    # evidence commits at once
    conn = get_conn()
    try:
        with log_conn.cursor() as cur:
            cur.execute(SETUP_SQL)
            wm_from = read_watermark(cur)

        # EXTRACT + GATE 1 · raw
        raw = extract(log_conn, run_id, paths)

        # LAND RAW · copy the files into raw.* (only after Gate 1 passed)
        land_raw(paths)

        # TRANSFORM
        log.info("TRANSFORM")
        orders = transform_orders(raw["orders"])
        items = transform_items(raw["items"])
        dims = (transform_customers(raw["customers"]),
                transform_products(raw["products"], raw["categories"]),
                transform_sellers(raw["sellers"]))

        # INCREMENT
        new_orders, new_items, orphans = new_rows(orders, items, wm_from)
        rows_read = len(new_orders) + len(new_items)
        log.info(f"INCREMENT: watermark {wm_from} -> {len(new_orders):,} new orders, "
                 f"{len(new_items):,} items")
        if new_orders.empty:
            log_run(log_conn, run_id, started, "SUCCESS", 0, 0, 0, wm_from, wm_from,
                    "nothing new after the watermark")
            log.info("===== nothing new: done =====")
            return
        wm_to = new_orders["purchase_ts"].max().to_pydatetime()

        # GATE 2 · staging
        log.info("GATE 2")
        good_orders, good_items, n_bad = gate2_staging(
            log_conn, run_id, raw["orders"], raw["items"], new_orders, new_items, dims, orphans)

        # LOAD + GATE 3 · dw — ONE transaction
        log.info("LOAD + GATE 3")
        with conn:
            with conn.cursor() as cur:
                load_staging(cur, good_orders, good_items)
                lookups = load_dims(cur, dims, good_orders, good_items)
                fact = build_fact(good_orders, good_items, lookups)
                gate3_dw(log_conn, run_id, fact, good_items)                     # raise -> rollback
                already, inserted = load_fact(cur, fact)
                gate3_reconcile(log_conn, run_id, fact, already, inserted)       # raise -> rollback
                update_watermark(cur, wm_to)
        # leaving the block = COMMIT

        log_run(log_conn, run_id, started, "SUCCESS", rows_read, inserted, n_bad, wm_from, wm_to,
                f"orders={len(good_orders)} items={len(good_items)} fact_inserted={inserted} "
                f"already_in_dw={already} quarantined={n_bad}")
        log.info(f"===== SUCCESS: {inserted:,} fact rows inserted, {already:,} already in dw, "
                 f"{n_bad:,} quarantined · watermark {wm_from} -> {wm_to} =====")

    except Exception as e:
        kind = "bad data" if isinstance(e, DataQualityError) else "pipeline bug"
        log_run(log_conn, run_id, started, "FAILED", rows_read, 0, 0, wm_from, wm_from,
                f"{kind}: {e}")
        log.error(f"FAILED ({kind}): {e}")
        log.error("  load rolled back · watermark not moved · dq_results and quarantine kept")
        if kind == "pipeline bug":
            log.exception("traceback")
        sys.exit(1)                                               # Airflow: red
    finally:
        conn.close()
        log_conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Capstone ETL: CSV -> staging -> star schema")
    for name, path in FILES.items():
        ap.add_argument(f"--{name}", default=path)
    a = vars(ap.parse_args())
    main({name: a[name] for name in FILES})