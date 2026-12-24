"""
validate.py  ·  Week 10 Day 2  ·  Module 5 deliverable (slide 22)
=====================================================================
The validation layer for orders + order_items. One gate per layer:

    raw files ─► GATE 1 · raw ─► transform ─► GATE 2 · staging ─► load staging + dw ─► GATE 3 · dw ─► COMMIT

  GATE 1 · raw      the FILES as they arrive   exists, not empty, schema           -> fail fast
  GATE 2 · staging  the ROWS                   keys -> stop · bad rows -> quarantine,
                                               items of a quarantined order too, > 1% -> stop
  GATE 3 · dw       the LOAD, before COMMIT    counts, SUM(price), -1 keys, orphans -> rollback

On failure:
  - staging + dw roll back together (one transaction): no partial load
  - etl_log FAILED, dq_results and quarantine rows survive (own connection, autocommit)
  - exit code 1 -> Airflow marks the task red

Run:
    python scripts/validate.py
    python scripts/validate.py --items data/corrupted/five_bad_prices.csv
    python scripts/validate.py --orders data/raw/olist_orders_dataset.csv --items data/corrupted/cents.csv

Lab tables only (the real staging.orders / order_items and dw.fact_order_items are never touched):
    staging.orders_checked, staging.order_items_checked       good rows after Gate 2
    staging.orders_quarantine, staging.order_items_quarantine bad rows + reason (raw text)
    dw.fact_order_items_checked                               the dw load checked by Gate 3
"""
import argparse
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
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
ORDERS_FILE = DATA_DIR / "olist_orders_dataset.csv"
ITEMS_FILE = DATA_DIR / "olist_order_items_dataset.csv"

STEP_NAME = "validate_orders_items"
MAX_BAD_SHARE = 0.01                                       # more than 1% bad rows -> stop
PRICE_RANGE = (0.01, 10_000)
VALID_STATUSES = {"created", "approved", "invoiced", "processing",
                  "shipped", "delivered", "canceled", "unavailable"}

# raw column name -> staging column name (same names as staging.orders / staging.order_items)
ORDERS_RENAME = {
    "order_id": "order_id",
    "customer_id": "customer_id",
    "order_status": "order_status",
    "order_purchase_timestamp": "purchase_ts",
    "order_approved_at": "approved_ts",
    "order_delivered_carrier_date": "delivered_carrier_ts",
    "order_delivered_customer_date": "delivered_customer_ts",
    "order_estimated_delivery_date": "estimated_delivery_ts",
}
ITEMS_RENAME = {
    "order_id": "order_id",
    "order_item_id": "order_item_id",
    "product_id": "product_id",
    "seller_id": "seller_id",
    "shipping_limit_date": "shipping_limit_ts",
    "price": "price",
    "freight_value": "freight_value",
}
ITEMS_NUMERIC = ["order_item_id", "price", "freight_value"]
ITEMS_KEY = ["order_id", "order_item_id"]

# dw dimensions (Week 8 model). dim_product / dim_seller checked against the database;
# dim_customer and the YYYYMMDD date keys: check yours and change here if they differ.
DIM_PRODUCT = "dw.dim_product"      # product_key, product_id
DIM_SELLER = "dw.dim_seller"        # seller_key,  seller_id
DIM_CUSTOMER = "dw.dim_customer"    # customer_key, customer_id


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


@dataclass
class CheckResult:
    name: str
    severity: str        # "error" = stop the run · "warn" = quarantine and continue
    bad_rows: int        # 0 = pass


# =====================================================================
# Database: two connections
#   conn      the load: ONE transaction, rolls back on failure
#   log_conn  evidence (etl_log, dq_results, quarantine): autocommit, always survives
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

-- quarantine: TEXT everywhere, raw column names, the value exactly as it arrived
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

-- good rows: same column names and types as staging.orders / staging.order_items
CREATE TABLE IF NOT EXISTS staging.orders_checked (
    order_id              TEXT PRIMARY KEY,
    customer_id           TEXT NOT NULL,
    order_status          TEXT NOT NULL,
    purchase_ts           TIMESTAMP NOT NULL,
    approved_ts           TIMESTAMP,
    delivered_carrier_ts  TIMESTAMP,
    delivered_customer_ts TIMESTAMP,
    estimated_delivery_ts TIMESTAMP,
    run_id                UUID NOT NULL
);
CREATE TABLE IF NOT EXISTS staging.order_items_checked (
    order_id          TEXT,
    order_item_id     INTEGER,
    product_id        TEXT,
    seller_id         TEXT,
    shipping_limit_ts TIMESTAMP,
    price             NUMERIC(10,2),
    freight_value     NUMERIC(10,2),
    run_id            UUID NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);

-- dw: same columns as dw.fact_order_items
CREATE TABLE IF NOT EXISTS dw.fact_order_items_checked (
    order_id           VARCHAR,
    order_item_id      SMALLINT,
    customer_key       INTEGER NOT NULL,     -- -1 = Unknown
    product_key        INTEGER NOT NULL,
    seller_key         INTEGER NOT NULL,
    purchase_date_key  INTEGER NOT NULL,
    delivered_date_key INTEGER NOT NULL,     -- -1 allowed: not delivered yet
    estimated_date_key INTEGER NOT NULL,
    order_status       VARCHAR,
    price              NUMERIC,
    freight_value      NUMERIC,
    PRIMARY KEY (order_id, order_item_id)
);
"""

#to_rows က pandas DataFrame ကို psycopg2 နားလည်တဲ့ ပုံစံ (tuple list) ပြောင်း
def to_rows(df):
    """DataFrame -> list of tuples, NaN/NaT/NA -> None (SQL NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return list(clean.itertuples(index=False, name=None))

#insert_df က DataFrame တစ်ခုလုံးကို Postgres table ထဲ တစ်ခါတည်း INSERT
def insert_df(cur, table, df):
    cols = ", ".join(df.columns)
    execute_values(cur, f"INSERT INTO {table} ({cols}) VALUES %s", to_rows(df), page_size=10_000)


# =====================================================================
# Evidence — written on log_conn (autocommit), so a rollback never erases it
# =====================================================================
#show က check ရလဒ်တွေကို terminal မှာ တန်းညီတဲ့ table အဖြစ် ပြ
def show(results, gate):
    for r in results:
        mark = "PASS" if r.bad_rows == 0 else ("WARN" if r.severity == "warn" else "FAIL")
        print(f"  {gate:<17} {r.name:<40} {r.severity:<6} {r.bad_rows:>8,}  {mark}")

#save_results က check ရလဒ်တွေကို staging.dq_results table ထဲ သိမ်း
def save_results(log_conn, run_id, table_name, results):
    with log_conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO staging.dq_results (run_id, check_name, table_name, severity, bad_rows)
            VALUES %s""",
            [(run_id, r.name, table_name, r.severity, r.bad_rows) for r in results])


def stop_on_errors(results, gate):
    failed = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "error" and r.bad_rows > 0]
    if failed:
        raise DataQualityError(f"{gate}: " + "; ".join(failed))

#wrapper function
def check(log_conn, run_id, gate, table_name, results):
    """The same 3 steps at every gate: show, store, decide."""
    show(results, gate)
    save_results(log_conn, run_id, table_name, results)
    stop_on_errors(results, gate)


def save_quarantine(log_conn, run_id, table, bad_raw):
    if bad_raw.empty:
        return
    rows = bad_raw.astype("string").assign(run_id=run_id)
    with log_conn.cursor() as cur:
        insert_df(cur, table, rows)


def log_run(log_conn, run_id, started, status, rows_read, rows_loaded, rows_rejected, message):
    with log_conn.cursor() as cur:
        cur.execute("""
            INSERT INTO staging.etl_log
                (run_id, step_name, started_at, finished_at, status,
                 rows_read, rows_loaded, rows_rejected, message)
            VALUES (%s, %s, %s, now(), %s, %s, %s, %s, %s)""",
            (run_id, STEP_NAME, started, status, rows_read, rows_loaded, rows_rejected,
             message[:1000] if message else None))


# =====================================================================
# GATE 1 · raw — is each FILE usable at all?                 -> fail fast
# =====================================================================
def gate1_raw(log_conn, run_id, path, required, numeric=()):
    gate = "GATE 1 · raw"
    name = Path(path).name

    if not Path(path).exists():                                # upstream outage
        raise DataQualityError(f"{gate}: file not found: {path}")#step1

    df = pd.read_csv(path)

    missing = [c for c in required if c not in df.columns]
    # an empty file has no values, so pandas cannot tell the types: skip that check
    not_num = [c for c in numeric if len(df) and c in df.columns
               and not pd.api.types.is_numeric_dtype(df[c])]

    results = [
        CheckResult(f"{name}: not_empty",               "error", 1 if len(df) == 0 else 0),
        CheckResult(f"{name}: schema missing columns",  "error", len(missing)),
        CheckResult(f"{name}: schema not numeric",      "error", len(not_num)),
    ]
    show(results, gate)
    save_results(log_conn, run_id, name, results)
    if missing or not_num:                                     # name the columns in the message
        raise DataQualityError(f"{gate}: {name} schema missing={missing} not_numeric={not_num}")
    stop_on_errors(results, gate)
    return df[required]                                        # raw values, raw names


# =====================================================================
# Transform — raw names -> staging names, clean text, parse dates (bad date -> NaT)
# =====================================================================
def transform_orders(raw):
    df = raw.rename(columns=ORDERS_RENAME)
    for c in ["order_id", "customer_id", "order_status"]:
        df[c] = df[c].astype("string").str.strip()
    df["order_status"] = df["order_status"].str.lower()
    for c in ["purchase_ts", "approved_ts", "delivered_carrier_ts",
              "delivered_customer_ts", "estimated_delivery_ts"]:
        df[c] = pd.to_datetime(df[c], errors="coerce")
    return df


def transform_items(raw):
    df = raw.rename(columns=ITEMS_RENAME)
    for c in ["order_id", "product_id", "seller_id"]:
        df[c] = df[c].astype("string").str.strip()
    df["shipping_limit_ts"] = pd.to_datetime(df["shipping_limit_ts"], errors="coerce")
    return df


# =====================================================================
# GATE 2 · staging — are the ROWS good enough?
#   key problems  -> error -> stop (the delivery itself is wrong)
#   row problems  -> warn  -> quarantine with a reason (one row can collect several)
# =====================================================================
def apply_rules(df, rules):
    """rules = [(name, mask), ...] -> is_bad, reason, one warn CheckResult per rule."""
    reason = pd.Series("", index=df.index)#Reason column အလွတ် ဆောက်တာ
    results = []
    for name, mask in rules:
        mask = mask.fillna(False).astype(bool)
        reason.loc[mask] += name + ";"#အမှား row တွေမှာ reason ထည့်တာ
        results.append(CheckResult(name, "warn", int(mask.sum())))
    return reason != "", reason, results

#row အမှား အရေအတွက် 1% ကျော်သွားလား စစ်ပြီး၊ ကျော်ရင် pipeline ကို ရပ်
def limit(gate, label, n_bad, n_total):
    if n_bad > MAX_BAD_SHARE * n_total:                        # not a few typos: upstream broke
        raise DataQualityError(
            f"{gate}: {label} {n_bad:,} bad rows ({n_bad / n_total:.1%}) > {MAX_BAD_SHARE:.0%}")


def gate2_staging(log_conn, run_id, orders_raw, items_raw):
    gate = "GATE 2 · staging"
    orders = transform_orders(orders_raw)
    items = transform_items(items_raw)

    # ---- orders ----------------------------------------------------
    keys = [
        CheckResult("orders: not_null(order_id)", "error", int(orders["order_id"].isna().sum())),
        CheckResult("orders: unique(order_id)",   "error",
                    int(orders["order_id"].duplicated(keep=False).sum())),
    ]
    o_bad, o_reason, o_rules = apply_rules(orders, [
        ("missing customer_id",      orders["customer_id"].isna()),
        ("unknown order_status",     ~orders["order_status"].isin(VALID_STATUSES)),
        ("missing purchase date",    orders_raw["order_purchase_timestamp"].isna()),
        ("invalid purchase date",    orders_raw["order_purchase_timestamp"].notna()
                                     & orders["purchase_ts"].isna()),
        ("invalid approved date",    orders_raw["order_approved_at"].notna()
                                     & orders["approved_ts"].isna()),
        ("approved before purchase", orders["approved_ts"] < orders["purchase_ts"]),
    ])
    check(log_conn, run_id, gate, "staging.orders_checked", keys + o_rules)
    limit(gate, "orders", int(o_bad.sum()), len(orders))

    # ---- order_items -----------------------------------------------
    quarantined_orders = set(orders.loc[o_bad, "order_id"])
    keys = [
        CheckResult("items: not_null(order_id)",              "error",
                    int(items["order_id"].isna().sum())),
        CheckResult("items: unique(order_id,order_item_id)",  "error",
                    int(items.duplicated(subset=ITEMS_KEY, keep=False).sum())),
    ]
    i_bad, i_reason, i_rules = apply_rules(items, [
        ("bad_price",              ~items["price"].between(*PRICE_RANGE)),
        ("bad_freight",            items["freight_value"] < 0),
        ("order quarantined",      items["order_id"].isin(quarantined_orders)),   # cascade
    ])
    check(log_conn, run_id, gate, "staging.order_items_checked", keys + i_rules)
    limit(gate, "items", int(i_bad.sum()), len(items))#first check 

    # ---- keep the evidence, return the good rows -------------------
    save_quarantine(log_conn, run_id, "staging.orders_quarantine",
                    orders_raw[o_bad].assign(dq_reason=o_reason[o_bad]))
    save_quarantine(log_conn, run_id, "staging.order_items_quarantine",
                    items_raw[i_bad].assign(dq_reason=i_reason[i_bad]))

    good_orders, good_items = orders[~o_bad], items[~i_bad]
    assert len(good_orders) + int(o_bad.sum()) == len(orders), "orders vanished in gate 2"
    assert len(good_items) + int(i_bad.sum()) == len(items), "items vanished in gate 2"
    print(f"  quarantined: {int(o_bad.sum()):,} orders, {int(i_bad.sum()):,} items (committed)")
    return good_orders, good_items, int(o_bad.sum()) + int(i_bad.sum())


# =====================================================================
# LOAD — staging, then dw   (both inside ONE transaction on conn)
# =====================================================================
def load_staging(cur, good_orders, good_items, run_id):
    cur.execute("TRUNCATE staging.orders_checked, staging.order_items_checked")
    insert_df(cur, "staging.orders_checked", good_orders.assign(run_id=run_id))
    insert_df(cur, "staging.order_items_checked", good_items.assign(run_id=run_id))


def load_dw(cur):
    cur.execute("TRUNCATE dw.fact_order_items_checked")
    cur.execute(f"""
        INSERT INTO dw.fact_order_items_checked
            (order_id, order_item_id, customer_key, product_key, seller_key,
             purchase_date_key, delivered_date_key, estimated_date_key,
             order_status, price, freight_value)
        SELECT i.order_id, i.order_item_id,
               COALESCE(c.customer_key, -1),                    -- lookup failed -> Unknown
               COALESCE(p.product_key,  -1),
               COALESCE(s.seller_key,   -1),
               COALESCE(TO_CHAR(o.purchase_ts,           'YYYYMMDD')::INT, -1),
               COALESCE(TO_CHAR(o.delivered_customer_ts, 'YYYYMMDD')::INT, -1),
               COALESCE(TO_CHAR(o.estimated_delivery_ts, 'YYYYMMDD')::INT, -1),
               o.order_status, i.price, i.freight_value
        FROM staging.order_items_checked i
        LEFT JOIN staging.orders_checked o ON o.order_id    = i.order_id
        LEFT JOIN {DIM_CUSTOMER}         c ON c.customer_id = o.customer_id
        LEFT JOIN {DIM_PRODUCT}          p ON p.product_id  = i.product_id
        LEFT JOIN {DIM_SELLER}           s ON s.seller_id   = i.seller_id""")


# =====================================================================
# GATE 3 · dw — did the LOAD come out right?        -> fail = rollback
# Runs AFTER the inserts, BEFORE the commit. The Day 1 SQL checks.
# =====================================================================
def gate3_dw(cur, log_conn, run_id):
    gate = "GATE 3 · dw"

    def one(sql):
        cur.execute(sql)
        return cur.fetchone()[0] or 0

    def minus_one(col):
        return one(f"SELECT COUNT(*) FROM dw.fact_order_items_checked WHERE {col} = -1")

    stg_rows  = one("SELECT COUNT(*)   FROM staging.order_items_checked")
    dw_rows   = one("SELECT COUNT(*)   FROM dw.fact_order_items_checked")
    stg_price = one("SELECT SUM(price) FROM staging.order_items_checked")
    dw_price  = one("SELECT SUM(price) FROM dw.fact_order_items_checked")

    check(log_conn, run_id, gate, "dw.fact_order_items_checked", [
        CheckResult("row count: dw = staging",  "error", abs(dw_rows - stg_rows)),
        CheckResult("SUM(price): dw = staging", "error", 0 if dw_price == stg_price else 1),
        CheckResult("items without an order",   "error", one("""
            SELECT COUNT(*) FROM staging.order_items_checked i
            LEFT JOIN staging.orders_checked o ON o.order_id = i.order_id
            WHERE o.order_id IS NULL""")),
        CheckResult("customer_key = -1",        "error", minus_one("customer_key")),
        CheckResult("product_key = -1",         "error", minus_one("product_key")),
        CheckResult("seller_key = -1",          "error", minus_one("seller_key")),
        CheckResult("purchase_date_key = -1",   "error", minus_one("purchase_date_key")),
        # delivered_date_key = -1 is allowed: the order is not delivered yet
    ])                                                         # raise here -> rollback


# =====================================================================
# main
# =====================================================================
def main(orders_path, items_path):
    run_id, started = str(uuid4()), datetime.now()
    rows_read = 0
    print(f"===== validate: {Path(orders_path).name} + {Path(items_path).name}"
          f"  (run {run_id[:8]}…) =====")

    log_conn = get_conn()
    log_conn.autocommit = True                                 # evidence commits at once
    conn = get_conn()
    try:
        with log_conn.cursor() as cur:
            cur.execute(SETUP_SQL)

        # GATE 1 · raw
        orders_raw = gate1_raw(log_conn, run_id, orders_path, list(ORDERS_RENAME))
        items_raw = gate1_raw(log_conn, run_id, items_path, list(ITEMS_RENAME), ITEMS_NUMERIC)
        rows_read = len(orders_raw) + len(items_raw)

        # GATE 2 · staging
        good_orders, good_items, n_quarantined = gate2_staging(
            log_conn, run_id, orders_raw, items_raw)

        # LOAD + GATE 3 · dw, ONE transaction: leaving the block = COMMIT, an error = ROLLBACK
        with conn: #transaction 1 
            with conn.cursor() as cur:
                load_staging(cur, good_orders, good_items, run_id)
                load_dw(cur)
                gate3_dw(cur, log_conn, run_id)
            #commit
        with conn: # transaction 2
            with conn.cursor() as cur:
                gate3_dw(cur, log_conn, run_id)

        rows_loaded = len(good_orders) + len(good_items)
        log_run(log_conn, run_id, started, "SUCCESS", rows_read, rows_loaded, n_quarantined,
                f"orders={len(good_orders)} items={len(good_items)} quarantined={n_quarantined}")
        print(f"SUCCESS: {len(good_orders):,} orders, {len(good_items):,} items loaded, "
              f"{n_quarantined:,} quarantined")

    except Exception as e:
        kind = "bad data" if isinstance(e, DataQualityError) else "pipeline bug"
        log_run(log_conn, run_id, started, "FAILED", rows_read, 0, 0, f"{kind}: {e}")
        print(f"FAILED ({kind}): {e}")
        print("  load rolled back · etl_log FAILED · dq_results and quarantine kept")
        sys.exit(1)                                            # Airflow: red
    finally:
        conn.close()
        log_conn.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Validation layer for orders + order_items")
    ap.add_argument("--orders", default=ORDERS_FILE)
    ap.add_argument("--items", default=ITEMS_FILE)
    a = ap.parse_args()
    main(a.orders, a.items)
