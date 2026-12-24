"""
Week 9 · Day 2 — Incremental load of dw.fact_order_items  (v2: pitfalls fixed)
-----------------------------------------------------------------------
  v2 changes (slide 13 "Watermark pitfalls"):
    Pitfall 1  late data   → re-read a 3-day LOOKBACK and UPSERT (DO UPDATE)
    Pitfall 3  > vs >=     → >= the watermark; the upsert stops duplicates

  Step 1  read the watermark      staging.etl_control.last_loaded_ts
  Step 2  load only new rows      purchase_ts > watermark
  Step 3  log every run           staging.etl_log  (success or failed)

  One transaction for load + watermark + success log:
    success → all three are committed together
    failure → rollback (watermark does not move), then a 'failed' row
              is written in a SEPARATE transaction so it is not rolled back

  Safe to re-run: ON CONFLICT (order_id, order_item_id) DO UPDATE means a
  row that is already in the fact is updated (if it changed), never duplicated.

  Run (from the repo root):
    pip install psycopg2-binary python-dotenv
    python scripts/week9_day2_v2.py
  Connection settings come from olist-de-capstone/.env:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
"""

import os
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import psycopg2
from dotenv import load_dotenv

STEP_NAME = "load_fact_order_items_test"
CONTROL_KEY = "fact_order_items_test"      # row in staging.etl_control for this load
LOOKBACK = "3 days"                   # pitfall 1: re-read this much before the watermark

# .env lives in the repo root: olist-de-capstone/.env  (this file is in scripts/)
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

DB = dict(
    host=os.getenv("DB_HOST", "localhost"),
    port=os.getenv("DB_PORT", "5432"),
    dbname=os.getenv("DB_NAME"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
)


# ---------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------

# Step 1: watermark. No row yet (first run) → NULL → load everything.
READ_WATERMARK_SQL = """
    SELECT last_loaded_ts
    FROM staging.etl_control
    WHERE table_name = %s;
"""

# Window read by every query below:
#   purchase_ts >= watermark - 3 days     (>= : pitfall 3, lookback: pitfall 1)
# First run: watermark is NULL → '-infinity' → read everything

# Rows in the window (for rows_read in the log)
COUNT_NEW_SQL = """
    SELECT COUNT(*)
    FROM staging.order_items i
    JOIN staging.orders o ON o.order_id = i.order_id
    WHERE o.purchase_ts >= COALESCE(%(wm_from)s::timestamp - %(lookback)s::interval, '-infinity');
"""

# Step 2: load the window; rows already in the fact are UPDATED if they changed
LOAD_SQL = """
    INSERT INTO dw.fact_order_items
           (order_id, order_item_id, customer_key, product_key, seller_key,
            purchase_date_key, delivered_date_key, estimated_date_key,
            order_status, price, freight_value)
    SELECT i.order_id,
           i.order_item_id,
           COALESCE(dc.customer_key, -1),
           COALESCE(dp.product_key,  -1),
           COALESCE(ds.seller_key,   -1),
           COALESCE(d_pur.date_key,  -1),
           COALESCE(d_del.date_key,  -1),          -- -1 = not delivered yet
           COALESCE(d_est.date_key,  -1),
           o.order_status,
           i.price,
           i.freight_value
    FROM staging.order_items i
    JOIN      staging.orders   o     ON o.order_id      = i.order_id
    LEFT JOIN dw.dim_customer  dc    ON dc.customer_id  = o.customer_id
    LEFT JOIN dw.dim_product   dp    ON dp.product_id   = i.product_id
    LEFT JOIN dw.dim_seller    ds    ON ds.seller_id    = i.seller_id
    LEFT JOIN dw.dim_date      d_pur ON d_pur.full_date = o.purchase_ts::DATE
    LEFT JOIN dw.dim_date      d_del ON d_del.full_date = o.delivered_customer_ts::DATE
    LEFT JOIN dw.dim_date      d_est ON d_est.full_date = o.estimated_delivery_ts::DATE
    WHERE o.purchase_ts >= COALESCE(%(wm_from)s::timestamp - %(lookback)s::interval, '-infinity')
    ON CONFLICT (order_id, order_item_id) DO UPDATE     -- pitfall 1: late changes get in
    SET customer_key       = EXCLUDED.customer_key,
        product_key        = EXCLUDED.product_key,
        seller_key         = EXCLUDED.seller_key,
        delivered_date_key = EXCLUDED.delivered_date_key,
        estimated_date_key = EXCLUDED.estimated_date_key,
        order_status       = EXCLUDED.order_status,
        price              = EXCLUDED.price,
        freight_value      = EXCLUDED.freight_value
    WHERE (dw.fact_order_items.customer_key, dw.fact_order_items.product_key,
           dw.fact_order_items.seller_key, dw.fact_order_items.delivered_date_key,
           dw.fact_order_items.estimated_date_key, dw.fact_order_items.order_status,
           dw.fact_order_items.price, dw.fact_order_items.freight_value)
          IS DISTINCT FROM                                -- skip rows that did not change
          (EXCLUDED.customer_key, EXCLUDED.product_key, EXCLUDED.seller_key,
           EXCLUDED.delivered_date_key, EXCLUDED.estimated_date_key,
           EXCLUDED.order_status, EXCLUDED.price, EXCLUDED.freight_value);
"""

# New watermark = latest purchase_ts in the window.
# GREATEST(..., wm_from): the watermark never moves backwards.
MAX_PURCHASE_TS_SQL = """
    SELECT GREATEST(MAX(o.purchase_ts), %(wm_from)s::timestamp)
    FROM staging.order_items i
    JOIN staging.orders o ON o.order_id = i.order_id
    WHERE o.purchase_ts >= COALESCE(%(wm_from)s::timestamp - %(lookback)s::interval, '-infinity');
"""

# Move the watermark; on the first run there is no row yet, so insert it
UPDATE_WATERMARK_SQL = """
    UPDATE staging.etl_control
    SET last_loaded_ts = %s
    WHERE table_name = %s;
"""
INSERT_WATERMARK_SQL = """
    INSERT INTO staging.etl_control (table_name, last_loaded_ts)
    VALUES (%s, %s);
"""

# Step 3: one row per run
LOG_SQL = """
    INSERT INTO staging.etl_log
        (run_id, step_name, started_at, finished_at, status,
         rows_read, rows_loaded, rows_rejected,
         watermark_from, watermark_to, message)
    VALUES (%s, %s, %s, now(), %s, %s, %s, %s, %s, %s, %s);
"""


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def read_watermark(cur):
    cur.execute(READ_WATERMARK_SQL, (CONTROL_KEY,))
    row = cur.fetchone()
    return row[0] if row else None


def max_purchase_ts(cur, wm_from):
    cur.execute(MAX_PURCHASE_TS_SQL, {"wm_from": wm_from, "lookback": LOOKBACK})
    return cur.fetchone()[0]


def update_watermark(cur, wm_to):
    cur.execute(UPDATE_WATERMARK_SQL, (wm_to, CONTROL_KEY))
    if cur.rowcount == 0:                       # first run: no control row yet
        cur.execute(INSERT_WATERMARK_SQL, (CONTROL_KEY, wm_to))


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    run_id, started = str(uuid4()), datetime.now()
    wm_from = None          # defined before try, so the except block can use it
    rows_read = 0

    conn = psycopg2.connect(**DB)
    try:
        # ---- one transaction: commit on success, rollback on error ----
        with conn, conn.cursor() as cur:
            # dims first, so new customers / sellers / products get keys (Day 1 homework)
            cur.execute("CALL dw.upsert_dims();")

            wm_from = read_watermark(cur)                          # Step 1

            cur.execute(COUNT_NEW_SQL, {"wm_from": wm_from, "lookback": LOOKBACK})
            rows_read = cur.fetchone()[0]

            wm_to = max_purchase_ts(cur, wm_from)                  # read BEFORE loading

            cur.execute(LOAD_SQL, {"wm_from": wm_from, "lookback": LOOKBACK})   # Step 2
            rows_loaded = cur.rowcount     # inserted + updated (unchanged rows not counted)

            update_watermark(cur, wm_to)

            cur.execute(LOG_SQL, (run_id, STEP_NAME, started,      # Step 3
                                  "success", rows_read, rows_loaded,
                                  rows_read - rows_loaded,         # unchanged: already in dw
                                  wm_from, wm_to, None))

        print(f"success  read={rows_read}  loaded={rows_loaded}  "
              f"watermark {wm_from} -> {wm_to}")

    except Exception as e:
        # The load transaction was rolled back. Log the failure in a NEW
        # transaction so the 'failed' row is kept.
        with conn, conn.cursor() as cur:
            cur.execute(LOG_SQL, (run_id, STEP_NAME, started,
                                  "failed", rows_read, 0, 0,
                                  wm_from, wm_from,                # watermark did not move
                                  str(e)[:1000]))
        print(f"failed: {e}", file=sys.stderr)
        raise                                                      # Airflow marks the task failed

    finally:
        conn.close()


if __name__ == "__main__":
    main()
