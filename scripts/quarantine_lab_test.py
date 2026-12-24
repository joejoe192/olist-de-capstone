"""
Week 10 · Day 2 · LAB — Quarantine in code (slides 13–14)
---------------------------------------------------------------------
Reads the real Olist order_items CSV, splits good rows from bad rows,
keeps the bad rows in staging.order_items_quarantine and loads the good
rows into staging.order_items_lab. Then checks the totals in Postgres.

Run one scenario at a time while you teach:

    python scripts/quarantine_lab.py clean   # the real file: nothing to quarantine
    python scripts/quarantine_lab.py few     # 10 bad rows: quarantine them, load the rest
    python scripts/quarantine_lab.py many    # prices x100: over 1% -> fail fast, load nothing
    python scripts/quarantine_lab.py crash   # 10 bad rows, then the load crashes:
                                             # quarantine is KEPT, the load rolls back

Safe for the course database:
  - the CSV file is only read; every scenario breaks a COPY in memory
  - good rows go to staging.order_items_lab, NOT to staging.order_items
  - only staging.order_items_lab and staging.order_items_quarantine are written

Connection settings come from .env (same as the Week 5 ETL).
"""

import os
import sys
from pathlib import Path
from urllib.parse import quote_plus
from uuid import uuid4

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------- Config ----------
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")
DATA_DIR = BASE_DIR / os.getenv("DATA_DIR", "data/raw")
ITEMS_FILE = DATA_DIR / "olist_order_items_dataset.csv"

DB_URL = (f"postgresql+psycopg2://{os.getenv('DB_USER')}:{quote_plus(os.getenv('DB_PASSWORD'))}"
          f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}")

COLUMNS = ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]
MAX_BAD_SHARE = 0.01                     # more than 1% bad -> stop the run
RUN_ID = str(uuid4())                    # one id per run, on every saved row


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


# ---------- SQL ----------
# Slide 14: TEXT everywhere, so a value that broke a type still fits
CREATE_QUARANTINE_SQL = """
CREATE TABLE IF NOT EXISTS staging.order_items_quarantine (
    order_id        TEXT,
    order_item_id   TEXT,
    product_id      TEXT,
    seller_id       TEXT,
    price           TEXT,     -- any bad value fits
    freight_value   TEXT,
    dq_reason       TEXT NOT NULL,
    run_id          UUID NOT NULL,
    quarantined_at  TIMESTAMP DEFAULT now()
);
"""

# Where the good rows go in this lab (a copy of the real staging table)
CREATE_LAB_SQL = """
CREATE TABLE IF NOT EXISTS staging.order_items_lab (
    order_id       TEXT,
    order_item_id  INTEGER,
    product_id     TEXT,
    seller_id      TEXT,
    price          NUMERIC(10,2),
    freight_value  NUMERIC(10,2),
    run_id         UUID NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
"""


# ---------- Slide 13: split good rows from bad rows ----------
def split_bad_rows(df):
    reason = pd.Series("", index=df.index)
    reason[~df["price"].between(0.01, 10000)] += "bad_price;"
    reason[df["freight_value"] < 0] += "bad_freight;"
    bad = reason != ""
    return df[~bad], df[bad].assign(dq_reason=reason[bad])


# ---------- Save and load ----------
def save_quarantine(engine, bad):
    """Its OWN transaction: the evidence is kept even if the load fails later."""
    rows = bad[COLUMNS + ["dq_reason"]].astype("string")   # TEXT; missing stays NULL
    rows["run_id"] = RUN_ID
    with engine.begin() as conn:
        conn.exec_driver_sql(CREATE_QUARANTINE_SQL)
        rows.to_sql("order_items_quarantine", conn, schema="staging",
                    if_exists="append", index=False)
    print(f"  saved {len(rows):,} rows to staging.order_items_quarantine (committed)")


def load(engine, good, crash=False):
    """One transaction: full refresh of the lab table, all or nothing."""
    with engine.begin() as conn:
        conn.exec_driver_sql(CREATE_LAB_SQL)
        conn.exec_driver_sql("TRUNCATE staging.order_items_lab")
        good[COLUMNS].assign(run_id=RUN_ID).to_sql(
            "order_items_lab", conn, schema="staging",
            if_exists="append", index=False, chunksize=10_000)
        if crash:
            raise RuntimeError("simulated crash in the middle of the load")
    print(f"  loaded {len(good):,} rows into staging.order_items_lab (committed)")


def reconcile(engine, rows_in_file):
    """Check the totals afterwards: loaded + quarantined = rows in the file."""
    with engine.connect() as conn:
        loaded = conn.execute(text(
            "SELECT COUNT(*) FROM staging.order_items_lab WHERE run_id = :r"),
            {"r": RUN_ID}).scalar()
        quarantined = conn.execute(text(
            "SELECT COUNT(*) FROM staging.order_items_quarantine WHERE run_id = :r"),
            {"r": RUN_ID}).scalar()
        reasons = conn.execute(text("""
            SELECT dq_reason, COUNT(*) FROM staging.order_items_quarantine
            WHERE run_id = :r GROUP BY dq_reason ORDER BY dq_reason"""),
            {"r": RUN_ID}).all()

    print(f"\nIn Postgres for run {RUN_ID[:8]}…")
    print(f"  loaded      {loaded:>8,}")
    print(f"  quarantined {quarantined:>8,}   {dict(reasons) if reasons else ''}")
    print(f"  total       {loaded + quarantined:>8,}   rows in file: {rows_in_file:,}")
    if loaded + quarantined == rows_in_file:
        print("  -> totals match: nothing vanished")
    else:
        print("  -> totals DO NOT match: rows vanished (or the load rolled back)")


# ---------- Scenarios: break a COPY of the real file ----------
def make_data(scenario):
    df = pd.read_csv(ITEMS_FILE)
    if scenario in ("few", "crash"):
        df.loc[0:4, "price"] = -10              # 5 negative prices
        df.loc[10:12, "freight_value"] = -1     # 3 negative freights
        df.loc[20:21, ["price", "freight_value"]] = [-10, -1]   # 2 rows break BOTH rules
        print("Broken copy: 5 bad prices, 3 bad freights, 2 rows with both (10 bad rows)")
    elif scenario == "many":
        df["price"] = df["price"] * 100         # centavos instead of reais
        print("Broken copy: every price x100 (centavos instead of reais)")
    else:
        print("The real file, unchanged")
    return df


def main():
    scenario = sys.argv[1] if len(sys.argv) > 1 else "clean"
    print(f"===== quarantine lab: {scenario}  (run {RUN_ID[:8]}…) =====")
    engine = create_engine(DB_URL)
    with engine.begin() as conn:                      # both tables exist before we start
        conn.exec_driver_sql(CREATE_QUARANTINE_SQL)
        conn.exec_driver_sql(CREATE_LAB_SQL)

    df = make_data(scenario)
    try:
        good, bad = split_bad_rows(df)
        print(f"  split: {len(good):,} good, {len(bad):,} bad of {len(df):,}")

        if len(bad) > MAX_BAD_SHARE * len(df):                  # over 1% -> stop
            raise DataQualityError(
                f"{len(bad):,} bad rows ({len(bad) / len(df):.1%}) > 1%")

        if len(bad):
            print("  example bad rows:")
            print(bad[COLUMNS[:2] + ["price", "freight_value", "dq_reason"]]
                  .head(4).to_string(index=False))
            save_quarantine(engine, bad)                         # keep evidence
        load(engine, good, crash=(scenario == "crash"))

    except DataQualityError as e:
        print(f"\nSTOP (bad data): {e}")
        print("Fail fast: nothing loaded, nothing quarantined. Fix the source file.")
        sys.exit(1)
    except Exception as e:
        print(f"\nSTOP (pipeline bug): {e}")
        print("The load rolled back. The quarantine rows were committed BEFORE it.")
        reconcile(engine, len(df))
        sys.exit(1)

    reconcile(engine, len(df))


if __name__ == "__main__":
    main()
