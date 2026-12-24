"""
Week 10 · Day 2 · LAB — The validation layer (slides 16–20)
---------------------------------------------------------------------
Three gates around the load of the Olist order_items file:

  Gate 1 · the file   schema, not empty, file exists       -> fail fast
  Gate 2 · the rows   unique key, ranges                   -> quarantine a few, fail on many
  Gate 3 · the load   SQL checks INSIDE the transaction    -> fail = rollback

On failure (slide 17):
  - the load rolls back: no partial load
  - staging.etl_log gets a FAILED row with the check's message (own transaction)
  - staging.dq_results and the quarantine rows survive (own transactions)
  - exit code 1, so a scheduler (Airflow) marks the task red

Step 1 — make the corrupted copies (the original file is only read):
    python scripts/validation_lab.py make

Step 2 — run the pipeline on each file, then check the exit code:
    python scripts/validation_lab.py data/raw/olist_order_items_dataset.csv
    python scripts/validation_lab.py data/corrupted/five_bad_prices.csv
    ...
    echo $?            (Mac/Linux)     echo %ERRORLEVEL%   (Windows cmd)

Extra options:
    --crash   simulate a bug in the middle of the load (pipeline bug, rollback)
    --exit0   the WRONG way: print the error and exit 0 (looks green in Airflow)

Expected results:
  original file          -> SUCCESS, 0 quarantined                    exit 0
  empty.csv              -> gate 1: not_empty                         exit 1
  renamed_column.csv     -> gate 1: schema (missing price)            exit 1
  duplicates.csv         -> gate 2: unique(order_id,order_item_id)    exit 1
  five_bad_prices.csv    -> 5 quarantined, the rest loaded, SUCCESS   exit 0
  cents.csv              -> gate 2: bad rows over 1%                  exit 1
  unknown_orders.csv     -> gate 3: items without an order, ROLLBACK  exit 1
  missing.csv            -> gate 1: file not found                    exit 1

Good rows go to staging.order_items_lab, NOT to the real staging.order_items.
Connection settings come from .env (same as the Week 5 ETL).
"""

import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus
from uuid import uuid4

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------- Config ----------
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")
ORIGINAL_FILE = BASE_DIR / os.getenv("DATA_DIR", "data/raw") / "olist_order_items_dataset.csv"
CORRUPTED_DIR = BASE_DIR / "data" / "corrupted"

DB_URL = (f"postgresql+psycopg2://{os.getenv('DB_USER')}:{quote_plus(os.getenv('DB_PASSWORD'))}"
          f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}")
engine = create_engine(DB_URL)

STEP_NAME = "validation_lab_order_items"
KEY = ["order_id", "order_item_id"]
COLUMNS = ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"]
NUMERIC = ["order_item_id", "price", "freight_value"]
MAX_BAD_SHARE = 0.01


class DataQualityError(Exception):
    """The data broke a quality rule. Not a bug in our code."""


@dataclass
class CheckResult:
    name: str
    severity: str        # "error" or "warn"
    bad_rows: int


# ---------- SQL ----------
SETUP_SQL = """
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
CREATE TABLE IF NOT EXISTS staging.order_items_quarantine (
    order_id TEXT, order_item_id TEXT, product_id TEXT, seller_id TEXT,
    price TEXT, freight_value TEXT,
    dq_reason TEXT NOT NULL, run_id UUID NOT NULL,
    quarantined_at TIMESTAMP DEFAULT now()
);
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
"""


# =====================================================================
# Logging — every write here is its OWN transaction, so it survives
# a rollback of the load
# =====================================================================
def log_run(run_id, started, status, rows_read, rows_loaded, rows_rejected, message):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO staging.etl_log
                (run_id, step_name, started_at, finished_at, status,
                 rows_read, rows_loaded, rows_rejected, message)
            VALUES (:run_id, :step, :started, now(), :status,
                    :read, :loaded, :rejected, :message)"""),
            dict(run_id=run_id, step=STEP_NAME, started=started, status=status,
                 read=rows_read, loaded=rows_loaded, rejected=rows_rejected,
                 message=message[:1000] if message else None))


def save_results(run_id, table_name, results):
    with engine.begin() as conn:
        for r in results:
            conn.execute(text("""
                INSERT INTO staging.dq_results (run_id, check_name, table_name, severity, bad_rows)
                VALUES (:run_id, :name, :table, :severity, :bad)"""),
                dict(run_id=run_id, name=r.name, table=table_name,
                     severity=r.severity, bad=r.bad_rows))


def save_quarantine(run_id, bad):
    rows = bad[COLUMNS + ["dq_reason"]].astype("string")
    rows["run_id"] = run_id
    with engine.begin() as conn:
        rows.to_sql("order_items_quarantine", conn, schema="staging",
                    if_exists="append", index=False)


def stop_on_errors(results, gate):
    failed = [f"{r.name}={r.bad_rows}" for r in results
              if r.severity == "error" and r.bad_rows > 0]
    if failed:
        raise DataQualityError(f"{gate}: " + "; ".join(failed))


def show(results, gate):
    for r in results:
        mark = "PASS" if r.bad_rows == 0 else "FAIL"
        print(f"  {gate:<7} {r.name:<36} {r.severity:<6} {r.bad_rows:>8,}  {mark}")


# =====================================================================
# Gate 1 · the file  (fail fast)
# =====================================================================
def read_source(path, run_id):
    if not Path(path).exists():
        raise DataQualityError(f"gate 1: file not found: {path}")
    df = pd.read_csv(path)

    missing = [c for c in COLUMNS if c not in df.columns]
    # an empty file has no values, so pandas cannot tell the types: skip that check
    not_num = [c for c in NUMERIC if len(df) and c in df.columns
               and not pd.api.types.is_numeric_dtype(df[c])]
    results = [
        CheckResult("not_empty", "error", 1 if len(df) == 0 else 0),
        CheckResult("schema: missing columns", "error", len(missing)),
        CheckResult("schema: not numeric", "error", len(not_num)),
    ]
    show(results, "gate 1")
    save_results(run_id, "file", results)
    if missing or not_num:
        raise DataQualityError(f"gate 1: schema missing={missing} not_numeric={not_num}")
    stop_on_errors(results, "gate 1")
    return df


# =====================================================================
# Gate 2 · the rows  (quarantine a few, fail on many)
# =====================================================================
def row_gate(df, run_id):
    reason = pd.Series("", index=df.index)
    reason[~df["price"].between(0.01, 10000)] += "bad_price;"
    reason[df["freight_value"] < 0] += "bad_freight;"
    is_bad = reason != ""
    good, bad = df[~is_bad], df[is_bad].assign(dq_reason=reason[is_bad])

    results = [
        CheckResult("unique(order_id,order_item_id)", "error",
                    int(df.duplicated(subset=KEY, keep=False).sum())),
        CheckResult("not_null(order_id)", "error", int(df["order_id"].isna().sum())),
        CheckResult("price and freight in range", "warn", len(bad)),
    ]
    show(results, "gate 2")
    save_results(run_id, "file", results)
    stop_on_errors(results, "gate 2")

    if len(bad) > MAX_BAD_SHARE * len(df):
        raise DataQualityError(
            f"gate 2: {len(bad):,} bad rows ({len(bad) / len(df):.1%}) > {MAX_BAD_SHARE:.0%}")
    if len(bad):
        save_quarantine(run_id, bad)                 # evidence, committed now
        print(f"  quarantined {len(bad):,} rows (committed)")
    return good, len(bad)


# =====================================================================
# Load + Gate 3 · SQL checks inside ONE transaction
# =====================================================================
def load_staging(conn, good, run_id, crash=False):
    conn.exec_driver_sql("TRUNCATE staging.order_items_lab")
    good[COLUMNS].assign(run_id=run_id).to_sql(
        "order_items_lab", conn, schema="staging",
        if_exists="append", index=False, chunksize=10_000)
    if crash:
        raise RuntimeError("simulated bug in the middle of the load")


def sql_gate(conn, run_id, expected_rows):
    loaded = conn.execute(text("SELECT COUNT(*) FROM staging.order_items_lab")).scalar()
    orphans = conn.execute(text("""
        SELECT COUNT(*) FROM staging.order_items_lab i
        LEFT JOIN staging.orders o ON o.order_id = i.order_id
        WHERE o.order_id IS NULL""")).scalar()
    results = [
        CheckResult("row count: loaded = good rows", "error", abs(loaded - expected_rows)),
        CheckResult("items without an order", "error", orphans),
    ]
    show(results, "gate 3")
    save_results(run_id, "staging.order_items_lab", results)   # own txn, survives rollback
    stop_on_errors(results, "gate 3")                           # -> rollback of the load


# =====================================================================
# main() — slide 17
# =====================================================================
def main(path, crash=False, exit0=False):
    run_id, started = str(uuid4()), datetime.now()
    rows_read = 0
    print(f"===== validation lab: {Path(path).name}  (run {run_id[:8]}…) =====")
    with engine.begin() as conn:
        conn.exec_driver_sql(SETUP_SQL)

    try:
        df = read_source(path, run_id)                  # gate 1 inside
        rows_read = len(df)
        good, quarantined = row_gate(df, run_id)        # gate 2
        with engine.begin() as conn:                    # one transaction
            load_staging(conn, good, run_id, crash)
            sql_gate(conn, run_id, len(good))           # gate 3
        log_run(run_id, started, "SUCCESS", rows_read, len(good), quarantined,
                f"loaded={len(good)} quarantined={quarantined}")
        print(f"SUCCESS: {len(good):,} loaded, {quarantined:,} quarantined")

    except Exception as e:
        kind = "bad data" if isinstance(e, DataQualityError) else "pipeline bug"
        log_run(run_id, started, "FAILED", rows_read, 0, 0, f"{kind}: {e}")   # own txn
        print(f"FAILED ({kind}): {e}")
        print("  load rolled back · etl_log FAILED · dq_results and quarantine kept")
        if exit0:
            print("  --exit0: printing the error and exiting 0 -> Airflow shows GREEN")
            sys.exit(0)                                 # the WRONG way
        sys.exit(1)                                     # Airflow: red


# =====================================================================
# Make the corrupted copies (slide 19)
# =====================================================================
def make_bad_files():
    src = pd.read_csv(ORIGINAL_FILE)
    CORRUPTED_DIR.mkdir(parents=True, exist_ok=True)
    out = CORRUPTED_DIR

    src.head(0).to_csv(out / "empty.csv", index=False)
    src.rename(columns={"price": "item_price"}).to_csv(out / "renamed_column.csv", index=False)
    pd.concat([src, src.head(50)]).to_csv(out / "duplicates.csv", index=False)

    few = src.copy()
    few.loc[few.index[:5], "price"] = -10
    few.to_csv(out / "five_bad_prices.csv", index=False)

    src.assign(price=src["price"] * 100).to_csv(out / "cents.csv", index=False)

    unknown = src.copy()
    unknown.loc[unknown.index[:3], "order_id"] = "ffffffffffffffffffffffffffffffff"
    unknown.loc[unknown.index[:3], "order_item_id"] = [1, 2, 3]
    unknown.to_csv(out / "unknown_orders.csv", index=False)

    print(f"Corrupted copies written to {out}:")
    for f in sorted(out.glob("*.csv")):
        print(f"  {f.name}")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not args:
        print(__doc__)
    elif args[0] == "make":
        make_bad_files()
    else:
        main(args[0], crash="--crash" in sys.argv, exit0="--exit0" in sys.argv)
